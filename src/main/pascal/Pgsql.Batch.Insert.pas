{ PostgreSQL wire driver — UNNEST batch INSERT.

  Transposes N validated entry snapshots by named target column,
  retaining NULLs and typed elements, and renders one INSERT..SELECT
  FROM unnest with explicit array casts:

    INSERT INTO orders (id, total)
    SELECT b.id, b.total
    FROM unnest($1::bigint[], $2::numeric[]) AS b(id, total)
    RETURNING id;

  One binary array goes on the wire per target column (format code 1,
  TPgsqlArrayBind payloads through PgsqlEncodeArray); the prepared shape
  is N-independent (values never enter the shape cache key). A batch
  whose column types cannot be proved from the catalog plus the bound
  values declines before anything is sent.

  Per-entry results: when a single-column unique NOT NULL key among the
  target columns survives insertion unchanged (targeted parameter
  column on a rule/trigger-free table), maps to distinct input slots,
  and carries SELECT privilege, the rewrite adds RETURNING key and maps
  each returned key to its input slot (never by server return order).
  Otherwise the rewrite carries no RETURNING and each entry reports one
  row when the command tag counts exactly N rows. A constraint error
  raises with no automatic retry. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Batch.Insert;

interface

uses
  SysUtils, StrUtils,
  Sql.Types, Sql.Driver,
  Pgsql.Proto.Oids, Pgsql.Proto.Results, Pgsql.Proto.Wire,
  Pgsql.Batch.Shape, Pgsql.Batch.Keys,
  Pgsql.Codecs.Scalar, Pgsql.Codecs.Rich, Pgsql.Codecs.Arrays,
  Pgsql.Extended, Pgsql.Session, Pgsql.Cursor;

type
  { Planned rewrite. Oids/Binds run parallel to the shape's target
    columns (column-list order); KeyIndex holds the target-column index
    of the RETURNING key, or -1 for the tag-count path. }
  TPgsqlInsertPlan = record
    Ok: Boolean;
    Decline: string;
    Sql: string;
    Oids: array of Int;
    Binds: array of TPgsqlArrayBind;
    KeyIndex: Int;
    HasReturning: Boolean;
    KeyOid: Int;
    KeyBytes: TStringArray;
  end;

{ Pure transpose + render. No I/O: ACat is the probed catalog, AEntries
  carry bound values in SQL marker order. Never raises on content;
  unprovable input yields Ok False with a stable decline. }
function PgsqlPlanBatchInsert(const AShape: TPgsqlBatchShape;
  const ACat: TPgsqlTableCatalog;
  const AEntries: array of TSqlBoundCommand;
  out APlan: TPgsqlInsertPlan): Boolean;

{ Run a planned rewrite: one Parse+Bind per call, per-entry results in
  AddBatch order. Raises on post-send failure (server error, tag/row
  mismatch, unmapped key); never falls back or replays. }
function PgsqlRunBatchInsert(ASession: TPgsqlSession;
  const APlan: TPgsqlInsertPlan; ACount: Int;
  ADeadlineMs: Int64): TSqlCommandResultArray;

implementation

function InsertFail(const AMsg: string): ESqlError;
begin
  Result := PgsqlBatchError('batch-insert', AMsg);
end;

{ First targeted single-column unique NOT NULL column of mapping-safe
  type with SELECT privilege; -1 when the tag-count path applies. }
function InsertReturningKey(const ACat: TPgsqlTableCatalog;
  const AShape: TPgsqlBatchShape; out ACol: Int): Boolean;
var
  I, C: Int;
begin
  Result := False;
  ACol := -1;
  I := 0;
  while I < Length(AShape.Columns) do
  begin
    C := PgsqlCatalogColumnIndex(ACat, AShape.Columns[I].Column);
    if C >= 0 then
    begin
      if ACat.Columns[C].Unique and ACat.Columns[C].NotNull and
        not ACat.Columns[C].Generated and
        ACat.Columns[C].HasSelect then
      begin
        case ACat.Columns[C].Oid of
          PgsqlOidBool, PgsqlOidBytea, PgsqlOidInt8, PgsqlOidInt2,
          PgsqlOidInt4, PgsqlOidText, PgsqlOidVarchar, PgsqlOidUuid,
          PgsqlOidDate, PgsqlOidTime, PgsqlOidTimestamp,
          PgsqlOidTimestamptz, PgsqlOidInterval:
            begin
              ACol := I;
              Result := True;
              Exit;
            end;
        end;
      end;
    end;
    I := I + 1;
  end;
end;

function PgsqlPlanBatchInsert(const AShape: TPgsqlBatchShape;
  const ACat: TPgsqlTableCatalog;
  const AEntries: array of TSqlBoundCommand;
  out APlan: TPgsqlInsertPlan): Boolean;
var
  N, C, I, J, Idx: Int;
  ColOid, ArrOid: Int;
  Cast: string;
  Data: string;
  IsNull: Boolean;
  SB: TStringBuilder;
  Aliases: TPgsqlBatchAliases;
  ColNorms: array of string;
  Items: TPgsqlArrayItems;
  ItemNulls: array of Boolean;
  ItemData: array of string;
  KeyCol: Int;
  KeyBytes: TStringArray;
  KeyOid: Int;
  UseReturning: Boolean;
begin
  Result := False;
  APlan.Ok := False;
  APlan.Decline := 'SHAPE';
  APlan.Sql := '';
  SetLength(APlan.Oids, 0);
  SetLength(APlan.Binds, 0);
  APlan.KeyIndex := -1;
  APlan.HasReturning := False;
  APlan.KeyOid := 0;
  SetLength(APlan.KeyBytes, 0);
  if AShape.Kind <> bsInsert then
    Exit;
  N := Length(AEntries);
  if N < 1 then
  begin
    APlan.Decline := 'NO_ENTRIES';
    Exit;
  end;
  if ACat.HasRules or ACat.HasUserTriggers then
  begin
    { A rule or trigger could change inserted keys behind the rewrite's
      back, breaking the RETURNING mapping and the tag count alike. }
    APlan.Decline := 'HAS_RULES';
    Exit;
  end;
  C := Length(AShape.Columns);
  SetLength(ColNorms, C);
  I := 0;
  while I < C do
  begin
    ColNorms[I] := AShape.Columns[I].Column;
    I := I + 1;
  end;
  Aliases := PgsqlBatchResolveAliases(AShape, ColNorms);
  SetLength(APlan.Oids, C);
  SetLength(APlan.Binds, C);
  SetLength(Items, N);
  SetLength(ItemNulls, N);
  SetLength(ItemData, N);
  I := 0;
  while I < C do
  begin
    J := PgsqlCatalogColumnIndex(ACat, AShape.Columns[I].Column);
    if J < 0 then
    begin
      APlan.Decline := 'MISSING_COLUMN';
      Exit;
    end;
    if ACat.Columns[J].Generated then
    begin
      APlan.Decline := 'GENERATED_COLUMN';
      Exit;
    end;
    ColOid := ACat.Columns[J].Oid;
    Cast := PgsqlBatchElementCast(ColOid);
    if Cast = '' then
    begin
      APlan.Decline := 'UNPROVED_COLUMN_TYPE';
      Exit;
    end;
    ArrOid := PgsqlBatchArrayOid(ColOid);
    if ArrOid < 0 then
    begin
      APlan.Decline := 'UNPROVED_COLUMN_TYPE';
      Exit;
    end;
    if not PgsqlShapeBindIndex(AShape.Columns[I],
      Length(AEntries[0].Binds), Idx, APlan.Decline) then
      Exit;
    J := 0;
    while J < N do
    begin
      if Length(AEntries[J].Binds) <> Length(AEntries[0].Binds) then
      begin
        APlan.Decline := 'MIXED_BINDS';
        Exit;
      end;
      if not PgsqlBatchEncodeCell(ColOid, AEntries[J].Binds[Idx],
        Data, IsNull, APlan.Decline) then
        Exit;
      ItemData[J] := Data;
      ItemNulls[J] := IsNull;
      J := J + 1;
    end;
    J := 0;
    while J < N do
    begin
      Items[J].Data := ItemData[J];
      Items[J].IsNull := ItemNulls[J];
      J := J + 1;
    end;
    try
      APlan.Binds[I] := PgsqlEncodeArray(ColOid,
        PgsqlSingleDim(N, 1), Items);
    except
      on E: EPgsqlCodecError do
      begin
        APlan.Decline := 'ARRAY_LIMIT';
        Exit;
      end;
      on E: EPgsqlRangeError do
      begin
        APlan.Decline := 'ARRAY_LIMIT';
        Exit;
      end;
      on E: EPgsqlUnsupportedConversion do
      begin
        APlan.Decline := 'UNPROVED_COLUMN_TYPE';
        Exit;
      end;
    end;
    APlan.Oids[I] := ArrOid;
    I := I + 1;
  end;
  { RETURNING-key mapping only when the key provably survives insertion
    unchanged (targeted parameter column, rule/trigger-free table
    checked above), maps to distinct input slots, and carries SELECT
    privilege. Anything else uses the tag-count path. }
  UseReturning := False;
  KeyCol := -1;
  KeyOid := 0;
  SetLength(KeyBytes, 0);
  if InsertReturningKey(ACat, AShape, KeyCol) then
  begin
    KeyOid := ACat.Columns[PgsqlCatalogColumnIndex(ACat,
      AShape.Columns[KeyCol].Column)].Oid;
    SetLength(KeyBytes, N);
    UseReturning := True;
    J := 0;
    while J < N do
    begin
      if not PgsqlShapeBindIndex(AShape.Columns[KeyCol],
        Length(AEntries[J].Binds), Idx, APlan.Decline) then
      begin
        UseReturning := False;
        Break;
      end;
      if not PgsqlBatchEncodeCell(KeyOid, AEntries[J].Binds[Idx],
        Data, IsNull, APlan.Decline) then
      begin
        UseReturning := False;
        Break;
      end;
      if IsNull then
      begin
        UseReturning := False;
        Break;
      end;
      I := 0;
      while I < J do
      begin
        if KeyBytes[I] = Data then
        begin
          UseReturning := False;
          Break;
        end;
        I := I + 1;
      end;
      if not UseReturning then
        Break;
      KeyBytes[J] := Data;
      J := J + 1;
    end;
  end;
  SB := TStringBuilder.Create();
  try
    SB.Append('INSERT INTO ');
    SB.Append(PgsqlBatchRenderTarget(AShape));
    SB.Append(' (');
    I := 0;
    while I < C do
    begin
      if I > 0 then
        SB.Append(', ');
      SB.Append(AShape.Columns[I].Original);
      I := I + 1;
    end;
    SB.Append(') SELECT ');
    SB.Append(Aliases.Unnest);
    SB.Append('.');
    SB.Append(AShape.Columns[0].Original);
    I := 1;
    while I < C do
    begin
      SB.Append(', ');
      SB.Append(Aliases.Unnest);
      SB.Append('.');
      SB.Append(AShape.Columns[I].Original);
      I := I + 1;
    end;
    SB.Append(' FROM unnest(');
    I := 0;
    while I < C do
    begin
      if I > 0 then
        SB.Append(', ');
      ColOid := ACat.Columns[PgsqlCatalogColumnIndex(ACat,
        AShape.Columns[I].Column)].Oid;
      SB.Append('$');
      SB.Append(IntToStr(I + 1));
      SB.Append('::');
      SB.Append(PgsqlBatchElementCast(ColOid));
      SB.Append('[]');
      I := I + 1;
    end;
    SB.Append(') AS ');
    SB.Append(Aliases.Unnest);
    SB.Append('(');
    I := 0;
    while I < C do
    begin
      if I > 0 then
        SB.Append(', ');
      SB.Append(AShape.Columns[I].Original);
      I := I + 1;
    end;
    SB.Append(')');
    if UseReturning then
    begin
      SB.Append(' RETURNING ');
      SB.Append(AShape.Columns[KeyCol].Original);
    end;
    APlan.Sql := SB.ToString();
  finally
    SB.Free();
  end;
  if UseReturning then
  begin
    APlan.HasReturning := True;
    APlan.KeyIndex := KeyCol;
    APlan.KeyOid := KeyOid;
    APlan.KeyBytes := KeyBytes;
  end
  else
  begin
    APlan.HasReturning := False;
    APlan.KeyIndex := -1;
    APlan.KeyOid := 0;
    SetLength(APlan.KeyBytes, 0);
  end;
  APlan.Ok := True;
  APlan.Decline := '';
  Result := True;
end;

function PgsqlRunBatchInsert(ASession: TPgsqlSession;
  const APlan: TPgsqlInsertPlan; ACount: Int;
  ADeadlineMs: Int64): TSqlCommandResultArray;
var
  Oids: array of Int;
  Pars: array of TPgsqlExtendedParam;
  Cur: TPgsqlCursor;
  I, Slot, Got: Int;
  Cell: TPgsqlCell;
  R: TSqlCommandResult;
  KB: string;
begin
  SetLength(Result, 0);
  SetLength(Oids, Length(APlan.Binds));
  SetLength(Pars, Length(APlan.Binds));
  I := 0;
  while I < Length(APlan.Binds) do
  begin
    Oids[I] := APlan.Binds[I].ArrayOid;
    Pars[I] := PgsqlBatchArrayParam(APlan.Binds[I]);
    I := I + 1;
  end;
  Cur := TPgsqlCursor.Create(ASession, APlan.Sql, Oids, Pars, True,
    ADeadlineMs);
  try
    I := 0;
    while I < ACount do
    begin
      R.HasRowsAffected := True;
      R.RowsAffected := 0;
      SqlAppendCommandResult(Result, R);
      I := I + 1;
    end;
    if APlan.HasReturning then
    begin
      Got := 0;
      while Cur.Fetch() do
      begin
        Cell := Cur.Value(0);
        if Cell.IsNull then
          raise InsertFail(
            'PostgreSQL batch INSERT returned a NULL key');
        KB := Cell.Data;
        Slot := -1;
        I := 0;
        while I < ACount do
        begin
          if APlan.KeyBytes[I] = KB then
          begin
            Slot := I;
            Break;
          end;
          I := I + 1;
        end;
        if Slot < 0 then
          raise InsertFail(
            'PostgreSQL batch INSERT returned an unmapped key');
        R.HasRowsAffected := True;
        R.RowsAffected := 1;
        Result[Slot] := R;
        Got := Got + 1;
      end;
      if Got <> ACount then
        raise InsertFail(
          'PostgreSQL batch INSERT returned ' + IntToStr(Got) +
          ' keys for ' + IntToStr(ACount) + ' entries');
    end
    else
    begin
      if Cur.HasColumns() then
        raise InsertFail(
          'PostgreSQL batch INSERT without RETURNING returned rows');
    end;
    Cur.Finish();
    if Cur.Tag().Rows <> Int64(ACount) then
      raise InsertFail(
        'PostgreSQL batch INSERT tag counted ' +
        IntToStr(Cur.Tag().Rows) + ' rows for ' +
        IntToStr(ACount) + ' entries');
  except
    on E: Exception do
    begin
      raise;
    end;
  end;
end;

end.
