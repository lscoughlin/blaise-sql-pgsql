{ PostgreSQL wire driver — UNNEST batch UPDATE.

  Renders one UPDATE..FROM unnest for N validated snapshots, joining
  each target only once:

    UPDATE orders AS t
    SET total = b.total
    FROM unnest($1::bigint[], $2::numeric[]) WITH ORDINALITY
      AS b(id, total, ord)
    WHERE t.id = b.id
    RETURNING b.ord;

  The key array leads, assignment arrays follow in SET-clause order,
  each with N elements in AddBatch order even when bind order differs.
  The shared Keys validator proves the key first (unique non-null
  int8/uuid with reproducible equality, verified vs the catalog) and
  rejects whole-batch duplicate keys to the ordered scalar fallback,
  which preserves the later value.

  Per-entry results: every slot starts at known zero, then each
  returned ord sets local slot (ord - 1) to one. PostgreSQL returns ord
  from 1 through the chunk length; server return order is never used.
  The Execute orchestrator appends chunk results in order, so the
  assembled array carries chunkStart + (ord - 1). Nullable assignments
  are supported (only the key must be non-null); nullable or unproved
  keys, collation-sensitive equivalence and unsupported key shapes
  decline before any wire submission. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Batch.Update;

interface

uses
  SysUtils, StrUtils,
  Sql.Types, Sql.Driver,
  Pgsql.Proto.Oids, Pgsql.Proto.Results, Pgsql.Proto.Wire,
  Pgsql.Batch.Shape, Pgsql.Batch.Keys,
  Pgsql.Codecs.Scalar, Pgsql.Codecs.Rich, Pgsql.Codecs.Arrays,
  Pgsql.Extended, Pgsql.Session, Pgsql.Cursor;

type
  { Planned rewrite. Oids/Binds[0] is the key array, the rest follow in
    SET-clause order; KeyOid/KeyBytes carry the proved key. }
  TPgsqlUpdatePlan = record
    Ok: Boolean;
    Decline: string;
    Sql: string;
    Oids: array of Int;
    Binds: array of TPgsqlArrayBind;
    KeyOid: Int;
    KeyBytes: TStringArray;
  end;

{ Pure transpose + render. No I/O: ACat is the probed catalog, AEntries
  carry bound values in SQL marker order. Never raises on content;
  unprovable input yields Ok False with a stable decline. }
function PgsqlPlanBatchUpdate(const AShape: TPgsqlBatchShape;
  const ACat: TPgsqlTableCatalog;
  const AEntries: array of TSqlBoundCommand;
  out APlan: TPgsqlUpdatePlan): Boolean;

{ Run a planned rewrite: one Parse+Bind per call, per-entry results in
  AddBatch order within the chunk (zero for unmatched, one for
  matched). Returned ordinals map to local chunk slots (ord - 1); the
  Execute orchestrator appends chunk results in order, so the assembled
  array carries chunkStart + (ord - 1) for a chunk starting at
  chunkStart, without ever trusting server return order. Raises on
  post-send failure; never falls back or replays. }
function PgsqlRunBatchUpdate(ASession: TPgsqlSession;
  const APlan: TPgsqlUpdatePlan; ACount: Int;
  ADeadlineMs: Int64): TSqlCommandResultArray;

implementation

function UpdateFail(const AMsg: string): ESqlError;
begin
  Result := PgsqlBatchError('batch-update', AMsg);
end;

function PgsqlPlanBatchUpdate(const AShape: TPgsqlBatchShape;
  const ACat: TPgsqlTableCatalog;
  const AEntries: array of TSqlBoundCommand;
  out APlan: TPgsqlUpdatePlan): Boolean;
var
  N, C, I, J, K, Idx, KeyCat, KeyBind: Int;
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
  KeyValues: array of TSqlValue;
  KeyBytes: TStringArray;
begin
  Result := False;
  APlan.Ok := False;
  APlan.Decline := 'SHAPE';
  APlan.Sql := '';
  SetLength(APlan.Oids, 0);
  SetLength(APlan.Binds, 0);
  APlan.KeyOid := 0;
  SetLength(APlan.KeyBytes, 0);
  if AShape.Kind <> bsUpdate then
    Exit;
  N := Length(AEntries);
  if N < 1 then
  begin
    APlan.Decline := 'NO_ENTRIES';
    Exit;
  end;
  C := Length(AShape.Columns);
  if C < 1 then
  begin
    APlan.Decline := 'NO_ASSIGNMENTS';
    Exit;
  end;
  if not PgsqlVerifyBatchKey(ACat, AShape, KeyCat, APlan.Decline) then
    Exit;
  { Collect key values across the whole batch for the duplicate check. }
  SetLength(KeyValues, N);
  I := 0;
  while I < N do
  begin
    if Length(AEntries[I].Binds) <> Length(AEntries[0].Binds) then
    begin
      APlan.Decline := 'MIXED_BINDS';
      Exit;
    end;
    { Key marker: native $n maps to n - 1, named to the G4 ordinal. }
    if AShape.KeyIsNative then
      KeyBind := AShape.KeyMarkerOrdinal - 1
    else
      KeyBind := AShape.KeyMarkerOrdinal;
    if (KeyBind < 0) or (KeyBind >= Length(AEntries[I].Binds)) then
    begin
      APlan.Decline := 'BIND_LOOKUP';
      Exit;
    end;
    KeyValues[I] := AEntries[I].Binds[KeyBind];
    I := I + 1;
  end;
  if not PgsqlCheckBatchKeys(ACat.Columns[KeyCat].Oid, KeyValues,
    KeyBytes, APlan.Decline) then
    Exit;
  SetLength(ColNorms, C + 1);
  ColNorms[0] := AShape.KeyColumn;
  I := 0;
  while I < C do
  begin
    ColNorms[I + 1] := AShape.Columns[I].Column;
    I := I + 1;
  end;
  Aliases := PgsqlBatchResolveAliases(AShape, ColNorms);
  SetLength(APlan.Oids, C + 1);
  SetLength(APlan.Binds, C + 1);
  SetLength(Items, N);
  SetLength(ItemNulls, N);
  SetLength(ItemData, N);
  { Slot 0: the proved key array. }
  K := 0;
  while K < N do
  begin
    Items[K].Data := KeyBytes[K];
    Items[K].IsNull := False;
    K := K + 1;
  end;
  try
    APlan.Binds[0] := PgsqlEncodeArray(ACat.Columns[KeyCat].Oid,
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
  APlan.Oids[0] := PgsqlArrayOidForElement(
    ACat.Columns[KeyCat].Oid);
  { Slots 1..C: assignment arrays in SET-clause order, N elements in
    AddBatch order even when bind order differs. }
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
    K := 0;
    while K < N do
    begin
      if not PgsqlBatchEncodeCell(ColOid, AEntries[K].Binds[Idx],
        Data, IsNull, APlan.Decline) then
        Exit;
      ItemData[K] := Data;
      ItemNulls[K] := IsNull;
      K := K + 1;
    end;
    K := 0;
    while K < N do
    begin
      Items[K].Data := ItemData[K];
      Items[K].IsNull := ItemNulls[K];
      K := K + 1;
    end;
    try
      APlan.Binds[I + 1] := PgsqlEncodeArray(ColOid,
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
    APlan.Oids[I + 1] := ArrOid;
    I := I + 1;
  end;
  SB := TStringBuilder.Create();
  try
    SB.Append('UPDATE ');
    SB.Append(PgsqlBatchRenderTarget(AShape));
    SB.Append(' AS ');
    SB.Append(Aliases.Target);
    SB.Append(' SET ');
    I := 0;
    while I < C do
    begin
      if I > 0 then
        SB.Append(', ');
      SB.Append(AShape.Columns[I].Original);
      SB.Append(' = ');
      SB.Append(Aliases.Unnest);
      SB.Append('.');
      SB.Append(AShape.Columns[I].Original);
      I := I + 1;
    end;
    SB.Append(' FROM unnest(');
    ColOid := ACat.Columns[KeyCat].Oid;
    SB.Append('$1::');
    SB.Append(PgsqlBatchElementCast(ColOid));
    SB.Append('[]');
    I := 0;
    while I < C do
    begin
      ColOid := ACat.Columns[PgsqlCatalogColumnIndex(ACat,
        AShape.Columns[I].Column)].Oid;
      SB.Append(', $');
      SB.Append(IntToStr(I + 2));
      SB.Append('::');
      SB.Append(PgsqlBatchElementCast(ColOid));
      SB.Append('[]');
      I := I + 1;
    end;
    SB.Append(') WITH ORDINALITY AS ');
    SB.Append(Aliases.Unnest);
    SB.Append('(');
    SB.Append(AShape.KeyOriginal);
    I := 0;
    while I < C do
    begin
      SB.Append(', ');
      SB.Append(AShape.Columns[I].Original);
      I := I + 1;
    end;
    SB.Append(', ');
    SB.Append(Aliases.Ord);
    SB.Append(') WHERE ');
    SB.Append(Aliases.Target);
    SB.Append('.');
    SB.Append(AShape.KeyOriginal);
    SB.Append(' = ');
    SB.Append(Aliases.Unnest);
    SB.Append('.');
    SB.Append(AShape.KeyOriginal);
    SB.Append(' RETURNING ');
    SB.Append(Aliases.Unnest);
    SB.Append('.');
    SB.Append(Aliases.Ord);
    APlan.Sql := SB.ToString();
  finally
    SB.Free();
  end;
  APlan.KeyOid := ACat.Columns[KeyCat].Oid;
  APlan.KeyBytes := KeyBytes;
  APlan.Ok := True;
  APlan.Decline := '';
  Result := True;
end;

function PgsqlRunBatchUpdate(ASession: TPgsqlSession;
  const APlan: TPgsqlUpdatePlan; ACount: Int;
  ADeadlineMs: Int64): TSqlCommandResultArray;
var
  Oids: array of Int;
  Pars: array of TPgsqlExtendedParam;
  Cur: TPgsqlCursor;
  I, Idx: Int;
  Cell: TPgsqlCell;
  R: TSqlCommandResult;
  Ord: Int64;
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
    while Cur.Fetch() do
    begin
      Cell := Cur.Value(0);
      if Cell.IsNull then
        raise UpdateFail(
          'PostgreSQL batch UPDATE returned a NULL ordinal');
      Ord := PgsqlDecodeInt8(Cell.Data);
      if (Ord < 1) or (Ord > Int64(ACount)) then
        raise UpdateFail(
          'PostgreSQL batch UPDATE returned ordinal ' +
          IntToStr(Ord) + ' for ' + IntToStr(ACount) +
          ' entries');
      Idx := Ord - 1;
      R.HasRowsAffected := True;
      R.RowsAffected := 1;
      Result[Idx] := R;
    end;
    Cur.Finish();
  except
    on E: Exception do
    begin
      raise;
    end;
  end;
end;

end.
