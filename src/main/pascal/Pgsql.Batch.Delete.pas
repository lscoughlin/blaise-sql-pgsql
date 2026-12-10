{ PostgreSQL wire driver — UNNEST batch DELETE.

  Reuses the shared Keys validator (batch-key validation) for the
  metadata-backed unique key and whole-batch duplicate checks.
  Renders one DELETE..USING
  unnest for N validated snapshots:

    DELETE FROM orders AS t
    USING unnest($1::bigint[]) WITH ORDINALITY AS b(id, ord)
    WHERE t.id = b.id
    RETURNING b.ord;

  The queued batch requires a supported non-null key (int8 or uuid
  initially) and typed, non-null, distinct input keys. The parsed shape,
  keys and metadata decide eligibility: a tenant predicate, caller
  RETURNING, USING, missing WHERE, composite keys, NULL input or
  duplicates across the would-be chunk all decline, and the caller runs
  the original bound DELETEs in order (extra predicates are never
  dropped to make a shape eligible). Per-entry results follow the
  UPDATE rule: zero-init, then local slot (ord - 1) set to one; the
  Execute orchestrator assembles chunkStart + (ord - 1) by appending
  chunks in order. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Batch.Delete;

interface

uses
  SysUtils, StrUtils,
  Sql.Types, Sql.Driver,
  Pgsql.Proto.Oids, Pgsql.Proto.Results, Pgsql.Proto.Wire,
  Pgsql.Batch.Shape, Pgsql.Batch.Keys,
  Pgsql.Codecs.Scalar, Pgsql.Codecs.Rich, Pgsql.Codecs.Arrays,
  Pgsql.Extended, Pgsql.Session, Pgsql.Cursor;

type
  { Planned rewrite. Oids/Binds carry the single key array;
    KeyOid/KeyBytes carry the proved key. }
  TPgsqlDeletePlan = record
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
function PgsqlPlanBatchDelete(const AShape: TPgsqlBatchShape;
  const ACat: TPgsqlTableCatalog;
  const AEntries: array of TSqlBoundCommand;
  out APlan: TPgsqlDeletePlan): Boolean;

{ Run a planned rewrite: one Parse+Bind per call, per-entry results in
  AddBatch order within the chunk (zero for absent, one for deleted).
  Returned ordinals map to local chunk slots (ord - 1); the Execute
  orchestrator appends chunk results in order, so the assembled array
  carries chunkStart + (ord - 1), without ever trusting server return
  order. Raises on post-send failure; never falls back or replays. }
function PgsqlRunBatchDelete(ASession: TPgsqlSession;
  const APlan: TPgsqlDeletePlan; ACount: Int;
  ADeadlineMs: Int64): TSqlCommandResultArray;

implementation

function DeleteFail(const AMsg: string): ESqlError;
begin
  Result := PgsqlBatchError('batch-delete', AMsg);
end;

function PgsqlPlanBatchDelete(const AShape: TPgsqlBatchShape;
  const ACat: TPgsqlTableCatalog;
  const AEntries: array of TSqlBoundCommand;
  out APlan: TPgsqlDeletePlan): Boolean;
var
  N, I, KeyCat, KeyBind: Int;
  Items: TPgsqlArrayItems;
  KeyValues: array of TSqlValue;
  KeyBytes: TStringArray;
  Aliases: TPgsqlBatchAliases;
  ColNorms: array of string;
  SB: TStringBuilder;
begin
  Result := False;
  APlan.Ok := False;
  APlan.Decline := 'SHAPE';
  APlan.Sql := '';
  SetLength(APlan.Oids, 0);
  SetLength(APlan.Binds, 0);
  APlan.KeyOid := 0;
  SetLength(APlan.KeyBytes, 0);
  if AShape.Kind <> bsDelete then
    Exit;
  N := Length(AEntries);
  if N < 1 then
  begin
    APlan.Decline := 'NO_ENTRIES';
    Exit;
  end;
  if not PgsqlVerifyBatchKey(ACat, AShape, KeyCat, APlan.Decline) then
    Exit;
  SetLength(KeyValues, N);
  I := 0;
  while I < N do
  begin
    if Length(AEntries[I].Binds) <> Length(AEntries[0].Binds) then
    begin
      APlan.Decline := 'MIXED_BINDS';
      Exit;
    end;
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
  SetLength(ColNorms, 1);
  ColNorms[0] := AShape.KeyColumn;
  Aliases := PgsqlBatchResolveAliases(AShape, ColNorms);
  SetLength(Items, N);
  I := 0;
  while I < N do
  begin
    Items[I].Data := KeyBytes[I];
    Items[I].IsNull := False;
    I := I + 1;
  end;
  SetLength(APlan.Oids, 1);
  SetLength(APlan.Binds, 1);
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
  SB := TStringBuilder.Create();
  try
    SB.Append('DELETE FROM ');
    SB.Append(PgsqlBatchRenderTarget(AShape));
    SB.Append(' AS ');
    SB.Append(Aliases.Target);
    SB.Append(' USING unnest($1::');
    SB.Append(PgsqlBatchElementCast(ACat.Columns[KeyCat].Oid));
    SB.Append('[]) WITH ORDINALITY AS ');
    SB.Append(Aliases.Unnest);
    SB.Append('(');
    SB.Append(AShape.KeyOriginal);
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

function PgsqlRunBatchDelete(ASession: TPgsqlSession;
  const APlan: TPgsqlDeletePlan; ACount: Int;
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
        raise DeleteFail(
          'PostgreSQL batch DELETE returned a NULL ordinal');
      Ord := PgsqlDecodeInt8(Cell.Data);
      if (Ord < 1) or (Ord > Int64(ACount)) then
        raise DeleteFail(
          'PostgreSQL batch DELETE returned ordinal ' +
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
