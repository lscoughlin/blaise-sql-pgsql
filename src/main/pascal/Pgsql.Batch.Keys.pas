{ PostgreSQL wire driver — batch key and catalog validation.

  The UNNEST rewrites join each target exactly once on a caller-visible
  key column, so the driver must prove — never assume — that the key is a
  single non-null unique column with an equality the binary wire
  reproduces. This unit owns that proof plus the shared rendering and
  value-encoding helpers:

  - PgsqlFetchTableCatalog runs one read-only probe over pg_catalog for
    the shape's target: every live column (name, type OID, NOT NULL,
    generated, single-column valid unique/PK cover, per-column SELECT
    privilege) plus table-level rule/trigger flags. A target that is not
    exactly one visible ordinary-or-partitioned table yields Found False
    (the caller declines with NO_CATALOG_TABLE). Probe I/O failures
    raise; the caller turns non-cancel failures into a decline so the
    scalar fallback surfaces the real error.
  - PgsqlVerifyBatchKey proves the shape's key column: present, int8 or
    uuid, NOT NULL, covered by exactly one valid single-column PK or
    unique constraint without predicate or expressions, on a rule-free
    table. Generated key columns decline. Collation-sensitive text keys
    never pass: only int8/uuid are admittable.
  - PgsqlCheckBatchKeys encodes the N input keys to canonical bytes and
    enforces non-null distinctness across the whole batch (NULL_KEY /
    DUP_KEYS decline to the ordered scalar path, which preserves the
    later value). No chunking lives here: the whole batch is one check,
    so duplicates can never split across chunk boundaries.
  - PgsqlBatchEncodeCell encodes one bound value to bare element bytes under
    its catalogued column type through the scalar and rich codec calls (the
    same bytes the scalar path sends), retaining NULLs. Only proved kind/type
    pairs pass; everything else declines with UNPROVED_COLUMN_TYPE. This
    mirrors the scalar value mapping on purpose: new pairs arrive here and in
    the scalar path together.
  - Rendering helpers: verified-original spellings are reused verbatim,
    invented aliases (target, unnest, ord) are picked fresh so they never
    collide with user identifiers, and casts use short type names.

  INSERT (batch INSERT) reuses the catalog fetch and the cell encoder; its
  RETURNING-key mapping additionally requires distinct non-null input
  keys and SELECT privilege (see Pgsql.Batch.Insert). 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Batch.Keys;

interface

uses
  SysUtils, StrUtils, DateUtils, Streams, Uuid, Numerics.Decimal,
  Sql.Types, Sql.Driver,
  Pgsql.Proto.IO, Pgsql.Proto.Oids, Pgsql.Proto.Results,
  Pgsql.Proto.Wire,
  Pgsql.Batch.Shape,
  Pgsql.Codecs.Scalar, Pgsql.Codecs.Rich, Pgsql.Codecs.Arrays,
  Pgsql.Extended, Pgsql.Session, Pgsql.Cursor;

type
  { One catalogued table column. Unique means covered by exactly one
    valid single-column PK or unique constraint without predicate or
    expressions (see the probe). }
  TPgsqlCatalogColumn = record
    Name: string;
    Oid: Int;
    NotNull: Boolean;
    Generated: Boolean;
    Unique: Boolean;
    HasSelect: Boolean;
  end;

  TPgsqlCatalogColumns = array of TPgsqlCatalogColumn;

  { Probe outcome for the shape's target. Found is False when the target
    is not exactly one visible ordinary-or-partitioned table. }
  TPgsqlTableCatalog = record
    Found: Boolean;
    HasUserTriggers: Boolean;
    HasRules: Boolean;
    Columns: TPgsqlCatalogColumns;
  end;

  { Rendered alias triple. Target reuses the caller's alias spelling when
    the shape carries one; Unnest and Ord are invented bare-safe names. }
  TPgsqlBatchAliases = record
    Target: string;
    TargetNorm: string;
    Unnest: string;
    Ord: string;
  end;

{ Post-send logic failure on a healthy session (bad row count, unmapped
  key, out-of-range ordinal). Usable disposition: the session stays live. }
function PgsqlBatchError(const AOp, AMsg: string): ESqlError;

{ First candidate Base, Base_1, ... absent from ATaken (exact match on
  already-normalised names). }
function PgsqlBatchFreshIdent(const ABase: string;
  const ATaken: array of string): string;

{ [SchemaOriginal.]TableOriginal with the caller's own spellings. }
function PgsqlBatchRenderTarget(const AShape: TPgsqlBatchShape): string;

{ Resolve the alias triple for one rewrite. AColNorms lists every
  normalised column that will appear inside the unnest alias (key plus
  value columns); Ord avoids all of them. }
function PgsqlBatchResolveAliases(const AShape: TPgsqlBatchShape;
  const AColNorms: array of string): TPgsqlBatchAliases;

{ Short cast name for an element OID ('bigint', 'uuid', ...); '' when the
  OID has no batch cast. }
function PgsqlBatchElementCast(AElementOid: Int): string;

{ Static array OID for an element OID; -1 when unsupported (no raise). }
function PgsqlBatchArrayOid(AElementOid: Int): Int;

{ Encode one cell to bare element bytes under the catalogued column type.
  NULL yields AIsNull with no bytes (typed by the column). Returns False
  with a stable decline (UNPROVED_COLUMN_TYPE, MISSING_VALUE,
  VALUE_RANGE, OVERSIZE_VALUE) when the value's kind cannot be proved
  under this column type. Never raises on content. }
function PgsqlBatchEncodeCell(AColumnOid: Int; const AValue: TSqlValue;
  out AData: string; out AIsNull: Boolean;
  out ADecline: string): Boolean;

{ Index of a shape column marker in its entry's Binds array: native $n
  maps to n - 1, named markers to the G4 first-use ordinal. Range-checked
  (BIND_LOOKUP decline); never raises on content. }
function PgsqlShapeBindIndex(const ACol: TPgsqlShapeColumn; ACount: Int;
  out AIdx: Int; out ADecline: string): Boolean;

{ Bind slot for one planned array: IsNull sends the -1 length marker,
  otherwise format code 1 with the encoded payload. Batch arrays always
  carry N elements; the NULL arm is defensive. }
function PgsqlBatchArrayParam(const ABind: TPgsqlArrayBind):
  TPgsqlExtendedParam;

{ One read-only pg_catalog probe for the shape's target (normalised
  schema/table). Raises on probe I/O failure. }
function PgsqlFetchTableCatalog(ASession: TPgsqlSession;
  const ASchema, ATable: string; AHasSchema: Boolean;
  ADeadlineMs: Int64): TPgsqlTableCatalog;

{ Index into ACat.Columns by normalised name; -1 when absent. }
function PgsqlCatalogColumnIndex(const ACat: TPgsqlTableCatalog;
  const AName: string): Int;

{ Prove the shape's key column for the UPDATE/DELETE rewrite: present,
  int8 or uuid, NOT NULL, single-column valid unique/PK, non-generated,
  on a rule-free table. }
function PgsqlVerifyBatchKey(const ACat: TPgsqlTableCatalog;
  const AShape: TPgsqlBatchShape; out ACol: Int;
  out ADecline: string): Boolean;

{ Encode one key value to canonical comparison bytes (int8 big-endian /
  uuid raw). NULL and missing values decline (NULL_KEY / MISSING_VALUE);
  kind mismatches decline (KEY_KIND_MISMATCH). }
function PgsqlEncodeKeyBytes(AColumnOid: Int; const AValue: TSqlValue;
  out ABytes: string; out ADecline: string): Boolean;

{ Whole-batch key proof: encode every input key, enforcing non-null
  distinctness (NULL_KEY / DUP_KEYS decline to the ordered scalar path).
  Never raises on content. }
function PgsqlCheckBatchKeys(AColumnOid: Int;
  const AValues: array of TSqlValue; out AEncoded: TStringArray;
  out ADecline: string): Boolean;

implementation

const
  PgsqlBatchDriver = 'blaise-sql-pgsql';
  { Microseconds between the PostgreSQL epoch (2000-01-01) and the Unix
    epoch (mirrors the Sql.Pgsql boundary, which owns the constant). }
  PgsqlBatchUnixEpochMicros = 946684800000000;
  { Largest absolute microsecond count convertible to Int64 nanos. }
  PgsqlBatchMaxMicrosForNanos = 9223372036854775;

function PgsqlBatchError(const AOp, AMsg: string): ESqlError;
begin
  Result := ESqlError.Create(AMsg, PgsqlBatchDriver, AOp, '', 0,
    sdUsable);
end;

function NormTaken(const ATaken: array of string;
  const ACandidate: string): Boolean;
var
  I: Int;
begin
  I := 0;
  while I < Length(ATaken) do
  begin
    if ATaken[I] = ACandidate then
    begin
      Result := True;
      Exit;
    end;
    I := I + 1;
  end;
  Result := False;
end;

function PgsqlBatchFreshIdent(const ABase: string;
  const ATaken: array of string): string;
var
  N: Int;
begin
  Result := ABase;
  if not NormTaken(ATaken, Result) then
    Exit;
  N := 1;
  while True do
  begin
    Result := ABase + '_' + IntToStr(N);
    if not NormTaken(ATaken, Result) then
      Exit;
    N := N + 1;
  end;
end;

function PgsqlBatchRenderTarget(const AShape: TPgsqlBatchShape): string;
begin
  if AShape.HasSchema then
    Result := AShape.SchemaOriginal + '.' + AShape.TableOriginal
  else
    Result := AShape.TableOriginal;
end;

function PgsqlBatchResolveAliases(const AShape: TPgsqlBatchShape;
  const AColNorms: array of string): TPgsqlBatchAliases;
var
  Taken: array of string;
begin
  if AShape.HasAlias then
  begin
    Result.Target := AShape.AliasOriginal;
    Result.TargetNorm := AShape.Alias;
  end
  else
  begin
    Result.Target := 't';
    Result.TargetNorm := 't';
  end;
  SetLength(Taken, 2);
  Taken[0] := Result.TargetNorm;
  Taken[1] := AShape.Table;
  Result.Unnest := PgsqlBatchFreshIdent('b', Taken);
  Result.Ord := PgsqlBatchFreshIdent('ord', AColNorms);
end;

function PgsqlBatchElementCast(AElementOid: Int): string;
begin
  case AElementOid of
    PgsqlOidBool: Result := 'boolean';
    PgsqlOidBytea: Result := 'bytea';
    PgsqlOidInt8: Result := 'bigint';
    PgsqlOidInt2: Result := 'smallint';
    PgsqlOidInt4: Result := 'integer';
    PgsqlOidText: Result := 'text';
    PgsqlOidVarchar: Result := 'varchar';
    PgsqlOidFloat4: Result := 'real';
    PgsqlOidFloat8: Result := 'float8';
    PgsqlOidUuid: Result := 'uuid';
    PgsqlOidNumeric: Result := 'numeric';
    PgsqlOidDate: Result := 'date';
    PgsqlOidTime: Result := 'time';
    PgsqlOidTimestamp: Result := 'timestamp';
    PgsqlOidTimestamptz: Result := 'timestamptz';
    PgsqlOidInterval: Result := 'interval';
    PgsqlOidJson: Result := 'json';
    PgsqlOidJsonb: Result := 'jsonb';
    PgsqlOidXml: Result := 'xml';
  else
    Result := '';
  end;
end;

function PgsqlBatchArrayOid(AElementOid: Int): Int;
begin
  if PgsqlIsSupportedArrayElement(AElementOid) then
    Result := PgsqlArrayOidForElement(AElementOid)
  else
    Result := -1;
end;

{ Read a binary-streamed value into owned bytes, capped so one element
  can never exceed the per-array byte guard. False declines. }
function BatchStreamBytes(const AValue: TSqlValue;
  out AData: string): Boolean;
var
  S: IInputStream;
  Buf: string;
  Want, Got, Off: Int64;
begin
  Result := False;
  AData := '';
  if not AValue.ReadStream(S) then
    Exit;
  Want := AValue.PayloadSize();
  if (Want < 0) or (Want > PgsqlMaxArrayBytes) then
    Exit;
  SetLength(Buf, Want);
  Off := 0;
  while Off < Want do
  begin
    Got := S.Read(@Buf[Off], Want - Off);
    if Got <= 0 then
      Break;
    Off := Off + Got;
  end;
  SetLength(Buf, Off);
  AData := Buf;
  Result := True;
end;

function BatchIntIn(I: Int64; ALo, AHi: Int64): Boolean;
begin
  Result := (I >= ALo) and (I <= AHi);
end;

function PgsqlBatchEncodeCell(AColumnOid: Int; const AValue: TSqlValue;
  out AData: string; out AIsNull: Boolean;
  out ADecline: string): Boolean;
var
  B: Boolean;
  I: Int64;
  U: UInt64;
  F: Float64;
  S: string;
  Uu: TUuid;
  Dec: TDecimal;
  Dt: TDate;
  Tm: TTime;
  Dtm: TDateTime;
  Ins: TInstant;
  Dur: TDuration;
  Days, MicrosOfDay, Micros: Int64;
  Rem: Int;
  Iv: TPgsqlInterval;
begin
  Result := False;
  AData := '';
  AIsNull := False;
  ADecline := 'UNPROVED_COLUMN_TYPE';
  if not AValue.Exists then
  begin
    ADecline := 'MISSING_VALUE';
    Exit;
  end;
  if AValue.IsNull then
  begin
    AIsNull := True;
    Result := True;
    Exit;
  end;
  try
    case AColumnOid of
      PgsqlOidBool:
        begin
          if (AValue.SqlKind <> skBoolean) or
            not AValue.ReadBoolean(B) then
            Exit;
          AData := PgsqlEncodeBool(B);
        end;
      PgsqlOidInt2:
        begin
          if AValue.SqlKind = skInt64 then
          begin
            if not AValue.ReadInt64(I) then
              Exit;
          end
          else if AValue.SqlKind = skUInt64 then
          begin
            if not AValue.ReadUInt64(U) then
              Exit;
            if U > 32767 then
            begin
              ADecline := 'VALUE_RANGE';
              Exit;
            end;
            I := Int64(U);
          end
          else
            Exit;
          if not BatchIntIn(I, -32768, 32767) then
          begin
            ADecline := 'VALUE_RANGE';
            Exit;
          end;
          AData := PgsqlEncodeInt2(I);
        end;
      PgsqlOidInt4:
        begin
          if AValue.SqlKind = skInt64 then
          begin
            if not AValue.ReadInt64(I) then
              Exit;
          end
          else if AValue.SqlKind = skUInt64 then
          begin
            if not AValue.ReadUInt64(U) then
              Exit;
            if U > 2147483647 then
            begin
              ADecline := 'VALUE_RANGE';
              Exit;
            end;
            I := Int64(U);
          end
          else
            Exit;
          if not BatchIntIn(I, -2147483648, 2147483647) then
          begin
            ADecline := 'VALUE_RANGE';
            Exit;
          end;
          AData := PgsqlEncodeInt4(I);
        end;
      PgsqlOidInt8:
        begin
          if AValue.SqlKind = skInt64 then
          begin
            if not AValue.ReadInt64(I) then
              Exit;
          end
          else if AValue.SqlKind = skUInt64 then
          begin
            if not AValue.ReadUInt64(U) then
              Exit;
            if U > $7FFFFFFFFFFFFFFF then
            begin
              ADecline := 'VALUE_RANGE';
              Exit;
            end;
            I := Int64(U);
          end
          else
            Exit;
          AData := PgsqlEncodeInt8(I);
        end;
      PgsqlOidNumeric:
        begin
          if AValue.SqlKind = skInt64 then
          begin
            if not AValue.ReadInt64(I) then
              Exit;
            AData := PgsqlEncodeNumeric(IntToStr(I));
          end
          else if AValue.SqlKind = skUInt64 then
          begin
            if not AValue.ReadUInt64(U) then
              Exit;
            AData := PgsqlEncodeNumericFromUInt64(U);
          end
          else if AValue.SqlKind = skDecimal then
          begin
            if not AValue.ReadDecimal(Dec) then
              Exit;
            AData := PgsqlEncodeNumeric(Dec.ToPlainString());
          end
          else
            Exit;
        end;
      PgsqlOidText, PgsqlOidVarchar:
        begin
          if (AValue.SqlKind <> skText) or
            not AValue.ReadString(S) then
            Exit;
          AData := PgsqlEncodeText(S);
        end;
      PgsqlOidBytea:
        begin
          if AValue.SqlKind <> skBinary then
            Exit;
          if not BatchStreamBytes(AValue, AData) then
          begin
            ADecline := 'OVERSIZE_VALUE';
            Exit;
          end;
          AData := PgsqlEncodeBytea(AData);
        end;
      PgsqlOidUuid:
        begin
          if (AValue.SqlKind <> skUuid) or
            not AValue.ReadUuid(Uu) then
            Exit;
          AData := Uu.ToBytes();
        end;
      PgsqlOidDate:
        begin
          if (AValue.SqlKind <> skDate) or
            not AValue.ReadDate(Dt) then
            Exit;
          AData := PgsqlEncodeDate(Dt.Year, Dt.Month, Dt.Day);
        end;
      PgsqlOidTime:
        begin
          if (AValue.SqlKind <> skTime) or
            not AValue.ReadTime(Tm) then
            Exit;
          if (Tm.Nanosecond mod 1000) <> 0 then
          begin
            ADecline := 'VALUE_RANGE';
            Exit;
          end;
          AData := PgsqlEncodeTime(Tm.Hour, Tm.Minute, Tm.Second,
            Int64(Tm.Nanosecond) div 1000);
        end;
      PgsqlOidTimestamp:
        begin
          if (AValue.SqlKind <> skDateTime) or
            not AValue.ReadDateTime(Dtm) then
            Exit;
          Days := PgsqlDaysFromCivil(Dtm.Date.Year, Dtm.Date.Month,
            Dtm.Date.Day);
          MicrosOfDay := (Int64(Dtm.Time.Hour) * 60 +
            Int64(Dtm.Time.Minute)) * 60 + Int64(Dtm.Time.Second);
          MicrosOfDay := MicrosOfDay * 1000000 +
            Int64(Dtm.Time.Nanosecond) div 1000;
          Rem := Dtm.Time.Nanosecond mod 1000;
          AData := PgsqlEncodeTimestamp(Days, MicrosOfDay, Rem);
        end;
      PgsqlOidTimestamptz:
        begin
          if (AValue.SqlKind <> skInstant) or
            not AValue.ReadInstant(Ins) then
            Exit;
          if (Ins.Nanoseconds mod 1000) <> 0 then
          begin
            ADecline := 'VALUE_RANGE';
            Exit;
          end;
          Micros := Ins.Nanoseconds div 1000;
          AData := PgsqlEncodeTimestamptz(
            Micros - PgsqlBatchUnixEpochMicros, 0);
        end;
      PgsqlOidInterval:
        begin
          if (AValue.SqlKind <> skDuration) or
            not AValue.ReadDuration(Dur) then
            Exit;
          if (Dur.Nanoseconds mod 1000) <> 0 then
          begin
            ADecline := 'VALUE_RANGE';
            Exit;
          end;
          Micros := Dur.Nanoseconds div 1000;
          if (Micros > PgsqlBatchMaxMicrosForNanos) or
            (Micros < -PgsqlBatchMaxMicrosForNanos) then
          begin
            ADecline := 'VALUE_RANGE';
            Exit;
          end;
          Iv.Months := 0;
          Iv.Days := 0;
          Iv.Micros := Micros;
          AData := PgsqlEncodeInterval(Iv);
        end;
      PgsqlOidJson:
        begin
          if (AValue.SqlKind <> skJson) or
            not AValue.ReadString(S) then
            Exit;
          AData := PgsqlEncodeJson(S);
        end;
      PgsqlOidJsonb:
        begin
          if (AValue.SqlKind <> skJson) or
            not AValue.ReadString(S) then
            Exit;
          AData := PgsqlEncodeJsonb(S);
        end;
      PgsqlOidXml:
        begin
          if (AValue.SqlKind <> skXml) or
            not AValue.ReadString(S) then
            Exit;
          AData := PgsqlEncodeXml(S);
        end;
    else
      Exit;
    end;
  except
    on E: EPgsqlCodecError do
    begin
      ADecline := 'VALUE_RANGE';
      AData := '';
      Exit;
    end;
    on E: EPgsqlRangeError do
    begin
      ADecline := 'VALUE_RANGE';
      AData := '';
      Exit;
    end;
    on E: EPgsqlUnsupportedConversion do
    begin
      ADecline := 'UNPROVED_COLUMN_TYPE';
      AData := '';
      Exit;
    end;
  end;
  ADecline := '';
  Result := True;
end;

function PgsqlBatchArrayParam(const ABind: TPgsqlArrayBind):
  TPgsqlExtendedParam;
begin
  if ABind.IsNull then
    Result := PgsqlNullParam()
  else
  begin
    Result.Format := PgsqlArrayBindFormatCode();
    Result.Value := PgsqlBytesValue(ABind.Payload);
  end;
end;

function PgsqlShapeBindIndex(const ACol: TPgsqlShapeColumn; ACount: Int;
  out AIdx: Int; out ADecline: string): Boolean;
begin
  Result := False;
  AIdx := -1;
  ADecline := 'BIND_LOOKUP';
  if ACol.IsNative then
    AIdx := ACol.MarkerOrdinal - 1
  else
    AIdx := ACol.MarkerOrdinal;
  if (AIdx < 0) or (AIdx >= ACount) then
  begin
    AIdx := -1;
    Exit;
  end;
  ADecline := '';
  Result := True;
end;

function BatchCatalogSql(AHasSchema: Boolean): string;
begin
  Result :=
    'SELECT a.attname::text, a.atttypid::int4, a.attnotnull, ' +
    { Four Blaise quotes produce the two SQL quotes of the empty-string
      literal: the expression is (attgenerated <> ''::"char"). Two
      quotes here would emit one SQL quote and compare against the text
      literal '::"char', which is always true and declines every live
      rewrite as GENERATED_COLUMN. }
    '(a.attgenerated <> ''''::"char"), ' +
    'EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k ' +
    'JOIN pg_catalog.pg_index i ON i.indexrelid = k.conindid ' +
    'WHERE k.conrelid = c.oid AND k.contype IN (''p'', ''u'') ' +
    'AND i.indnatts = 1 AND i.indkey[0] = a.attnum ' +
    'AND i.indisvalid AND i.indpred IS NULL AND ' +
    'i.indexprs IS NULL), ' +
    'EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t ' +
    'WHERE t.tgrelid = c.oid AND NOT t.tgisinternal), ' +
    'c.relhasrules, ' +
    'pg_catalog.has_column_privilege(current_user::text, c.oid, ' +
    'a.attname::text, ''SELECT'') ' +
    'FROM pg_catalog.pg_class c ' +
    'JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace ' +
    'JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND ' +
    'a.attnum > 0 AND NOT a.attisdropped ';
  if AHasSchema then
    Result := Result +
      'WHERE c.relkind IN (''r'', ''p'') AND n.nspname = $1 AND ' +
      'c.relname = $2 ORDER BY a.attnum'
  else
    Result := Result +
      'WHERE c.relkind IN (''r'', ''p'') AND ' +
      'pg_catalog.pg_table_is_visible(c.oid) AND c.relname = $1 ' +
      'ORDER BY a.attnum';
end;

function BatchTextOid: Int;
begin
  Result := PgsqlOidText;
end;

function PgsqlFetchTableCatalog(ASession: TPgsqlSession;
  const ASchema, ATable: string; AHasSchema: Boolean;
  ADeadlineMs: Int64): TPgsqlTableCatalog;
var
  Sql: string;
  Oids: array of Int;
  Pars: array of TPgsqlExtendedParam;
  Cur: TPgsqlCursor;
  Cell: TPgsqlCell;
  Col: TPgsqlCatalogColumn;
  Name: string;
begin
  Result.Found := False;
  Result.HasUserTriggers := False;
  Result.HasRules := False;
  SetLength(Result.Columns, 0);
  Sql := BatchCatalogSql(AHasSchema);
  if AHasSchema then
  begin
    SetLength(Oids, 2);
    SetLength(Pars, 2);
    Oids[0] := BatchTextOid();
    Oids[1] := BatchTextOid();
    Pars[0].Format := 1;
    Pars[0].Value := PgsqlBytesValue(PgsqlEncodeText(ASchema));
    Pars[1].Format := 1;
    Pars[1].Value := PgsqlBytesValue(PgsqlEncodeText(ATable));
  end
  else
  begin
    SetLength(Oids, 1);
    SetLength(Pars, 1);
    Oids[0] := BatchTextOid();
    Pars[0].Format := 1;
    Pars[0].Value := PgsqlBytesValue(PgsqlEncodeText(ATable));
  end;
  Cur := TPgsqlCursor.Create(ASession, Sql, Oids, Pars, True,
    ADeadlineMs);
  try
    while Cur.Fetch() do
    begin
      { One row per live table column, in attnum order. }
      Cell := Cur.Value(0);
      Name := PgsqlDecodeText(Cell.Data);
      Col.Name := Name;
      Cell := Cur.Value(1);
      Col.Oid := Int(PgsqlDecodeInt4(Cell.Data));
      Cell := Cur.Value(2);
      Col.NotNull := PgsqlDecodeBool(Cell.Data);
      Cell := Cur.Value(3);
      Col.Generated := PgsqlDecodeBool(Cell.Data);
      Cell := Cur.Value(4);
      Col.Unique := PgsqlDecodeBool(Cell.Data);
      if Length(Result.Columns) = 0 then
      begin
        Cell := Cur.Value(5);
        Result.HasUserTriggers := PgsqlDecodeBool(Cell.Data);
        Cell := Cur.Value(6);
        Result.HasRules := PgsqlDecodeBool(Cell.Data);
      end;
      Cell := Cur.Value(7);
      Col.HasSelect := PgsqlDecodeBool(Cell.Data);
      SetLength(Result.Columns, Length(Result.Columns) + 1);
      Result.Columns[High(Result.Columns)] := Col;
    end;
    Cur.Finish();
  finally
    Cur.Free();
  end;
  Result.Found := Length(Result.Columns) > 0;
end;

function PgsqlCatalogColumnIndex(const ACat: TPgsqlTableCatalog;
  const AName: string): Int;
var
  I: Int;
begin
  I := 0;
  while I < Length(ACat.Columns) do
  begin
    if ACat.Columns[I].Name = AName then
    begin
      Result := I;
      Exit;
    end;
    I := I + 1;
  end;
  Result := -1;
end;

function PgsqlVerifyBatchKey(const ACat: TPgsqlTableCatalog;
  const AShape: TPgsqlBatchShape; out ACol: Int;
  out ADecline: string): Boolean;
begin
  Result := False;
  ACol := -1;
  ADecline := 'MISSING_COLUMN';
  ACol := PgsqlCatalogColumnIndex(ACat, AShape.KeyColumn);
  if ACol < 0 then
    Exit;
  ADecline := 'UNPROVED_KEY_TYPE';
  if (ACat.Columns[ACol].Oid <> PgsqlOidInt8) and
    (ACat.Columns[ACol].Oid <> PgsqlOidUuid) then
    Exit;
  ADecline := 'GENERATED_COLUMN';
  if ACat.Columns[ACol].Generated then
    Exit;
  ADecline := 'NULLABLE_KEY';
  if not ACat.Columns[ACol].NotNull then
    Exit;
  ADecline := 'UNPROVED_KEY';
  if not ACat.Columns[ACol].Unique then
    Exit;
  ADecline := 'HAS_RULES';
  if ACat.HasRules then
    Exit;
  ADecline := '';
  Result := True;
end;

function PgsqlEncodeKeyBytes(AColumnOid: Int; const AValue: TSqlValue;
  out ABytes: string; out ADecline: string): Boolean;
var
  I: Int64;
  U: UInt64;
  Uu: TUuid;
begin
  Result := False;
  ABytes := '';
  ADecline := 'KEY_KIND_MISMATCH';
  if not AValue.Exists then
  begin
    ADecline := 'MISSING_VALUE';
    Exit;
  end;
  if AValue.IsNull then
  begin
    ADecline := 'NULL_KEY';
    Exit;
  end;
  if AColumnOid = PgsqlOidInt8 then
  begin
    if AValue.SqlKind = skInt64 then
    begin
      if not AValue.ReadInt64(I) then
        Exit;
    end
    else if AValue.SqlKind = skUInt64 then
    begin
      if not AValue.ReadUInt64(U) then
        Exit;
      if U > $7FFFFFFFFFFFFFFF then
      begin
        ADecline := 'VALUE_RANGE';
        Exit;
      end;
      I := Int64(U);
    end
    else
      Exit;
    ABytes := PgsqlEncodeInt8(I);
  end
  else if AColumnOid = PgsqlOidUuid then
  begin
    if (AValue.SqlKind <> skUuid) or not AValue.ReadUuid(Uu) then
      Exit;
    ABytes := Uu.ToBytes();
  end
  else
    Exit;
  ADecline := '';
  Result := True;
end;

function PgsqlCheckBatchKeys(AColumnOid: Int;
  const AValues: array of TSqlValue; out AEncoded: TStringArray;
  out ADecline: string): Boolean;
var
  I, J: Int;
  B: string;
begin
  Result := False;
  SetLength(AEncoded, 0);
  ADecline := 'KEY_KIND_MISMATCH';
  SetLength(AEncoded, Length(AValues));
  I := 0;
  while I < Length(AValues) do
  begin
    if not PgsqlEncodeKeyBytes(AColumnOid, AValues[I], B, ADecline) then
    begin
      SetLength(AEncoded, 0);
      Exit;
    end;
    J := 0;
    while J < I do
    begin
      if AEncoded[J] = B then
      begin
        ADecline := 'DUP_KEYS';
        SetLength(AEncoded, 0);
        Exit;
      end;
      J := J + 1;
    end;
    AEncoded[I] := B;
    I := I + 1;
  end;
  ADecline := '';
  Result := True;
end;

end.
