{ PostgreSQL wire driver — U3/U4/U6 batch rewrite tests
  (Pgsql.Test.BatchWrite).

  Pure coverage (no session): INSERT/UPDATE/DELETE plan goldens pinned
  to the unnest.adoc fixtures, N-independent shape reuse, all-NULL
  columns, and decline fixtures for every validator reason. Scripted
  coverage (no live server): TryExecBatch through a scripted transport
  asserts one Parse+Bind per chunk with one binary array per target
  column (frontend frame walk: Parse SQL, param OIDs, format code 1,
  array payloads decoded) plus the [1,0,1] ordinal mapping. Live
  coverage (BLAISE_PGSQL_LIVE=1, same variables as the G9 suite) runs
  the public core path (SqlConnect/PrepareBatch/Bind/AddBatch/Exec)
  for all three shapes, the ordered scalar fallbacks, and per-key
  prepared Exec. }

unit Pgsql.Test.BatchWrite;

interface

uses
  SysUtils, StrUtils,
  blaise.testing,
  Uuid, Numerics.Decimal,
  Sql.Client, Sql.Types, Sql.Driver,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Oids,
  Pgsql.Proto.Results, Pgsql.Proto.Transport, Pgsql.Proto.Wire,
  Pgsql.Proto.Startup, Pgsql.Connection,
  Pgsql.Codecs.Scalar, Pgsql.Codecs.Rich, Pgsql.Codecs.Arrays,
  Pgsql.Batch.Shape, Pgsql.Batch.Keys, Pgsql.Batch.Insert,
  Pgsql.Batch.Update, Pgsql.Batch.Delete,
  Pgsql.Placeholders, Pgsql.Session,
  Pgsql.Test.Harness,
  Sql.Pgsql;

type
  TQBIntArray = array of Int;

  TBatchWriteTests = class(TTestCase)
  published
    procedure TestInsertGolden;
    procedure TestInsertTagPath;
    procedure TestInsertAllNullColumn;
    procedure TestInsertDeclineMissingColumn;
    procedure TestInsertDeclineGenerated;
    procedure TestInsertDeclineUnprovedType;
    procedure TestUpdateGolden;
    procedure TestUpdateReorderedBinds;
    procedure TestUpdateDeclineNullKey;
    procedure TestUpdateDeclineDupKeys;
    procedure TestUpdateDeclineNullableKey;
    procedure TestUpdateDeclineUnprovedKey;
    procedure TestUpdateDeclineTextKey;
    procedure TestUpdateDeclineRules;
    procedure TestDeleteGolden;
    procedure TestDeleteDeclineNullKey;
    procedure TestDeleteDeclineDupKeys;
    procedure TestDeleteAliasCollision;
    procedure TestKeyBindIndex;
    procedure TestScriptedInsertParseBind;
    procedure TestScriptedUpdateOrdinals;
    procedure TestScriptedDeleteOrdinals;
    procedure TestLiveInsert;
    procedure TestLiveUpdate;
    procedure TestLiveUpdateDupFallback;
    procedure TestLiveDelete;
    procedure TestLiveDeleteFallbacks;
    procedure TestLiveGuidDelete;
  public
    procedure QAssertOrder(Conn: TSqlConnection; AId: Int64;
      const ATotal: string; ATotalNull: Boolean;
      const ANote: string; ANoteNull: Boolean);
    procedure QAssertOrderMissing(Conn: TSqlConnection; AId: Int64);
  end;

implementation

function LexOn: TPgsqlLexicalSettings;
begin
  Result := PgsqlDefaultLexicalSettings();
end;

function Describe(const ASql: string): TPgsqlBatchShape;
begin
  Result := PgsqlDescribeBatchShape(ASql, ppColon, LexOn());
end;

{ --- pure-test catalogs --- }

function QCatOrders: TPgsqlTableCatalog;
begin
  Result.Found := True;
  Result.HasUserTriggers := False;
  Result.HasRules := False;
  SetLength(Result.Columns, 2);
  Result.Columns[0].Name := 'id';
  Result.Columns[0].Oid := PgsqlOidInt8;
  Result.Columns[0].NotNull := True;
  Result.Columns[0].Generated := False;
  Result.Columns[0].Unique := True;
  Result.Columns[0].HasSelect := True;
  Result.Columns[1].Name := 'total';
  Result.Columns[1].Oid := PgsqlOidNumeric;
  Result.Columns[1].NotNull := False;
  Result.Columns[1].Generated := False;
  Result.Columns[1].Unique := False;
  Result.Columns[1].HasSelect := True;
end;

function QCatNoUnique: TPgsqlTableCatalog;
begin
  Result := QCatOrders();
  Result.Columns[0].Unique := False;
end;

function QCatGuids: TPgsqlTableCatalog;
begin
  Result.Found := True;
  Result.HasUserTriggers := False;
  Result.HasRules := False;
  SetLength(Result.Columns, 2);
  Result.Columns[0].Name := 'id';
  Result.Columns[0].Oid := PgsqlOidUuid;
  Result.Columns[0].NotNull := True;
  Result.Columns[0].Generated := False;
  Result.Columns[0].Unique := True;
  Result.Columns[0].HasSelect := True;
  Result.Columns[1].Name := 'total';
  Result.Columns[1].Oid := PgsqlOidNumeric;
  Result.Columns[1].NotNull := False;
  Result.Columns[1].Generated := False;
  Result.Columns[1].Unique := False;
  Result.Columns[1].HasSelect := True;
end;

function QBCommand(const ASql: string;
  const AValues: array of TSqlValue): TSqlBoundCommand;
var
  I: Int;
begin
  Result.Sql := ASql;
  Result.Pattern := ColonPrefix;
  SetLength(Result.Binds, Length(AValues));
  I := 0;
  while I < Length(AValues) do
  begin
    Result.Binds[I] := AValues[I];
    I := I + 1;
  end;
end;

function QInsertEntries: TSqlBoundCommandArray;
begin
  SetLength(Result, 3);
  Result[0] := QBCommand(
    'INSERT INTO orders (id, total) VALUES ($1, $2)',
    [SqlInt64(10), SqlDecimal(DecFromStr('1.5'))]);
  Result[1] := QBCommand(
    'INSERT INTO orders (id, total) VALUES ($1, $2)',
    [SqlInt64(20), SqlNull(skDecimal)]);
  Result[2] := QBCommand(
    'INSERT INTO orders (id, total) VALUES ($1, $2)',
    [SqlInt64(30), SqlDecimal(DecFromStr('2.25'))]);
end;

procedure TBatchWriteTests.TestInsertGolden;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Plan: TPgsqlInsertPlan;
  Dec: TPgsqlDecodedArray;
  Vals: TPgsqlInt64Array;
  Nulls: TPgsqlBooleanArray;
begin
  S := Describe('INSERT INTO orders (id, total) VALUES (:id, :total)');
  AssertEquals('shape ok', True, S.Ok);
  Cat := QCatOrders();
  AssertEquals('plan', True,
    PgsqlPlanBatchInsert(S, Cat, QInsertEntries(), Plan));
  AssertEquals('plan ok', True, Plan.Ok);
  AssertEquals('sql',
    'INSERT INTO orders (id, total) SELECT b.id, b.total ' +
    'FROM unnest($1::bigint[], $2::numeric[]) AS b(id, total) ' +
    'RETURNING id', Plan.Sql);
  AssertEquals('two arrays', 2, Length(Plan.Oids));
  AssertEquals('key array oid', PgsqlOidInt8Array, Plan.Oids[0]);
  AssertEquals('total array oid', PgsqlOidNumericArray, Plan.Oids[1]);
  AssertEquals('returning', True, Plan.HasReturning);
  AssertEquals('key index', 0, Plan.KeyIndex);
  Dec := PgsqlDecodeArray(Plan.Binds[0].Payload,
    PgsqlOidInt8Array);
  PgsqlReadInt8Array(Dec, Vals, Nulls);
  AssertEquals('three keys', 3, Length(Vals));
  AssertEquals('key 0', Int64(10), Vals[0]);
  AssertEquals('key 2', Int64(30), Vals[2]);
  AssertEquals('no nulls', False, Nulls[1]);
  Dec := PgsqlDecodeArray(Plan.Binds[1].Payload,
    PgsqlOidNumericArray);
  AssertEquals('three items', 3, Length(Dec.Items));
  AssertEquals('null kept', True, Dec.Items[1].IsNull);
  AssertEquals('first present', False, Dec.Items[0].IsNull);
end;

procedure TBatchWriteTests.TestInsertTagPath;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Plan: TPgsqlInsertPlan;
begin
  { No single-column unique key: the rewrite omits RETURNING and the
    executor proves the command tag instead. }
  S := Describe('INSERT INTO orders (id, total) VALUES (:id, :total)');
  Cat := QCatNoUnique();
  AssertEquals('plan', True,
    PgsqlPlanBatchInsert(S, Cat, QInsertEntries(), Plan));
  AssertEquals('plan ok', True, Plan.Ok);
  AssertEquals('no returning', False, Plan.HasReturning);
  AssertEquals('sql',
    'INSERT INTO orders (id, total) SELECT b.id, b.total ' +
    'FROM unnest($1::bigint[], $2::numeric[]) AS b(id, total)',
    Plan.Sql);
end;

procedure TBatchWriteTests.TestInsertAllNullColumn;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlInsertPlan;
  Dec: TPgsqlDecodedArray;
begin
  { An all-NULL column keeps the catalog's type: the array is still a
    typed numeric[] of three NULLs. }
  S := Describe('INSERT INTO orders (id, total) VALUES (:id, :total)');
  Cat := QCatOrders();
  SetLength(Entries, 2);
  Entries[0] := QBCommand('q', [SqlInt64(1), SqlNull(skDecimal)]);
  Entries[1] := QBCommand('q', [SqlInt64(2), SqlNull(skDecimal)]);
  AssertEquals('plan', True,
    PgsqlPlanBatchInsert(S, Cat, Entries, Plan));
  AssertEquals('plan ok', True, Plan.Ok);
  AssertEquals('array oid', PgsqlOidNumericArray, Plan.Oids[1]);
  Dec := PgsqlDecodeArray(Plan.Binds[1].Payload,
    PgsqlOidNumericArray);
  AssertEquals('two items', 2, Length(Dec.Items));
  AssertEquals('null 0', True, Dec.Items[0].IsNull);
  AssertEquals('null 1', True, Dec.Items[1].IsNull);
end;

procedure TBatchWriteTests.TestInsertDeclineMissingColumn;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Plan: TPgsqlInsertPlan;
begin
  S := Describe(
    'INSERT INTO orders (id, total) VALUES (:id, :total)');
  Cat := QCatNoUnique();
  SetLength(Cat.Columns, 1);
  AssertEquals('plan runs', False,
    PgsqlPlanBatchInsert(S, Cat, QInsertEntries(), Plan));
  AssertEquals('reason', 'MISSING_COLUMN', Plan.Decline);
end;

procedure TBatchWriteTests.TestInsertDeclineGenerated;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Plan: TPgsqlInsertPlan;
begin
  S := Describe(
    'INSERT INTO orders (id, total) VALUES (:id, :total)');
  Cat := QCatOrders();
  Cat.Columns[1].Generated := True;
  AssertEquals('plan runs', False,
    PgsqlPlanBatchInsert(S, Cat, QInsertEntries(), Plan));
  AssertEquals('reason', 'GENERATED_COLUMN', Plan.Decline);
end;

procedure TBatchWriteTests.TestInsertDeclineUnprovedType;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlInsertPlan;
begin
  { float4 has no proved batch encoding: decline, do not mistype. }
  S := Describe('INSERT INTO t (a) VALUES (:a)');
  Cat.Found := True;
  Cat.HasUserTriggers := False;
  Cat.HasRules := False;
  SetLength(Cat.Columns, 1);
  Cat.Columns[0].Name := 'a';
  Cat.Columns[0].Oid := PgsqlOidFloat4;
  Cat.Columns[0].NotNull := False;
  Cat.Columns[0].Generated := False;
  Cat.Columns[0].Unique := False;
  Cat.Columns[0].HasSelect := True;
  SetLength(Entries, 1);
  Entries[0] := QBCommand('q', [SqlFloat64(1.5)]);
  AssertEquals('plan runs', False,
    PgsqlPlanBatchInsert(S, Cat, Entries, Plan));
  AssertEquals('reason', 'UNPROVED_COLUMN_TYPE', Plan.Decline);
end;

procedure TBatchWriteTests.TestUpdateGolden;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlUpdatePlan;
  Dec: TPgsqlDecodedArray;
  Vals: TPgsqlInt64Array;
  Nulls: TPgsqlBooleanArray;
begin
  S := Describe(
    'UPDATE orders SET total = :total WHERE id = :id');
  AssertEquals('shape ok', True, S.Ok);
  Cat := QCatOrders();
  SetLength(Entries, 3);
  Entries[0] := QBCommand('q',
    [SqlDecimal(DecFromStr('99.5')), SqlInt64(1)]);
  Entries[1] := QBCommand('q', [SqlNull(skDecimal), SqlInt64(999)]);
  Entries[2] := QBCommand('q',
    [SqlDecimal(DecFromStr('7.25')), SqlInt64(2)]);
  AssertEquals('plan', True,
    PgsqlPlanBatchUpdate(S, Cat, Entries, Plan));
  AssertEquals('plan ok', True, Plan.Ok);
  AssertEquals('sql',
    'UPDATE orders AS t SET total = b.total ' +
    'FROM unnest($1::bigint[], $2::numeric[]) WITH ORDINALITY ' +
    'AS b(id, total, ord) WHERE t.id = b.id RETURNING b.ord',
    Plan.Sql);
  AssertEquals('two arrays', 2, Length(Plan.Oids));
  AssertEquals('key first', PgsqlOidInt8Array, Plan.Oids[0]);
  AssertEquals('set second', PgsqlOidNumericArray, Plan.Oids[1]);
  AssertEquals('key oid', PgsqlOidInt8, Plan.KeyOid);
  AssertEquals('three keys', 3, Length(Plan.KeyBytes));
  Dec := PgsqlDecodeArray(Plan.Binds[0].Payload,
    PgsqlOidInt8Array);
  PgsqlReadInt8Array(Dec, Vals, Nulls);
  AssertEquals('key 1', Int64(999), Vals[1]);
end;

procedure TBatchWriteTests.TestUpdateReorderedBinds;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlUpdatePlan;
begin
  { SET order (b, a) differs from first-use bind order only in which
    marker comes first; arrays still follow SET order with the key
    leading, values in AddBatch order. }
  S := Describe('UPDATE t SET b = :b, a = :a WHERE id = :k');
  AssertEquals('shape ok', True, S.Ok);
  Cat.Found := True;
  Cat.HasUserTriggers := False;
  Cat.HasRules := False;
  SetLength(Cat.Columns, 3);
  Cat.Columns[0].Name := 'id';
  Cat.Columns[0].Oid := PgsqlOidInt8;
  Cat.Columns[0].NotNull := True;
  Cat.Columns[0].Generated := False;
  Cat.Columns[0].Unique := True;
  Cat.Columns[0].HasSelect := True;
  Cat.Columns[1].Name := 'b';
  Cat.Columns[1].Oid := PgsqlOidNumeric;
  Cat.Columns[1].NotNull := False;
  Cat.Columns[1].Generated := False;
  Cat.Columns[1].Unique := False;
  Cat.Columns[1].HasSelect := True;
  Cat.Columns[2].Name := 'a';
  Cat.Columns[2].Oid := PgsqlOidNumeric;
  Cat.Columns[2].NotNull := False;
  Cat.Columns[2].Generated := False;
  Cat.Columns[2].Unique := False;
  Cat.Columns[2].HasSelect := True;
  SetLength(Entries, 1);
  Entries[0] := QBCommand('q', [SqlDecimal(DecFromStr('1')),
    SqlDecimal(DecFromStr('2')), SqlInt64(7)]);
  AssertEquals('plan', True,
    PgsqlPlanBatchUpdate(S, Cat, Entries, Plan));
  AssertEquals('plan ok', True, Plan.Ok);
  AssertEquals('sql',
    'UPDATE t AS t SET b = b.b, a = b.a ' +
    'FROM unnest($1::bigint[], $2::numeric[], $3::numeric[]) ' +
    'WITH ORDINALITY AS b(id, b, a, ord) ' +
    'WHERE t.id = b.id RETURNING b.ord', Plan.Sql);
end;

procedure TBatchWriteTests.TestUpdateDeclineNullKey;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlUpdatePlan;
begin
  S := Describe(
    'UPDATE orders SET total = :total WHERE id = :id');
  Cat := QCatOrders();
  SetLength(Entries, 2);
  Entries[0] := QBCommand('q',
    [SqlDecimal(DecFromStr('1')), SqlInt64(1)]);
  Entries[1] := QBCommand('q',
    [SqlDecimal(DecFromStr('2')), SqlNull(skInt64)]);
  AssertEquals('plan runs', False,
    PgsqlPlanBatchUpdate(S, Cat, Entries, Plan));
  AssertEquals('reason', 'NULL_KEY', Plan.Decline);
end;

procedure TBatchWriteTests.TestUpdateDeclineDupKeys;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlUpdatePlan;
begin
  S := Describe(
    'UPDATE orders SET total = :total WHERE id = :id');
  Cat := QCatOrders();
  SetLength(Entries, 2);
  Entries[0] := QBCommand('q',
    [SqlDecimal(DecFromStr('1')), SqlInt64(5)]);
  Entries[1] := QBCommand('q',
    [SqlDecimal(DecFromStr('2')), SqlInt64(5)]);
  AssertEquals('plan runs', False,
    PgsqlPlanBatchUpdate(S, Cat, Entries, Plan));
  AssertEquals('reason', 'DUP_KEYS', Plan.Decline);
end;

procedure TBatchWriteTests.TestUpdateDeclineNullableKey;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlUpdatePlan;
begin
  S := Describe(
    'UPDATE orders SET total = :total WHERE id = :id');
  Cat := QCatOrders();
  Cat.Columns[0].NotNull := False;
  SetLength(Entries, 1);
  Entries[0] := QBCommand('q',
    [SqlDecimal(DecFromStr('1')), SqlInt64(1)]);
  AssertEquals('plan runs', False,
    PgsqlPlanBatchUpdate(S, Cat, Entries, Plan));
  AssertEquals('reason', 'NULLABLE_KEY', Plan.Decline);
end;

procedure TBatchWriteTests.TestUpdateDeclineUnprovedKey;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlUpdatePlan;
begin
  S := Describe(
    'UPDATE orders SET total = :total WHERE id = :id');
  Cat := QCatNoUnique();
  SetLength(Entries, 1);
  Entries[0] := QBCommand('q',
    [SqlDecimal(DecFromStr('1')), SqlInt64(1)]);
  AssertEquals('plan runs', False,
    PgsqlPlanBatchUpdate(S, Cat, Entries, Plan));
  AssertEquals('reason', 'UNPROVED_KEY', Plan.Decline);
end;

procedure TBatchWriteTests.TestUpdateDeclineTextKey;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlUpdatePlan;
begin
  { Collation-sensitive text equality is never proved: decline even
    when the text column is unique and NOT NULL. }
  S := Describe('UPDATE t SET a = :a WHERE k = :k');
  Cat.Found := True;
  Cat.HasUserTriggers := False;
  Cat.HasRules := False;
  SetLength(Cat.Columns, 2);
  Cat.Columns[0].Name := 'k';
  Cat.Columns[0].Oid := PgsqlOidText;
  Cat.Columns[0].NotNull := True;
  Cat.Columns[0].Generated := False;
  Cat.Columns[0].Unique := True;
  Cat.Columns[0].HasSelect := True;
  Cat.Columns[1].Name := 'a';
  Cat.Columns[1].Oid := PgsqlOidNumeric;
  Cat.Columns[1].NotNull := False;
  Cat.Columns[1].Generated := False;
  Cat.Columns[1].Unique := False;
  Cat.Columns[1].HasSelect := True;
  SetLength(Entries, 1);
  Entries[0] := QBCommand('q',
    [SqlDecimal(DecFromStr('1')), SqlText('x')]);
  AssertEquals('plan runs', False,
    PgsqlPlanBatchUpdate(S, Cat, Entries, Plan));
  AssertEquals('reason', 'UNPROVED_KEY_TYPE', Plan.Decline);
end;

procedure TBatchWriteTests.TestUpdateDeclineRules;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlUpdatePlan;
begin
  S := Describe(
    'UPDATE orders SET total = :total WHERE id = :id');
  Cat := QCatOrders();
  Cat.HasRules := True;
  SetLength(Entries, 1);
  Entries[0] := QBCommand('q',
    [SqlDecimal(DecFromStr('1')), SqlInt64(1)]);
  AssertEquals('plan runs', False,
    PgsqlPlanBatchUpdate(S, Cat, Entries, Plan));
  AssertEquals('reason', 'HAS_RULES', Plan.Decline);
end;

procedure TBatchWriteTests.TestDeleteGolden;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlDeletePlan;
  Dec: TPgsqlDecodedArray;
  Vals: TPgsqlInt64Array;
  Nulls: TPgsqlBooleanArray;
begin
  S := Describe('DELETE FROM orders WHERE id = :id');
  AssertEquals('shape ok', True, S.Ok);
  Cat := QCatOrders();
  SetLength(Entries, 3);
  Entries[0] := QBCommand('q', [SqlInt64(5)]);
  Entries[1] := QBCommand('q', [SqlInt64(6)]);
  Entries[2] := QBCommand('q', [SqlInt64(999)]);
  AssertEquals('plan', True,
    PgsqlPlanBatchDelete(S, Cat, Entries, Plan));
  AssertEquals('plan ok', True, Plan.Ok);
  AssertEquals('sql',
    'DELETE FROM orders AS t USING unnest($1::bigint[]) ' +
    'WITH ORDINALITY AS b(id, ord) WHERE t.id = b.id ' +
    'RETURNING b.ord', Plan.Sql);
  AssertEquals('one array', 1, Length(Plan.Oids));
  AssertEquals('key array oid', PgsqlOidInt8Array, Plan.Oids[0]);
  Dec := PgsqlDecodeArray(Plan.Binds[0].Payload,
    PgsqlOidInt8Array);
  PgsqlReadInt8Array(Dec, Vals, Nulls);
  AssertEquals('three keys', 3, Length(Vals));
  AssertEquals('key 2', Int64(999), Vals[2]);
end;

procedure TBatchWriteTests.TestDeleteDeclineNullKey;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlDeletePlan;
begin
  S := Describe('DELETE FROM orders WHERE id = :id');
  Cat := QCatOrders();
  SetLength(Entries, 1);
  Entries[0] := QBCommand('q', [SqlNull(skInt64)]);
  AssertEquals('plan runs', False,
    PgsqlPlanBatchDelete(S, Cat, Entries, Plan));
  AssertEquals('reason', 'NULL_KEY', Plan.Decline);
end;

procedure TBatchWriteTests.TestDeleteDeclineDupKeys;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlDeletePlan;
begin
  S := Describe('DELETE FROM orders WHERE id = :id');
  Cat := QCatOrders();
  SetLength(Entries, 2);
  Entries[0] := QBCommand('q', [SqlInt64(5)]);
  Entries[1] := QBCommand('q', [SqlInt64(5)]);
  AssertEquals('plan runs', False,
    PgsqlPlanBatchDelete(S, Cat, Entries, Plan));
  AssertEquals('reason', 'DUP_KEYS', Plan.Decline);
end;

procedure TBatchWriteTests.TestDeleteAliasCollision;
var
  S: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  Entries: TSqlBoundCommandArray;
  Plan: TPgsqlDeletePlan;
begin
  { The caller aliased the target AS b: the unnest alias moves to b_1
    instead of colliding. }
  S := Describe('DELETE FROM t AS b WHERE b.id = :k');
  AssertEquals('shape ok', True, S.Ok);
  Cat.Found := True;
  Cat.HasUserTriggers := False;
  Cat.HasRules := False;
  SetLength(Cat.Columns, 1);
  Cat.Columns[0].Name := 'id';
  Cat.Columns[0].Oid := PgsqlOidInt8;
  Cat.Columns[0].NotNull := True;
  Cat.Columns[0].Generated := False;
  Cat.Columns[0].Unique := True;
  Cat.Columns[0].HasSelect := True;
  SetLength(Entries, 1);
  Entries[0] := QBCommand('q', [SqlInt64(7)]);
  AssertEquals('plan', True,
    PgsqlPlanBatchDelete(S, Cat, Entries, Plan));
  AssertEquals('plan ok', True, Plan.Ok);
  AssertEquals('sql',
    'DELETE FROM t AS b USING unnest($1::bigint[]) ' +
    'WITH ORDINALITY AS b_1(id, ord) WHERE b.id = b_1.id ' +
    'RETURNING b_1.ord', Plan.Sql);
end;

procedure TBatchWriteTests.TestKeyBindIndex;
var
  S: TPgsqlBatchShape;
  Idx: Int;
  Decline: string;
begin
  S := Describe('INSERT INTO t (a, b) VALUES (:b, :a)');
  AssertEquals('col b -> 0', True,
    PgsqlShapeBindIndex(S.Columns[0], 2, Idx, Decline));
  AssertEquals('idx 0', 0, Idx);
  AssertEquals('no decline', '', Decline);
  S := Describe('INSERT INTO t (a) VALUES ($1)');
  AssertEquals('native -> 0', True,
    PgsqlShapeBindIndex(S.Columns[0], 1, Idx, Decline));
  AssertEquals('idx 0', 0, Idx);
  AssertEquals('oob', False,
    PgsqlShapeBindIndex(S.Columns[0], 0, Idx, Decline));
  AssertEquals('reason', 'BIND_LOOKUP', Decline);
end;

{ --- scripted backend frames (test-local scaffolding) --- }

function QStartup: string;
begin
  Result := PgsqlBuildAuthenticationOk() +
    PgsqlBuildParameterStatus('client_encoding', 'UTF8') +
    PgsqlBuildParameterStatus('server_version', '18.0') +
    PgsqlBuildBackendKeyData(1234, 5678) +
    PgsqlBuildReadyForQuery(PgsqlReadyIdle);
end;

function QParseComplete: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagParseComplete, '');
end;

function QParamDesc(const AOids: array of Int): string;
var
  W: TPgsqlWriter;
  I: Int;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(Length(AOids));
    I := 0;
    while I < Length(AOids) do
    begin
      W.WriteInt32BE(AOids[I]);
      I := I + 1;
    end;
    Result := PgsqlEncodeTaggedFrame(PgsqlTagParameterDescription,
      W.ToBytes());
  finally
    W.Free();
  end;
end;

procedure QCol(W: TPgsqlWriter; const AName: string; AOid, ALen: Int);
begin
  W.WriteCString(AName);
  W.WriteInt32BE(0);
  W.WriteInt16BE(0);
  W.WriteInt32BE(AOid);
  W.WriteInt16BE(ALen);
  W.WriteInt32BE(-1);
  W.WriteInt16BE(1);
end;

{ Probe RowDescription: attname text, atttypid int4, attnotnull bool,
  is_generated bool, is_unique bool, has_triggers bool, has_rules bool,
  has_select bool. }
function QCatalogDesc: string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(8);
    QCol(W, 'attname', PgsqlOidText, -1);
    QCol(W, 'atttypid', PgsqlOidInt4, 4);
    QCol(W, 'attnotnull', PgsqlOidBool, 1);
    QCol(W, 'is_generated', PgsqlOidBool, 1);
    QCol(W, 'is_unique', PgsqlOidBool, 1);
    QCol(W, 'has_triggers', PgsqlOidBool, 1);
    QCol(W, 'has_rules', PgsqlOidBool, 1);
    QCol(W, 'has_select', PgsqlOidBool, 1);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagRowDescription,
      W.ToBytes());
  finally
    W.Free();
  end;
end;

function QSingleDesc(const AName: string; AOid, ALen: Int): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(1);
    QCol(W, AName, AOid, ALen);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagRowDescription,
      W.ToBytes());
  finally
    W.Free();
  end;
end;

function QBindComplete: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagBindComplete, '');
end;

function NoNulls: array of Boolean;
begin
  SetLength(Result, 0);
end;

function FalseNulls(ACount: Int): array of Boolean;
var
  I: Int;
begin
  SetLength(Result, ACount);
  I := 0;
  while I < ACount do
  begin
    Result[I] := False;
    I := I + 1;
  end;
end;

function QDataRow(const ACells: array of string;
  const ANulls: array of Boolean): string;
var
  W: TPgsqlWriter;
  I: Int;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(Length(ACells));
    I := 0;
    while I < Length(ACells) do
    begin
      if (I < Length(ANulls)) and ANulls[I] then
        W.WriteInt32BE(-1)
      else
      begin
        W.WriteInt32BE(Length(ACells[I]));
        W.WriteBytes(ACells[I]);
      end;
      I := I + 1;
    end;
    Result := PgsqlEncodeTaggedFrame(PgsqlTagDataRow, W.ToBytes());
  finally
    W.Free();
  end;
end;

function QCatRow(const AName: string; AOid: Int; ANotNull, AGen,
  AUnique, ASel: Boolean): string;
var
  Cells: array of string;
begin
  SetLength(Cells, 8);
  Cells[0] := PgsqlEncodeText(AName);
  Cells[1] := PgsqlEncodeInt4(AOid);
  Cells[2] := PgsqlEncodeBool(ANotNull);
  Cells[3] := PgsqlEncodeBool(AGen);
  Cells[4] := PgsqlEncodeBool(AUnique);
  Cells[5] := PgsqlEncodeBool(False);
  Cells[6] := PgsqlEncodeBool(False);
  Cells[7] := PgsqlEncodeBool(ASel);
  Result := QDataRow(Cells, NoNulls());
end;

function QCommand(const ATag: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteCString(ATag);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagCommandComplete,
      W.ToBytes());
  finally
    W.Free();
  end;
end;

function QReady: string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(PgsqlReadyIdle);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagReadyForQuery,
      W.ToBytes());
  finally
    W.Free();
  end;
end;

function QBOpen(const AScript: string; out S: TPgsqlSession;
  out T: TScriptedTransport; out Clock: TFakeClock): Boolean;
begin
  T := TScriptedTransport.Create(AScript, 1);
  Clock := TFakeClock.Create(1000);
  S := TPgsqlSession.Create(PgsqlDefaultParams('u', 'd'), Clock);
  S.ConnectOver(T);
  Result := S.IsOpen();
end;

{ Frontend tags after the untagged StartupMessage, in send order. }
function QTags(const AOutbox: string; out ATags: string): Boolean;
var
  R: TPgsqlReader;
  Msg: TPgsqlOwnedMessage;
  SB: TStringBuilder;
  Len, I: Int;
  Skip: string;
begin
  Result := False;
  ATags := '';
  SB := TStringBuilder.Create();
  R := TPgsqlReader.Create();
  try
    R.Feed(AOutbox);
    if not R.TryReadInt32BE(Len) then
      Exit;
    I := 0;
    while I < Len - 4 do
    begin
      if not R.TryReadBytes(1, Skip) then
        Exit;
      I := I + 1;
    end;
    while PgsqlTakeFrontendFrame(R, Msg) do
    begin
      try
        SB.AppendByte(Msg.Tag);
      finally
        Msg.Free();
      end;
    end;
    if not R.AtEnd() then
      Exit;
    ATags := SB.ToString();
    Result := True;
  finally
    R.Free();
    SB.Free();
  end;
end;

{ Nth Parse payload (0-based) among the frontend frames. }
function QNthParse(const AOutbox: string; AWant: Int;
  out AQuery: string; out AOids: TQBIntArray): Boolean;
var
  R: TPgsqlReader;
  Msg: TPgsqlOwnedMessage;
  Len, I, Seen, N: Int;
  Skip, Stmt, Q: string;
  FR: TPgsqlReader;
begin
  Result := False;
  R := TPgsqlReader.Create();
  try
    R.Feed(AOutbox);
    if not R.TryReadInt32BE(Len) then
      Exit;
    I := 0;
    while I < Len - 4 do
    begin
      if not R.TryReadBytes(1, Skip) then
        Exit;
      I := I + 1;
    end;
    Seen := 0;
    while PgsqlTakeFrontendFrame(R, Msg) do
    begin
      try
        if Msg.Tag <> PgsqlTagParse then
          Continue;
        if Seen <> AWant then
        begin
          Seen := Seen + 1;
          Continue;
        end;
        FR := TPgsqlReader.Create();
        try
          FR.Feed(Msg.Payload);
          if not FR.TryReadCString(Stmt) then
            Exit;
          if not FR.TryReadCString(Q) then
            Exit;
          if not FR.TryReadInt16BE(N) then
            Exit;
          SetLength(AOids, N);
          I := 0;
          while I < N do
          begin
            if not FR.TryReadInt32BE(AOids[I]) then
              Exit;
            I := I + 1;
          end;
          AQuery := Q;
          Result := True;
          Exit;
        finally
          FR.Free();
        end;
      finally
        Msg.Free();
      end;
    end;
  finally
    R.Free();
  end;
end;

{ Nth Bind body (0-based): param count, format codes, payloads and
  result formats. }
function QNthBind(const AOutbox: string; AWant: Int;
  out AFormats: TQBIntArray; out APayloads: TStringArray;
  out AResultFormats: TQBIntArray): Boolean;
var
  R: TPgsqlReader;
  Msg: TPgsqlOwnedMessage;
  Len, I, Seen: Int;
  Skip, Portal, Stmt: string;
  NFormats, NParams, NResults, Count: Int;
  FR: TPgsqlReader;
begin
  Result := False;
  R := TPgsqlReader.Create();
  try
    R.Feed(AOutbox);
    if not R.TryReadInt32BE(Len) then
      Exit;
    I := 0;
    while I < Len - 4 do
    begin
      if not R.TryReadBytes(1, Skip) then
        Exit;
      I := I + 1;
    end;
    Seen := 0;
    while PgsqlTakeFrontendFrame(R, Msg) do
    begin
      try
        if Msg.Tag <> PgsqlTagBind then
          Continue;
        if Seen <> AWant then
        begin
          Seen := Seen + 1;
          Continue;
        end;
        FR := TPgsqlReader.Create();
        try
          FR.Feed(Msg.Payload);
          if not FR.TryReadCString(Portal) then
            Exit;
          if not FR.TryReadCString(Stmt) then
            Exit;
          if not FR.TryReadInt16BE(NFormats) then
            Exit;
          SetLength(AFormats, NFormats);
          I := 0;
          while I < NFormats do
          begin
            if not FR.TryReadInt16BE(AFormats[I]) then
              Exit;
            I := I + 1;
          end;
          if not FR.TryReadInt16BE(NParams) then
            Exit;
          SetLength(APayloads, NParams);
          I := 0;
          while I < NParams do
          begin
            if not FR.TryReadInt32BE(Count) then
              Exit;
            if Count < 0 then
              APayloads[I] := ''
            else if not FR.TryReadBytes(Count, APayloads[I]) then
              Exit;
            I := I + 1;
          end;
          if not FR.TryReadInt16BE(NResults) then
            Exit;
          SetLength(AResultFormats, NResults);
          I := 0;
          while I < NResults do
          begin
            if not FR.TryReadInt16BE(AResultFormats[I]) then
              Exit;
            I := I + 1;
          end;
          Result := True;
          Exit;
        finally
          FR.Free();
        end;
      finally
        Msg.Free();
      end;
    end;
  finally
    R.Free();
  end;
end;

function QBSessionEntries: TSqlBoundCommandArray;
begin
  SetLength(Result, 3);
  Result[0] := QBCommand(
    'INSERT INTO batch_script_orders (id, total) VALUES ($1, $2)',
    [SqlInt64(10), SqlDecimal(DecFromStr('1.5'))]);
  Result[1] := QBCommand(
    'INSERT INTO batch_script_orders (id, total) VALUES ($1, $2)',
    [SqlInt64(20), SqlNull(skDecimal)]);
  Result[2] := QBCommand(
    'INSERT INTO batch_script_orders (id, total) VALUES ($1, $2)',
    [SqlInt64(30), SqlDecimal(DecFromStr('2.25'))]);
end;

function QBProbeOids: TQBIntArray;
begin
  SetLength(Result, 1);
  Result[0] := PgsqlOidText;
end;

function QBInsertOids: TQBIntArray;
begin
  SetLength(Result, 2);
  Result[0] := PgsqlOidInt8Array;
  Result[1] := PgsqlOidNumericArray;
end;

procedure TBatchWriteTests.TestScriptedInsertParseBind;
var
  Script: string;
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Entries: TSqlBoundCommandArray;
  Results: TSqlCommandResults;
  Used: Boolean;
  Q: string;
  Tags: string;
  Oids: TQBIntArray;
  Formats, ResFormats: TQBIntArray;
  Payloads: TStringArray;
  Dec: TPgsqlDecodedArray;
  Vals: TPgsqlInt64Array;
  Nulls: TPgsqlBooleanArray;
begin
  { One catalog probe plus one batch execution: two Parse+Bind pairs on
    the wire, the batch pair carrying one binary array per target
    column with the RETURNING keys mapped back to input slots. }
  Script := QStartup() +
    QParseComplete() + QParamDesc(QBProbeOids()) + QCatalogDesc() +
    QBindComplete() + QCatalogDesc() +
    QCatRow('id', PgsqlOidInt8, True, False, True, True) +
    QCatRow('total', PgsqlOidNumeric, False, False, False, True) +
    QCommand('SELECT 2') + QReady() +
    QParseComplete() + QParamDesc(QBInsertOids()) +
    QSingleDesc('id', PgsqlOidInt8, 8) +
    QBindComplete() + QSingleDesc('id', PgsqlOidInt8, 8) +
    QDataRow([PgsqlEncodeInt8(10)], NoNulls()) +
    QDataRow([PgsqlEncodeInt8(20)], NoNulls()) +
    QDataRow([PgsqlEncodeInt8(30)], NoNulls()) +
    QCommand('INSERT 0 3') + QReady();
  AssertEquals('scripted open', True, QBOpen(Script, S, T, Clock));
  DS := TPgsqlDriverSession.Create(S);
  try
    S := nil;
    Entries := QBSessionEntries();
    Used := DS.TryExecBatch(Entries, SqlNoDeadline(), Results);
    AssertEquals('driver takes batch', True, Used);
    try
      AssertEquals('three results', 3, Results.Count);
      AssertEquals('row 0', True, Results[0].HasRowsAffected);
      AssertEquals('row 0 = 1', Int64(1), Results[0].RowsAffected);
      AssertEquals('row 1 = 1', Int64(1), Results[1].RowsAffected);
      AssertEquals('row 2 = 1', Int64(1), Results[2].RowsAffected);
    finally
      Results.Free();
    end;
    AssertEquals('tags', True, QTags(T.Outbox, Tags));
    AssertEquals('frames', 'PDBDESPDBDES', Tags);
    AssertEquals('parse found', True, QNthParse(T.Outbox, 1, Q, Oids));
    AssertEquals('batch sql',
      'INSERT INTO batch_script_orders (id, total) ' +
      'SELECT b.id, b.total ' +
      'FROM unnest($1::bigint[], $2::numeric[]) AS b(id, total) ' +
      'RETURNING id', Q);
    AssertEquals('two oids', 2, Length(Oids));
    AssertEquals('oid 0', PgsqlOidInt8Array, Oids[0]);
    AssertEquals('oid 1', PgsqlOidNumericArray, Oids[1]);
    AssertEquals('bind found', True,
      QNthBind(T.Outbox, 1, Formats, Payloads, ResFormats));
    AssertEquals('two params', 2, Length(Payloads));
    AssertEquals('format 0', 1, Formats[0]);
    AssertEquals('format 1', 1, Formats[1]);
    AssertEquals('result binary', 1, ResFormats[0]);
    Dec := PgsqlDecodeArray(Payloads[0], PgsqlOidInt8Array);
    PgsqlReadInt8Array(Dec, Vals, Nulls);
    AssertEquals('wire keys', 3, Length(Vals));
    AssertEquals('wire key 0', Int64(10), Vals[0]);
    AssertEquals('wire key 2', Int64(30), Vals[2]);
    Dec := PgsqlDecodeArray(Payloads[1], PgsqlOidNumericArray);
    AssertEquals('wire totals', 3, Length(Dec.Items));
    AssertEquals('wire null kept', True, Dec.Items[1].IsNull);
  finally
    DS.Free();
    if S <> nil then
      S.Free();
    T.Free();
    Clock.Free();
  end;
end;

procedure TBatchWriteTests.TestScriptedUpdateOrdinals;
var
  Script: string;
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Entries: TSqlBoundCommandArray;
  Results: TSqlCommandResults;
  Used: Boolean;
  Q: string;
  Tags: string;
  Oids: TQBIntArray;
begin
  { Matched, missing and matched keys in that order: ordinals 1 and 3
    set result indexes 0 and 2; the missing key stays zero. }
  SetLength(Entries, 3);
  Entries[0] := QBCommand(
    'UPDATE batch_script_update SET total = $1 WHERE id = $2',
    [SqlDecimal(DecFromStr('99.5')), SqlInt64(1)]);
  Entries[1] := QBCommand(
    'UPDATE batch_script_update SET total = $1 WHERE id = $2',
    [SqlNull(skDecimal), SqlInt64(999)]);
  Entries[2] := QBCommand(
    'UPDATE batch_script_update SET total = $1 WHERE id = $2',
    [SqlDecimal(DecFromStr('7.25')), SqlInt64(2)]);
  Script := QStartup() +
    QParseComplete() + QParamDesc(QBProbeOids()) + QCatalogDesc() +
    QBindComplete() + QCatalogDesc() +
    QCatRow('id', PgsqlOidInt8, True, False, True, True) +
    QCatRow('total', PgsqlOidNumeric, False, False, False, True) +
    QCommand('SELECT 2') + QReady() +
    QParseComplete() +
    QParamDesc([PgsqlOidInt8Array, PgsqlOidNumericArray]) +
    QSingleDesc('ord', PgsqlOidInt8, 8) +
    QBindComplete() + QSingleDesc('ord', PgsqlOidInt8, 8) +
    QDataRow([PgsqlEncodeInt8(1)], NoNulls()) +
    QDataRow([PgsqlEncodeInt8(3)], NoNulls()) +
    QCommand('UPDATE 2') + QReady();
  AssertEquals('scripted open', True, QBOpen(Script, S, T, Clock));
  DS := TPgsqlDriverSession.Create(S);
  try
    S := nil;
    Used := DS.TryExecBatch(Entries, SqlNoDeadline(), Results);
    AssertEquals('driver takes batch', True, Used);
    try
      AssertEquals('three results', 3, Results.Count);
      AssertEquals('matched', Int64(1), Results[0].RowsAffected);
      AssertEquals('missing', Int64(0), Results[1].RowsAffected);
      AssertEquals('matched', Int64(1), Results[2].RowsAffected);
    finally
      Results.Free();
    end;
    AssertEquals('tags', True, QTags(T.Outbox, Tags));
    AssertEquals('frames', 'PDBDESPDBDES', Tags);
    AssertEquals('parse found', True, QNthParse(T.Outbox, 1, Q, Oids));
    AssertEquals('batch sql',
      'UPDATE batch_script_update AS t SET total = b.total ' +
      'FROM unnest($1::bigint[], $2::numeric[]) WITH ORDINALITY ' +
      'AS b(id, total, ord) WHERE t.id = b.id RETURNING b.ord', Q);
  finally
    DS.Free();
    if S <> nil then
      S.Free();
    T.Free();
    Clock.Free();
  end;
end;

procedure TBatchWriteTests.TestScriptedDeleteOrdinals;
var
  Script: string;
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Entries: TSqlBoundCommandArray;
  Results: TSqlCommandResults;
  Used: Boolean;
  Q: string;
  Tags: string;
  Oids: TQBIntArray;
begin
  SetLength(Entries, 3);
  Entries[0] := QBCommand(
    'DELETE FROM batch_script_delete WHERE id = $1', [SqlInt64(5)]);
  Entries[1] := QBCommand(
    'DELETE FROM batch_script_delete WHERE id = $1', [SqlInt64(6)]);
  Entries[2] := QBCommand(
    'DELETE FROM batch_script_delete WHERE id = $1',
    [SqlInt64(999)]);
  Script := QStartup() +
    QParseComplete() + QParamDesc(QBProbeOids()) + QCatalogDesc() +
    QBindComplete() + QCatalogDesc() +
    QCatRow('id', PgsqlOidInt8, True, False, True, True) +
    QCommand('SELECT 1') + QReady() +
    QParseComplete() + QParamDesc([PgsqlOidInt8Array]) +
    QSingleDesc('ord', PgsqlOidInt8, 8) +
    QBindComplete() + QSingleDesc('ord', PgsqlOidInt8, 8) +
    QDataRow([PgsqlEncodeInt8(1)], NoNulls()) +
    QDataRow([PgsqlEncodeInt8(2)], NoNulls()) +
    QCommand('DELETE 2') + QReady();
  AssertEquals('scripted open', True, QBOpen(Script, S, T, Clock));
  DS := TPgsqlDriverSession.Create(S);
  try
    S := nil;
    Used := DS.TryExecBatch(Entries, SqlNoDeadline(), Results);
    AssertEquals('driver takes batch', True, Used);
    try
      AssertEquals('three results', 3, Results.Count);
      AssertEquals('deleted', Int64(1), Results[0].RowsAffected);
      AssertEquals('deleted', Int64(1), Results[1].RowsAffected);
      AssertEquals('absent', Int64(0), Results[2].RowsAffected);
    finally
      Results.Free();
    end;
    AssertEquals('tags', True, QTags(T.Outbox, Tags));
    AssertEquals('frames', 'PDBDESPDBDES', Tags);
    AssertEquals('parse found', True, QNthParse(T.Outbox, 1, Q, Oids));
    AssertEquals('batch sql',
      'DELETE FROM batch_script_delete AS t ' +
      'USING unnest($1::bigint[]) WITH ORDINALITY AS b(id, ord) ' +
      'WHERE t.id = b.id RETURNING b.ord', Q);
    AssertEquals('one oid', 1, Length(Oids));
    AssertEquals('key array', PgsqlOidInt8Array, Oids[0]);
  finally
    DS.Free();
    if S <> nil then
      S.Free();
    T.Free();
    Clock.Free();
  end;
end;

{ --- live acceptance (BLAISE_PGSQL_LIVE=1, docker postgres:18) --- }

function QLiveEnabled: Boolean;
begin
  Result := GetEnvironmentVariable('BLAISE_PGSQL_LIVE') <> '';
end;

function QLiveValue(const AName, ADefault: string): string;
begin
  Result := GetEnvironmentVariable(AName);
  if Result = '' then
    Result := ADefault;
end;

function QLiveParams: TPgsqlConnectionParams;
var
  PortS: string;
begin
  Result.Host := QLiveValue('BLAISE_PGSQL_HOST', '127.0.0.1');
  PortS := QLiveValue('BLAISE_PGSQL_PORT', '55432');
  Result.Port := StrToIntDef(PortS, 55432);
  Result.User := QLiveValue('BLAISE_PGSQL_USER', 'postgres');
  Result.Password := QLiveValue('BLAISE_PGSQL_PASSWORD', 'postgres');
  Result.Database := QLiveValue('BLAISE_PGSQL_DB', 'postgres');
  Result.SslMode := smPrefer;
  Result.ConnectTimeoutMs := 10000;
  Result.RequireChannelBinding := False;
end;

function QLiveConnector: TPgsqlDriverConnector;
begin
  Result := TPgsqlDriverConnector.Create(QLiveParams(), nil);
end;

function QNoParams: TSqlParamArray;
begin
  SetLength(Result, 0);
end;

procedure QLiveSetup(Conn: TSqlConnection);
begin
  Conn.Exec(
    'CREATE TABLE IF NOT EXISTS batch_write_orders ' +
    '(id BIGINT PRIMARY KEY, total NUMERIC, note TEXT)',
    QNoParams(), SqlNoDeadline());
  Conn.Exec(
    'CREATE TABLE IF NOT EXISTS batch_write_guids ' +
    '(id UUID PRIMARY KEY, total NUMERIC)',
    QNoParams(), SqlNoDeadline());
  Conn.Exec('DELETE FROM batch_write_orders', QNoParams(),
    SqlNoDeadline());
  Conn.Exec('DELETE FROM batch_write_guids', QNoParams(),
    SqlNoDeadline());
end;

procedure TBatchWriteTests.QAssertOrder(Conn: TSqlConnection;
  AId: Int64; const ATotal: string; ATotalNull: Boolean;
  const ANote: string; ANoteNull: Boolean);
var
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  I: Int64;
  Dec: TDecimal;
  S: string;
  Found: Boolean;
begin
  Found := False;
  RS := Conn.Query(
    'SELECT id, total, note FROM batch_write_orders ORDER BY id',
    QNoParams(), SqlNoDeadline());
  try
    E := RS.GetEnumerator();
    try
      while E.MoveNext() do
      begin
        R := E.GetCurrent();
        if not R.ReadInt64(0, I) then
          Fail('order id unreadable');
        if I <> AId then
          Continue;
        Found := True;
        if ATotalNull then
        begin
          if R.ReadDecimal(1, Dec) then
            Fail('order total should be NULL');
        end
        else
        begin
          AssertEquals('total readable', True,
            R.ReadDecimal(1, Dec));
          AssertEquals('total value', ATotal,
            Dec.ToPlainString());
        end;
        if ANoteNull then
        begin
          if R.ReadString(2, S) then
            Fail('order note should be NULL');
        end
        else
        begin
          AssertEquals('note readable', True,
            R.ReadString(2, S));
          AssertEquals('note value', ANote, S);
        end;
      end;
    finally
      E.Free();
    end;
  finally
    RS.Close();
    RS.Free();
  end;
  AssertEquals('order present', True, Found);
end;

procedure TBatchWriteTests.QAssertOrderMissing(Conn: TSqlConnection;
  AId: Int64);
var
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  I: Int64;
begin
  RS := Conn.Query('SELECT id FROM batch_write_orders',
    QNoParams(), SqlNoDeadline());
  try
    E := RS.GetEnumerator();
    try
      while E.MoveNext() do
      begin
        R := E.GetCurrent();
        if R.ReadInt64(0, I) and (I = AId) then
          Fail('order should be absent');
      end;
    finally
      E.Free();
    end;
  finally
    RS.Close();
    RS.Free();
  end;
end;

function QOrderCount(Conn: TSqlConnection): Int;
var
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
begin
  Result := 0;
  RS := Conn.Query('SELECT id FROM batch_write_orders',
    QNoParams(), SqlNoDeadline());
  try
    E := RS.GetEnumerator();
    try
      while E.MoveNext() do
        Result := Result + 1;
    finally
      E.Free();
    end;
  finally
    RS.Close();
    RS.Free();
  end;
end;

procedure TBatchWriteTests.TestLiveInsert;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  B: TBatchStatement;
  Res: TSqlCommandResults;
begin
  if not QLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := QLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      QLiveSetup(Conn);
      B := Conn.PrepareBatch(
        'INSERT INTO batch_write_orders (id, total, note) ' +
        'VALUES (:id, :total, :note)');
      try
        B.Bind('id', Int64(1));
        B.Bind('total', SqlDecimal(DecFromStr('10.5')));
        B.Bind('note', SqlText('alpha, "quoted" uni — NULL'));
        B.AddBatch();
        B.Bind('id', Int64(2));
        B.Bind('total', SqlNull(skDecimal));
        B.Bind('note', SqlNull(skText));
        B.AddBatch();
        B.Bind('id', Int64(3));
        B.Bind('total', SqlDecimal(DecFromStr('-0.25')));
        B.Bind('note', SqlText('NULL'));
        B.AddBatch();
        Res := B.Exec();
        try
          AssertEquals('three results', 3, Res.Count);
          AssertEquals('r0', Int64(1), Res[0].RowsAffected);
          AssertEquals('r1', Int64(1), Res[1].RowsAffected);
          AssertEquals('r2', Int64(1), Res[2].RowsAffected);
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      QAssertOrder(Conn, 1, '10.5', False,
        'alpha, "quoted" uni — NULL', False);
      QAssertOrder(Conn, 2, '', True, '', True);
      QAssertOrder(Conn, 3, '-0.25', False, 'NULL', False);
      AssertEquals('three rows', 3, QOrderCount(Conn));
    finally
      Conn.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TBatchWriteTests.TestLiveUpdate;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  B: TBatchStatement;
  Res: TSqlCommandResults;
begin
  if not QLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := QLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      QLiveSetup(Conn);
      B := Conn.PrepareBatch(
        'INSERT INTO batch_write_orders (id, total) ' +
        'VALUES (:id, :total)');
      try
        B.Bind('id', Int64(11));
        B.Bind('total', SqlDecimal(DecFromStr('1')));
        B.AddBatch();
        B.Bind('id', Int64(12));
        B.Bind('total', SqlDecimal(DecFromStr('2')));
        B.AddBatch();
        B.Bind('id', Int64(13));
        B.Bind('total', SqlDecimal(DecFromStr('3')));
        B.AddBatch();
        Res := B.Exec();
        Res.Free();
      finally
        B.Free();
      end;
      B := Conn.PrepareBatch(
        'UPDATE batch_write_orders SET total = :total ' +
        'WHERE id = :id');
      try
        B.Bind('total', SqlDecimal(DecFromStr('99.5')));
        B.Bind('id', Int64(11));
        B.AddBatch();
        B.Bind('total', SqlDecimal(DecFromStr('0')));
        B.Bind('id', Int64(999));
        B.AddBatch();
        B.Bind('total', SqlNull(skDecimal));
        B.Bind('id', Int64(12));
        B.AddBatch();
        Res := B.Exec();
        try
          AssertEquals('three results', 3, Res.Count);
          AssertEquals('matched', Int64(1), Res[0].RowsAffected);
          AssertEquals('missing', Int64(0), Res[1].RowsAffected);
          AssertEquals('matched null', Int64(1),
            Res[2].RowsAffected);
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      QAssertOrder(Conn, 11, '99.5', False, '', True);
      QAssertOrderMissing(Conn, 999);
      QAssertOrder(Conn, 12, '', True, '', True);
      QAssertOrder(Conn, 13, '3', False, '', True);
    finally
      Conn.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TBatchWriteTests.TestLiveUpdateDupFallback;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  B: TBatchStatement;
  Res: TSqlCommandResults;
begin
  { Duplicate keys across the batch decline the rewrite; the ordered
    scalar fallback runs in order and preserves the later value. }
  if not QLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := QLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      QLiveSetup(Conn);
      B := Conn.PrepareBatch(
        'INSERT INTO batch_write_orders (id, total) ' +
        'VALUES (:id, :total)');
      try
        B.Bind('id', Int64(11));
        B.Bind('total', SqlDecimal(DecFromStr('1')));
        B.AddBatch();
        Res := B.Exec();
        Res.Free();
      finally
        B.Free();
      end;
      B := Conn.PrepareBatch(
        'UPDATE batch_write_orders SET total = :total ' +
        'WHERE id = :id');
      try
        B.Bind('total', SqlDecimal(DecFromStr('5')));
        B.Bind('id', Int64(11));
        B.AddBatch();
        B.Bind('total', SqlDecimal(DecFromStr('6')));
        B.Bind('id', Int64(11));
        B.AddBatch();
        Res := B.Exec();
        try
          AssertEquals('two results', 2, Res.Count);
          AssertEquals('first', Int64(1), Res[0].RowsAffected);
          AssertEquals('second', Int64(1), Res[1].RowsAffected);
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      QAssertOrder(Conn, 11, '6', False, '', True);
    finally
      Conn.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TBatchWriteTests.TestLiveDelete;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  B: TBatchStatement;
  Res: TSqlCommandResults;
begin
  if not QLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := QLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      QLiveSetup(Conn);
      B := Conn.PrepareBatch(
        'INSERT INTO batch_write_orders (id, total) ' +
        'VALUES (:id, :total)');
      try
        B.Bind('id', Int64(21));
        B.Bind('total', SqlDecimal(DecFromStr('1')));
        B.AddBatch();
        B.Bind('id', Int64(22));
        B.Bind('total', SqlDecimal(DecFromStr('2')));
        B.AddBatch();
        B.Bind('id', Int64(23));
        B.Bind('total', SqlDecimal(DecFromStr('3')));
        B.AddBatch();
        Res := B.Exec();
        Res.Free();
      finally
        B.Free();
      end;
      B := Conn.PrepareBatch(
        'DELETE FROM batch_write_orders WHERE id = :id');
      try
        B.Bind('id', Int64(21));
        B.AddBatch();
        B.Bind('id', Int64(22));
        B.AddBatch();
        B.Bind('id', Int64(999));
        B.AddBatch();
        Res := B.Exec();
        try
          AssertEquals('three results', 3, Res.Count);
          AssertEquals('deleted', Int64(1), Res[0].RowsAffected);
          AssertEquals('deleted', Int64(1), Res[1].RowsAffected);
          AssertEquals('absent', Int64(0), Res[2].RowsAffected);
        finally
          Res.Free();
        end;
        B.Bind('id', Int64(997));
        B.AddBatch();
        B.Bind('id', Int64(998));
        B.AddBatch();
        Res := B.Exec();
        try
          AssertEquals('two results', 2, Res.Count);
          AssertEquals('absent', Int64(0), Res[0].RowsAffected);
          AssertEquals('absent', Int64(0), Res[1].RowsAffected);
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      QAssertOrderMissing(Conn, 21);
      QAssertOrderMissing(Conn, 22);
      QAssertOrder(Conn, 23, '3', False, '', True);
    finally
      Conn.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TBatchWriteTests.TestLiveDeleteFallbacks;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  B: TBatchStatement;
  St: TSqlStatement;
  Res: TSqlCommandResults;
  R: TSqlCommandResult;
begin
  { Tenant predicates, NULL keys and per-key prepared Exec all run the
    scalar path: the extra predicate is never dropped to fit a shape. }
  if not QLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := QLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      QLiveSetup(Conn);
      B := Conn.PrepareBatch(
        'INSERT INTO batch_write_orders (id, total, note) ' +
        'VALUES (:id, :total, :note)');
      try
        B.Bind('id', Int64(23));
        B.Bind('total', SqlDecimal(DecFromStr('3')));
        B.Bind('note', SqlText('keep'));
        B.AddBatch();
        B.Bind('id', Int64(31));
        B.Bind('total', SqlDecimal(DecFromStr('1')));
        B.Bind('note', SqlNull(skText));
        B.AddBatch();
        B.Bind('id', Int64(32));
        B.Bind('total', SqlDecimal(DecFromStr('2')));
        B.Bind('note', SqlNull(skText));
        B.AddBatch();
        Res := B.Exec();
        Res.Free();
      finally
        B.Free();
      end;
      B := Conn.PrepareBatch(
        'DELETE FROM batch_write_orders WHERE id = :id ' +
        'AND note = :note');
      try
        B.Bind('id', Int64(23));
        B.Bind('note', SqlText('keep'));
        B.AddBatch();
        Res := B.Exec();
        try
          AssertEquals('one result', 1, Res.Count);
          AssertEquals('tenant delete', Int64(1),
            Res[0].RowsAffected);
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      QAssertOrderMissing(Conn, 23);
      B := Conn.PrepareBatch(
        'DELETE FROM batch_write_orders WHERE id = :id');
      try
        B.Bind('id', SqlNull(skInt64));
        B.AddBatch();
        Res := B.Exec();
        try
          AssertEquals('one result', 1, Res.Count);
          AssertEquals('null matches nothing', Int64(0),
            Res[0].RowsAffected);
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      St := Conn.Prepare(
        'DELETE FROM batch_write_orders WHERE id = :id');
      try
        St.Bind('id', Int64(31));
        R := St.Exec();
        AssertEquals('scalar delete', Int64(1), R.RowsAffected);
        St.Bind('id', Int64(32));
        R := St.Exec();
        AssertEquals('scalar delete', Int64(1), R.RowsAffected);
      finally
        St.Free();
      end;
      QAssertOrderMissing(Conn, 31);
      QAssertOrderMissing(Conn, 32);
      AssertEquals('empty', 0, QOrderCount(Conn));
    finally
      Conn.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TBatchWriteTests.TestLiveGuidDelete;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  B: TBatchStatement;
  Res: TSqlCommandResults;
  U1, U2, UAbsent: TUuid;
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  Found: Int;
begin
  if not QLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  if not TUuid.TryParse('123e4567-e89b-12d3-a456-426614174000', U1) then
    Fail('bad uuid 1');
  if not TUuid.TryParse('123e4567-e89b-12d3-a456-426614174001', U2) then
    Fail('bad uuid 2');
  if not TUuid.TryParse('123e4567-e89b-12d3-a456-426614174099',
    UAbsent) then
    Fail('bad uuid absent');
  C := QLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      QLiveSetup(Conn);
      B := Conn.PrepareBatch(
        'INSERT INTO batch_write_guids (id, total) ' +
        'VALUES (:id, :total)');
      try
        B.Bind('id', SqlUuid(U1));
        B.Bind('total', SqlDecimal(DecFromStr('1.5')));
        B.AddBatch();
        B.Bind('id', SqlUuid(U2));
        B.Bind('total', SqlNull(skDecimal));
        B.AddBatch();
        Res := B.Exec();
        try
          AssertEquals('two inserts', 2, Res.Count);
          AssertEquals('ins 0', Int64(1), Res[0].RowsAffected);
          AssertEquals('ins 1', Int64(1), Res[1].RowsAffected);
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      B := Conn.PrepareBatch(
        'DELETE FROM batch_write_guids WHERE id = :id');
      try
        B.Bind('id', SqlUuid(U1));
        B.AddBatch();
        B.Bind('id', SqlUuid(UAbsent));
        B.AddBatch();
        Res := B.Exec();
        try
          AssertEquals('two results', 2, Res.Count);
          AssertEquals('deleted', Int64(1), Res[0].RowsAffected);
          AssertEquals('absent', Int64(0), Res[1].RowsAffected);
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      Found := 0;
      RS := Conn.Query('SELECT id FROM batch_write_guids',
        QNoParams(), SqlNoDeadline());
      try
        E := RS.GetEnumerator();
        try
          while E.MoveNext() do
            Found := Found + 1;
        finally
          E.Free();
        end;
      finally
        RS.Close();
        RS.Free();
      end;
      AssertEquals('one survivor', 1, Found);
    finally
      Conn.Free();
    end;
  finally
    C.Free();
  end;
end;

initialization
  RegisterTest(TBatchWriteTests);

end.
