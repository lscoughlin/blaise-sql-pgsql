{ PostgreSQL wire driver — U2 batch shape tests (Pgsql.Batch.Shape).

  Golden positive shapes (quoted/schema-qualified tables, aliases,
  reordered and repeated binds, comments) and decline fixtures (CTEs,
  multiple commands, ON CONFLICT, RETURNING, DEFAULT/expressions,
  UPDATE FROM, DELETE USING, missing WHERE, disjunctions, key updates).
  Literal, comment and dollar-quoted text resembling VALUES or SET
  never forms a candidate. }

unit Pgsql.Test.BatchShape;

interface

uses
  SysUtils, StrUtils,
  blaise.testing,
  Pgsql.Placeholders, Pgsql.Batch.Shape;

type
  TBatchShapeTests = class(TTestCase)
  private
    procedure CheckDecline(const ASql, AReason: string);
  published
    procedure TestInsertBasic;
    procedure TestInsertSchemaQuoted;
    procedure TestInsertReorderedBinds;
    procedure TestInsertRepeatedName;
    procedure TestInsertComment;
    procedure TestInsertQuotedKeywordTable;
    procedure TestUpdateBasic;
    procedure TestUpdateQualifiedKey;
    procedure TestUpdateReversedEquality;
    procedure TestDeleteBasic;
    procedure TestDeleteAlias;
    procedure TestDeclineCte;
    procedure TestDeclineMultiCommand;
    procedure TestDeclineOnConflict;
    procedure TestDeclineReturning;
    procedure TestDeclineDefault;
    procedure TestDeclineExpression;
    procedure TestDeclineUpdateFrom;
    procedure TestDeclineDeleteUsing;
    procedure TestDeclineDeleteNoWhere;
    procedure TestDeclineUpdateNoWhere;
    procedure TestDeclineDisjunction;
    procedure TestDeclineExtraPredicate;
    procedure TestDeclineKeyUpdate;
    procedure TestDeclineNoColumnList;
    procedure TestDeclineMultiTuple;
    procedure TestDeclineStringResemblingValues;
    procedure TestInsertCommentFakeTuple;
    procedure TestDeclineDollarQuoted;
    procedure TestDeclineSelect;
    procedure TestDeclineTransactionControl;
    procedure TestNativeMarker;
    procedure TestTrailingSemicolon;
    procedure TestDeclineEmpty;
    procedure TestMarkerColumnLookup;
    procedure TestShapeCache;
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

procedure TBatchShapeTests.TestInsertBasic;
var
  S: TPgsqlBatchShape;
begin
  S := Describe('INSERT INTO orders (id, total) VALUES (:id, :total)');
  AssertEquals('ok', True, S.Ok);
  AssertEquals('kind insert', True, S.Kind = bsInsert);
  AssertEquals('table', 'orders', S.Table);
  AssertEquals('table orig', 'orders', S.TableOriginal);
  AssertEquals('two cols', 2, Length(S.Columns));
  AssertEquals('col 0', 'id', S.Columns[0].Column);
  AssertEquals('col 1', 'total', S.Columns[1].Column);
  AssertEquals('marker 0', 'id', S.Columns[0].Marker);
  AssertEquals('marker 1', 'total', S.Columns[1].Marker);
  AssertEquals('ordinal 0', 0, S.Columns[0].MarkerOrdinal);
  AssertEquals('ordinal 1', 1, S.Columns[1].MarkerOrdinal);
end;

procedure TBatchShapeTests.TestInsertSchemaQuoted;
var
  S: TPgsqlBatchShape;
begin
  S := Describe(
    'INSERT INTO "public"."Orders" (id) VALUES (:id)');
  AssertEquals('ok', True, S.Ok);
  AssertEquals('schema', 'public', S.Schema);
  AssertEquals('table folded', 'Orders', S.Table);
  AssertEquals('orig kept', '"Orders"', S.TableOriginal);
end;

procedure TBatchShapeTests.TestInsertReorderedBinds;
var
  S: TPgsqlBatchShape;
begin
  S := Describe('INSERT INTO t (a, b) VALUES (:b, :a)');
  AssertEquals('ok', True, S.Ok);
  AssertEquals('col a marker b', 'b', S.Columns[0].Marker);
  AssertEquals('col b marker a', 'a', S.Columns[1].Marker);
  AssertEquals('marker b ordinal', 0, S.Columns[0].MarkerOrdinal);
  AssertEquals('marker a ordinal', 1, S.Columns[1].MarkerOrdinal);
end;

procedure TBatchShapeTests.TestInsertRepeatedName;
var
  S: TPgsqlBatchShape;
begin
  S := Describe('INSERT INTO t (a, b) VALUES (:x, :x)');
  AssertEquals('ok', True, S.Ok);
  AssertEquals('both x', 'x', S.Columns[0].Marker);
  AssertEquals('both x', 'x', S.Columns[1].Marker);
end;

procedure TBatchShapeTests.TestInsertComment;
var
  S: TPgsqlBatchShape;
begin
  S := Describe(
    'INSERT INTO t (a, /* sneaky VALUES (:z) */ b) VALUES (:a, :b)');
  AssertEquals('ok', True, S.Ok);
  AssertEquals('two cols', 2, Length(S.Columns));
  AssertEquals('marker a', 'a', S.Columns[0].Marker);
  AssertEquals('marker b', 'b', S.Columns[1].Marker);
end;

procedure TBatchShapeTests.TestInsertQuotedKeywordTable;
var
  S: TPgsqlBatchShape;
begin
  S := Describe('INSERT INTO "update" (a) VALUES (:a)');
  AssertEquals('ok', True, S.Ok);
  AssertEquals('table', 'update', S.Table);
  AssertEquals('col', 'a', S.Columns[0].Column);
end;

procedure TBatchShapeTests.TestUpdateBasic;
var
  S: TPgsqlBatchShape;
begin
  S := Describe(
    'UPDATE orders SET total = :total WHERE id = :id');
  AssertEquals('ok', True, S.Ok);
  AssertEquals('kind update', True, S.Kind = bsUpdate);
  AssertEquals('table', 'orders', S.Table);
  AssertEquals('one set', 1, Length(S.Columns));
  AssertEquals('set col', 'total', S.Columns[0].Column);
  AssertEquals('key', 'id', S.KeyColumn);
  AssertEquals('key marker', 'id', S.KeyMarker);
end;

procedure TBatchShapeTests.TestUpdateQualifiedKey;
var
  S: TPgsqlBatchShape;
begin
  S := Describe(
    'UPDATE public.orders AS t SET total = :total WHERE t.id = :id');
  AssertEquals('ok', True, S.Ok);
  AssertEquals('schema', 'public', S.Schema);
  AssertEquals('table', 'orders', S.Table);
  AssertEquals('alias', 't', S.Alias);
  AssertEquals('key', 'id', S.KeyColumn);
end;

procedure TBatchShapeTests.TestUpdateReversedEquality;
var
  S: TPgsqlBatchShape;
begin
  S := Describe('UPDATE t SET a = :a WHERE :k = id');
  AssertEquals('ok', True, S.Ok);
  AssertEquals('key', 'id', S.KeyColumn);
  AssertEquals('key marker', 'k', S.KeyMarker);
end;

procedure TBatchShapeTests.TestDeleteBasic;
var
  S: TPgsqlBatchShape;
begin
  S := Describe('DELETE FROM orders WHERE id = :id');
  AssertEquals('ok', True, S.Ok);
  AssertEquals('kind delete', True, S.Kind = bsDelete);
  AssertEquals('table', 'orders', S.Table);
  AssertEquals('key', 'id', S.KeyColumn);
  AssertEquals('key marker', 'id', S.KeyMarker);
  AssertEquals('no value cols', 0, Length(S.Columns));
end;

procedure TBatchShapeTests.TestDeleteAlias;
var
  S: TPgsqlBatchShape;
begin
  S := Describe('DELETE FROM orders AS t WHERE t.id = :id');
  AssertEquals('ok', True, S.Ok);
  AssertEquals('alias', 't', S.Alias);
  AssertEquals('key', 'id', S.KeyColumn);
end;

procedure TBatchShapeTests.CheckDecline(const ASql, AReason: string);
var
  S: TPgsqlBatchShape;
begin
  S := Describe(ASql);
  AssertEquals('declined: ' + ASql, False, S.Ok);
  AssertEquals('reason: ' + ASql, AReason, S.Decline);
end;

procedure TBatchShapeTests.TestDeclineCte;
begin
  CheckDecline('WITH x AS (SELECT 1) INSERT INTO t (a) VALUES (:a)',
    'CTE');
end;

procedure TBatchShapeTests.TestDeclineMultiCommand;
begin
  CheckDecline(
    'INSERT INTO t (a) VALUES (:a); INSERT INTO t (a) VALUES (:a)',
    'MULTI_COMMAND');
end;

procedure TBatchShapeTests.TestDeclineOnConflict;
begin
  CheckDecline(
    'INSERT INTO t (a) VALUES (:a) ON CONFLICT DO NOTHING',
    'ON_CONFLICT');
end;

procedure TBatchShapeTests.TestDeclineReturning;
begin
  CheckDecline('INSERT INTO t (a) VALUES (:a) RETURNING a', 'RETURNING');
  CheckDecline('UPDATE t SET a = :a WHERE id = :id RETURNING a',
    'RETURNING');
  CheckDecline('DELETE FROM t WHERE id = :id RETURNING id', 'RETURNING');
end;

procedure TBatchShapeTests.TestDeclineDefault;
begin
  CheckDecline('INSERT INTO t (a, b) VALUES (:a, DEFAULT)',
    'DEFAULT_OR_EXPRESSION');
end;

procedure TBatchShapeTests.TestDeclineExpression;
begin
  CheckDecline('INSERT INTO t (a) VALUES (:a + 1)',
    'DEFAULT_OR_EXPRESSION');
  CheckDecline('UPDATE t SET a = :a + 1 WHERE id = :id',
    'DEFAULT_OR_EXPRESSION');
end;

procedure TBatchShapeTests.TestDeclineUpdateFrom;
begin
  CheckDecline('UPDATE t SET a = :a FROM u WHERE t.id = :id',
    'UPDATE_FROM');
end;

procedure TBatchShapeTests.TestDeclineDeleteUsing;
begin
  CheckDecline('DELETE FROM t USING u WHERE t.id = :id',
    'DELETE_USING');
end;

procedure TBatchShapeTests.TestDeclineDeleteNoWhere;
begin
  CheckDecline('DELETE FROM t', 'MISSING_WHERE');
end;

procedure TBatchShapeTests.TestDeclineUpdateNoWhere;
begin
  CheckDecline('UPDATE t SET a = :a', 'MISSING_WHERE');
end;

procedure TBatchShapeTests.TestDeclineDisjunction;
begin
  CheckDecline('DELETE FROM t WHERE id = :id OR note = :n',
    'DISJUNCTION');
  CheckDecline('UPDATE t SET a = :a WHERE id = :id OR b = :b',
    'DISJUNCTION');
end;

procedure TBatchShapeTests.TestDeclineExtraPredicate;
begin
  CheckDecline('DELETE FROM t WHERE id = :id AND note = :n',
    'EXTRA_PREDICATE');
end;

procedure TBatchShapeTests.TestDeclineKeyUpdate;
begin
  CheckDecline('UPDATE t SET id = :id, a = :a WHERE id = :id',
    'KEY_UPDATED');
end;

procedure TBatchShapeTests.TestDeclineNoColumnList;
begin
  CheckDecline('INSERT INTO t VALUES (:a)', 'MISSING_COLUMN_LIST');
end;

procedure TBatchShapeTests.TestDeclineMultiTuple;
begin
  CheckDecline('INSERT INTO t (a) VALUES (:a), (:b)',
    'MULTI_VALUES_TUPLE');
end;

procedure TBatchShapeTests.TestDeclineStringResemblingValues;
begin
  CheckDecline('INSERT INTO t (note) VALUES (''VALUES (1, 2)'')',
    'DEFAULT_OR_EXPRESSION');
end;

procedure TBatchShapeTests.TestInsertCommentFakeTuple;
var
  S: TPgsqlBatchShape;
begin
  { A comment resembling a second VALUES tuple is a gap, never a
    candidate: the shape still holds exactly one tuple. }
  S := Describe(
    'INSERT INTO t (a) VALUES (:a) /* VALUES (:b), (:c) */');
  AssertEquals('ok', True, S.Ok);
  AssertEquals('one col', 1, Length(S.Columns));
  AssertEquals('marker', 'a', S.Columns[0].Marker);
end;

procedure TBatchShapeTests.TestDeclineDollarQuoted;
begin
  CheckDecline('INSERT INTO t (a) VALUES ($$VALUES (1)$$)',
    'DEFAULT_OR_EXPRESSION');
end;

procedure TBatchShapeTests.TestDeclineSelect;
begin
  CheckDecline('SELECT a FROM t WHERE id = :id', 'NOT_REWRITABLE');
end;

procedure TBatchShapeTests.TestDeclineTransactionControl;
begin
  CheckDecline('BEGIN', 'TRANSACTION_CONTROL');
end;

procedure TBatchShapeTests.TestNativeMarker;
var
  S: TPgsqlBatchShape;
begin
  S := Describe('INSERT INTO t (a) VALUES ($1)');
  AssertEquals('ok', True, S.Ok);
  AssertEquals('native', True, S.Columns[0].IsNative);
  AssertEquals('ordinal', 1, S.Columns[0].MarkerOrdinal);
end;

procedure TBatchShapeTests.TestTrailingSemicolon;
var
  S: TPgsqlBatchShape;
begin
  S := Describe('DELETE FROM t WHERE id = :id;');
  AssertEquals('ok', True, S.Ok);
  S := Describe('; DELETE FROM t WHERE id = :id;;');
  AssertEquals('leading semis ok', True, S.Ok);
end;

procedure TBatchShapeTests.TestDeclineEmpty;
begin
  CheckDecline('', 'EMPTY');
  CheckDecline('  ;  ', 'EMPTY');
end;

procedure TBatchShapeTests.TestMarkerColumnLookup;
var
  S: TPgsqlBatchShape;
begin
  S := Describe('INSERT INTO t (a, b) VALUES (:b, :a)');
  AssertEquals('col of b', 0, PgsqlShapeMarkerColumn(S, 'b'));
  AssertEquals('col of a', 1, PgsqlShapeMarkerColumn(S, 'a'));
  AssertEquals('missing', -1, PgsqlShapeMarkerColumn(S, 'z'));
end;

procedure TBatchShapeTests.TestShapeCache;
var
  C: TPgsqlShapeCache;
  A, B: TPgsqlBatchShape;
begin
  C := TPgsqlShapeCache.Create(8);
  try
    AssertEquals('empty', 0, C.Count());
    A := C.Get('INSERT INTO t (a) VALUES (:a)', ppColon, LexOn());
    AssertEquals('ok', True, A.Ok);
    AssertEquals('one entry', 1, C.Count());
    B := C.Get('INSERT INTO t (a) VALUES (:a)', ppColon, LexOn());
    AssertEquals('hit', 1, C.Count());
    AssertEquals('same kind', True, B.Kind = A.Kind);
    AssertEquals('same table', A.Table, B.Table);
    B := C.Get('INSERT INTO t (a) VALUES (:a)', ppAt, LexOn());
    AssertEquals('pattern splits', 2, C.Count());
    C.Clear();
    AssertEquals('cleared', 0, C.Count());
  finally
    C.Free();
  end;
end;

initialization
  RegisterTest(TBatchShapeTests);

end.
