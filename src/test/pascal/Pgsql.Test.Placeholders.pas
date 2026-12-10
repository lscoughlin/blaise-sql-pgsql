{ PostgreSQL wire driver — placeholder-translation tests.
  Golden coverage for Pgsql.Placeholders: repeated names, casts, nested
  comments, dollar strings, quoted identifiers, escaped literals, differing
  standard_conforming_strings, missing/extra/mixed markers, all three
  patterns (incl. immediately before a cast), the $1/$2/$1 repeated-name
  shape, operator preservation, warm-cache isolation, the transaction-control
  classifier and token spans for batch-shape and rewrite analysis. }

unit Pgsql.Test.Placeholders;

interface

uses
  SysUtils,
  StrUtils,
  blaise.testing,
  Pgsql.Placeholders;

type
  TG4PlaceholderTests = class(TTestCase)
  published
    procedure TestColonRepeatedNameBeforeCast;
    procedure TestTwoDistinctFirstRepeatedAtEnd;
    procedure TestAtPrefixOperatorPreserved;
    procedure TestMustashBasic;
    procedure TestNestedBlockComment;
    procedure TestDollarStringsUntouched;
    procedure TestQuotedIdentifiersAndLiterals;
    procedure TestEscapedLiteral;
    procedure TestBackslashDiffersByScs;
    procedure TestMissingAndExtraBindings;
    procedure TestMixedMarkersRejected;
    procedure TestNativePassthrough;
    procedure TestCastAssignSliceNotMarkers;
    procedure TestWarmCacheIsolation;
    procedure TestTransactionControlClassifier;
    procedure TestCommandCountAndRewrite;
    procedure TestTokenSpansCoverSource;
  end;

implementation

function LexOn: TPgsqlLexicalSettings;
begin
  Result := PgsqlDefaultLexicalSettings();
end;

function LexOff: TPgsqlLexicalSettings;
begin
  Result.StandardConformingStrings := False;
end;

procedure TG4PlaceholderTests.TestColonRepeatedNameBeforeCast;
var
  T: TPgsqlTranslation;
begin
  T := PgsqlTokenize('SELECT :id::int, :id', ppColon, LexOn());
  AssertEquals('rendered', 'SELECT $1::int, $1', T.Rendered);
  AssertEquals('one name', 1, Length(T.Names));
  AssertEquals('name', 'id', T.Names[0]);
  AssertEquals('two occurrences', 2, Length(T.Occurrences));
  AssertEquals('first ordinal', 0, T.Occurrences[0].Ordinal);
  AssertEquals('second ordinal', 0, T.Occurrences[1].Ordinal);
  AssertEquals('native count', 0, T.NativeCount);
end;

procedure TG4PlaceholderTests.TestTwoDistinctFirstRepeatedAtEnd;
var
  T: TPgsqlTranslation;
begin
  T := PgsqlTokenize('SELECT :a, :b, :a', ppColon, LexOn());
  AssertEquals('rendered', 'SELECT $1, $2, $1', T.Rendered);
  AssertEquals('two names', 2, Length(T.Names));
  AssertEquals('first', 'a', T.Names[0]);
  AssertEquals('second', 'b', T.Names[1]);
  PgsqlCheckBindings(T, 2);
end;

procedure TG4PlaceholderTests.TestAtPrefixOperatorPreserved;
var
  T: TPgsqlTranslation;
begin
  T := PgsqlTokenize('SELECT @a @> @b, ''@lit'', -- @c' + #10 + ' @a',
    ppAt, LexOn());
  AssertEquals('rendered', 'SELECT $1 @> $2, ''@lit'', -- @c' + #10 + ' $1',
    T.Rendered);
  AssertEquals('two names', 2, Length(T.Names));
  AssertEquals('first', 'a', T.Names[0]);
  AssertEquals('second', 'b', T.Names[1]);
end;

procedure TG4PlaceholderTests.TestMustashBasic;
var
  T: TPgsqlTranslation;
begin
  T := PgsqlTokenize('SELECT {{name}}, {{ name }} FROM t WHERE x = {{name}}',
    ppMustash, LexOn());
  AssertEquals('rendered', 'SELECT $1, $1 FROM t WHERE x = $1', T.Rendered);
  AssertEquals('one name', 1, Length(T.Names));
  AssertEquals('name', 'name', T.Names[0]);
  AssertEquals('three occurrences', 3, Length(T.Occurrences));
end;

procedure TG4PlaceholderTests.TestNestedBlockComment;
var
  T: TPgsqlTranslation;
  HasBlock: Boolean;
  I: Int;
begin
  T := PgsqlTokenize('/* outer /* inner :x */ still :y */ SELECT :a',
    ppColon, LexOn());
  AssertEquals('rendered',
    '/* outer /* inner :x */ still :y */ SELECT $1', T.Rendered);
  AssertEquals('one name', 1, Length(T.Names));
  AssertEquals('name', 'a', T.Names[0]);
  HasBlock := False;
  I := 0;
  while I < Length(T.Tokens) do
  begin
    if T.Tokens[I].Kind = tkBlockComment then
      HasBlock := True;
    I := I + 1;
  end;
  AssertEquals('block comment token', True, HasBlock);
end;

procedure TG4PlaceholderTests.TestDollarStringsUntouched;
var
  T: TPgsqlTranslation;
begin
  T := PgsqlTokenize('SELECT $$:a$$, $tag$:b$tag$, :c', ppColon, LexOn());
  AssertEquals('rendered', 'SELECT $$:a$$, $tag$:b$tag$, $1', T.Rendered);
  AssertEquals('one name', 1, Length(T.Names));
  AssertEquals('name', 'c', T.Names[0]);
end;

procedure TG4PlaceholderTests.TestQuotedIdentifiersAndLiterals;
var
  T: TPgsqlTranslation;
begin
  T := PgsqlTokenize('SELECT ":a", "q""x :b", '':c'', :d', ppColon, LexOn());
  AssertEquals('rendered', 'SELECT ":a", "q""x :b", '':c'', $1', T.Rendered);
  AssertEquals('one name', 1, Length(T.Names));
  AssertEquals('name', 'd', T.Names[0]);
end;

procedure TG4PlaceholderTests.TestEscapedLiteral;
var
  T: TPgsqlTranslation;
begin
  T := PgsqlTokenize('SELECT ''it''''s :x'', :y', ppColon, LexOn());
  AssertEquals('rendered', 'SELECT ''it''''s :x'', $1', T.Rendered);
  AssertEquals('one name', 1, Length(T.Names));
  AssertEquals('name', 'y', T.Names[0]);
end;

procedure TG4PlaceholderTests.TestBackslashDiffersByScs;
var
  On, Off: TPgsqlTranslation;
begin
  { SCS on: backslash is literal; the first string closes before ':x'
    and the trailing quote swallows ':z'. }
  On := PgsqlTokenize('SELECT :w, ''a\'':x'', ''q'', :z', ppColon, LexOn());
  AssertEquals('on names', 2, Length(On.Names));
  AssertEquals('on first', 'w', On.Names[0]);
  AssertEquals('on second', 'x', On.Names[1]);
  { SCS off: backslash escapes the quote, so the first literal runs past
    ':x' while ':z' survives. Same SQL, different translation. }
  Off := PgsqlTokenize('SELECT :w, ''a\'':x'', ''q'', :z', ppColon, LexOff());
  AssertEquals('off names', 2, Length(Off.Names));
  AssertEquals('off first', 'w', Off.Names[0]);
  AssertEquals('off second', 'z', Off.Names[1]);
end;

procedure TG4PlaceholderTests.TestMissingAndExtraBindings;
var
  T: TPgsqlTranslation;
begin
  T := PgsqlTokenize('SELECT :a, :b', ppColon, LexOn());
  PgsqlCheckBindings(T, 2);
  AssertRaises('missing', 'EPgsqlPlaceholderError',
    procedure
    begin
      PgsqlCheckBindings(T, 1);
    end);
  AssertRaises('extra', 'EPgsqlPlaceholderError',
    procedure
    begin
      PgsqlCheckBindings(T, 3);
    end);
end;

procedure TG4PlaceholderTests.TestMixedMarkersRejected;
var
  T: TPgsqlTranslation;
begin
  AssertRaises('mixed colon first', 'EPgsqlPlaceholderError',
    procedure
    begin
      T := PgsqlTokenize('SELECT :a, $1', ppColon, LexOn());
    end);
  AssertRaises('mixed native first', 'EPgsqlPlaceholderError',
    procedure
    begin
      T := PgsqlTokenize('SELECT $1, :a', ppColon, LexOn());
    end);
  { A '$1'-looking literal does not count as a native marker. }
  T := PgsqlTokenize('SELECT '':a'', $1', ppColon, LexOn());
  AssertEquals('quoted colon with native', 0, Length(T.Names));
  AssertEquals('native count', 1, T.NativeCount);
end;

procedure TG4PlaceholderTests.TestNativePassthrough;
var
  T: TPgsqlTranslation;
begin
  T := PgsqlTokenize('SELECT $1, $2', ppColon, LexOn());
  AssertEquals('rendered', 'SELECT $1, $2', T.Rendered);
  AssertEquals('no names', 0, Length(T.Names));
  AssertEquals('native count', 2, T.NativeCount);
  PgsqlCheckBindings(T, 0);
end;

procedure TG4PlaceholderTests.TestCastAssignSliceNotMarkers;
var
  T: TPgsqlTranslation;
begin
  T := PgsqlTokenize('SELECT x::int, y := 1, a[1:2] FROM t WHERE z = :v',
    ppColon, LexOn());
  AssertEquals('rendered',
    'SELECT x::int, y := 1, a[1:2] FROM t WHERE z = $1', T.Rendered);
  AssertEquals('one name', 1, Length(T.Names));
  AssertEquals('name', 'v', T.Names[0]);
end;

procedure TG4PlaceholderTests.TestWarmCacheIsolation;
var
  Cache: TPgsqlTranslationCache;
  A, B, C, D: TPgsqlTranslation;
begin
  Cache := TPgsqlTranslationCache.Create(8);
  try
    A := Cache.Get('SELECT :a, @b', ppColon, LexOn());
    AssertEquals('one entry', 1, Cache.Count());
    B := Cache.Get('SELECT :a, @b', ppColon, LexOn());
    AssertEquals('hit keeps count', 1, Cache.Count());
    AssertEquals('hit same render', A.Rendered, B.Rendered);
    AssertEquals('colon names', 1, Length(B.Names));
    { Same SQL under another pattern is a different entry. }
    C := Cache.Get('SELECT :a, @b', ppAt, LexOn());
    AssertEquals('two entries', 2, Cache.Count());
    AssertEquals('at render', 'SELECT :a, $1', C.Rendered);
    AssertEquals('at names', 1, Length(C.Names));
    AssertEquals('at name', 'b', C.Names[0]);
    { Same SQL and pattern under another lexical setting differs too. }
    D := Cache.Get('SELECT :a, @b', ppColon, LexOff());
    AssertEquals('three entries', 3, Cache.Count());
    AssertEquals('keys differ',
      True, PgsqlCacheKey('SELECT :a, @b', ppColon, LexOn()) <>
        PgsqlCacheKey('SELECT :a, @b', ppColon, LexOff()));
    AssertEquals('colon render', 'SELECT $1, @b', D.Rendered);
  finally
    Cache.Free();
  end;
end;

procedure TG4PlaceholderTests.TestTransactionControlClassifier;
var
  T: TPgsqlTranslation;
begin
  T := PgsqlTokenize('BEGIN', ppColon, LexOn());
  AssertEquals('begin', True, PgsqlIsTransactionControl(T));
  T := PgsqlTokenize('begin', ppColon, LexOn());
  AssertEquals('lower begin', True, PgsqlIsTransactionControl(T));
  T := PgsqlTokenize('START TRANSACTION', ppColon, LexOn());
  AssertEquals('start', True, PgsqlIsTransactionControl(T));
  T := PgsqlTokenize('COMMIT', ppColon, LexOn());
  AssertEquals('commit', True, PgsqlIsTransactionControl(T));
  T := PgsqlTokenize('END', ppColon, LexOn());
  AssertEquals('end', True, PgsqlIsTransactionControl(T));
  T := PgsqlTokenize('ABORT', ppColon, LexOn());
  AssertEquals('abort', True, PgsqlIsTransactionControl(T));
  T := PgsqlTokenize('ROLLBACK TO SAVEPOINT sp', ppColon, LexOn());
  AssertEquals('rollback to', True, PgsqlIsTransactionControl(T));
  T := PgsqlTokenize('SAVEPOINT sp', ppColon, LexOn());
  AssertEquals('savepoint', True, PgsqlIsTransactionControl(T));
  T := PgsqlTokenize('RELEASE sp', ppColon, LexOn());
  AssertEquals('release', True, PgsqlIsTransactionControl(T));
  T := PgsqlTokenize('-- settle' + #10 + 'COMMIT', ppColon, LexOn());
  AssertEquals('comment then commit', True, PgsqlIsTransactionControl(T));
  T := PgsqlTokenize('SELECT :a', ppColon, LexOn());
  AssertEquals('select not txn', False, PgsqlIsTransactionControl(T));
  T := PgsqlTokenize('SELECT ''BEGIN''', ppColon, LexOn());
  AssertEquals('quoted begin not txn', False, PgsqlIsTransactionControl(T));
  T := PgsqlTokenize('INSERT INTO t (a) VALUES (:a)', ppColon, LexOn());
  AssertEquals('insert not txn', False, PgsqlIsTransactionControl(T));
end;

procedure TG4PlaceholderTests.TestCommandCountAndRewrite;
var
  T: TPgsqlTranslation;
begin
  T := PgsqlTokenize('SELECT 1;', ppColon, LexOn());
  AssertEquals('trailing semi', 1, PgsqlCommandCount(T));
  T := PgsqlTokenize('SELECT 1; SELECT :a', ppColon, LexOn());
  AssertEquals('two commands', 2, PgsqlCommandCount(T));
  T := PgsqlTokenize('SELECT 1', ppColon, LexOn());
  AssertEquals('one command', 1, PgsqlCommandCount(T));
  T := PgsqlTokenize('', ppColon, LexOn());
  AssertEquals('empty zero', 0, PgsqlCommandCount(T));
  T := PgsqlTokenize('-- only a comment;', ppColon, LexOn());
  AssertEquals('comment zero', 0, PgsqlCommandCount(T));
  T := PgsqlTokenize('INSERT INTO t (a) VALUES (:a)', ppColon, LexOn());
  AssertEquals('insert rewrite', True, PgsqlIsRewriteCandidate(T));
  T := PgsqlTokenize('UPDATE t SET a = :a WHERE k = :k', ppColon, LexOn());
  AssertEquals('update rewrite', True, PgsqlIsRewriteCandidate(T));
  T := PgsqlTokenize('DELETE FROM t WHERE k = :k', ppColon, LexOn());
  AssertEquals('delete rewrite', True, PgsqlIsRewriteCandidate(T));
  T := PgsqlTokenize('SELECT :a', ppColon, LexOn());
  AssertEquals('select no rewrite', False, PgsqlIsRewriteCandidate(T));
  T := PgsqlTokenize('BEGIN', ppColon, LexOn());
  AssertEquals('begin no rewrite', False, PgsqlIsRewriteCandidate(T));
  T := PgsqlTokenize('INSERT INTO t (a) VALUES (:a); SELECT 1',
    ppColon, LexOn());
  AssertEquals('multi no rewrite', False, PgsqlIsRewriteCandidate(T));
end;

procedure TG4PlaceholderTests.TestTokenSpansCoverSource;
var
  T: TPgsqlTranslation;
  I, Cover: Int;
  SB: TStringBuilder;
  Found: Boolean;
begin
  T := PgsqlTokenize('SELECT :ab', ppColon, LexOn());
  SB := TStringBuilder.Create();
  try
    I := 0;
    while I < Length(T.Tokens) do
    begin
      SB.Append(Copy(T.Source, T.Tokens[I].Start, T.Tokens[I].Length));
      I := I + 1;
    end;
    AssertEquals('spans cover source', T.Source, SB.ToString());
  finally
    SB.Free();
  end;
  Cover := 0;
  Found := False;
  I := 0;
  while I < Length(T.Tokens) do
  begin
    if T.Tokens[I].Kind = tkPlaceholder then
    begin
      Found := True;
      AssertEquals('placeholder start', 7, T.Tokens[I].Start);
      AssertEquals('placeholder length', 3, T.Tokens[I].Length);
      AssertEquals('placeholder name', 'ab', T.Tokens[I].Name);
      AssertEquals('placeholder ordinal', 0, T.Tokens[I].Ordinal);
    end;
    Cover := Cover + T.Tokens[I].Length;
    I := I + 1;
  end;
  AssertEquals('placeholder seen', True, Found);
  AssertEquals('lengths sum', Length(T.Source), Cover);
end;

initialization
  RegisterTest(TG4PlaceholderTests);

end.
