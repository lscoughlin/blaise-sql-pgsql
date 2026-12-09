{ PostgreSQL wire driver — G9 session/cursor/driver tests
  (Pgsql.Test.Session).

  Scripted-transcript coverage (no live server): prepare-once through
  the session cache, RowDescription-before-first-Next (including empty
  results with columns), delayed server errors surfacing at fetch and
  Finish, Exec/Query mismatch, one-reader enforcement, stale-plan
  resubmit, bounded abandonment with reuse, large-field spooling,
  deadline expiry invalidating the session, inert owner cancel,
  BindCommand ordering/validation, native positional binds with typed
  NULLs, native transactions and stale handles.

  Live coverage (BLAISE_PGSQL_LIVE=1, same variables as the G7 live
  test) runs the card acceptance against PostgreSQL 18: two-row query,
  empty SELECT with columns, delayed error, DML count, mismatch,
  early close with reuse, first-row streaming, pin-through-reuse,
  positional native values, native transaction rollback, stale handle
  after close and owner-side cancel of a parked reader. }

unit Pgsql.Test.Session;

interface

uses
  SysUtils, StrUtils, Async.Fibers,
  blaise.testing,
  Sql.Client, Sql.Core, Sql.Driver, Sql.Types,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Oids,
  Pgsql.Proto.Results, Pgsql.Proto.Startup, Pgsql.Proto.Transport,
  Pgsql.Proto.Wire, Pgsql.Connection, Pgsql.Cursor, Pgsql.Extended,
  Pgsql.Placeholders, Pgsql.Session, Pgsql.Startup,
  Pgsql.Test.Harness, Pgsql.Transport,
  Sql.Pgsql;

type
  TSessionTests = class(TTestCase)
  published
    procedure TestTwoRowsStreamPrepareOnce;
    procedure TestEmptySelectWithColumns;
    procedure TestDelayedErrorAtFetchAndFinish;
    procedure TestExecQueryMismatch;
    procedure TestOneReaderEnforced;
    procedure TestStalePlanResubmits;
    procedure TestAbandonBoundedReusable;
    procedure TestLargeFieldSpooled;
    procedure TestDeadlineInvalidates;
    procedure TestRequestCancelInert;
    procedure TestBindCommandOrdering;
    procedure TestBindCommandValidation;
    procedure TestCheckTransactional;
    procedure TestNativeParams;
    procedure TestNativeCheckoutExecQuery;
    procedure TestNativeRejectsTxControl;
    procedure TestNativeTransaction;
    procedure TestNativeStaleAfterClose;
    procedure TestNativeTxOverload;
    procedure TestResetForReuse;
    procedure TestGenerationBump;
    procedure TestLiveDirectConnect;
    procedure TestLiveTwoRowQuery;
    procedure TestLiveEmptySelectWithColumns;
    procedure TestLiveDelayedError;
    procedure TestLiveDmlCount;
    procedure TestLiveMismatch;
    procedure TestLiveEarlyCloseReuse;
    procedure TestLivePinThroughReuse;
    procedure TestLiveNativePositional;
    procedure TestLiveNativeTxRollback;
    procedure TestLiveNativeStale;
    procedure TestLiveDeadlineTimeout;
    procedure TestLiveCancelParked;
  end;

implementation

{ --- scripted backend frames (test-local scaffolding) --- }

function NoOids: array of Int;
begin
  SetLength(Result, 0);
end;

function NoExtParams: array of TPgsqlExtendedParam;
begin
  SetLength(Result, 0);
end;

function TrustScript: string;
begin
  Result := PgsqlBuildAuthenticationOk() +
    PgsqlBuildParameterStatus('client_encoding', 'UTF8') +
    PgsqlBuildParameterStatus('server_version', '18.0') +
    PgsqlBuildBackendKeyData(1234, 5678) +
    PgsqlBuildReadyForQuery(PgsqlReadyIdle);
end;

function SParseComplete: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagParseComplete, '');
end;

function SParamDesc(const AOids: array of Int): string;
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

function SRowDescInt4(const AName: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(1);
    W.WriteCString(AName);
    W.WriteInt32BE(0);
    W.WriteInt16BE(0);
    W.WriteInt32BE(PgsqlOidInt4);
    W.WriteInt16BE(4);
    W.WriteInt32BE(-1);
    W.WriteInt16BE(1);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagRowDescription, W.ToBytes());
  finally
    W.Free();
  end;
end;

function SRowDescTwo: string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(2);
    W.WriteCString('a');
    W.WriteInt32BE(0);
    W.WriteInt16BE(0);
    W.WriteInt32BE(PgsqlOidInt4);
    W.WriteInt16BE(4);
    W.WriteInt32BE(-1);
    W.WriteInt16BE(1);
    W.WriteCString('b');
    W.WriteInt32BE(0);
    W.WriteInt16BE(0);
    W.WriteInt32BE(PgsqlOidText);
    W.WriteInt16BE(4);
    W.WriteInt32BE(-1);
    W.WriteInt16BE(1);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagRowDescription, W.ToBytes());
  finally
    W.Free();
  end;
end;

function SNoData: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagNoData, '');
end;

function SBindComplete: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagBindComplete, '');
end;

function SDataRowInt4(AValue: Int): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(1);
    W.WriteInt32BE(4);
    W.WriteInt32BE(AValue);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagDataRow, W.ToBytes());
  finally
    W.Free();
  end;
end;

function SDataRowText(const AValue: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(1);
    W.WriteInt32BE(Length(AValue));
    W.WriteBytes(AValue);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagDataRow, W.ToBytes());
  finally
    W.Free();
  end;
end;

function SDataRowIntText(AInt: Int; const AText: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(2);
    W.WriteInt32BE(4);
    W.WriteInt32BE(AInt);
    W.WriteInt32BE(Length(AText));
    W.WriteBytes(AText);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagDataRow, W.ToBytes());
  finally
    W.Free();
  end;
end;

function SCommand(const ATag: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteCString(ATag);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagCommandComplete, W.ToBytes());
  finally
    W.Free();
  end;
end;

function SError(const ASqlState, AMessage: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(PgsqlNoticeSeverity);
    W.WriteCString('ERROR');
    W.WriteByte(PgsqlNoticeCode);
    W.WriteCString(ASqlState);
    W.WriteByte(PgsqlNoticeMessage);
    W.WriteCString(AMessage);
    W.WriteByte(0);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagErrorResponse, W.ToBytes());
  finally
    W.Free();
  end;
end;

function SReady(AStatus: Byte): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(AStatus);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagReadyForQuery, W.ToBytes());
  finally
    W.Free();
  end;
end;

function ScriptParams: TPgsqlConnectionParams;
begin
  Result := PgsqlDefaultParams('u', 'd');
  Result.Host := '127.0.0.1';
  Result.Port := 55432;
  Result.ConnectTimeoutMs := 5000;
end;

function OpenScripted(const AScript: string; AChunk: Int;
  out S: TPgsqlSession; out T: TScriptedTransport;
  out Clock: TFakeClock): Boolean;
begin
  T := TScriptedTransport.Create(AScript, AChunk);
  Clock := TFakeClock.Create(1000);
  S := TPgsqlSession.Create(ScriptParams(), Clock);
  S.ConnectOver(T);
  Result := S.IsOpen();
end;

function CountTag(const AOutbox: string; ATag: Byte): Int;
var
  R: TPgsqlReader;
  Tag: Byte;
  Len, I: Int;
  Skip: string;
begin
  Result := 0;
  R := TPgsqlReader.Create();
  try
    R.Feed(AOutbox);
    { First message is the untagged StartupMessage: length word plus
      body, no tag byte. }
    if not R.TryReadInt32BE(Len) then
      Exit;
    I := 0;
    while I < Len - 4 do
    begin
      if not R.TryReadBytes(1, Skip) then
        Exit;
      I := I + 1;
    end;
    while not R.AtEnd() do
    begin
      if not R.TryReadByte(Tag) then
        Exit;
      if not R.TryReadInt32BE(Len) then
        Exit;
      if Tag = ATag then
        Result := Result + 1;
      I := 0;
      while I < Len - 4 do
      begin
        if not R.TryReadBytes(1, Skip) then
          Exit;
        I := I + 1;
      end;
    end;
  finally
    R.Free();
  end;
end;

function LiveEnabled: Boolean;
begin
  Result := GetEnvironmentVariable('BLAISE_PGSQL_LIVE') <> '';
end;

function LiveValue(const AName, ADefault: string): string;
begin
  Result := GetEnvironmentVariable(AName);
  if Result = '' then
    Result := ADefault;
end;

function Int4Bytes(AValue: Int): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(AValue);
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function LiveParams: TPgsqlConnectionParams;
var
  PortS: string;
begin
  Result.Host := LiveValue('BLAISE_PGSQL_HOST', '127.0.0.1');
  PortS := LiveValue('BLAISE_PGSQL_PORT', '55432');
  Result.Port := StrToIntDef(PortS, 55432);
  Result.User := LiveValue('BLAISE_PGSQL_USER', 'postgres');
  Result.Password := LiveValue('BLAISE_PGSQL_PASSWORD', 'postgres');
  Result.Database := LiveValue('BLAISE_PGSQL_DB', 'postgres');
  Result.SslMode := smPrefer;
  Result.ConnectTimeoutMs := 10000;
  Result.RequireChannelBinding := False;
end;

function LiveConnector: TPgsqlDriverConnector;
begin
  Result := TPgsqlDriverConnector.Create(LiveParams(), nil);
end;

{ --- scripted session/cursor tests --- }

procedure TSessionTests.TestTwoRowsStreamPrepareOnce;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  C1, C2: TPgsqlCursor;
  Cell: TPgsqlCell;
  FirstStmt: string;
  Script: string;
begin
  Script := TrustScript() +
    SParseComplete() + SParamDesc(NoOids()) + SRowDescInt4('n') +
    SBindComplete() + SRowDescInt4('n') +
    SDataRowInt4(1) + SDataRowInt4(2) +
    SCommand('SELECT 2') + SReady(PgsqlReadyIdle) +
    SBindComplete() + SRowDescInt4('n') +
    SDataRowInt4(1) + SDataRowInt4(2) +
    SCommand('SELECT 2') + SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 1, S, T, Clock));
  try
    AssertEquals('cache empty', 0, S.PrepareCount());
    C1 := TPgsqlCursor.Create(S, 'SELECT 1', NoOids(), NoExtParams(),
      True, PgsqlNoDeadline);
    try
      AssertEquals('cache hit', False, C1.LastCacheHit());
      FirstStmt := C1.LastStmtName();
      AssertEquals('has columns', True, C1.HasColumns());
      AssertEquals('one column', 1, C1.ColumnCount());
      AssertEquals('fetch 1', True, C1.Fetch());
      Cell := C1.Value(0);
      AssertEquals('not null', False, Cell.IsNull);
      AssertEquals('first row', Int4Bytes(1), Cell.Data);
      AssertEquals('fetch 2', True, C1.Fetch());
      Cell := C1.Value(0);
      AssertEquals('second row', Int4Bytes(2), Cell.Data);
      AssertEquals('fetch eof', False, C1.Fetch());
      C1.Finish();
      AssertEquals('tag rows', Int64(2), C1.Tag().Rows);
      AssertEquals('cache one', 1, S.PrepareCount());
    finally
      C1.Free();
    end;
    C2 := TPgsqlCursor.Create(S, 'SELECT 1', NoOids(), NoExtParams(),
      True, PgsqlNoDeadline);
    try
      AssertEquals('second hit', True, C2.LastCacheHit());
      AssertEquals('same stmt', FirstStmt, C2.LastStmtName());
      AssertEquals('fetch 1', True, C2.Fetch());
      C2.Finish();
    finally
      C2.Free();
    end;
    AssertEquals('one parse sent', 1, CountTag(T.Outbox, PgsqlTagParse));
    AssertEquals('no invalidate', True, S.IsOpen());
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestEmptySelectWithColumns;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlCursor;
  Script: string;
begin
  Script := TrustScript() +
    SParseComplete() + SParamDesc(NoOids()) + SRowDescInt4('a') +
    SBindComplete() + SRowDescInt4('a') +
    SCommand('SELECT 0') + SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 7, S, T, Clock));
  try
    C := TPgsqlCursor.Create(S, 'SELECT 1 WHERE 1 = 0', NoOids(),
      NoExtParams(), True, PgsqlNoDeadline);
    try
      AssertEquals('has columns', True, C.HasColumns());
      AssertEquals('one column', 1, C.ColumnCount());
      AssertEquals('no rows', False, C.Fetch());
      AssertEquals('still no rows', False, C.Fetch());
      C.Finish();
      AssertEquals('zero count', Int64(0), C.Tag().Rows);
    finally
      C.Free();
    end;
    AssertEquals('idle', True, S.ReadyStatus() = rsIdle);
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestDelayedErrorAtFetchAndFinish;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  C, D: TPgsqlCursor;
  Script: string;
begin
  Script := TrustScript() +
    SParseComplete() + SParamDesc(NoOids()) + SRowDescInt4('v') +
    SBindComplete() + SRowDescInt4('v') + SDataRowInt4(-10) +
    SError('22012', 'division by zero') + SReady(PgsqlReadyIdle) +
    SBindComplete() + SRowDescInt4('v') + SDataRowInt4(-10) +
    SError('22012', 'division by zero') + SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 3, S, T, Clock));
  try
    C := TPgsqlCursor.Create(S, 'SELECT 10/(x-2)', NoOids(),
      NoExtParams(), True, PgsqlNoDeadline);
    try
      AssertEquals('first row', True, C.Fetch());
      AssertEquals('row value', Int4Bytes(-10), C.Value(0).Data);
      AssertRaises('delayed error', 'EPgsqlServerError',
        procedure
        begin
          C.Fetch();
        end);
      AssertRaises('finish reports', 'EPgsqlServerError',
        procedure
        begin
          C.Finish();
        end);
    finally
      C.Free();
    end;
    AssertEquals('session usable', True, S.IsOpen());
    D := TPgsqlCursor.Create(S, 'SELECT 10/(x-2)', NoOids(),
      NoExtParams(), True, PgsqlNoDeadline);
    try
      AssertEquals('hit', True, D.LastCacheHit());
      D.Abort();
    finally
      D.Free();
    end;
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestExecQueryMismatch;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Bound: TSqlBoundCommand;
  Script: string;
  Cur: TSqlDriverCursor;
  Res: TSqlCommandResult;
begin
  Script := TrustScript() +
    SParseComplete() + SParamDesc(NoOids()) + SRowDescInt4('n') +
    SBindComplete() + SRowDescInt4('n') + SDataRowInt4(1) +
    SCommand('SELECT 1') + SReady(PgsqlReadyIdle) +
    SParseComplete() + SParamDesc(NoOids()) + SNoData() +
    SBindComplete() + SNoData() +
    SCommand('UPDATE 3') + SReady(PgsqlReadyIdle) +
    SBindComplete() + SNoData() +
    SCommand('UPDATE 3') + SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 5, S, T, Clock));
  try
    { The driver session owns the physical session: freeing DS frees S. }
    DS := TPgsqlDriverSession.Create(S);
    S := nil;
    try
      SetLength(Bound.Binds, 0);
      Bound.Sql := 'SELECT 1';
      Bound.Pattern := ColonPrefix;
      AssertRaises('exec rejects rows', 'ESqlBindingError',
        procedure
        var
          R: TSqlCommandResult;
        begin
          R := DS.Exec(Bound, SqlNoDeadline());
        end);
      Bound.Sql := 'UPDATE t SET a = 1';
      Cur := DS.OpenCursor(Bound, SqlNoDeadline());
      try
        AssertEquals('no columns', 0, Cur.ColumnCount());
        AssertEquals('eof', False, Cur.Fetch(SqlNoDeadline()));
        Cur.Finish(SqlNoDeadline());
      finally
        Cur.Free();
      end;
      Res := DS.Exec(Bound, SqlNoDeadline());
      AssertEquals('counted', True, Res.HasRowsAffected);
      AssertEquals('three rows', Int64(3), Res.RowsAffected);
    finally
      DS.Free();
    end;
  finally
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestOneReaderEnforced;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  C1: TPgsqlCursor;
  Script: string;
begin
  Script := TrustScript() +
    SParseComplete() + SParamDesc(NoOids()) + SRowDescInt4('n') +
    SBindComplete() + SRowDescInt4('n') +
    SDataRowInt4(1) + SDataRowInt4(2) +
    SCommand('SELECT 2') + SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 2, S, T, Clock));
  try
    C1 := TPgsqlCursor.Create(S, 'SELECT 1', NoOids(), NoExtParams(),
      True, PgsqlNoDeadline);
    try
      AssertEquals('fetch', True, C1.Fetch());
      AssertRaises('second reader rejected', 'EPgsqlConnectionError',
        procedure
        var
          C2: TPgsqlCursor;
        begin
          C2 := TPgsqlCursor.Create(S, 'SELECT 1', NoOids(),
            NoExtParams(), True, PgsqlNoDeadline);
          C2.Free();
        end);
      C1.Finish();
    finally
      C1.Free();
    end;
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestStalePlanResubmits;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  C1, C2: TPgsqlCursor;
  Script: string;
begin
  Script := TrustScript() +
    SParseComplete() + SParamDesc(NoOids()) + SRowDescInt4('n') +
    SBindComplete() + SRowDescInt4('n') + SDataRowInt4(1) +
    SCommand('SELECT 1') + SReady(PgsqlReadyIdle) +
    SError('42P01', 'relation does not exist') +
    SReady(PgsqlReadyIdle) +
    SParseComplete() + SParamDesc(NoOids()) + SRowDescInt4('n') +
    SBindComplete() + SRowDescInt4('n') + SDataRowInt4(1) +
    SCommand('SELECT 1') + SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 4, S, T, Clock));
  try
    C1 := TPgsqlCursor.Create(S, 'SELECT 1', NoOids(), NoExtParams(),
      True, PgsqlNoDeadline);
    try
      AssertEquals('fetch', True, C1.Fetch());
      C1.Finish();
    finally
      C1.Free();
    end;
    AssertEquals('cached', 1, S.PrepareCount());
    C2 := TPgsqlCursor.Create(S, 'SELECT 1', NoOids(), NoExtParams(),
      True, PgsqlNoDeadline);
    try
      AssertEquals('retried off the hit path', False, C2.LastCacheHit());
      AssertEquals('fetch', True, C2.Fetch());
      AssertEquals('row', Int4Bytes(1), C2.Value(0).Data);
      C2.Finish();
    finally
      C2.Free();
    end;
    AssertEquals('two parses sent', 2, CountTag(T.Outbox, PgsqlTagParse));
    AssertEquals('usable', True, S.IsOpen());
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestAbandonBoundedReusable;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  C1, C2: TPgsqlCursor;
  Gen: Int64;
  Script: string;
begin
  Script := TrustScript() +
    SParseComplete() + SParamDesc(NoOids()) + SRowDescInt4('n') +
    SBindComplete() + SRowDescInt4('n') +
    SDataRowInt4(1) + SDataRowInt4(2) +
    SDataRowInt4(3) + SCommand('SELECT 3') + SReady(PgsqlReadyIdle) +
    SBindComplete() + SRowDescInt4('n') + SDataRowInt4(9) +
    SCommand('SELECT 1') + SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 9, S, T, Clock));
  try
    Gen := S.Generation();
    C1 := TPgsqlCursor.Create(S, 'SELECT 1', NoOids(), NoExtParams(),
      True, PgsqlNoDeadline);
    try
      AssertEquals('fetch', True, C1.Fetch());
      C1.Finish();
      AssertEquals('tag rows', Int64(3), C1.Tag().Rows);
    finally
      C1.Free();
    end;
    AssertEquals('same generation', Gen, S.Generation());
    C2 := TPgsqlCursor.Create(S, 'SELECT 1', NoOids(), NoExtParams(),
      True, PgsqlNoDeadline);
    try
      AssertEquals('hit', True, C2.LastCacheHit());
      AssertEquals('fetch', True, C2.Fetch());
      AssertEquals('row', Int4Bytes(9), C2.Value(0).Data);
      C2.Finish();
    finally
      C2.Free();
    end;
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestLargeFieldSpooled;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlCursor;
  Big: string;
  Script: string;
  I: Int;
begin
  Big := '';
  I := 0;
  while I < 70000 do
  begin
    Big := Big + 'abcdefghij';
    I := I + 10;
  end;
  Script := TrustScript() +
    SParseComplete() + SParamDesc(NoOids()) + SRowDescTwo() +
    SBindComplete() + SRowDescTwo() + SDataRowIntText(7, Big) +
    SCommand('SELECT 1') + SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 11, S, T, Clock));
  try
    C := TPgsqlCursor.Create(S, 'SELECT x', NoOids(), NoExtParams(),
      True, PgsqlNoDeadline);
    try
      AssertEquals('two columns', 2, C.ColumnCount());
      AssertEquals('fetch', True, C.Fetch());
      AssertEquals('small cell', Int4Bytes(7), C.Value(0).Data);
      AssertEquals('big cell', Big, C.Value(1).Data);
      C.Finish();
    finally
      C.Free();
    end;
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestDeadlineInvalidates;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  Gen: Int64;
begin
  AssertEquals('open', True, OpenScripted(TrustScript(), 1, S, T, Clock));
  try
    Gen := S.Generation();
    { An already-expired deadline fails fast without touching the wire:
      the session stays usable. }
    AssertRaises('past deadline', 'EPgsqlTimeout',
      procedure
      var
        R: TPgsqlReader;
        M: TPgsqlOwnedMessage;
      begin
        R := TPgsqlReader.Create();
        try
          M := S.RecvFrame(R, 0, 'probe');
          M.Free();
        finally
          R.Free();
        end;
      end);
    AssertEquals('still open', True, S.IsOpen());
    AssertEquals('same generation', Gen, S.Generation());
    { A mid-read failure invalidates through the same path a mid-read
      timeout takes: bytes may be in flight, so race-free reuse can no
      longer be proved. The true timeout is proven live. }
    AssertRaises('mid-flight eof', 'EPgsqlTransportError',
      procedure
      var
        C: TPgsqlCursor;
      begin
        C := TPgsqlCursor.Create(S, 'SELECT 1', NoOids(), NoExtParams(),
          True, PgsqlNoDeadline);
        C.Free();
      end);
    AssertEquals('invalidated', False, S.IsOpen());
    AssertEquals('generation bumped', Gen + 1, S.Generation());
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestRequestCancelInert;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
begin
  AssertEquals('open', True, OpenScripted(TrustScript(), 1, S, T, Clock));
  try
    S.RequestCancel();
    AssertEquals('still open', True, S.IsOpen());
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

function NamedBind(const AName: string;
  const AValue: TSqlValue): TSqlBinding;
begin
  Result := SqlNamedBinding(AName, AValue);
end;

function PosBind(APosition: Int; const AValue: TSqlValue): TSqlBinding;
begin
  Result := SqlPositionalBinding(APosition, AValue);
end;

function OneBind(const AName: string; AInt: Int): array of TSqlBinding;
begin
  SetLength(Result, 1);
  Result[0] := NamedBind(AName, SqlInt64(AInt));
end;

procedure TSessionTests.TestBindCommandOrdering;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Bindings: array of TSqlBinding;
  Bound: TSqlBoundCommand;
begin
  AssertEquals('open', True, OpenScripted(TrustScript(), 1, S, T, Clock));
  try
    DS := TPgsqlDriverSession.Create(S);
    S := nil;
    try
      { Repeated name shares one slot; latest entry wins. }
      SetLength(Bindings, 3);
      Bindings[0] := NamedBind('a', SqlInt64(1));
      Bindings[1] := NamedBind('b', SqlInt64(2));
      Bindings[2] := NamedBind('a', SqlInt64(3));
      Bound := DS.BindCommand('SELECT :a, :b, :a', ColonPrefix, Bindings);
      AssertEquals('rendered', 'SELECT $1, $2, $1', Bound.Sql);
      AssertEquals('two slots', 2, Length(Bound.Binds));
      AssertEquals('latest wins', Int64(3), Bound.Binds[0].AsInt64());
      AssertEquals('second', Int64(2), Bound.Binds[1].AsInt64());
      { A position resolving to the same slot overrides by recency. }
      SetLength(Bindings, 2);
      Bindings[0] := NamedBind('a', SqlInt64(1));
      Bindings[1] := PosBind(0, SqlInt64(9));
      Bound := DS.BindCommand('SELECT :a', ColonPrefix, Bindings);
      AssertEquals('positional wins', Int64(9),
        Bound.Binds[0].AsInt64());
      { Pure positional SQL passes through unchanged. }
      SetLength(Bindings, 2);
      Bindings[0] := PosBind(1, SqlInt64(4));
      Bindings[1] := PosBind(2, SqlInt64(5));
      Bound := DS.BindCommand('SELECT $1, $2', ColonPrefix, Bindings);
      AssertEquals('unchanged', 'SELECT $1, $2', Bound.Sql);
      AssertEquals('two binds', 2, Length(Bound.Binds));
    finally
      DS.Free();
    end;
  finally
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestBindCommandValidation;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
begin
  AssertEquals('open', True, OpenScripted(TrustScript(), 1, S, T, Clock));
  try
    DS := TPgsqlDriverSession.Create(S);
    S := nil;
    try
      AssertRaises('missing value', 'ESqlBindingError',
        procedure
        var
          B: TSqlBoundCommand;
        begin
          B := DS.BindCommand('SELECT :a, :b', ColonPrefix,
            OneBind('a', 1));
        end);
      AssertRaises('unknown name', 'ESqlBindingError',
        procedure
        var
          B: TSqlBoundCommand;
        begin
          B := DS.BindCommand('SELECT :a', ColonPrefix,
            OneBind('zzz', 1));
        end);
      AssertRaises('position out of range', 'ESqlBindingError',
        procedure
        var
          Binds: array of TSqlBinding;
          B: TSqlBoundCommand;
        begin
          SetLength(Binds, 1);
          Binds[0] := PosBind(7, SqlInt64(1));
          B := DS.BindCommand('SELECT :a', ColonPrefix, Binds);
        end);
      AssertRaises('mixed markers', 'ESqlBindingError',
        procedure
        var
          B: TSqlBoundCommand;
        begin
          B := DS.BindCommand('SELECT :a, $1', ColonPrefix,
            OneBind('a', 1));
        end);
      AssertRaises('positional gap', 'ESqlBindingError',
        procedure
        var
          Binds: array of TSqlBinding;
          B: TSqlBoundCommand;
        begin
          SetLength(Binds, 1);
          Binds[0] := PosBind(2, SqlInt64(1));
          B := DS.BindCommand('SELECT $2', ColonPrefix, Binds);
        end);
    finally
      DS.Free();
    end;
  finally
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestCheckTransactional;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Bound: TSqlBoundCommand;
begin
  AssertEquals('open', True, OpenScripted(TrustScript(), 1, S, T, Clock));
  try
    DS := TPgsqlDriverSession.Create(S);
    S := nil;
    try
      SetLength(Bound.Binds, 0);
      Bound.Pattern := ColonPrefix;
      Bound.Sql := 'BEGIN';
      AssertRaises('begin rejected', 'ESqlBindingError',
        procedure
        begin
          DS.CheckTransactional(Bound, SqlNoDeadline());
        end);
      Bound.Sql := 'SELECT 1; SELECT 2';
      AssertRaises('multi rejected', 'ESqlBindingError',
        procedure
        begin
          DS.CheckTransactional(Bound, SqlNoDeadline());
        end);
      Bound.Sql := 'SELECT 1';
      DS.CheckTransactional(Bound, SqlNoDeadline());
      AssertEquals('plain passes', True, True);
    finally
      DS.Free();
    end;
  finally
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestNativeParams;
var
  Tr: TPgsqlTranslation;
  Args: array of TSqlValue;
  Bound: TPgsqlNativeBind;
begin
  Tr := PgsqlTokenize('SELECT $1, $1, $2', ppColon,
    PgsqlDefaultLexicalSettings());
  SetLength(Args, 2);
  Args[0] := SqlInt64(3);
  Args[1] := SqlNull(skInt64);
  Bound := PgsqlNativeParams(Tr, Args);
  AssertEquals('two oids', 2, Length(Bound.Oids));
  AssertEquals('int8', PgsqlOidInt8, Bound.Oids[0]);
  AssertEquals('null int8', PgsqlOidInt8, Bound.Oids[1]);
  AssertEquals('null bytes', True, Bound.Params[1].Value.IsNull);
  SetLength(Args, 1);
  Args[0] := SqlInt64(3);
  AssertRaises('missing arg', 'ESqlBindingError',
    procedure
    var
      B: TPgsqlNativeBind;
    begin
      B := PgsqlNativeParams(Tr, Args);
    end);
  SetLength(Args, 3);
  Args[2] := SqlInt64(9);
  AssertRaises('extra arg', 'ESqlBindingError',
    procedure
    var
      B: TPgsqlNativeBind;
    begin
      B := PgsqlNativeParams(Tr, Args);
    end);
end;

procedure TSessionTests.TestNativeCheckoutExecQuery;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Args: array of TSqlValue;
  Script: string;
  Cur: TSqlDriverCursor;
  Res: TSqlCommandResult;
  V: TSqlValue;
begin
  Script := TrustScript() +
    SParseComplete() + SParamDesc(NoOids()) + SNoData() +
    SBindComplete() + SNoData() +
    SCommand('INSERT 0 2') + SReady(PgsqlReadyIdle) +
    SParseComplete() + SRowDescInt4('n') +
    SBindComplete() + SRowDescInt4('n') + SDataRowInt4(7) +
    SCommand('SELECT 1') + SReady(PgsqlReadyIdle) +
    SBindComplete() + SRowDescInt4('n') + SDataRowInt4(7) +
    SCommand('SELECT 1') + SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 6, S, T, Clock));
  try
    DS := TPgsqlDriverSession.Create(S);
    S := nil;
    Conn := TPgConnection.Create(DS, ColonPrefix);
    try
      Native := PgNativeCommands(Conn);
      try
        SetLength(Args, 0);
        Res := Native.ExecNative(
          'INSERT INTO t VALUES (1), (2)', Args, SqlNoDeadline());
        AssertEquals('counted', True, Res.HasRowsAffected);
        AssertEquals('two', Int64(2), Res.RowsAffected);
        Cur := Native.QueryNative('SELECT 7 AS n', Args,
          SqlNoDeadline());
        try
          AssertEquals('one column', 1, Cur.ColumnCount());
          AssertEquals('fetch', True, Cur.Fetch(SqlNoDeadline()));
          V := Cur.Value(0);
          AssertEquals('seven', Int64(7), V.AsInt64());
          AssertEquals('eof', False, Cur.Fetch(SqlNoDeadline()));
          Cur.Finish(SqlNoDeadline());
        finally
          Cur.Free();
        end;
        { Exec over rows is rejected without consuming confusion. }
        AssertRaises('native exec rows', 'ESqlBindingError',
          procedure
          var
            R: TSqlCommandResult;
          begin
            R := Native.ExecNative('SELECT 7 AS n', Args,
              SqlNoDeadline());
          end);
      finally
        Native.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestNativeRejectsTxControl;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Args: array of TSqlValue;
  Before: Int;
begin
  AssertEquals('open', True, OpenScripted(TrustScript(), 1, S, T, Clock));
  try
    DS := TPgsqlDriverSession.Create(S);
    S := nil;
    Conn := TPgConnection.Create(DS, ColonPrefix);
    try
      Native := PgNativeCommands(Conn);
      try
        { The startup handshake is already in the outbox; the rejected
          statements must add nothing. }
        Before := Length(T.Outbox);
        SetLength(Args, 0);
        AssertRaises('begin rejected', 'ESqlBindingError',
          procedure
          var
            R: TSqlCommandResult;
          begin
            R := Native.ExecNative('BEGIN', Args, SqlNoDeadline());
          end);
        AssertRaises('multi rejected', 'ESqlBindingError',
          procedure
          var
            R: TSqlCommandResult;
          begin
            R := Native.ExecNative('SELECT 1; SELECT 2', Args,
              SqlNoDeadline());
          end);
        AssertEquals('no submission', Before, Length(T.Outbox));
      finally
        Native.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestNativeTransaction;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Args: array of TSqlValue;
  Script: string;
  Res: TSqlCommandResult;
begin
  Script := TrustScript() +
    SParseComplete() + SParamDesc(NoOids()) + SNoData() +
    SBindComplete() + SNoData() +
    SCommand('BEGIN') + SReady(PgsqlReadyInTx) +
    SParseComplete() + SParamDesc(NoOids()) + SNoData() +
    SBindComplete() + SNoData() +
    SCommand('INSERT 0 1') + SReady(PgsqlReadyInTx) +
    SParseComplete() + SParamDesc(NoOids()) + SNoData() +
    SBindComplete() + SNoData() +
    SCommand('ROLLBACK') + SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 8, S, T, Clock));
  try
    DS := TPgsqlDriverSession.Create(S);
    S := nil;
    Conn := TPgConnection.Create(DS, ColonPrefix);
    try
      Native := PgNativeCommands(Conn);
      try
        SetLength(Args, 0);
        AssertEquals('no tx', False, Native.TxActive());
        AssertRaises('rollback without tx', 'ESqlStateError',
          procedure
          begin
            Native.RollbackTx(SqlNoDeadline());
          end);
        Native.BeginTx(SqlNoDeadline());
        AssertEquals('tx active', True, Native.TxActive());
        AssertEquals('in tx', True,
          DS.InnerSession.ReadyStatus() = rsInTransaction);
        AssertRaises('double begin', 'ESqlStateError',
          procedure
          begin
            Native.BeginTx(SqlNoDeadline());
          end);
        Res := Native.ExecNative('INSERT INTO t VALUES (1)', Args,
          SqlNoDeadline());
        AssertEquals('one row', Int64(1), Res.RowsAffected);
        Native.RollbackTx(SqlNoDeadline());
        AssertEquals('tx closed', False, Native.TxActive());
        AssertEquals('idle', True,
          DS.InnerSession.ReadyStatus() = rsIdle);
      finally
        Native.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestNativeStaleAfterClose;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Args: array of TSqlValue;
begin
  AssertEquals('open', True, OpenScripted(TrustScript(), 1, S, T, Clock));
  try
    DS := TPgsqlDriverSession.Create(S);
    S := nil;
    Conn := TPgConnection.Create(DS, ColonPrefix);
    Native := PgNativeCommands(Conn);
    try
      Conn.Close();
      SetLength(Args, 0);
      AssertRaises('stale handle', 'ESqlStateError',
        procedure
        var
          R: TSqlCommandResult;
        begin
          R := Native.ExecNative('SELECT 1', Args, SqlNoDeadline());
        end);
    finally
      Native.Free();
      Conn.Free();
    end;
  finally
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

type
  TFakeTx = class(TSqlTransaction)
  private
    FGuard: TSqlLeaseGuard;
    FOwner: TSqlOwner;
  public
    constructor Create(AGuard: TSqlLeaseGuard; AOwner: TSqlOwner);
    { Full overload-group override (see Sql.Pgsql): each member spells
      `overload` for the vtable slot match; all raise. }
    function CreateCommandSet: TSqlCommandSet; overload; override;
    function CreateCommandSet(const ASavepointName: string): TSqlCommandSet;
      overload; override;
    function CreateCommandSet(const ASavepointName: string;
      const AOp: TSqlOperation): TSqlCommandSet; overload; override;
    function Prepare(const ASql: string): TSqlStatement; override;
    function PrepareBatch(const ASql: string): TBatchStatement;
      override;
    function Exec(const ASql: string; const AParams: array of TSqlParam;
      const AOp: TSqlOperation): TSqlCommandResult; override;
    function Query(const ASql: string; const AParams: array of TSqlParam;
      const AOp: TSqlOperation): TSqlRowSet; override;
    function GetNamedVariablePattern: TSqlNamedVariablePattern;
      override;
    function GetState: TSqlTxState; override;
    function Capability(
      AFactory: TSqlCapabilityFactory): TSqlCapability; override;
    procedure Commit(const AOp: TSqlOperation); override;
    procedure Rollback(const AOp: TSqlOperation); override;
    procedure Close; override;
  end;

constructor TFakeTx.Create(AGuard: TSqlLeaseGuard; AOwner: TSqlOwner);
begin
  inherited Create();
  FGuard := AGuard;
  FOwner := AOwner;
end;

function TFakeTx.CreateCommandSet: TSqlCommandSet;
begin
  raise ESqlNotImplemented.Create('fake', 'blaise-sql', 'fake', '', 0,
    sdUsable);
end;

function TFakeTx.CreateCommandSet(
  const ASavepointName: string): TSqlCommandSet;
begin
  raise ESqlNotImplemented.Create('fake', 'blaise-sql', 'fake', '', 0,
    sdUsable);
end;

function TFakeTx.CreateCommandSet(const ASavepointName: string;
  const AOp: TSqlOperation): TSqlCommandSet;
begin
  raise ESqlNotImplemented.Create('fake', 'blaise-sql', 'fake', '', 0,
    sdUsable);
end;

function TFakeTx.Prepare(const ASql: string): TSqlStatement;
begin
  raise ESqlNotImplemented.Create('fake', 'blaise-sql', 'fake', '', 0,
    sdUsable);
end;

function TFakeTx.PrepareBatch(const ASql: string): TBatchStatement;
begin
  raise ESqlNotImplemented.Create('fake', 'blaise-sql', 'fake', '', 0,
    sdUsable);
end;

function TFakeTx.Exec(const ASql: string;
  const AParams: array of TSqlParam;
  const AOp: TSqlOperation): TSqlCommandResult;
begin
  raise ESqlNotImplemented.Create('fake', 'blaise-sql', 'fake', '', 0,
    sdUsable);
end;

function TFakeTx.Query(const ASql: string;
  const AParams: array of TSqlParam;
  const AOp: TSqlOperation): TSqlRowSet;
begin
  raise ESqlNotImplemented.Create('fake', 'blaise-sql', 'fake', '', 0,
    sdUsable);
end;

function TFakeTx.GetNamedVariablePattern: TSqlNamedVariablePattern;
begin
  Result := ColonPrefix;
end;

function TFakeTx.GetState: TSqlTxState;
begin
  Result := stActive;
end;

function TFakeTx.Capability(
  AFactory: TSqlCapabilityFactory): TSqlCapability;
begin
  if AFactory = nil then
    raise ESqlBindingError.Create('nil factory', 'blaise-sql',
      'capability', '', 0, sdUsable);
  Result := AFactory.CreateCapability(FGuard);
end;

procedure TFakeTx.Commit(const AOp: TSqlOperation);
begin
end;

procedure TFakeTx.Rollback(const AOp: TSqlOperation);
begin
end;

procedure TFakeTx.Close;
begin
  FGuard.Revoke();
end;

procedure TSessionTests.TestNativeTxOverload;
var
  Guard: TSqlLeaseGuard;
  Owner: TSqlOwner;
  Tx: TFakeTx;
  Native: TPgNativeCommands;
  Args: array of TSqlValue;
begin
  Owner := TSqlOwner.Create(NextOwnerId());
  Guard := TSqlLeaseGuard.Create(7, Owner.Id);
  Tx := TFakeTx.Create(Guard, Owner);
  try
    Native := PgNativeCommands(Tx);
    try
      SetLength(Args, 0);
      { No live core transaction exists before card T1: acquisition
        binds the guard, but use names the missing session. }
      AssertRaises('no session yet', 'ESqlStateError',
        procedure
        var
          R: TSqlCommandResult;
        begin
          R := Native.ExecNative('SELECT 1', Args, SqlNoDeadline());
        end);
    finally
      Native.Free();
    end;
    Tx.Close();
    AssertRaises('stale after close', 'ESqlStateError',
      procedure
      var
        N: TPgNativeCommands;
        Args: array of TSqlValue;
        R: TSqlCommandResult;
      begin
        N := PgNativeCommands(Tx);
        try
          SetLength(Args, 0);
          R := N.ExecNative('SELECT 1', Args, SqlNoDeadline());
        finally
          N.Free();
        end;
      end);
  finally
    Tx.Free();
    Guard.Free();
    Owner.Free();
  end;
end;

procedure TSessionTests.TestResetForReuse;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  C: TPgsqlCursor;
  Script: string;
begin
  { Reset now restores the baseline over the wire (card Z2 over the
    G10 pump): each clean reset consumes one DISCARD ALL reply. The
    reset under an active execution still raises before sending. }
  Script := TrustScript() +
    SCommand('DISCARD ALL') + SReady(PgsqlReadyIdle) +
    SParseComplete() + SParamDesc(NoOids()) + SRowDescInt4('n') +
    SBindComplete() + SRowDescInt4('n') + SDataRowInt4(1) +
    SCommand('SELECT 1') + SReady(PgsqlReadyIdle) +
    SCommand('DISCARD ALL') + SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 2, S, T, Clock));
  try
    DS := TPgsqlDriverSession.Create(S);
    S := nil;
    try
      DS.ResetForReuse(SqlNoDeadline());
      AssertEquals('clean reset', True, True);
      C := TPgsqlCursor.Create(DS.InnerSession, 'SELECT 1', NoOids(),
        NoExtParams(), True, PgsqlNoDeadline);
      try
        AssertRaises('reset with active execution', 'ESqlStateError',
          procedure
          begin
            DS.ResetForReuse(SqlNoDeadline());
          end);
      finally
        C.Free();
      end;
      DS.ResetForReuse(SqlNoDeadline());
      AssertEquals('reset again', True, True);
    finally
      DS.Free();
    end;
  finally
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TSessionTests.TestGenerationBump;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  T2: TScriptedTransport;
  G1: Int64;
begin
  AssertEquals('open', True, OpenScripted(TrustScript(), 1, S, T, Clock));
  try
    G1 := S.Generation();
    AssertEquals('one backend', Int64(1), G1);
    AssertEquals('no stmts', 0, S.PrepareCount());
    S.Invalidate();
    AssertEquals('bumped', G1 + 1, S.Generation());
    T2 := TScriptedTransport.Create(TrustScript(), 1);
    try
      S.ConnectOver(T2);
      AssertEquals('reopen bumps', G1 + 2, S.Generation());
      AssertEquals('cache clear', 0, S.PrepareCount());
    finally
      T2.Free();
    end;
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

{ --- live acceptance (BLAISE_PGSQL_LIVE=1, docker postgres:18) --- }

function NoSqlParams: array of TSqlParam;
begin
  SetLength(Result, 0);
end;

procedure TSessionTests.TestLiveDirectConnect;
var
  Connector: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  V: Int64;
  Res: TSqlCommandResult;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := SqlConnect(Connector, SqlNoDeadline());
    try
      Res := Conn.Exec('CREATE TEMP TABLE g9d (n int)',
        NoSqlParams(), SqlNoDeadline());
      AssertEquals('ddl uncounted', False, Res.HasRowsAffected);
      Res := Conn.Exec('INSERT INTO g9d VALUES (1), (2)',
        NoSqlParams(), SqlNoDeadline());
      AssertEquals('two rows', Int64(2), Res.RowsAffected);
      RS := Conn.Query('SELECT n FROM g9d ORDER BY n',
        NoSqlParams(), SqlNoDeadline());
      try
        E := RS.GetEnumerator();
        try
          AssertEquals('row 1', True, E.MoveNext());
          R := E.GetCurrent();
          AssertEquals('one', True, R.ReadInt64(0, V));
          AssertEquals('value 1', Int64(1), V);
          AssertEquals('row 2', True, E.MoveNext());
          R.Free();
          AssertEquals('eof', False, E.MoveNext());
        finally
          E.Free();
        end;
      finally
        RS.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TSessionTests.TestLiveTwoRowQuery;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  RS: TSqlRowSet;
  Cols: TSqlColumnArray;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  V: Int64;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      RS := Conn.Query('SELECT generate_series(1,2) AS n',
        NoSqlParams(), SqlNoDeadline());
      try
        Cols := RS.Columns;
        AssertEquals('one column', 1, Length(Cols));
        AssertEquals('name', 'n', Cols[0].Name);
        AssertEquals('kind', True, Cols[0].SqlKind = skInt64);
        AssertEquals('native', 'int4', Cols[0].NativeType);
        AssertEquals('count matches', 1, RS.ColumnCount());
        E := RS.GetEnumerator();
        try
          AssertEquals('row 1', True, E.MoveNext());
          R := E.GetCurrent();
          AssertEquals('read', True, R.ReadInt64(0, V));
          AssertEquals('first', Int64(1), V);
          AssertEquals('first kept', True, R.ReadInt64(0, V));
          R.Free();
          AssertEquals('row 2', True, E.MoveNext());
          R := E.GetCurrent();
          AssertEquals('read 2', True, R.ReadInt64('n', V));
          AssertEquals('second', Int64(2), V);
          R.Free();
          AssertEquals('eof', False, E.MoveNext());
        finally
          E.Free();
        end;
      finally
        RS.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TSessionTests.TestLiveEmptySelectWithColumns;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      RS := Conn.Query('SELECT 1 AS a WHERE 1 = 0', NoSqlParams(),
        SqlNoDeadline());
      try
        AssertEquals('columns before fetch', 1, RS.ColumnCount());
        AssertEquals('name', 'a', RS.Column(0).Name);
        E := RS.GetEnumerator();
        try
          AssertEquals('no rows', False, E.MoveNext());
        finally
          E.Free();
        end;
      finally
        RS.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TSessionTests.TestLiveDelayedError;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  V: Int64;
  Got: Boolean;
  State: string;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      RS := Conn.Query(
        'SELECT 10/(x-2) AS v FROM (VALUES (1),(2),(3)) AS t(x)',
        NoSqlParams(), SqlNoDeadline());
      try
        E := RS.GetEnumerator();
        try
          AssertEquals('first row', True, E.MoveNext());
          R := E.GetCurrent();
          AssertEquals('read', True, R.ReadInt64(0, V));
          AssertEquals('minus ten', Int64(-10), V);
          R.Free();
          Got := False;
          State := '';
          try
            E.MoveNext();
          except
            on Er: ESqlError do
            begin
              Got := True;
              State := Er.SqlState;
            end;
          end;
          AssertEquals('delayed error', True, Got);
          AssertEquals('division by zero', '22012', State);
        finally
          E.Free();
        end;
      finally
        RS.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TSessionTests.TestLiveDmlCount;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  Res: TSqlCommandResult;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      Res := Conn.Exec('CREATE TEMP TABLE g9c (n int)',
        NoSqlParams(), SqlNoDeadline());
      AssertEquals('ddl uncounted', False, Res.HasRowsAffected);
      Res := Conn.Exec('INSERT INTO g9c VALUES (1), (2), (3)',
        NoSqlParams(), SqlNoDeadline());
      AssertEquals('counted', True, Res.HasRowsAffected);
      AssertEquals('three', Int64(3), Res.RowsAffected);
      Res := Conn.Exec('DELETE FROM g9c WHERE n > 10',
        NoSqlParams(), SqlNoDeadline());
      AssertEquals('zero counted', True, Res.HasRowsAffected);
      AssertEquals('zero', Int64(0), Res.RowsAffected);
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TSessionTests.TestLiveMismatch;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      AssertRaises('exec rows', 'ESqlBindingError',
        procedure
        var
          R: TSqlCommandResult;
        begin
          R := Conn.Exec('SELECT 1', NoSqlParams(), SqlNoDeadline());
        end);
      RS := Conn.Query('CREATE TEMP TABLE g9m (n int)',
        NoSqlParams(), SqlNoDeadline());
      try
        AssertEquals('empty set', 0, RS.ColumnCount());
        E := RS.GetEnumerator();
        try
          AssertEquals('no rows', False, E.MoveNext());
        finally
          E.Free();
        end;
      finally
        RS.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TSessionTests.TestLiveEarlyCloseReuse;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  V, Total: Int64;
  Count: Int;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      RS := Conn.Query('SELECT generate_series(1,100000) AS n',
        NoSqlParams(), SqlNoDeadline());
      try
        E := RS.GetEnumerator();
        try
          AssertEquals('first row', True, E.MoveNext());
          R := E.GetCurrent();
          AssertEquals('read', True, R.ReadInt64(0, V));
          AssertEquals('first is one', Int64(1), V);
          R.Free();
        finally
          E.Free();
        end;
      finally
        RS.Close();
        RS.Free();
      end;
      { Early close abandoned the rest; the session is reusable. }
      RS := Conn.Query('SELECT generate_series(1,100000) AS n',
        NoSqlParams(), SqlNoDeadline());
      try
        E := RS.GetEnumerator();
        try
          Count := 0;
          Total := 0;
          while E.MoveNext() do
          begin
            R := E.GetCurrent();
            if R.ReadInt64(0, V) then
              Total := Total + V;
            Count := Count + 1;
            R.Free();
          end;
          AssertEquals('all rows', 100000, Count);
          AssertEquals('sum', Int64(5000050000), Total);
        finally
          E.Free();
        end;
      finally
        RS.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TSessionTests.TestLivePinThroughReuse;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  R, R2: TSqlRow;
  V: Int64;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      RS := Conn.Query('SELECT 7 AS n', NoSqlParams(),
        SqlNoDeadline());
      try
        E := RS.GetEnumerator();
        try
          AssertEquals('row', True, E.MoveNext());
          R := E.GetCurrent();
          AssertEquals('read', True, R.ReadInt64(0, V));
          AssertEquals('seven', Int64(7), V);
        finally
          E.Free();
        end;
      finally
        RS.Close();
        RS.Free();
      end;
      { Reuse the session, then reread the retained row. }
      RS := Conn.Query('SELECT 1 AS m', NoSqlParams(),
        SqlNoDeadline());
      try
        E := RS.GetEnumerator();
        try
          AssertEquals('row', True, E.MoveNext());
          R2 := E.GetCurrent();
          R2.Free();
        finally
          E.Free();
        end;
      finally
        RS.Free();
      end;
      AssertEquals('pinned', True, R.ReadInt64(0, V));
      AssertEquals('still seven', Int64(7), V);
      R.Free();
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TSessionTests.TestLiveNativePositional;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Args: array of TSqlValue;
  Cur: TSqlDriverCursor;
  V: TSqlValue;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      Native := PgNativeCommands(Conn);
      try
        SetLength(Args, 2);
        Args[0] := SqlInt64(3);
        Args[1] := SqlInt64(4);
        Cur := Native.QueryNative(
          'SELECT $1::int + $2::int AS s, $1::int AS r', Args,
          SqlNoDeadline());
        try
          AssertEquals('two columns', 2, Cur.ColumnCount());
          AssertEquals('fetch', True, Cur.Fetch(SqlNoDeadline()));
          V := Cur.Value(0);
          AssertEquals('sum', Int64(7), V.AsInt64());
          V := Cur.Value(1);
          AssertEquals('repeated', Int64(3), V.AsInt64());
          AssertEquals('args intact', Int64(3), Args[0].AsInt64());
          AssertEquals('eof', False, Cur.Fetch(SqlNoDeadline()));
          Cur.Finish(SqlNoDeadline());
        finally
          Cur.Free();
        end;
        SetLength(Args, 1);
        Args[0] := SqlNull(skInt64);
        Cur := Native.QueryNative('SELECT $1::int AS n', Args,
          SqlNoDeadline());
        try
          AssertEquals('fetch null', True, Cur.Fetch(SqlNoDeadline()));
          V := Cur.Value(0);
          AssertEquals('null', True, V.IsNull);
          AssertEquals('null kind', True, V.SqlKind = skInt64);
          Cur.Finish(SqlNoDeadline());
        finally
          Cur.Free();
        end;
      finally
        Native.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TSessionTests.TestLiveNativeTxRollback;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Args: array of TSqlValue;
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  Count: Int;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      Conn.Exec('CREATE TEMP TABLE g9t (n int)', NoSqlParams(),
        SqlNoDeadline());
      Native := PgNativeCommands(Conn);
      try
        SetLength(Args, 0);
        Native.BeginTx(SqlNoDeadline());
        Native.ExecNative('INSERT INTO g9t VALUES (1)', Args,
          SqlNoDeadline());
        Native.RollbackTx(SqlNoDeadline());
        RS := Conn.Query('SELECT n FROM g9t', NoSqlParams(),
          SqlNoDeadline());
        try
          E := RS.GetEnumerator();
          try
            Count := 0;
            while E.MoveNext() do
              Count := Count + 1;
            AssertEquals('rolled back', 0, Count);
          finally
            E.Free();
          end;
        finally
          RS.Free();
        end;
      finally
        Native.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TSessionTests.TestLiveNativeStale;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Args: array of TSqlValue;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    Native := PgNativeCommands(Conn);
    try
      Conn.Close();
      SetLength(Args, 0);
      AssertRaises('stale handle', 'ESqlStateError',
        procedure
        var
          R: TSqlCommandResult;
        begin
          R := Native.ExecNative('SELECT 1', Args, SqlNoDeadline());
        end);
    finally
      Native.Free();
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TSessionTests.TestLiveDeadlineTimeout;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  Op: TSqlOperation;
  RS: TSqlRowSet;
  Got: Boolean;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      Op.HasDeadline := True;
      Op.DeadlineNs := MonotonicNowNs() + 500000000;
      Got := False;
      try
        RS := Conn.Query('SELECT pg_sleep(2)', NoSqlParams(), Op);
        RS.Free();
      except
        on Er: ESqlTimeoutError do
          Got := True;
      end;
      AssertEquals('deadline fires', True, Got);
      AssertEquals('session retired', False,
        Conn.DriverSession().InnerSession.IsOpen());
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

var
  GCancelConn: TPgConnection;
  GCancelSeen: string;

procedure GCancelQueryFiber(AArg: Pointer);
var
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
begin
  try
    RS := GCancelConn.Query('SELECT pg_sleep(2)', NoSqlParams(),
      SqlNoDeadline());
    try
      E := RS.GetEnumerator();
      try
        if E.MoveNext() then
          GCancelSeen := 'completed'
        else
          GCancelSeen := 'eof';
      finally
        E.Free();
      end;
    finally
      RS.Free();
    end;
  except
    on Er: EFiberCancelled do
      GCancelSeen := 'cancelled';
    on Er: Exception do
      GCancelSeen := 'other';
  end;
end;

procedure GCancelFireFiber(AArg: Pointer);
var
  I: Int;
begin
  I := 0;
  while (I < 30) and (GCancelSeen = '') do
  begin
    FiberSleep(100);
    GCancelConn.DriverSession().InnerSession.RequestCancel();
    I := I + 1;
  end;
end;

procedure TSessionTests.TestLiveCancelParked;
var
  Connector: TPgsqlDriverConnector;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    GCancelConn := PgConnect(Connector, SqlNoDeadline());
    try
      GCancelSeen := '';
      SpawnFiber(@GCancelQueryFiber, nil);
      SpawnFiber(@GCancelFireFiber, nil);
      RunScheduler();
      AssertEquals('parked reader cancelled', 'cancelled', GCancelSeen);
      AssertEquals('session retired', False,
        GCancelConn.DriverSession().InnerSession.IsOpen());
    finally
      GCancelConn.Free();
      GCancelConn := nil;
      ResetScheduler();
    end;
  finally
    Connector.Free();
  end;
end;

initialization
  RegisterTest(TSessionTests);

end.
