{ PostgreSQL wire driver — G11 cancellation tests (Pgsql.Cancel).

  Scripted coverage (no live server): CancelRequest byte goldens and
  identity validation, send-over-separate-connection with close-only
  completion, the reuse gate orderings (including separately delayed
  cancel and original completions), exactly-once enforcement, the
  EFiberCancelled-vs-timeout distinction, and a scripted 57014 victim.
  The live lane cancels a lock-blocked query on a real PostgreSQL
  server when BLAISE_PGSQL_LIVE=1: the victim surfaces 57014, reaches
  ReadyForQuery, rolls back out of the failed transaction and reuses
  the same session — with no second execution and no late cancel
  reaching the later operation. }

unit Pgsql.Test.Cancel;

interface

uses
  SysUtils,
  Async.Fibers,
  blaise.testing,
  Pgsql.Proto.IO,
  Pgsql.Proto.Messages,
  Pgsql.Proto.Wire,
  Pgsql.Proto.Results,
  Pgsql.Proto.Transport,
  Pgsql.Proto.Startup,
  Pgsql.Transport,
  Pgsql.Startup,
  Pgsql.Transactions,
  Pgsql.Cancel,
  Pgsql.Test.Harness;

type
  TCancelTests = class(TTestCase)
  published
    procedure TestCancelBytesGolden;
    procedure TestCancelBytesRefuseUnknownIdentity;
    procedure TestSendCancelCloses;
    procedure TestSendCancelWriteFails;
    procedure TestGateFresh;
    procedure TestGateOrderings;
    procedure TestGateOriginalFirst;
    procedure TestGateTainted;
    procedure TestGateExactlyOnce;
    procedure TestGateMisuse;
    procedure TestIsFiberCancel;
    procedure TestScriptedVictim57014;
    procedure TestOutboxExactness;
    procedure TestLiveCancelBlockedQuery;
  end;

implementation

function LiveOn: Boolean;
begin
  Result := GetEnvironmentVariable('BLAISE_PGSQL_LIVE') <> '';
end;

function LiveEnv(const AName, ADefault: string): string;
var
  V: string;
begin
  V := GetEnvironmentVariable(AName);
  if V = '' then
    Result := ADefault
  else
    Result := V;
end;

function LiveParams: TPgsqlConnectionParams;
begin
  Result := PgsqlDefaultParams(LiveEnv('BLAISE_PGSQL_USER', 'postgres'),
    LiveEnv('BLAISE_PGSQL_DB', 'postgres'));
  Result.Host := LiveEnv('BLAISE_PGSQL_HOST', '127.0.0.1');
  Result.Port := StrToIntDef(LiveEnv('BLAISE_PGSQL_PORT', '55432'), 55432);
  Result.Password := LiveEnv('BLAISE_PGSQL_PASSWORD', 'postgres');
  Result.SslMode := smDisable;
  Result.ConnectTimeoutMs := 5000;
end;

{ Absolute deadline for the caller-owned transport calls below (the
  transport contract takes absolute deadlines; dial and RequestCancel
  take relative timeouts instead). }
function Dl(AClock: TPgsqlSystemClock; ATimeoutMs: Int64): Int64;
begin
  Result := AClock.NowMs() + ATimeoutMs;
end;

function CancelErrorResponse: string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(83);
    W.WriteCString('ERROR');
    W.WriteByte(67);
    W.WriteCString('57014');
    W.WriteByte(77);
    W.WriteCString('canceling statement due to user request');
    W.WriteByte(0);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagErrorResponse, W.ToBytes());
  finally
    W.Free();
  end;
end;

procedure TCancelTests.TestCancelBytesGolden;
var
  R: TPgsqlReader;
  Total, Code, Pid, Secret: Int;
begin
  R := TPgsqlReader.Create();
  try
    R.Feed(PgsqlCancelBytes(1234, 5678));
    AssertEquals('total readable', True, R.TryReadInt32BE(Total));
    AssertEquals('total length', 16, Total);
    AssertEquals('magic readable', True, R.TryReadInt32BE(Code));
    AssertEquals('cancel magic', PgsqlCancelRequestCode, Code);
    AssertEquals('pid readable', True, R.TryReadInt32BE(Pid));
    AssertEquals('pid', 1234, Pid);
    AssertEquals('secret readable', True, R.TryReadInt32BE(Secret));
    AssertEquals('secret', 5678, Secret);
    AssertEquals('exact bytes', True, R.AtEnd());
  finally
    R.Free();
  end;
end;

procedure TCancelTests.TestCancelBytesRefuseUnknownIdentity;
begin
  AssertRaises('pid zero refused', 'EPgsqlCancelError',
    procedure
    begin
      PgsqlCancelBytes(0, 99);
    end);
end;

procedure TCancelTests.TestSendCancelCloses;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
begin
  T := TScriptedTransport.Create('XX', 64);
  Clock := TFakeClock.Create(0);
  try
    PgsqlSendCancel(T, 1234, 5678, PgsqlNoDeadline);
    AssertEquals('exactly the request', PgsqlBuildCancelRequest(1234, 5678),
      T.Outbox);
    AssertEquals('closed, not read', True, T.IsClosed());
    AssertEquals('no read issued', 2, T.InboundRemaining);
  finally
    Clock.Free();
    T.Free();
  end;
end;

procedure TCancelTests.TestSendCancelWriteFails;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
begin
  T := TScriptedTransport.Create('', 64);
  Clock := TFakeClock.Create(0);
  try
    T.Close();
    AssertRaises('failed write', 'EPgsqlCancelError',
      procedure
      begin
        PgsqlSendCancel(T, 1, 2, PgsqlNoDeadline);
      end);
  finally
    Clock.Free();
    T.Free();
  end;
end;

procedure TCancelTests.TestGateFresh;
var
  G: TPgsqlCancelGate;
begin
  G := TPgsqlCancelGate.Create();
  try
    AssertEquals('fresh gate reusable', True,
      G.Verdict() = rvReusable);
  finally
    G.Free();
  end;
end;

procedure TCancelTests.TestGateOrderings;
var
  G: TPgsqlCancelGate;
begin
  G := TPgsqlCancelGate.Create();
  try
    G.NoteOperationStarted();
    AssertEquals('in flight retires', True,
      G.Verdict() = rvRetire);
    G.NoteCancelRequested();
    AssertEquals('requested retires', True,
      G.Verdict() = rvRetire);
    G.NoteOriginalComplete(True);
    AssertEquals('original alone still retires', True,
      G.Verdict() = rvRetire);
    G.NoteCancelComplete();
    AssertEquals('both completions reusable', True,
      G.Verdict() = rvReusable);
    { A new operation re-arms the per-op flags. }
    G.NoteOperationStarted();
    AssertEquals('next op in flight retires', True,
      G.Verdict() = rvRetire);
    G.NoteOriginalComplete(True);
    AssertEquals('next op reusable', True,
      G.Verdict() = rvReusable);
  finally
    G.Free();
  end;
end;

procedure TCancelTests.TestGateOriginalFirst;
var
  G: TPgsqlCancelGate;
begin
  G := TPgsqlCancelGate.Create();
  try
    { Original completes before the cancel goes out (the cancel then
      races an idle session and is a no-op server-side): the gate still
      demands the cancel completion before reuse. }
    G.NoteOperationStarted();
    G.NoteOriginalComplete(True);
    AssertEquals('no cancel reusable', True,
      G.Verdict() = rvReusable);
    G.NoteCancelRequested();
    AssertEquals('late cancel retires', True,
      G.Verdict() = rvRetire);
    G.NoteCancelComplete();
    AssertEquals('late cancel drained reusable', True,
      G.Verdict() = rvReusable);
  finally
    G.Free();
  end;
end;

procedure TCancelTests.TestGateTainted;
var
  G: TPgsqlCancelGate;
begin
  G := TPgsqlCancelGate.Create();
  try
    G.NoteOperationStarted();
    G.NoteCancelRequested();
    G.NoteCancelComplete();
    G.NoteOriginalComplete(False);
    AssertEquals('unhealthy original retires', True,
      G.Verdict() = rvRetire);
    G.Reset();
    AssertEquals('reset clears', True, G.Verdict() = rvReusable);
    G.NoteOperationStarted();
    G.NoteOriginalComplete(True);
    G.NoteTainted('unknown commit after lost ACK');
    AssertEquals('taint retires', True, G.Verdict() = rvRetire);
    AssertEquals('reason kept', 'unknown commit after lost ACK',
      G.TaintReason());
    G.Reset();
    AssertEquals('taint cleared', False, G.Tainted());
  finally
    G.Free();
  end;
end;

procedure TCancelTests.TestGateExactlyOnce;
var
  G: TPgsqlCancelGate;
begin
  G := TPgsqlCancelGate.Create();
  try
    G.NoteOperationStarted();
    G.NoteCancelRequested();
    AssertRaises('second cancel raises', 'EPgsqlCancelError',
      procedure
      begin
        G.NoteCancelRequested();
      end);
    AssertRaises('second start raises', 'EPgsqlCancelError',
      procedure
      begin
        G.NoteOperationStarted();
      end);
    AssertRaises('double original raises', 'EPgsqlCancelError',
      procedure
      begin
        G.NoteOriginalComplete(True);
        G.NoteOriginalComplete(True);
      end);
  finally
    G.Free();
  end;
end;

procedure TCancelTests.TestGateMisuse;
var
  G: TPgsqlCancelGate;
begin
  G := TPgsqlCancelGate.Create();
  try
    AssertRaises('cancel without op', 'EPgsqlCancelError',
      procedure
      begin
        G.NoteCancelRequested();
      end);
    AssertRaises('complete without op', 'EPgsqlCancelError',
      procedure
      begin
        G.NoteCancelComplete();
      end);
    AssertRaises('original without op', 'EPgsqlCancelError',
      procedure
      begin
        G.NoteOriginalComplete(True);
      end);
    G.NoteOperationStarted();
    AssertRaises('complete without request', 'EPgsqlCancelError',
      procedure
      begin
        G.NoteCancelComplete();
      end);
  finally
    G.Free();
  end;
end;

procedure TCancelTests.TestIsFiberCancel;
var
  E: EFiberCancelled;
  T: EPgsqlTimeout;
begin
  E := EFiberCancelled.Create('cancelled');
  try
    AssertEquals('fiber cancel named', True, PgsqlIsFiberCancel(E));
  finally
    E.Free();
  end;
  T := EPgsqlTimeout.Create('deadline');
  try
    AssertEquals('timeout is not cancel', False, PgsqlIsFiberCancel(T));
  finally
    T.Free();
  end;
  AssertEquals('nil is not cancel', False, PgsqlIsFiberCancel(nil));
end;

procedure TCancelTests.TestScriptedVictim57014;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  G: TPgsqlCancelGate;
  Raised: Boolean;
  Code: string;
begin
  { The blocked victim's session receives the cancellation as a
    statement error plus ReadyForQuery: the statement died, the
    session survived. }
  T := TScriptedTransport.Create(CancelErrorResponse() +
    PgsqlBuildReadyForQuery(PgsqlReadyIdle), 2);
  Clock := TFakeClock.Create(0);
  G := TPgsqlCancelGate.Create();
  try
    Raised := False;
    Code := '';
    try
      PgsqlExecControl(T, Clock, 'SELECT pg_sleep(60)', PgsqlNoDeadline);
    except
      on E: EPgsqlServerError do
      begin
        Raised := True;
        Code := E.SqlState;
      end;
    end;
    AssertEquals('victim raised', True, Raised);
    AssertEquals('query canceled', '57014', Code);
    G.NoteOperationStarted();
    G.NoteCancelRequested();
    G.NoteCancelComplete();
    G.NoteOriginalComplete(True);
    AssertEquals('session reusable after both completions', True,
      G.Verdict() = rvReusable);
  finally
    G.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCancelTests.TestOutboxExactness;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
begin
  { One cancel emits exactly one CancelRequest and nothing else. }
  T := TScriptedTransport.Create('', 64);
  Clock := TFakeClock.Create(0);
  try
    PgsqlSendCancel(T, 4242, 777, PgsqlNoDeadline);
    AssertEquals('single request', PgsqlBuildCancelRequest(4242, 777),
      T.Outbox);
  finally
    Clock.Free();
    T.Free();
  end;
end;

{ --- live lane: one holder, one blocked victim, one canceller --- }

var
  GLiveParams: TPgsqlConnectionParams;
  GVictimPid: Int;
  GVictimSecret: Int;
  GVictimReady: Boolean;
  GHolderReady: Boolean;
  GHolderError: string;
  GCancelSent: Boolean;
  GCancelError: string;
  GVictimSqlState: string;
  GVictimError: string;
  GVictimIdleAfter: Boolean;
  GVictimReused: Boolean;
  { Set when the victim fiber fails before publishing GVictimReady
    (dial/startup/begin). The canceller watches this flag so a dead
    victim raises instead of spinning the scheduler forever. }
  GVictimFailed: Boolean;
  GVictimFailError: string;

const
  LiveLockKey = 424242;

procedure VictimFiber(AArg: Pointer);
var
  Clock: TPgsqlSystemClock;
  Tcp: TPgsqlTcpTransport;
  Res: TPgsqlStartupResult;
  Trk: TPgsqlTxTracker;
  O: TPgsqlTxOutcome;
  Opt: TPgsqlTxOptions;
begin
  Clock := TPgsqlSystemClock.Create();
  try
    try
      Tcp := PgsqlDialTcp(GLiveParams.Host, GLiveParams.Port, 5000, Clock);
    except
      on E: Exception do
      begin
        { Publish the setup failure so the canceller raises instead of
          waiting on a GVictimReady that will never arrive, then stop:
          the fiber is done either way, so the scheduler can drain. }
        GVictimFailed := True;
        GVictimFailError := E.ClassName + ': ' + E.Message;
        Exit;
      end;
    end;
    try
      try
        Res := PgsqlRunStartup(Tcp, GLiveParams, Clock);
      except
        on E: Exception do
        begin
          GVictimFailed := True;
          GVictimFailError := E.ClassName + ': ' + E.Message;
          Exit;
        end;
      end;
      GVictimPid := Res.Progress.BackendPid;
      GVictimSecret := Res.Progress.BackendSecret;
      GVictimReady := True;
      Trk := TPgsqlTxTracker.Create();
      try
        Opt := PgsqlDefaultTxOptions();
        try
          PgsqlBeginTx(Tcp, Clock, Trk, Opt, Dl(Clock, 5000));
        except
          on E: Exception do
          begin
            GVictimError := E.ClassName + ': ' + E.Message;
            Exit;
          end;
        end;
        { The holder already owns the session lock: this blocks in the
          read until the canceller fires. No deadline — the cancel, not
          a timeout, must release the park. }
        FiberSleep(500);
        try
          O := PgsqlExecControl(Tcp, Clock,
            'SELECT pg_advisory_xact_lock(424242)', PgsqlNoDeadline);
          GVictimError := 'no-cancel';
        except
          on E: EPgsqlServerError do
          begin
            GVictimSqlState := E.SqlState;
            GVictimError := '';
          end;
          on E: Exception do
            GVictimError := E.ClassName;
        end;
        if GVictimError = '' then
        begin
          { Cancelled queries land the session in failed-transaction
            state: roll back, then prove the same session is reusable
            (a late cancel reaching this borrower would break it). }
          PgsqlRollbackTx(Tcp, Clock, Trk, Dl(Clock, 5000));
          GVictimIdleAfter := not Trk.InTransaction();
          PgsqlBeginTx(Tcp, Clock, Trk, Opt, Dl(Clock, 5000));
          PgsqlCommitTx(Tcp, Clock, Trk, Dl(Clock, 5000));
          GVictimReused := GVictimIdleAfter and not Trk.InTransaction();
        end;
      finally
        Trk.Free();
      end;
    finally
      Tcp.Free();
    end;
  finally
    Clock.Free();
  end;
end;

procedure HolderFiber(AArg: Pointer);
var
  Clock: TPgsqlSystemClock;
  Tcp: TPgsqlTcpTransport;
  O: TPgsqlTxOutcome;
begin
  Clock := TPgsqlSystemClock.Create();
  try
    Tcp := PgsqlDialTcp(GLiveParams.Host, GLiveParams.Port, 5000, Clock);
    try
      PgsqlRunStartup(Tcp, GLiveParams, Clock);
      GHolderReady := True;
      O := PgsqlExecControl(Tcp, Clock,
        'SELECT pg_advisory_lock(424242)', Dl(Clock, 5000));
      { Hold the lock past the victim's block and the canceller, then
        release it so nothing can hang even if the cancel missed. }
      FiberSleep(8000);
      O := PgsqlExecControl(Tcp, Clock,
        'SELECT pg_advisory_unlock(424242)', Dl(Clock, 5000));
    finally
      Tcp.Free();
    end;
  except
    on E: Exception do
      GHolderError := E.ClassName + ': ' + E.Message;
  end;
end;

procedure CancellerFiber(AArg: Pointer);
const
  { Bounded ready-wait: dial (5s) + startup must publish GVictimReady
    long before this. A dead victim raises instead of spinning the
    scheduler forever with live fibers but nothing ever becoming ready. }
  MaxWaitMs = 30000;
var
  Clock: TPgsqlSystemClock;
  WaitedMs: Int;
begin
  Clock := TPgsqlSystemClock.Create();
  try
    try
      WaitedMs := 0;
      while not GVictimReady do
      begin
        if GVictimFailed then
          raise Exception.Create('G11: victim failed before ready: ' +
            GVictimFailError);
        if WaitedMs >= MaxWaitMs then
          raise Exception.Create(
            'G11: victim never became ready (no GVictimReady)');
        FiberSleep(50);
        Inc(WaitedMs, 50);
      end;
      { The victim blocked ~500ms after its connect; fire well inside
        the holder's 8s window. }
      FiberSleep(2000);
      PgsqlRequestCancel(GLiveParams.Host, GLiveParams.Port, GVictimPid,
        GVictimSecret, Clock, 5000);
      GCancelSent := True;
    except
      on E: Exception do
      begin
        { Record for the test verdict, then raise: the fiber must end
          failed, never spin, so the scheduler drains. }
        GCancelError := E.ClassName + ': ' + E.Message;
        raise;
      end;
    end;
  finally
    Clock.Free();
  end;
end;

procedure TCancelTests.TestLiveCancelBlockedQuery;
var
  G: TPgsqlCancelGate;
begin
  if not LiveOn() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  GLiveParams := LiveParams();
  GVictimPid := 0;
  GVictimSecret := 0;
  GVictimReady := False;
  GHolderReady := False;
  GHolderError := '';
  GCancelSent := False;
  GCancelError := '';
  GVictimSqlState := '';
  GVictimError := 'not-run';
  GVictimIdleAfter := False;
  GVictimReused := False;
  GVictimFailed := False;
  GVictimFailError := '';
  SpawnFiber(@HolderFiber, nil);
  SpawnFiber(@VictimFiber, nil);
  SpawnFiber(@CancellerFiber, nil);
  RunScheduler();
  ResetScheduler();
  AssertEquals('holder took the lock: ' + GHolderError, True, GHolderReady);
  AssertEquals('victim setup failed: ' + GVictimFailError, False,
    GVictimFailed);
  AssertEquals('cancel sent: ' + GCancelError, True, GCancelSent);
  AssertEquals('victim error: ' + GVictimError, '', GVictimError);
  AssertEquals('victim saw 57014', '57014', GVictimSqlState);
  AssertEquals('victim idle after rollback', True, GVictimIdleAfter);
  AssertEquals('victim session reused', True, GVictimReused);
  { The session returns to the pool only after both completions. }
  G := TPgsqlCancelGate.Create();
  try
    G.NoteOperationStarted();
    G.NoteCancelRequested();
    AssertEquals('cancel outstanding retires', True,
      G.Verdict() = rvRetire);
    G.NoteOriginalComplete(True);
    AssertEquals('original done still retires', True,
      G.Verdict() = rvRetire);
    G.NoteCancelComplete();
    AssertEquals('reusable now', True, G.Verdict() = rvReusable);
  finally
    G.Free();
  end;
end;

initialization
  RegisterTest(TCancelTests);

end.
