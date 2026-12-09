{ PostgreSQL wire driver — Z2 transactions/concurrency/fault injection
  (public-facade integration).

  Scripted fault injection (no live server): a trust-startup peer drives
  TPgsqlDriverSession through BEGIN/COMMIT/ROLLBACK and savepoint
  cycles. A suppressed COMMIT acknowledgement proves the unknown rule
  (ESqlUnknownOutcomeError with sdUnknown, exactly one COMMIT on the
  wire, no replay, session retired, CommitLostToCancel clear); a cancel
  injected after COMMIT was sent proves the cancelled-commit rule
  (EFiberCancelled propagates, CommitLostToCancel set, still exactly
  one COMMIT and no replay); a refused COMMIT proves abort (usable
  server error, never unknown, session recoverable); pre-send expiry
  and guard rejections prove the known path (usable, nothing
  transmitted). Reset proves DISCARD ALL plus server-plan invalidation
  and refuses open or failed transactions.

  Live lane (BLAISE_PGSQL_LIVE=1, same variables as the G7/G9 live
  tests): the transaction matrix through the public facade
  (acknowledged commit vs confirmed rollback, the A/C-survive savepoint
  pattern, a joined caller-transaction set), a size-one pool reuse
  proof (same backend, clean state), a server-side statement-timeout
  cancel of a parked query (57014, same-session reuse), pool waiter
  deadline accounting and unread-result abandonment onto a fresh
  session. True waiter cancellation and external cancel sources ride
  the same paths and are pinned by the core P1 suite and the scripted
  cancel peer. }

unit Pgsql.Test.Z2;

interface

uses
  SysUtils, Async.Fibers,
  blaise.testing,
  Sql.Client, Sql.Pool, Sql.Types,
  Pgsql.Proto.IO, Pgsql.Proto.Results, Pgsql.Proto.Startup,
  Pgsql.Proto.Transport, Pgsql.Proto.Wire,
  Pgsql.Session, Pgsql.Transactions, Sql.Pgsql,
  Pgsql.Test.Harness;

type
  TZ2Tests = class(TTestCase)
  private
    function NeedLive: Boolean;
    procedure Z2Exec(Cmds: TSqlCommands; const ASql: string;
      const AParams: TSqlParamArray; Affected: Int64);
    procedure Z2Insert(Cmds: TSqlCommands; AId: Int64;
      const ABody: string);
    procedure Z2SetupProbe(DB: TSqlConnection);
    procedure Z2ExecDdl(Cmds: TSqlCommands; const ASql: string);
  published
    procedure TestBeginCommitCycle;
    procedure TestSavepointCycle;
    procedure TestCommitLostAckUnknown;
    procedure TestCommitLostToCancel;
    procedure TestCommitRefusedAborts;
    procedure TestPreSendExpiryUsable;
    procedure TestGuardRejectsWithoutWire;
    procedure TestResetDiscardsPlans;
    procedure TestResetRefusesOpenTx;
    procedure TestLiveTxMatrixFacade;
    procedure TestLiveSavepointPatternFacade;
    procedure TestLivePoolSizeOneReuse;
    procedure TestLiveCancelQueryReusable;
    procedure TestLivePoolWaiterDeadline;
    procedure TestLiveUnreadResultAbandon;
  end;

implementation

{ --- scripted backend frames (test-local) --- }

function Z2TrustScript: string;
begin
  Result := PgsqlBuildAuthenticationOk() +
    PgsqlBuildParameterStatus('client_encoding', 'UTF8') +
    PgsqlBuildParameterStatus('server_version', '18.0') +
    PgsqlBuildBackendKeyData(1234, 5678) +
    PgsqlBuildReadyForQuery(PgsqlReadyIdle);
end;

function Z2ControlReply(const ATag: string; AStatus: Byte): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteCString(ATag);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagCommandComplete, W.ToBytes()) +
      PgsqlBuildReadyForQuery(AStatus);
  finally
    W.Free();
  end;
end;

function Z2ErrorReply(const ASqlState, AMessage: string;
  AStatus: Byte): string;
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
    Result := PgsqlEncodeTaggedFrame(PgsqlTagErrorResponse, W.ToBytes()) +
      PgsqlBuildReadyForQuery(AStatus);
  finally
    W.Free();
  end;
end;

{ Scripted peer that turns a lost COMMIT acknowledgement into a fibre
  cancel: serves its script byte by byte, then raises EFiberCancelled
  on every further read — exactly what the runtime delivers when a
  parked commit wait is cancelled after COMMIT reached the wire. }
type
  TZ2CancelTransport = class(TObject, IPgsqlTransport)
  private
    FInbound: string;
    FPos: Int;
    FOutbox: string;
    FClosed: Boolean;
  public
    constructor Create(const AScript: string);
    destructor Destroy; override;
    function ReadFull(ACount: Int; ADeadlineMs: Int64): string;
    function WriteAll(const AData: string; ADeadlineMs: Int64): Boolean;
    procedure Close;
    function IsClosed: Boolean;
    property Outbox: string read FOutbox;
  end;

constructor TZ2CancelTransport.Create(const AScript: string);
begin
  inherited Create();
  FInbound := AScript;
  FPos := 0;
  FOutbox := '';
  FClosed := False;
end;

destructor TZ2CancelTransport.Destroy;
begin
  inherited Destroy();
end;

function TZ2CancelTransport.ReadFull(ACount: Int;
  ADeadlineMs: Int64): string;
var
  Take: Int;
begin
  if FClosed then
  begin
    Result := '';
    Exit;
  end;
  if FPos >= Length(FInbound) then
    raise EFiberCancelled.Create(
      'z2 test cancel after COMMIT was sent');
  Take := 1;
  if Take > ACount then
    Take := ACount;
  if Take > Length(FInbound) - FPos then
    Take := Length(FInbound) - FPos;
  Result := PgsqlSlice(FInbound, FPos, Take);
  FPos := FPos + Take;
end;

function TZ2CancelTransport.WriteAll(const AData: string;
  ADeadlineMs: Int64): Boolean;
begin
  if FClosed then
  begin
    Result := False;
    Exit;
  end;
  FOutbox := FOutbox + AData;
  Result := True;
end;

procedure TZ2CancelTransport.Close;
begin
  FClosed := True;
end;

function TZ2CancelTransport.IsClosed: Boolean;
begin
  Result := FClosed;
end;

function CountOccurrences(const AHaystack, ANeedle: string): Int;
var
  I: Int;
begin
  Result := 0;
  if ANeedle = '' then
    Exit;
  I := 0;
  while I + Length(ANeedle) <= Length(AHaystack) do
  begin
    if PgsqlSlice(AHaystack, I, Length(ANeedle)) = ANeedle then
    begin
      Result := Result + 1;
      I := I + Length(ANeedle);
    end
    else
      I := I + 1;
  end;
end;

function Z2OpenSession(const AScript: string; out S: TPgsqlSession;
  out T: TScriptedTransport): Boolean;
begin
  T := TScriptedTransport.Create(AScript, 1);
  S := TPgsqlSession.Create(PgsqlDefaultParams('z2', 'z2db'), nil);
  S.ConnectOver(T);
  Result := S.IsOpen();
end;

{ --- scripted fault-injection tests --- }

procedure TZ2Tests.TestBeginCommitCycle;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  DS: TPgsqlDriverSession;
  BeginBytes, CommitBytes: string;
begin
  AssertTrue('session opens', Z2OpenSession(Z2TrustScript() +
    Z2ControlReply('BEGIN', PgsqlReadyInTx) +
    Z2ControlReply('COMMIT', PgsqlReadyIdle), S, T));
  DS := TPgsqlDriverSession.Create(S);
  try
    DS.BeginTx(SqlDefaultTxOptions(), SqlNoDeadline());
    DS.Commit(SqlNoDeadline());
    AssertTrue('session stays open', S.IsOpen());
    BeginBytes :=
      PgsqlBuildSimpleQuery(PgsqlBeginSql(PgsqlDefaultTxOptions()));
    CommitBytes := PgsqlBuildSimpleQuery(PgsqlCommitSql());
    AssertEquals('one BEGIN on the wire', 1,
      CountOccurrences(T.Outbox, BeginBytes));
    AssertEquals('one COMMIT on the wire', 1,
      CountOccurrences(T.Outbox, CommitBytes));
    AssertTrue('no stray commit flag', not DS.CommitLostToCancel());
  finally
    DS.Free();
    T.Free();
  end;
end;

procedure TZ2Tests.TestSavepointCycle;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  DS: TPgsqlDriverSession;
begin
  AssertTrue('session opens', Z2OpenSession(Z2TrustScript() +
    Z2ControlReply('BEGIN', PgsqlReadyInTx) +
    Z2ControlReply('SAVEPOINT', PgsqlReadyInTx) +
    Z2ControlReply('ROLLBACK', PgsqlReadyInTx) +
    Z2ControlReply('RELEASE', PgsqlReadyInTx) +
    Z2ControlReply('COMMIT', PgsqlReadyIdle), S, T));
  DS := TPgsqlDriverSession.Create(S);
  try
    DS.BeginTx(SqlDefaultTxOptions(), SqlNoDeadline());
    DS.CreateSavepoint('z2sp', SqlNoDeadline());
    DS.RollbackToSavepoint('z2sp', SqlNoDeadline());
    DS.ReleaseSavepoint('z2sp', SqlNoDeadline());
    DS.Commit(SqlNoDeadline());
    AssertTrue('session stays open', S.IsOpen());
    AssertEquals('savepoint sent once', 1, CountOccurrences(T.Outbox,
      PgsqlBuildSimpleQuery(PgsqlSavepointSql('z2sp'))));
    AssertEquals('rollback-to sent once', 1,
      CountOccurrences(T.Outbox,
        PgsqlBuildSimpleQuery(PgsqlRollbackToSql('z2sp'))));
    AssertEquals('release sent once', 1, CountOccurrences(T.Outbox,
      PgsqlBuildSimpleQuery(PgsqlReleaseSql('z2sp'))));
  finally
    DS.Free();
    T.Free();
  end;
end;

procedure TZ2Tests.TestCommitLostAckUnknown;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  DS: TPgsqlDriverSession;
  Raised: Boolean;
  CommitBytes: string;
begin
  { No COMMIT reply: the acknowledgement is lost to EOF. }
  AssertTrue('session opens', Z2OpenSession(Z2TrustScript() +
    Z2ControlReply('BEGIN', PgsqlReadyInTx), S, T));
  DS := TPgsqlDriverSession.Create(S);
  try
    DS.BeginTx(SqlDefaultTxOptions(), SqlNoDeadline());
    Raised := False;
    try
      DS.Commit(SqlNoDeadline());
    except
      on E: ESqlUnknownOutcomeError do
      begin
        Raised := True;
        AssertTrue('unknown retires', E.Disposition = sdUnknown);
      end;
    end;
    AssertTrue('unknown surfaces', Raised);
    AssertTrue('session retired', not S.IsOpen());
    AssertTrue('no cancel recorded', not DS.CommitLostToCancel());
    CommitBytes := PgsqlBuildSimpleQuery('COMMIT');
    AssertEquals('exactly one COMMIT sent', 1,
      CountOccurrences(T.Outbox, CommitBytes));
    { A second attempt sends nothing: no replay onto a dead session. }
    Raised := False;
    try
      DS.Commit(SqlNoDeadline());
    except
      on E: ESqlError do
        Raised := True;
    end;
    AssertTrue('second commit refused', Raised);
    AssertEquals('still exactly one COMMIT', 1,
      CountOccurrences(T.Outbox, CommitBytes));
  finally
    DS.Free();
    T.Free();
  end;
end;

procedure TZ2Tests.TestCommitLostToCancel;
var
  S: TPgsqlSession;
  T: TZ2CancelTransport;
  DS: TPgsqlDriverSession;
  Raised: Boolean;
  CommitBytes: string;
begin
  T := TZ2CancelTransport.Create(Z2TrustScript() +
    Z2ControlReply('BEGIN', PgsqlReadyInTx));
  S := TPgsqlSession.Create(PgsqlDefaultParams('z2', 'z2db'), nil);
  S.ConnectOver(T);
  DS := TPgsqlDriverSession.Create(S);
  try
    DS.BeginTx(SqlDefaultTxOptions(), SqlNoDeadline());
    Raised := False;
    try
      DS.Commit(SqlNoDeadline());
    except
      on E: EFiberCancelled do
        Raised := True;
    end;
    AssertTrue('cancel propagates', Raised);
    AssertTrue('cancel recorded as lost ack', DS.CommitLostToCancel());
    AssertTrue('session retired', not S.IsOpen());
    CommitBytes := PgsqlBuildSimpleQuery('COMMIT');
    AssertEquals('exactly one COMMIT sent', 1,
      CountOccurrences(T.Outbox, CommitBytes));
    Raised := False;
    try
      DS.Commit(SqlNoDeadline());
    except
      on E: ESqlError do
        Raised := True;
    end;
    AssertTrue('second commit refused', Raised);
    AssertEquals('still exactly one COMMIT', 1,
      CountOccurrences(T.Outbox, CommitBytes));
  finally
    DS.Free();
    T.Free();
  end;
end;

procedure TZ2Tests.TestCommitRefusedAborts;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  DS: TPgsqlDriverSession;
  Raised: Boolean;
begin
  AssertTrue('session opens', Z2OpenSession(Z2TrustScript() +
    Z2ControlReply('BEGIN', PgsqlReadyInTx) +
    Z2ErrorReply('40001',
      'could not serialize access', PgsqlReadyFailed) +
    Z2ControlReply('ROLLBACK', PgsqlReadyIdle) +
    Z2ControlReply('DISCARD ALL', PgsqlReadyIdle), S, T));
  DS := TPgsqlDriverSession.Create(S);
  try
    DS.BeginTx(SqlDefaultTxOptions(), SqlNoDeadline());
    Raised := False;
    try
      DS.Commit(SqlNoDeadline());
    except
      on E: ESqlError do
      begin
        Raised := True;
        AssertTrue('not unknown', not (E is ESqlUnknownOutcomeError));
        AssertTrue('serial state kept', E.SqlState = '40001');
        AssertTrue('session stays usable', E.Disposition = sdUsable);
      end;
    end;
    AssertTrue('refusal surfaces', Raised);
    AssertTrue('session still open', S.IsOpen());
    AssertTrue('no cancel recorded', not DS.CommitLostToCancel());
    { The aborted transaction recovers through ROLLBACK and the
      session resets for reuse: abort is not unknown. }
    DS.Rollback(SqlNoDeadline());
    DS.ResetForReuse(SqlNoDeadline());
    AssertTrue('reusable after abort', S.IsOpen());
  finally
    DS.Free();
    T.Free();
  end;
end;

procedure TZ2Tests.TestPreSendExpiryUsable;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  DS: TPgsqlDriverSession;
  Raised: Boolean;
begin
  AssertTrue('session opens', Z2OpenSession(Z2TrustScript() +
    Z2ControlReply('BEGIN', PgsqlReadyInTx), S, T));
  DS := TPgsqlDriverSession.Create(S);
  try
    DS.BeginTx(SqlDefaultTxOptions(), SqlNoDeadline());
    Raised := False;
    try
      DS.Commit(SqlDeadline(0));
    except
      on E: ESqlTimeoutError do
      begin
        Raised := True;
        AssertTrue('pre-send expiry usable',
          E.Disposition = sdUsable);
      end;
    end;
    AssertTrue('expiry surfaces', Raised);
    AssertTrue('session stays open', S.IsOpen());
    AssertEquals('nothing transmitted', 0, CountOccurrences(T.Outbox,
      PgsqlBuildSimpleQuery('COMMIT')));
  finally
    DS.Free();
    T.Free();
  end;
end;

procedure TZ2Tests.TestGuardRejectsWithoutWire;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  DS: TPgsqlDriverSession;
  Raised: Boolean;
begin
  AssertTrue('session opens',
    Z2OpenSession(Z2TrustScript() +
      Z2ControlReply('BEGIN', PgsqlReadyInTx), S, T));
  DS := TPgsqlDriverSession.Create(S);
  try
    Raised := False;
    try
      DS.Commit(SqlNoDeadline());
    except
      on E: ESqlStateError do
      begin
        Raised := True;
        AssertTrue('guard usable', E.Disposition = sdUsable);
      end;
    end;
    AssertTrue('guard rejects', Raised);
    AssertEquals('nothing transmitted', 0, CountOccurrences(T.Outbox,
      PgsqlBuildSimpleQuery('COMMIT')));
    DS.BeginTx(SqlDefaultTxOptions(), SqlNoDeadline());
    Raised := False;
    try
      DS.BeginTx(SqlDefaultTxOptions(), SqlNoDeadline());
    except
      on E: ESqlStateError do
        Raised := True;
    end;
    AssertTrue('second begin rejected', Raised);
    AssertEquals('one BEGIN on the wire', 1, CountOccurrences(T.Outbox,
      PgsqlBuildSimpleQuery(PgsqlBeginSql(PgsqlDefaultTxOptions()))));
  finally
    DS.Free();
    T.Free();
  end;
end;

procedure TZ2Tests.TestResetDiscardsPlans;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  DS: TPgsqlDriverSession;
begin
  AssertTrue('session opens', Z2OpenSession(Z2TrustScript() +
    Z2ControlReply('DISCARD ALL', PgsqlReadyIdle), S, T));
  DS := TPgsqlDriverSession.Create(S);
  try
    if S.PrepareStore('z2key') = '' then
      AssertTrue('plan name minted', False);
    AssertEquals('plan cached', 1, S.PrepareCount());
    DS.ResetForReuse(SqlNoDeadline());
    AssertTrue('session stays open', S.IsOpen());
    AssertEquals('plans dropped', 0, S.PrepareCount());
    AssertEquals('discard sent once', 1, CountOccurrences(T.Outbox,
      PgsqlBuildSimpleQuery('DISCARD ALL')));
  finally
    DS.Free();
    T.Free();
  end;
end;

procedure TZ2Tests.TestResetRefusesOpenTx;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  DS: TPgsqlDriverSession;
  Raised: Boolean;
begin
  AssertTrue('session opens', Z2OpenSession(Z2TrustScript() +
    Z2ControlReply('BEGIN', PgsqlReadyInTx), S, T));
  DS := TPgsqlDriverSession.Create(S);
  try
    DS.BeginTx(SqlDefaultTxOptions(), SqlNoDeadline());
    Raised := False;
    try
      DS.ResetForReuse(SqlNoDeadline());
    except
      on E: ESqlStateError do
        Raised := True;
    end;
    AssertTrue('open tx refused', Raised);
    AssertEquals('no discard sent', 0, CountOccurrences(T.Outbox,
      PgsqlBuildSimpleQuery('DISCARD ALL')));
  finally
    DS.Free();
    T.Free();
  end;
end;

{ --- live lane (public facade over real PostgreSQL) --- }

function LiveEnabled: Boolean;
begin
  Result := GetEnvironmentVariable('BLAISE_PGSQL_LIVE') <> '';
end;

function LiveValue(const AName, ADefault: string): string;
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

function TZ2Tests.NeedLive: Boolean;
begin
  if LiveEnabled() then
  begin
    Result := True;
    Exit;
  end;
  Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
  Result := False;
end;

function Z2NoParams: TSqlParamArray;
begin
  SetLength(Result, 0);
end;

{ One backend pid through the facade. The cast keeps the read on the
  strict int64 accessor. }
function Z2BackendPid(Cmds: TSqlCommands): Int64;
var
  Rows: TSqlRowSet;
  Row: TSqlRow;
begin
  Result := -1;
  Rows := Cmds.Query('SELECT pg_backend_pid()::bigint AS pid',
    Z2NoParams(), SqlNoDeadline());
  try
    for Row in Rows do
    begin
      if not Row.ReadInt64(0, Result) then
        Result := -1;
      Row.Free();
    end;
  finally
    Rows.Free();
  end;
end;

function Z2ProbeCount(Obs: TSqlConnection): Int64;
var
  Rows: TSqlRowSet;
  Row: TSqlRow;
begin
  Result := -1;
  Rows := Obs.Query('SELECT count(*) AS c FROM z2_probe',
    Z2NoParams(), SqlNoDeadline());
  try
    for Row in Rows do
    begin
      if not Row.ReadInt64(0, Result) then
        Result := -1;
      Row.Free();
    end;
  finally
    Rows.Free();
  end;
end;

function Z2ProbeIds(Obs: TSqlConnection): string;
var
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Id: Int64;
begin
  Result := '';
  Rows := Obs.Query('SELECT id FROM z2_probe ORDER BY id',
    Z2NoParams(), SqlNoDeadline());
  try
    for Row in Rows do
    begin
      if Row.ReadInt64(0, Id) then
      begin
        if Result <> '' then
          Result := Result + ',';
        Result := Result + IntToStr(Id);
      end;
      Row.Free();
    end;
  finally
    Rows.Free();
  end;
end;

procedure TZ2Tests.Z2Exec(Cmds: TSqlCommands; const ASql: string;
  const AParams: TSqlParamArray; Affected: Int64);
var
  Res: TSqlCommandResult;
begin
  Res := Cmds.Exec(ASql, AParams, SqlNoDeadline());
  AssertTrue('exec affected: ' + ASql, Res.RowsAffected = Affected);
end;

procedure TZ2Tests.Z2Insert(Cmds: TSqlCommands; AId: Int64;
  const ABody: string);
var
  Params: TSqlParamArray;
begin
  SetLength(Params, 2);
  Params[0] := SqlParam('id', SqlInt64(AId));
  Params[1] := SqlParam('body', SqlText(ABody));
  Z2Exec(Cmds, 'INSERT INTO z2_probe (id, body) VALUES (:id, :body)',
    Params, 1);
end;

procedure TZ2Tests.Z2SetupProbe(DB: TSqlConnection);
var
  Params: TSqlParamArray;
  Res: TSqlCommandResult;
begin
  SetLength(Params, 0);
  Res := DB.Exec('DELETE FROM z2_probe', Params, SqlNoDeadline());
  AssertTrue('setup delete ran', Res.RowsAffected >= 0);
end;

procedure TZ2Tests.Z2ExecDdl(Cmds: TSqlCommands; const ASql: string);
var
  Params: TSqlParamArray;
  Res: TSqlCommandResult;
begin
  SetLength(Params, 0);
  Res := Cmds.Exec(ASql, Params, SqlNoDeadline());
  AssertTrue('ddl ran: ' + ASql, not Res.HasRowsAffected);
end;

procedure TZ2Tests.TestLiveTxMatrixFacade;
var
  Connector: TPgsqlDriverConnector;
  DB, Obs: TSqlConnection;
  Tx: TSqlTransaction;
  Stmt: TSqlStatement;
  Cmds: TSqlCommandSet;
  Res: TSqlCommandResults;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    Obs := SqlConnect(Connector, SqlNoDeadline());
    try
      Z2SetupProbe(DB);
      { Acknowledged commit: the observer sees the row. }
      Tx := DB.BeginTransaction(SqlDefaultTxOptions(),
        SqlNoDeadline());
      try
        Z2Insert(Tx, 1, 'one');
        Tx.Commit(SqlNoDeadline());
      finally
        Tx.Free();
      end;
      AssertEquals('committed visible', True,
        Z2ProbeCount(Obs) = 1);
      { Confirmed rollback: the observer never sees the row. }
      Tx := DB.BeginTransaction(SqlDefaultTxOptions(),
        SqlNoDeadline());
      try
        Z2Insert(Tx, 2, 'two');
        Tx.Rollback(SqlNoDeadline());
      finally
        Tx.Free();
      end;
      AssertEquals('rolled back invisible', True,
        Z2ProbeCount(Obs) = 1);
      { Joined caller-transaction set: the caller owns the commit. }
      Tx := DB.BeginTransaction(SqlDefaultTxOptions(),
        SqlNoDeadline());
      try
        Stmt := Tx.Prepare(
          'INSERT INTO z2_probe (id, body) VALUES (:id, :body)');
        Stmt.Bind('id', Int64(3));
        Stmt.Bind('body', 'three');
        Cmds := Tx.CreateCommandSet('z2join', SqlNoDeadline());
        try
          Cmds.Add(Stmt);
          Res := Cmds.Exec();
          Res.Free();
          AssertEquals('joined outcome', True,
            Cmds.Outcome = scoCallerOwned);
        finally
          Cmds.Free();
        end;
        AssertEquals('uncommitted invisible', True,
          Z2ProbeCount(Obs) = 1);
        Tx.Commit(SqlNoDeadline());
      finally
        Tx.Free();
      end;
      AssertEquals('caller commit visible', True,
        Z2ProbeCount(Obs) = 2);
    finally
      Obs.Free();
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TZ2Tests.TestLiveSavepointPatternFacade;
var
  Connector: TPgsqlDriverConnector;
  DB, Obs: TSqlConnection;
  Tx: TSqlTransaction;
  StmtB: TSqlStatement;
  Cmds: TSqlCommandSet;
  Res: TSqlCommandResults;
  Raised: Boolean;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    Obs := SqlConnect(Connector, SqlNoDeadline());
    try
      Z2SetupProbe(DB);
      Tx := DB.BeginTransaction(SqlDefaultTxOptions(),
        SqlNoDeadline());
      try
        { Write A on the caller transaction. }
        Z2Insert(Tx, 1, 'a');
        { Named scope, then a direct write D before the set runs. }
        Cmds := Tx.CreateCommandSet('z2sp', SqlNoDeadline());
        try
          Z2Insert(Tx, 2, 'd');
          { Set writes B and fails: id 2 already holds D. }
          StmtB := Tx.Prepare(
            'INSERT INTO z2_probe (id, body) VALUES (:id, :body)');
          StmtB.Bind('id', Int64(2));
          StmtB.Bind('body', 'b-dup');
          Cmds.Add(StmtB);
          Raised := False;
          try
            Res := Cmds.Exec();
            Res.Free();
          except
            on E: Exception do
              Raised := True;
          end;
          AssertEquals('set failed', True, Raised);
          AssertEquals('joined outcome', True,
            Cmds.Outcome = scoCallerOwned);
        finally
          Cmds.Free();
        end;
        { Recovery left the caller usable: C commits with A. }
        AssertEquals('caller still usable', True,
          Tx.State = stActive);
        Z2Insert(Tx, 3, 'c');
        Tx.Commit(SqlNoDeadline());
      finally
        Tx.Free();
      end;
      AssertEquals('a and c survive', '1,3', Z2ProbeIds(Obs));
    finally
      Obs.Free();
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TZ2Tests.TestLivePoolSizeOneReuse;
var
  Connector: TPgsqlDriverConnector;
  Pool: TSqlPool;
  Opts: TSqlPoolOptions;
  C1, C2: TSqlConnection;
  P1, P2: Int64;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Raised: Boolean;
  St: string;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  Opts := SqlDefaultPoolOptions();
  Opts.MaxSessions := 1;
  Pool := TSqlPool.Create(Connector, Opts);
  try
    C1 := Pool.Acquire(SqlNoDeadline());
    try
      P1 := Z2BackendPid(C1);
      AssertEquals('backend known', True, P1 > 0);
      Z2ExecDdl(C1, 'CREATE TEMP TABLE z2t (id int)');
      Z2Exec(C1, 'INSERT INTO z2t (id) VALUES (1)',
        Z2NoParams(), 1);
    finally
      C1.Free();
    end;
    C2 := Pool.Acquire(SqlNoDeadline());
    try
      P2 := Z2BackendPid(C2);
      AssertEquals('same session reused', True, P1 = P2);
      { The temp table is gone: reset ran DISCARD ALL on return. }
      Raised := False;
      try
        Rows := C2.Query('SELECT count(*) FROM z2t', Z2NoParams(),
          SqlNoDeadline());
        try
          for Row in Rows do
            Row.Free();
        finally
          Rows.Free();
        end;
      except
        on E: ESqlError do
        begin
          Raised := True;
          St := E.SqlState;
        end;
      end;
      AssertEquals('temp state reset', True, Raised);
      AssertEquals('undefined table', '42P01', St);
    finally
      C2.Free();
    end;
    Pool.Close();
  finally
    Pool.Free();
    Connector.Free();
  end;
end;

procedure TZ2Tests.TestLiveCancelQueryReusable;
var
  Connector: TPgsqlDriverConnector;
  DB: TSqlConnection;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Raised: Boolean;
  St: string;
  P1, P2: Int64;
  One: Int64;
begin
  { A server-side cancel of the parked query: statement_timeout fires
    while pg_sleep parks, proving the 57014 survival path through the
    facade. External cancel sources (pg_cancel_backend, CancelRequest)
    ride the same drain-to-ReadyForQuery path; the scripted cancel
    peer and the core waiter tests pin those deterministically. }
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    try
      P1 := Z2BackendPid(DB);
      Z2ExecDdl(DB, 'SET statement_timeout = ''2s''');
      Raised := False;
      St := '';
      Rows := DB.Query('SELECT pg_sleep(20)', Z2NoParams(),
        SqlNoDeadline());
      try
        try
          for Row in Rows do
            Row.Free();
        except
          on E: ESqlError do
          begin
            Raised := True;
            St := E.SqlState;
          end;
        end;
      finally
        Rows.Free();
      end;
      AssertEquals('victim saw cancel', True, Raised);
      AssertEquals('sqlstate 57014', '57014', St);
      { The session survives: reset the timeout and reuse it. }
      Z2ExecDdl(DB, 'SET statement_timeout = ''0''');
      One := -1;
      Rows := DB.Query('SELECT 1::bigint AS one', Z2NoParams(),
        SqlNoDeadline());
      try
        for Row in Rows do
        begin
          if not Row.ReadInt64(0, One) then
            One := -1;
          Row.Free();
        end;
      finally
        Rows.Free();
      end;
      AssertEquals('session works after cancel', True, One = 1);
      P2 := Z2BackendPid(DB);
      AssertEquals('same session reused', True, P1 = P2);
    finally
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TZ2Tests.TestLivePoolWaiterDeadline;
var
  Connector: TPgsqlDriverConnector;
  Pool: TSqlPool;
  Opts: TSqlPoolOptions;
  Held, After: TSqlConnection;
  Raised: Boolean;
begin
  { A deadline waiter never borrows the held session: the slot
    accounting stays exact and the pool remains usable. True waiter
    cancellation (parked fibre release) is pinned by the core P1
    suite; this proves the same accounting live. }
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  Opts := SqlDefaultPoolOptions();
  Opts.MaxSessions := 1;
  Pool := TSqlPool.Create(Connector, Opts);
  try
    Held := Pool.Acquire(SqlNoDeadline());
    try
      Raised := False;
      try
        After := Pool.Acquire(SqlDeadline(MonotonicNowNs() +
          Int64(300) * Int64(1000000)));
        After.Free();
      except
        on E: ESqlTimeoutError do
          Raised := True;
      end;
      AssertEquals('waiter times out', True, Raised);
      AssertEquals('no waiter left parked', 0, Pool.WaitingWaiters());
      AssertEquals('slot accounting intact', 1, Pool.ActiveSessions());
    finally
      Held.Free();
    end;
    After := Pool.Acquire(SqlNoDeadline());
    try
      AssertEquals('pool usable after deadline', True,
        Z2BackendPid(After) > 0);
    finally
      After.Free();
    end;
    Pool.Close();
  finally
    Pool.Free();
    Connector.Free();
  end;
end;

procedure TZ2Tests.TestLiveUnreadResultAbandon;
var
  Connector: TPgsqlDriverConnector;
  Pool: TSqlPool;
  Opts: TSqlPoolOptions;
  C1, C2: TSqlConnection;
  P1, P2: Int64;
  Rows: TSqlRowSet;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  One: Int64;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  Opts := SqlDefaultPoolOptions();
  Opts.MaxSessions := 1;
  Pool := TSqlPool.Create(Connector, Opts);
  try
    C1 := Pool.Acquire(SqlNoDeadline());
    P1 := Z2BackendPid(C1);
    AssertEquals('backend known', True, P1 > 0);
    Rows := C1.Query('SELECT generate_series(1, 100000) AS v',
      Z2NoParams(), SqlNoDeadline());
    E := Rows.GetEnumerator();
    if E.MoveNext() then
    begin
      R := E.GetCurrent();
      R.Free();
    end;
    E.Free();
    { Abandon with most rows unread: the session must retire instead
      of reaching the next borrower mid-stream. }
    C1.Free();
    Rows.Free();
    C2 := Pool.Acquire(SqlNoDeadline());
    try
      P2 := Z2BackendPid(C2);
      AssertEquals('fresh session after abandon', True, P1 <> P2);
      Rows := C2.Query('SELECT 1::bigint AS one', Z2NoParams(),
        SqlNoDeadline());
      try
        One := -1;
        for R in Rows do
        begin
          if not R.ReadInt64(0, One) then
            One := -1;
          R.Free();
        end;
        AssertEquals('fresh session works', True, One = 1);
      finally
        Rows.Free();
      end;
    finally
      C2.Free();
    end;
    Pool.Close();
  finally
    Pool.Free();
    Connector.Free();
  end;
end;

initialization
  RegisterTest(TZ2Tests);

end.
