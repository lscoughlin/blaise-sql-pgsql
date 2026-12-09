{ PostgreSQL wire driver — G10 transaction-control tests
  (Pgsql.Transactions).

  Scripted-transcript coverage (no live server): BEGIN option forms and
  the deferrable guard, lossless savepoint quoting with byte-limit and
  collision validation, the caller-SQL eligibility gate over all three
  placeholder patterns, the simple-protocol pump (status I/T/E,
  drain-to-ReadyForQuery, row-bearing and multi-result rejection, split
  feeds), commit-verdict mapping, the tracker state machine, and the
  out-of-transaction reset. The live lane exercises a real PostgreSQL
  server when BLAISE_PGSQL_LIVE=1: identity rollback with a sequence
  gap, quoted savepoints, failed-statement recovery, a deferred commit
  that aborts, and reset/reuse. }

unit Pgsql.Test.Transactions;

interface

uses
  SysUtils,
  blaise.testing,
  Pgsql.Proto.IO,
  Pgsql.Proto.Messages,
  Pgsql.Proto.Wire,
  Pgsql.Proto.Results,
  Pgsql.Proto.Oids,
  Pgsql.Proto.Transport,
  Pgsql.Proto.Startup,
  Pgsql.Transport,
  Pgsql.Startup,
  Pgsql.Placeholders,
  Pgsql.Transactions,
  Pgsql.Test.Harness;

type
  TTransactionsTests = class(TTestCase)
  published
    procedure TestBeginForms;
    procedure TestDeferrableGuard;
    procedure TestQuoteIdent;
    procedure TestSavepointNameValidation;
    procedure TestSavepointCollisions;
    procedure TestGateRejectsControl;
    procedure TestGateRejectsEndAbort;
    procedure TestGateRejectsMultiAndEmpty;
    procedure TestGateAllows;
    procedure TestBeginCycle;
    procedure TestSavepointQuotedCycle;
    procedure TestOutboxGolden;
    procedure TestFailedStatementRecovery;
    procedure TestCommitAbortsVerdict;
    procedure TestCommitLossUnknown;
    procedure TestTimeoutVerdictUnknown;
    procedure TestRowsRejected;
    procedure TestCountMismatch;
    procedure TestSecondCompletionRejected;
    procedure TestReadyWithoutCompletion;
    procedure TestNoticesAndSettings;
    procedure TestDrainCounts;
    procedure TestTrackerGuards;
    procedure TestReset;
    procedure TestLiveIdentityRollbackGap;
    procedure TestLiveQuotedSavepointCycle;
    procedure TestLiveFailedStatementRecovery;
    procedure TestLiveDeferredCommitAborts;
    procedure TestLiveSessionResetReuse;
  end;

implementation

function LexOn: TPgsqlLexicalSettings;
begin
  Result.StandardConformingStrings := True;
end;

{ --- scripted backend frames (test-local) --- }

function TxComplete(const ATag: string): string;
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

function TxErrorResponse(const ASqlState, AMessage: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(83);
    W.WriteCString('ERROR');
    W.WriteByte(67);
    W.WriteCString(ASqlState);
    W.WriteByte(77);
    W.WriteCString(AMessage);
    W.WriteByte(0);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagErrorResponse, W.ToBytes());
  finally
    W.Free();
  end;
end;

function TxNoticeFrame(const AMessage: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(83);
    W.WriteCString('WARNING');
    W.WriteByte(67);
    W.WriteCString('01000');
    W.WriteByte(77);
    W.WriteCString(AMessage);
    W.WriteByte(0);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagNoticeResponse, W.ToBytes());
  finally
    W.Free();
  end;
end;

function TxRowDescOneInt4: string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(1);
    W.WriteCString('id');
    W.WriteInt32BE(0);
    W.WriteInt16BE(0);
    W.WriteInt32BE(PgsqlOidInt4);
    W.WriteInt16BE(4);
    W.WriteInt32BE(-1);
    W.WriteInt16BE(0);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagRowDescription, W.ToBytes());
  finally
    W.Free();
  end;
end;

function TxDataRowOne(const AValue: string): string;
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

function TxReady(AStatus: Byte): string;
begin
  Result := PgsqlBuildReadyForQuery(AStatus);
end;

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

{ Absolute deadline ANowMs + ATimeoutMs for the caller-owned transport
  calls below (the transport contract takes absolute deadlines). }
function Dl(AClock: TPgsqlSystemClock; ATimeoutMs: Int64): Int64;
begin
  Result := AClock.NowMs() + ATimeoutMs;
end;

{ Open a live session transport: dial + startup pump (SCRAM handled by
  PgsqlRunStartup from the params password). The caller owns the
  returned transport and clock. }
function LiveOpen(const AParams: TPgsqlConnectionParams;
  out AClock: TPgsqlSystemClock): TPgsqlTcpTransport;
var
  Tcp: TPgsqlTcpTransport;
begin
  AClock := TPgsqlSystemClock.Create();
  try
    Tcp := PgsqlDialTcp(AParams.Host, AParams.Port,
      AParams.ConnectTimeoutMs, AClock);
  except
    on E: Exception do
    begin
      AClock.Free();
      AClock := nil;
      raise;
    end;
  end;
  try
    PgsqlRunStartup(Tcp, AParams, AClock);
  except
    on E: Exception do
    begin
      Tcp.Free();
      AClock.Free();
      AClock := nil;
      raise;
    end;
  end;
  Result := Tcp;
end;

{ --- option and quoting forms --- }

procedure TTransactionsTests.TestBeginForms;
var
  Opt: TPgsqlTxOptions;
begin
  Opt := PgsqlDefaultTxOptions();
  AssertEquals('default isolation', True,
    Opt.Isolation = piReadCommitted);
  AssertEquals('default write', False, Opt.ReadOnly);
  AssertEquals('default not deferrable', False, Opt.Deferrable);
  AssertEquals('default begin',
    'BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE',
    PgsqlBeginSql(Opt));
  Opt.Isolation := piRepeatableRead;
  AssertEquals('repeatable read',
    'BEGIN ISOLATION LEVEL REPEATABLE READ READ WRITE',
    PgsqlBeginSql(Opt));
  Opt.Isolation := piSerializable;
  Opt.ReadOnly := True;
  Opt.Deferrable := True;
  AssertEquals('serializable deferrable',
    'BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE',
    PgsqlBeginSql(Opt));
  AssertEquals('commit', 'COMMIT', PgsqlCommitSql());
  AssertEquals('rollback', 'ROLLBACK', PgsqlRollbackSql());
end;

procedure TTransactionsTests.TestDeferrableGuard;
var
  Opt: TPgsqlTxOptions;
begin
  Opt := PgsqlDefaultTxOptions();
  Opt.Deferrable := True;
  AssertRaises('deferrable needs serializable', 'EPgsqlTxError',
    procedure
    var
      O: TPgsqlTxOptions;
    begin
      O := Opt;
      PgsqlBeginSql(O);
    end);
  Opt.Isolation := piSerializable;
  AssertRaises('deferrable needs read only', 'EPgsqlTxError',
    procedure
    var
      O: TPgsqlTxOptions;
    begin
      O := Opt;
      PgsqlBeginSql(O);
    end);
end;

procedure TTransactionsTests.TestQuoteIdent;
var
  Long63, Long64: string;
  I: Int;
begin
  AssertEquals('plain', '"s1"', PgsqlQuoteIdent('s1'));
  AssertEquals('doubled', '"we""ird"', PgsqlQuoteIdent('we"ird'));
  AssertEquals('spaces kept', '"odd name"', PgsqlQuoteIdent('odd name'));
  AssertEquals('savepoint sql', 'SAVEPOINT "s1"',
    PgsqlSavepointSql('s1'));
  AssertEquals('rollback-to sql', 'ROLLBACK TO SAVEPOINT "s1"',
    PgsqlRollbackToSql('s1'));
  AssertEquals('release sql', 'RELEASE SAVEPOINT "s1"',
    PgsqlReleaseSql('s1'));
  Long63 := '';
  I := 0;
  while I < 63 do
  begin
    Long63 := Long63 + 'a';
    I := I + 1;
  end;
  Long64 := Long63 + 'a';
  AssertEquals('63 bytes ok', 65, Length(PgsqlQuoteIdent(Long63)));
  AssertRaises('64 bytes rejected', 'EPgsqlTxError',
    procedure
    begin
      PgsqlQuoteIdent(Long64);
    end);
end;

procedure TTransactionsTests.TestSavepointNameValidation;
begin
  AssertRaises('empty rejected', 'EPgsqlTxError',
    procedure
    begin
      PgsqlValidateSavepointName('');
    end);
  AssertRaises('NUL rejected', 'EPgsqlTxError',
    procedure
    var
      S: string;
      W: TPgsqlWriter;
    begin
      W := TPgsqlWriter.Create();
      try
        W.WriteBytes('a');
        W.WriteByte(0);
        W.WriteBytes('b');
        S := W.ToBytes();
      finally
        W.Free();
      end;
      PgsqlValidateSavepointName(S);
    end);
  AssertRaises('savepoint sql validates', 'EPgsqlTxError',
    procedure
    begin
      PgsqlSavepointSql('');
    end);
end;

procedure TTransactionsTests.TestSavepointCollisions;
var
  Dup: array of string;
  Fine: array of string;
begin
  SetLength(Dup, 2);
  Dup[0] := 's1';
  Dup[1] := 's1';
  AssertRaises('duplicate collides', 'EPgsqlTxError',
    procedure
    begin
      PgsqlCheckSavepointCollisions(Dup);
    end);
  SetLength(Fine, 2);
  Fine[0] := 's1';
  Fine[1] := 'S1';
  { Quoted identifiers are exact: different case is no collision. }
  PgsqlCheckSavepointCollisions(Fine);
end;

{ --- eligibility gate --- }

procedure TTransactionsTests.TestGateRejectsControl;
var
  Cases: array of string;
  I: Int;
begin
  SetLength(Cases, 9);
  Cases[0] := 'BEGIN';
  Cases[1] := 'begin isolation level serializable';
  Cases[2] := 'START TRANSACTION';
  Cases[3] := 'COMMIT';
  Cases[4] := 'ROLLBACK';
  Cases[5] := 'SAVEPOINT s1';
  Cases[6] := 'ROLLBACK TO SAVEPOINT s1';
  Cases[7] := 'RELEASE s1';
  Cases[8] := 'RELEASE SAVEPOINT s1';
  I := 0;
  while I < Length(Cases) do
  begin
    AssertRaises('control rejected', 'EPgsqlTxError',
      procedure
      var
        S: string;
      begin
        S := Cases[I];
        PgsqlCheckUserSql(S, ppColon, LexOn());
      end);
    I := I + 1;
  end;
end;

procedure TTransactionsTests.TestGateRejectsEndAbort;
begin
  AssertRaises('END rejected', 'EPgsqlTxError',
    procedure
    begin
      PgsqlCheckUserSql('END', ppColon, LexOn());
    end);
  AssertRaises('ABORT rejected', 'EPgsqlTxError',
    procedure
    begin
      PgsqlCheckUserSql('abort', ppColon, LexOn());
    end);
  AssertRaises('end with comment rejected', 'EPgsqlTxError',
    procedure
    begin
      PgsqlCheckUserSql('-- close it' + #10 + 'END', ppColon, LexOn());
    end);
end;

procedure TTransactionsTests.TestGateRejectsMultiAndEmpty;
begin
  AssertRaises('multi rejected', 'EPgsqlTxError',
    procedure
    begin
      PgsqlCheckUserSql('SELECT 1; SELECT 2', ppColon, LexOn());
    end);
  AssertRaises('empty rejected', 'EPgsqlTxError',
    procedure
    begin
      PgsqlCheckUserSql('', ppColon, LexOn());
    end);
  AssertRaises('comment-only rejected', 'EPgsqlTxError',
    procedure
    begin
      PgsqlCheckUserSql('-- nothing', ppColon, LexOn());
    end);
end;

procedure TTransactionsTests.TestGateAllows;
begin
  PgsqlCheckUserSql('SELECT :a', ppColon, LexOn());
  PgsqlCheckUserSql('SELECT @a', ppAt, LexOn());
  PgsqlCheckUserSql('SELECT {{a}}', ppMustash, LexOn());
  { Quoted control words never classify a statement. }
  PgsqlCheckUserSql('SELECT ''BEGIN''', ppColon, LexOn());
  PgsqlCheckUserSql('-- BEGIN' + #10 + 'SELECT 1', ppColon, LexOn());
  PgsqlCheckUserSql('SELECT 1; -- trailing', ppColon, LexOn());
  PgsqlCheckUserSql('SET application_name TO ''g10''', ppColon, LexOn());
end;

{ --- scripted execution --- }

procedure TTransactionsTests.TestBeginCycle;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  Trk: TPgsqlTxTracker;
  Opt: TPgsqlTxOptions;
begin
  T := TScriptedTransport.Create(TxComplete('BEGIN') + TxReady(PgsqlReadyInTx), 1);
  Clock := TFakeClock.Create(0);
  Trk := TPgsqlTxTracker.Create();
  try
    Opt := PgsqlDefaultTxOptions();
    PgsqlBeginTx(T, Clock, Trk, Opt, PgsqlNoDeadline);
    AssertEquals('in tx', True, Trk.InTransaction());
    AssertEquals('not failed', False, Trk.Failed());
    AssertEquals('script consumed', 0, T.InboundRemaining);
  finally
    Trk.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TTransactionsTests.TestSavepointQuotedCycle;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  Trk: TPgsqlTxTracker;
begin
  T := TScriptedTransport.Create(
    TxComplete('SAVEPOINT') + TxReady(PgsqlReadyInTx) +
    TxComplete('ROLLBACK') + TxReady(PgsqlReadyInTx), 7);
  Clock := TFakeClock.Create(0);
  Trk := TPgsqlTxTracker.Create();
  try
    Trk.Sync(rsInTransaction);
    PgsqlSavepointTx(T, Clock, Trk, 'we"ird', PgsqlNoDeadline);
    AssertEquals('depth one', 1, Trk.SavepointDepth());
    AssertEquals('quoted on wire', PgsqlBuildSimpleQuery(
      'SAVEPOINT "we""ird"'), T.Outbox);
    PgsqlRollbackToTx(T, Clock, Trk, 'we"ird', PgsqlNoDeadline);
    AssertEquals('named survives', 1, Trk.SavepointDepth());
    AssertEquals('script consumed', 0, T.InboundRemaining);
  finally
    Trk.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TTransactionsTests.TestOutboxGolden;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  Trk: TPgsqlTxTracker;
  Opt: TPgsqlTxOptions;
begin
  T := TScriptedTransport.Create(TxComplete('BEGIN') + TxReady(PgsqlReadyInTx), 64);
  Clock := TFakeClock.Create(0);
  Trk := TPgsqlTxTracker.Create();
  try
    Opt := PgsqlDefaultTxOptions();
    PgsqlBeginTx(T, Clock, Trk, Opt, PgsqlNoDeadline);
    AssertEquals('single Query sent', PgsqlBuildSimpleQuery(
      'BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE'), T.Outbox);
  finally
    Trk.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TTransactionsTests.TestFailedStatementRecovery;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  Trk: TPgsqlTxTracker;
  Raised: Boolean;
  Code: string;
begin
  T := TScriptedTransport.Create(
    TxErrorResponse('42703', 'column "nope" does not exist') +
    TxReady(PgsqlReadyFailed) +
    TxComplete('ROLLBACK') + TxReady(PgsqlReadyInTx), 3);
  Clock := TFakeClock.Create(0);
  Trk := TPgsqlTxTracker.Create();
  try
    Trk.Sync(rsInTransaction);
    Trk.PushSavepoint('s1');
    Raised := False;
    Code := '';
    try
      PgsqlExecControl(T, Clock, 'INSERT INTO t (nope) VALUES (1)',
        PgsqlNoDeadline);
    except
      on E: EPgsqlServerError do
      begin
        Raised := True;
        Code := E.SqlState;
      end;
    end;
    AssertEquals('server error raised', True, Raised);
    AssertEquals('sqlstate kept', '42703', Code);
    { The scripted drain reached E: sync the session the way a verb
      would, then recover through the verb path. }
    Trk.Sync(rsFailedTransaction);
    AssertEquals('failed observed', True, Trk.Failed());
    PgsqlRollbackToTx(T, Clock, Trk, 's1', PgsqlNoDeadline);
    AssertEquals('recovered to T', True, Trk.InTransaction());
    AssertEquals('no longer failed', False, Trk.Failed());
    AssertEquals('script consumed', 0, T.InboundRemaining);
  finally
    Trk.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TTransactionsTests.TestCommitAbortsVerdict;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  Trk: TPgsqlTxTracker;
  Raised: Boolean;
  V: TPgsqlCommitVerdict;
  E2: EPgsqlServerError;
  N: TPgsqlNotice;
begin
  T := TScriptedTransport.Create(
    TxErrorResponse('23503', 'violates foreign key') +
    TxReady(PgsqlReadyIdle), 5);
  Clock := TFakeClock.Create(0);
  Trk := TPgsqlTxTracker.Create();
  try
    Trk.Sync(rsInTransaction);
    Raised := False;
    V := cvUnknown;
    try
      PgsqlCommitTx(T, Clock, Trk, PgsqlNoDeadline);
    except
      on E: Exception do
      begin
        Raised := True;
        V := PgsqlCommitVerdictForError(E);
      end;
    end;
    AssertEquals('commit raised', True, Raised);
    AssertEquals('server refusal aborted', True, V = cvAborted);
    AssertEquals('tracker idle', False, Trk.InTransaction());
    { A stray success value can never slip through: the error path has
      no outcome to mistake for committed. }
    N.Severity := 'ERROR';
    N.SqlState := '23503';
    N.Message := 'violates foreign key';
    N.Detail := '';
    N.Hint := '';
    E2 := EPgsqlServerError.CreateFromNotice(N);
    try
      AssertEquals('direct abort', True,
        PgsqlCommitVerdictForError(E2) = cvAborted);
    finally
      E2.Free();
    end;
  finally
    Trk.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TTransactionsTests.TestCommitLossUnknown;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  Trk: TPgsqlTxTracker;
  V: TPgsqlCommitVerdict;
  W: TPgsqlWriter;
  Partial: string;
begin
  { Truncated backend bytes: a command tag with no terminator and no
    ReadyForQuery — the acknowledgement is lost. }
  W := TPgsqlWriter.Create();
  try
    W.WriteBytes('COMMI');
    Partial := PgsqlEncodeTaggedFrame(PgsqlTagCommandComplete, W.ToBytes());
  finally
    W.Free();
  end;
  T := TScriptedTransport.Create(Partial, 64);
  Clock := TFakeClock.Create(0);
  Trk := TPgsqlTxTracker.Create();
  try
    Trk.Sync(rsInTransaction);
    V := cvCommitted;
    try
      PgsqlCommitTx(T, Clock, Trk, PgsqlNoDeadline);
    except
      on E: Exception do
        V := PgsqlCommitVerdictForError(E);
    end;
    AssertEquals('loss is unknown', True, V = cvUnknown);
    AssertEquals('tracker untouched', True, Trk.InTransaction());
  finally
    Trk.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TTransactionsTests.TestTimeoutVerdictUnknown;
var
  E: EPgsqlTimeout;
begin
  E := EPgsqlTimeout.Create('deadline');
  try
    AssertEquals('timeout unknown', True,
      PgsqlCommitVerdictForError(E) = cvUnknown);
    AssertEquals('nil unknown', True,
      PgsqlCommitVerdictForError(nil) = cvUnknown);
  finally
    E.Free();
  end;
end;

procedure TTransactionsTests.TestRowsRejected;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  Trk: TPgsqlTxTracker;
begin
  T := TScriptedTransport.Create(
    TxRowDescOneInt4() + TxDataRowOne('1') + TxComplete('SELECT 1') +
    TxReady(PgsqlReadyIdle), 9);
  Clock := TFakeClock.Create(0);
  Trk := TPgsqlTxTracker.Create();
  try
    AssertRaises('rows over control path', 'EPgsqlTxError',
      procedure
      var
        O: TPgsqlTxOutcome;
      begin
        O := PgsqlExecControl(T, Clock, 'SELECT 1', PgsqlNoDeadline);
        PgsqlRequireNoRows(O, 'SELECT');
      end);
  finally
    Trk.Free();
    Clock.Free();
    T.Free();
  end;
  { DataRow before any RowDescription fails, like G8. }
  begin
    AssertRaises('row before describe', 'EPgsqlTxError',
      procedure
      var
        P: TPgsqlTxPump;
      begin
        P := TPgsqlTxPump.Create();
        try
          P.Feed(TxDataRowOne('1'));
          P.RunToReady();
        finally
          P.Free();
        end;
      end);
  end;
end;

procedure TTransactionsTests.TestCountMismatch;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
begin
  T := TScriptedTransport.Create(
    TxRowDescOneInt4() + TxDataRowOne('1') + TxComplete('SELECT 2') +
    TxReady(PgsqlReadyIdle), 64);
  Clock := TFakeClock.Create(0);
  try
    AssertRaises('tag count mismatch', 'EPgsqlTxError',
      procedure
      begin
        PgsqlExecControl(T, Clock, 'SELECT 1', PgsqlNoDeadline);
      end);
  finally
    Clock.Free();
    T.Free();
  end;
end;

procedure TTransactionsTests.TestSecondCompletionRejected;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
begin
  T := TScriptedTransport.Create(
    TxComplete('BEGIN') + TxComplete('BEGIN') + TxReady(PgsqlReadyIdle), 64);
  Clock := TFakeClock.Create(0);
  try
    AssertRaises('second completion', 'EPgsqlTxError',
      procedure
      begin
        PgsqlExecControl(T, Clock, 'BEGIN', PgsqlNoDeadline);
      end);
  finally
    Clock.Free();
    T.Free();
  end;
end;

procedure TTransactionsTests.TestReadyWithoutCompletion;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
begin
  T := TScriptedTransport.Create(TxReady(PgsqlReadyIdle), 64);
  Clock := TFakeClock.Create(0);
  try
    AssertRaises('ready without completion', 'EPgsqlTxError',
      procedure
      begin
        PgsqlExecControl(T, Clock, 'BEGIN', PgsqlNoDeadline);
      end);
  finally
    Clock.Free();
    T.Free();
  end;
end;

procedure TTransactionsTests.TestNoticesAndSettings;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  O: TPgsqlTxOutcome;
begin
  T := TScriptedTransport.Create(
    TxNoticeFrame('something happened') +
    PgsqlBuildParameterStatus('DateStyle', 'ISO, MDY') +
    TxComplete('BEGIN') + TxReady(PgsqlReadyInTx), 11);
  Clock := TFakeClock.Create(0);
  try
    O := PgsqlExecControl(T, Clock, 'BEGIN', PgsqlNoDeadline);
    AssertEquals('notice counted', 1, O.NoticeTotal);
    AssertEquals('notice kept', 'something happened', O.Notices[0].Message);
    AssertEquals('one setting', 1, Length(O.Settings));
    AssertEquals('setting name', 'DateStyle', O.Settings[0].Name);
    AssertEquals('setting value', 'ISO, MDY', O.Settings[0].Value);
    AssertEquals('status T', True, O.ReadyStatus = rsInTransaction);
  finally
    Clock.Free();
    T.Free();
  end;
end;

procedure TTransactionsTests.TestDrainCounts;
var
  Pump: TPgsqlTxPump;
  Script: string;
begin
  Script := TxErrorResponse('40001', 'could not serialize') +
    TxNoticeFrame('late notice') + TxReady(PgsqlReadyFailed);
  Pump := TPgsqlTxPump.Create();
  try
    Pump.Feed(Script);
    AssertRaises('drained failure', 'EPgsqlServerError',
      procedure
      begin
        Pump.RunToReady();
      end);
    AssertEquals('one frame drained', 1, Pump.Drained);
    AssertEquals('status E observed', True,
      Pump.Outcome.ReadyStatus = rsFailedTransaction);
    AssertEquals('sqlstate kept', '40001', Pump.Failure.SqlState);
  finally
    Pump.Free();
  end;
end;

procedure TTransactionsTests.TestTrackerGuards;
var
  Trk: TPgsqlTxTracker;
begin
  Trk := TPgsqlTxTracker.Create();
  try
    AssertRaises('commit outside tx', 'EPgsqlTxError',
      procedure
      begin
        Trk.CheckControl('COMMIT');
      end);
    AssertRaises('savepoint outside tx', 'EPgsqlTxError',
      procedure
      begin
        Trk.CheckRecoverable('SAVEPOINT');
      end);
    Trk.Sync(rsInTransaction);
    AssertRaises('begin in tx', 'EPgsqlTxError',
      procedure
      begin
        Trk.CheckBegin();
      end);
    Trk.PushSavepoint('a');
    Trk.PushSavepoint('b');
    AssertEquals('depth two', 2, Trk.SavepointDepth());
    AssertRaises('dup push', 'EPgsqlTxError',
      procedure
      begin
        Trk.PushSavepoint('a');
      end);
    AssertRaises('unknown release', 'EPgsqlTxError',
      procedure
      begin
        Trk.ReleaseSavepoint('zzz');
      end);
    AssertRaises('unknown rollback-to', 'EPgsqlTxError',
      procedure
      begin
        Trk.RollbackToSavepoint('zzz');
      end);
    Trk.Sync(rsFailedTransaction);
    AssertEquals('failed flag', True, Trk.Failed());
    AssertRaises('release while failed', 'EPgsqlTxError',
      procedure
      begin
        Trk.ReleaseSavepoint('b');
      end);
    { Rollback-to is the recovery path: allowed while failed. }
    Trk.RollbackToSavepoint('a');
    AssertEquals('named survives', True, Trk.HasSavepoint('a'));
    AssertEquals('later dropped', False, Trk.HasSavepoint('b'));
    Trk.Sync(rsIdle);
    AssertEquals('idle clears stack', 0, Trk.SavepointDepth());
    AssertEquals('idle clears flags', False, Trk.InTransaction());
  finally
    Trk.Free();
  end;
end;

procedure TTransactionsTests.TestReset;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  Trk: TPgsqlTxTracker;
begin
  T := TScriptedTransport.Create(
    TxComplete('DISCARD ALL') + TxReady(PgsqlReadyIdle), 4);
  Clock := TFakeClock.Create(0);
  Trk := TPgsqlTxTracker.Create();
  try
    Trk.Sync(rsInTransaction);
    AssertRaises('reset in tx refused', 'EPgsqlTxError',
      procedure
      begin
        PgsqlResetSession(T, Clock, Trk, PgsqlNoDeadline);
      end);
    AssertEquals('nothing sent', '', T.Outbox);
    Trk.Sync(rsIdle);
    PgsqlResetSession(T, Clock, Trk, PgsqlNoDeadline);
    AssertEquals('discard sent', PgsqlBuildSimpleQuery('DISCARD ALL'),
      T.Outbox);
  finally
    Trk.Free();
    Clock.Free();
    T.Free();
  end;
end;

{ --- live lane --- }

procedure TTransactionsTests.TestLiveIdentityRollbackGap;
var
  P: TPgsqlConnectionParams;
  Clock: TPgsqlSystemClock;
  Tcp: TPgsqlTcpTransport;
  Trk: TPgsqlTxTracker;
  O: TPgsqlTxOutcome;
  Id1, Id2: Int;
  Opt: TPgsqlTxOptions;
begin
  if not LiveOn() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  P := LiveParams();
  Clock := nil;
  Tcp := LiveOpen(P, Clock);
  Trk := TPgsqlTxTracker.Create();
  try
    Opt := PgsqlDefaultTxOptions();
    O := PgsqlExecControl(Tcp, Clock,
      'CREATE TEMP TABLE g10_idem (id BIGINT GENERATED ALWAYS AS ' +
      'IDENTITY PRIMARY KEY, body TEXT)', Dl(Clock, 5000));
    PgsqlBeginTx(Tcp, Clock, Trk, Opt, Dl(Clock, 5000));
    O := PgsqlExecControl(Tcp, Clock,
      'INSERT INTO g10_idem (body) VALUES (''one'') RETURNING id', Dl(Clock, 5000));
    AssertEquals('one row back', 1, Length(O.Rows));
    Id1 := StrToIntDef(O.Rows[0][0].Data, -1);
    AssertEquals('id sane', True, Id1 > 0);
    PgsqlRollbackTx(Tcp, Clock, Trk, Dl(Clock, 5000));
    AssertEquals('idle after rollback', False, Trk.InTransaction());
    O := PgsqlExecControl(Tcp, Clock,
      'SELECT count(*) FROM g10_idem', Dl(Clock, 5000));
    AssertEquals('row disappeared', '0', O.Rows[0][0].Data);
    PgsqlBeginTx(Tcp, Clock, Trk, Opt, Dl(Clock, 5000));
    O := PgsqlExecControl(Tcp, Clock,
      'INSERT INTO g10_idem (body) VALUES (''two'') RETURNING id', Dl(Clock, 5000));
    Id2 := StrToIntDef(O.Rows[0][0].Data, -1);
    AssertEquals('sequence advanced past rollback', True, Id2 > Id1);
    PgsqlCommitTx(Tcp, Clock, Trk, Dl(Clock, 5000));
    O := PgsqlExecControl(Tcp, Clock,
      'SELECT count(*) FROM g10_idem', Dl(Clock, 5000));
    AssertEquals('second row committed', '1', O.Rows[0][0].Data);
  finally
    Trk.Free();
    Tcp.Free();
    Clock.Free();
  end;
end;

procedure TTransactionsTests.TestLiveQuotedSavepointCycle;
var
  P: TPgsqlConnectionParams;
  Clock: TPgsqlSystemClock;
  Tcp: TPgsqlTcpTransport;
  Trk: TPgsqlTxTracker;
  O: TPgsqlTxOutcome;
  Opt: TPgsqlTxOptions;
begin
  if not LiveOn() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  P := LiveParams();
  Clock := nil;
  Tcp := LiveOpen(P, Clock);
  Trk := TPgsqlTxTracker.Create();
  try
    Opt := PgsqlDefaultTxOptions();
    O := PgsqlExecControl(Tcp, Clock,
      'CREATE TEMP TABLE g10_sp (x INT)', Dl(Clock, 5000));
    PgsqlBeginTx(Tcp, Clock, Trk, Opt, Dl(Clock, 5000));
    PgsqlSavepointTx(Tcp, Clock, Trk, 'odd "q" name', Dl(Clock, 5000));
    O := PgsqlExecControl(Tcp, Clock,
      'INSERT INTO g10_sp VALUES (1)', Dl(Clock, 5000));
    AssertEquals('insert tag', 'INSERT 0 1', O.Tag.Tag);
    PgsqlRollbackToTx(Tcp, Clock, Trk, 'odd "q" name', Dl(Clock, 5000));
    PgsqlReleaseTx(Tcp, Clock, Trk, 'odd "q" name', Dl(Clock, 5000));
    AssertEquals('stack empty', 0, Trk.SavepointDepth());
    PgsqlCommitTx(Tcp, Clock, Trk, Dl(Clock, 5000));
    O := PgsqlExecControl(Tcp, Clock,
      'SELECT count(*) FROM g10_sp', Dl(Clock, 5000));
    AssertEquals('rolled-back savepoint gone', '0', O.Rows[0][0].Data);
  finally
    Trk.Free();
    Tcp.Free();
    Clock.Free();
  end;
end;

procedure TTransactionsTests.TestLiveFailedStatementRecovery;
var
  P: TPgsqlConnectionParams;
  Clock: TPgsqlSystemClock;
  Tcp: TPgsqlTcpTransport;
  Trk: TPgsqlTxTracker;
  O: TPgsqlTxOutcome;
  Opt: TPgsqlTxOptions;
  Raised: Boolean;
  Code: string;
begin
  if not LiveOn() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  P := LiveParams();
  Clock := nil;
  Tcp := LiveOpen(P, Clock);
  Trk := TPgsqlTxTracker.Create();
  try
    Opt := PgsqlDefaultTxOptions();
    O := PgsqlExecControl(Tcp, Clock,
      'CREATE TEMP TABLE g10_fr (x INT)', Dl(Clock, 5000));
    PgsqlBeginTx(Tcp, Clock, Trk, Opt, Dl(Clock, 5000));
    PgsqlSavepointTx(Tcp, Clock, Trk, 's1', Dl(Clock, 5000));
    Raised := False;
    Code := '';
    try
      O := PgsqlExecControl(Tcp, Clock,
        'INSERT INTO g10_fr (nope) VALUES (1)', Dl(Clock, 5000));
    except
      on E: EPgsqlServerError do
      begin
        Raised := True;
        Code := E.SqlState;
      end;
    end;
    AssertEquals('statement failed', True, Raised);
    AssertEquals('undefined column', '42703', Code);
    { The server sits in failed-transaction state; the next verb
      observes it, so the tracker syncs to failed through the verb's
      error path (in-tx-and-failed 25P02). }
    Raised := False;
    Code := '';
    try
      PgsqlSavepointTx(Tcp, Clock, Trk, 's2', Dl(Clock, 5000));
    except
      on E: EPgsqlServerError do
      begin
        Raised := True;
        Code := E.SqlState;
      end;
    end;
    AssertEquals('savepoint refused in aborted tx', True, Raised);
    AssertEquals('in-tx-and-failed code', '25P02', Code);
    AssertEquals('tracker synced to failed', True, Trk.Failed());
    PgsqlRollbackToTx(Tcp, Clock, Trk, 's1', Dl(Clock, 5000));
    AssertEquals('recovered', False, Trk.Failed());
    AssertEquals('still in tx', True, Trk.InTransaction());
    PgsqlRollbackTx(Tcp, Clock, Trk, Dl(Clock, 5000));
    AssertEquals('idle', False, Trk.InTransaction());
  finally
    Trk.Free();
    Tcp.Free();
    Clock.Free();
  end;
end;

procedure TTransactionsTests.TestLiveDeferredCommitAborts;
var
  P: TPgsqlConnectionParams;
  Clock: TPgsqlSystemClock;
  Tcp: TPgsqlTcpTransport;
  Trk: TPgsqlTxTracker;
  O: TPgsqlTxOutcome;
  Opt: TPgsqlTxOptions;
  Raised: Boolean;
  V: TPgsqlCommitVerdict;
begin
  if not LiveOn() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  P := LiveParams();
  Clock := nil;
  Tcp := LiveOpen(P, Clock);
  Trk := TPgsqlTxTracker.Create();
  try
    Opt := PgsqlDefaultTxOptions();
    O := PgsqlExecControl(Tcp, Clock,
      'CREATE TEMP TABLE g10_par (id INT PRIMARY KEY)', Dl(Clock, 5000));
    O := PgsqlExecControl(Tcp, Clock,
      'CREATE TEMP TABLE g10_ch (pid INT REFERENCES g10_par(id) ' +
      'DEFERRABLE INITIALLY DEFERRED)', Dl(Clock, 5000));
    PgsqlBeginTx(Tcp, Clock, Trk, Opt, Dl(Clock, 5000));
    O := PgsqlExecControl(Tcp, Clock,
      'INSERT INTO g10_ch VALUES (999)', Dl(Clock, 5000));
    Raised := False;
    V := cvUnknown;
    try
      PgsqlCommitTx(Tcp, Clock, Trk, Dl(Clock, 5000));
    except
      on E: Exception do
      begin
        Raised := True;
        V := PgsqlCommitVerdictForError(E);
      end;
    end;
    AssertEquals('commit refused', True, Raised);
    AssertEquals('failed commit never committed', True, V = cvAborted);
    AssertEquals('session idle', False, Trk.InTransaction());
  finally
    Trk.Free();
    Tcp.Free();
    Clock.Free();
  end;
end;

procedure TTransactionsTests.TestLiveSessionResetReuse;
var
  P: TPgsqlConnectionParams;
  Clock: TPgsqlSystemClock;
  Tcp: TPgsqlTcpTransport;
  Trk: TPgsqlTxTracker;
  O: TPgsqlTxOutcome;
  Opt: TPgsqlTxOptions;
  Raised: Boolean;
  Code: string;
begin
  if not LiveOn() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  P := LiveParams();
  Clock := nil;
  Tcp := LiveOpen(P, Clock);
  Trk := TPgsqlTxTracker.Create();
  try
    Opt := PgsqlDefaultTxOptions();
    O := PgsqlExecControl(Tcp, Clock,
      'CREATE TEMP TABLE g10_tmp (x INT)', Dl(Clock, 5000));
    O := PgsqlExecControl(Tcp, Clock,
      'INSERT INTO g10_tmp VALUES (7)', Dl(Clock, 5000));
    PgsqlResetSession(Tcp, Clock, Trk, Dl(Clock, 5000));
    Raised := False;
    Code := '';
    try
      O := PgsqlExecControl(Tcp, Clock,
        'INSERT INTO g10_tmp VALUES (8)', Dl(Clock, 5000));
    except
      on E: EPgsqlServerError do
      begin
        Raised := True;
        Code := E.SqlState;
      end;
    end;
    AssertEquals('temp state cleared', True, Raised);
    AssertEquals('undefined table', '42P01', Code);
    { The same session keeps working with a fresh baseline. }
    PgsqlBeginTx(Tcp, Clock, Trk, Opt, Dl(Clock, 5000));
    PgsqlCommitTx(Tcp, Clock, Trk, Dl(Clock, 5000));
    AssertEquals('reused', False, Trk.InTransaction());
  finally
    Trk.Free();
    Tcp.Free();
    Clock.Free();
  end;
end;

initialization
  RegisterTest(TTransactionsTests);

end.
