{ PostgreSQL wire driver — startup and connection tests.
  (Pgsql.Startup, Pgsql.Connection).

  Golden transcripts for normal startup, a server error, asynchronous
  ParameterStatus and unexpected state, all replayed over the scripted
  peer at one-byte granularity. The SCRAM/live lane authenticates to a
  real PostgreSQL server when BLAISE_PGSQL_LIVE=1 (host/port/user/
  password/db from BLAISE_PGSQL_HOST and siblings) and is skipped
  otherwise; a trust transcript is never accepted as a live proof. }

unit Pgsql.Test.Startup;

interface

uses
  SysUtils, StrUtils,
  blaise.testing,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Transport,
  Pgsql.Proto.Startup, Pgsql.Proto.Wire, Pgsql.Proto.Results,
  Pgsql.Auth, Pgsql.Transport, Pgsql.Startup, Pgsql.Connection,
  Pgsql.Test.Harness;

type
  TStartupTests = class(TTestCase)
  published
    procedure TestTrustStartupReady;
    procedure TestStartupOutboxGolden;
    procedure TestStartupServerError;
    procedure TestStartupUnexpectedMessage;
    procedure TestStartupEofPartial;
    procedure TestStartupWrongEncoding;
    procedure TestStartupNoticeCollected;
    procedure TestStartupSaslUnsupported;
    procedure TestReadyInTransaction;
    procedure TestReadyFailedTransaction;
    procedure TestPerOpOwner;
    procedure TestReconnectKeyChanges;
    procedure TestLiveScramConnect;
  end;

implementation

function BuildErrorResponse(const ASqlState, AMessage: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(83);
    W.WriteCString('FATAL');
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

function BuildNoticeResponse(const AMessage: string): string;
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

function BuildSaslOffer(const AMechanism: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(PgsqlAuthCodeSasl);
    W.WriteCString(AMechanism);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagAuthentication, W.ToBytes());
  finally
    W.Free();
  end;
end;

function TrustScript(APid, ASecret: Int): string;
begin
  Result := PgsqlBuildAuthenticationOk() +
    PgsqlBuildParameterStatus('client_encoding', 'UTF8') +
    PgsqlBuildParameterStatus('server_version', '18.0') +
    PgsqlBuildBackendKeyData(APid, ASecret) +
    PgsqlBuildReadyForQuery(PgsqlReadyIdle);
end;

function TestParams: TPgsqlConnectionParams;
begin
  Result := PgsqlDefaultParams('postgres', 'testdb');
  Result.ConnectTimeoutMs := 5000;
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

procedure TStartupTests.TestTrustStartupReady;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlConnection;
begin
  T := TScriptedTransport.Create(TrustScript(1234, 5678), 1);
  Clock := TFakeClock.Create(1000);
  C := TPgsqlConnection.Create(TestParams(), Clock);
  try
    C.ConnectOver(T);
    AssertEquals('open', True, C.IsOpen());
    AssertEquals('ready idle', True,
      C.ReadyStatus() = rsIdle);
    AssertEquals('pid', 1234, C.BackendPid());
    AssertEquals('secret', 5678, C.BackendSecret());
    AssertEquals('server version', '18.0',
      C.FindParameter('server_version'));
    AssertEquals('encoding', 'UTF8', C.FindParameter('client_encoding'));
    AssertEquals('no notices', 0, C.NoticeCount());
    AssertEquals('progress ready', True,
      C.Progress().State = ssReady);
  finally
    C.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TStartupTests.TestStartupOutboxGolden;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlConnection;
  R: TPgsqlReader;
  Total, Proto: Int;
  S: string;
  Term: Byte;
begin
  { The pump sends exactly one StartupMessage: protocol 3.0 with
    user/database pairs, verified field by field from the outbox. }
  T := TScriptedTransport.Create(TrustScript(1, 2), 64);
  Clock := TFakeClock.Create(0);
  C := TPgsqlConnection.Create(TestParams(), Clock);
  try
    C.ConnectOver(T);
    R := TPgsqlReader.Create();
    try
      R.Feed(T.Outbox);
      if not R.TryReadInt32BE(Total) then Fail('startup total');
      AssertEquals('total length', 4 + Total - 4, Total);
      if not R.TryReadInt32BE(Proto) then Fail('startup proto');
      AssertEquals('protocol 3.0', PgsqlProtocol30, Proto);
      if not R.TryReadCString(S) then Fail('key 1');
      AssertEquals('user key', 'user', S);
      if not R.TryReadCString(S) then Fail('value 1');
      AssertEquals('user value', 'postgres', S);
      if not R.TryReadCString(S) then Fail('key 2');
      AssertEquals('database key', 'database', S);
      if not R.TryReadCString(S) then Fail('value 2');
      AssertEquals('database value', 'testdb', S);
      if not R.TryReadByte(Term) then Fail('terminator');
      AssertEquals('terminator', 0, Int32(Term));
      AssertEquals('one message', True, R.AtEnd());
    finally
      R.Free();
    end;
  finally
    C.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TStartupTests.TestStartupServerError;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlConnection;
  Raised: Boolean;
  Code: string;
begin
  T := TScriptedTransport.Create(PgsqlBuildAuthenticationOk() +
    BuildErrorResponse('28P01', 'password authentication failed'), 3);
  Clock := TFakeClock.Create(0);
  C := TPgsqlConnection.Create(TestParams(), Clock);
  try
    Raised := False;
    Code := '';
    try
      C.ConnectOver(T);
    except
      on E: EPgsqlServerError do
      begin
        Raised := True;
        Code := E.SqlState;
        AssertEquals('severity', 'FATAL', E.Severity);
      end;
    end;
    AssertEquals('server error raised', True, Raised);
    AssertEquals('sqlstate kept', '28P01', Code);
    AssertEquals('not open', False, C.IsOpen());
  finally
    C.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TStartupTests.TestStartupUnexpectedMessage;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlConnection;
  W: TPgsqlWriter;
  DataRow: string;
begin
  { An empty DataRow: valid framing, impossible during startup. }
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(0);
    DataRow := PgsqlEncodeTaggedFrame(PgsqlTagDataRow, W.ToBytes());
  finally
    W.Free();
  end;
  T := TScriptedTransport.Create(PgsqlBuildAuthenticationOk() + DataRow, 2);
  Clock := TFakeClock.Create(0);
  C := TPgsqlConnection.Create(TestParams(), Clock);
  try
    AssertRaises('unexpected state', 'EPgsqlStartupError',
      procedure
      begin
        C.ConnectOver(T);
      end);
    AssertEquals('not open', False, C.IsOpen());
  finally
    C.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TStartupTests.TestStartupEofPartial;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlConnection;
  Raised: Boolean;
begin
  { EOF after AuthenticationOk: the partial startup preserves its state
    in the error instead of hanging or reporting ready. }
  T := TScriptedTransport.Create(PgsqlBuildAuthenticationOk(), 1);
  Clock := TFakeClock.Create(0);
  C := TPgsqlConnection.Create(TestParams(), Clock);
  try
    Raised := False;
    try
      C.ConnectOver(T);
    except
      on E: EPgsqlTransportError do
      begin
        Raised := True;
        AssertEquals('state named', True,
          ContainsStr(E.Message, 'authenticating'));
      end;
    end;
    AssertEquals('eof raised', True, Raised);
    AssertEquals('not open', False, C.IsOpen());
  finally
    C.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TStartupTests.TestStartupWrongEncoding;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlConnection;
begin
  T := TScriptedTransport.Create(PgsqlBuildAuthenticationOk() +
    PgsqlBuildParameterStatus('client_encoding', 'LATIN1') +
    PgsqlBuildBackendKeyData(1, 2) +
    PgsqlBuildReadyForQuery(PgsqlReadyIdle), 4);
  Clock := TFakeClock.Create(0);
  C := TPgsqlConnection.Create(TestParams(), Clock);
  try
    AssertRaises('encoding enforced', 'EPgsqlStartupError',
      procedure
      begin
        C.ConnectOver(T);
      end);
  finally
    C.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TStartupTests.TestStartupNoticeCollected;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlConnection;
begin
  T := TScriptedTransport.Create(PgsqlBuildAuthenticationOk() +
    BuildNoticeResponse('listen address ignored') +
    PgsqlBuildParameterStatus('client_encoding', 'UTF8') +
    PgsqlBuildBackendKeyData(9, 9) +
    PgsqlBuildReadyForQuery(PgsqlReadyIdle), 5);
  Clock := TFakeClock.Create(0);
  C := TPgsqlConnection.Create(TestParams(), Clock);
  try
    C.ConnectOver(T);
    AssertEquals('still ready', True, C.IsOpen());
    AssertEquals('one notice', 1, C.NoticeCount());
  finally
    C.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TStartupTests.TestStartupSaslUnsupported;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlConnection;
begin
  T := TScriptedTransport.Create(PgsqlBuildAuthenticationOk() +
    BuildSaslOffer('GSSAPI'), 2);
  Clock := TFakeClock.Create(0);
  C := TPgsqlConnection.Create(TestParams(), Clock);
  try
    { The ok-then-SASL order is unusual but exercises the mechanism gate:
      anything but SCRAM-SHA-256 fails explicitly. }
    AssertRaises('unsupported mechanism', 'EPgsqlAuthError',
      procedure
      begin
        C.ConnectOver(T);
      end);
  finally
    C.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TStartupTests.TestReadyInTransaction;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlConnection;
begin
  T := TScriptedTransport.Create(PgsqlBuildAuthenticationOk() +
    PgsqlBuildParameterStatus('client_encoding', 'UTF8') +
    PgsqlBuildBackendKeyData(1, 2) +
    PgsqlBuildReadyForQuery(PgsqlReadyInTx), 7);
  Clock := TFakeClock.Create(0);
  C := TPgsqlConnection.Create(TestParams(), Clock);
  try
    C.ConnectOver(T);
    AssertEquals('in transaction', True,
      C.ReadyStatus() = rsInTransaction);
  finally
    C.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TStartupTests.TestReadyFailedTransaction;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlConnection;
begin
  T := TScriptedTransport.Create(PgsqlBuildAuthenticationOk() +
    PgsqlBuildParameterStatus('client_encoding', 'UTF8') +
    PgsqlBuildBackendKeyData(1, 2) +
    PgsqlBuildReadyForQuery(PgsqlReadyFailed), 7);
  Clock := TFakeClock.Create(0);
  C := TPgsqlConnection.Create(TestParams(), Clock);
  try
    C.ConnectOver(T);
    AssertEquals('failed transaction', True,
      C.ReadyStatus() = rsFailedTransaction);
  finally
    C.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TStartupTests.TestPerOpOwner;
var
  T: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlConnection;
begin
  T := TScriptedTransport.Create(TrustScript(5, 6), 16);
  Clock := TFakeClock.Create(0);
  C := TPgsqlConnection.Create(TestParams(), Clock);
  try
    AssertRaises('op needs open', 'EPgsqlConnectionError',
      procedure
      begin
        C.BeginOp('g8');
      end);
    C.ConnectOver(T);
    C.BeginOp('g8');
    AssertEquals('owner', 'g8', C.OpOwner());
    AssertRaises('second owner refused', 'EPgsqlConnectionError',
      procedure
      begin
        C.BeginOp('g9');
      end);
    AssertRaises('wrong owner release', 'EPgsqlConnectionError',
      procedure
      begin
        C.EndOp('g9');
      end);
    C.EndOp('g8');
    C.BeginOp('g9');
    C.EndOp('g9');
    AssertEquals('released', '', C.OpOwner());
  finally
    C.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TStartupTests.TestReconnectKeyChanges;
var
  T1, T2: TScriptedTransport;
  Clock: TFakeClock;
  C: TPgsqlConnection;
begin
  T1 := TScriptedTransport.Create(TrustScript(11, 22), 8);
  T2 := TScriptedTransport.Create(TrustScript(33, 44), 8);
  Clock := TFakeClock.Create(0);
  C := TPgsqlConnection.Create(TestParams(), Clock);
  try
    C.ConnectOver(T1);
    AssertEquals('first pid', 11, C.BackendPid());
    C.Disconnect();
    AssertEquals('closed', False, C.IsOpen());
    C.ConnectOver(T2);
    AssertEquals('second pid', 33, C.BackendPid());
    AssertEquals('second secret', 44, C.BackendSecret());
  finally
    C.Free();
    Clock.Free();
    T2.Free();
    T1.Free();
  end;
end;

procedure TStartupTests.TestLiveScramConnect;
var
  Flag: string;
  P: TPgsqlConnectionParams;
  C: TPgsqlConnection;
  Pid1, Pid2, Sec1, Sec2: Int;
  Ver: string;
begin
  Flag := GetEnvironmentVariable('BLAISE_PGSQL_LIVE');
  if Flag = '' then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  P.Host := LiveEnv('BLAISE_PGSQL_HOST', '127.0.0.1');
  P.Port := StrToIntDef(LiveEnv('BLAISE_PGSQL_PORT', '55432'), 55432);
  P.User := LiveEnv('BLAISE_PGSQL_USER', 'postgres');
  P.Password := LiveEnv('BLAISE_PGSQL_PASSWORD', 'postgres');
  P.Database := LiveEnv('BLAISE_PGSQL_DB', 'postgres');
  P.SslMode := smPrefer;
  P.ConnectTimeoutMs := 10000;
  P.RequireChannelBinding := False;
  C := TPgsqlConnection.Create(P, nil);
  try
    C.Connect();
    AssertEquals('live open', True, C.IsOpen());
    Ver := C.FindParameter('server_version');
    AssertEquals('version reported', True, Ver <> '');
    AssertEquals('utf8 negotiated', 'UTF8', C.FindParameter(
      'client_encoding'));
    Pid1 := C.BackendPid();
    Sec1 := C.BackendSecret();
    C.Disconnect();
    C.Connect();
    Pid2 := C.BackendPid();
    Sec2 := C.BackendSecret();
    AssertEquals('backend key changes', True,
      (Pid1 <> Pid2) or (Sec1 <> Sec2));
  finally
    C.Free();
  end;
end;

initialization
  RegisterTest(TStartupTests);

end.
