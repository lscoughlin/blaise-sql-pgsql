{ PostgreSQL wire driver — G2 transport tests (Pgsql.Transport).

  Negotiation policy over scripted peers; exact TCP I/O, deadlines and
  cleanup over loopback sockets; TLS upgrade against a fixture CA with
  wrong-hostname and unknown-CA rejection; and a stalled-read test proving
  another fiber makes progress while a socket read parks. Choreography
  follows the stdlib fiber tests: one RunScheduler per test, the client
  fiber stops the server when done, ResetScheduler at the end. }

unit Pgsql.Test.Transport;

interface

uses
  SysUtils, StrUtils, Async.Fibers, Net.Tcp, Net.Tls, Net.Tls.Provider,
  IO.Files,
  blaise.testing,
  Pgsql.Proto.IO,
  Pgsql.Proto.Transport,
  Pgsql.Proto.Startup,
  Pgsql.Proto.Wire,
  Pgsql.Transport,
  Pgsql.Transport.Tls,
  Pgsql.Test.Harness;

type
  TTransportTests = class(TTestCase)
  published
    procedure TestDialRefusedRaises;
    procedure TestDialUnroutableTimesOut;
    procedure TestDialBadPortRaises;
    procedure TestNegotiateDisableSendsNothing;
    procedure TestNegotiateOpportunisticPlain;
    procedure TestNegotiateRequireRefused;
    procedure TestNegotiateTlsAccepted;
    procedure TestNegotiateLocalTestGate;
    procedure TestNegotiateEofRaises;
    procedure TestNegotiateBadByteRaises;
    procedure TestTcpLoopbackExactIO;
    procedure TestTcpCloseFailsFast;
    procedure TestStalledReadLetsOtherFiberProgress;
    procedure TestReadDeadlineRaisesTimeout;
    procedure TestTlsUpgradeVerifiesPeer;
  end;

implementation

const
  LoopbackEchoPort = 15431;
  LoopbackStallPort = 15432;
  LoopbackTlsPort = 15433;

procedure TTransportTests.TestDialRefusedRaises;
var
  Clock: TFakeClock;
begin
  Clock := TFakeClock.Create(0);
  try
    AssertRaises('refused raises', 'EPgsqlTransportError',
      procedure
      var
        T: IPgsqlTransport;
      begin
        T := PgsqlDialTcp('127.0.0.1', 1, 500, Clock);
        T.Close();
      end);
  finally
    Clock.Free();
  end;
end;

procedure TTransportTests.TestDialUnroutableTimesOut;
var
  Clock: TPgsqlSystemClock;
begin
  { TEST-NET-1 is guaranteed unroutable (RFC 5737): the per-attempt
    deadline fires instead of hanging on the OS default. }
  Clock := TPgsqlSystemClock.Create();
  try
    AssertRaises('unroutable raises', 'EPgsqlTransportError',
      procedure
      var
        T: IPgsqlTransport;
      begin
        T := PgsqlDialTcp('192.0.2.1', 5432, 300, Clock);
        T.Close();
      end);
  finally
    Clock.Free();
  end;
end;

procedure TTransportTests.TestDialBadPortRaises;
var
  Clock: TFakeClock;
begin
  Clock := TFakeClock.Create(0);
  try
    AssertRaises('port zero', 'EPgsqlTransportError',
      procedure
      var
        T: IPgsqlTransport;
      begin
        T := PgsqlDialTcp('127.0.0.1', 0, 500, Clock);
        T.Close();
      end);
    AssertRaises('port huge', 'EPgsqlTransportError',
      procedure
      var
        T: IPgsqlTransport;
      begin
        T := PgsqlDialTcp('127.0.0.1', 70000, 500, Clock);
        T.Close();
      end);
  finally
    Clock.Free();
  end;
end;

procedure TTransportTests.TestNegotiateDisableSendsNothing;
var
  T: TScriptedTransport;
  Got: TPgsqlSslNegotiation;
begin
  T := TScriptedTransport.Create('', 1);
  try
    Got := PgsqlNegotiateTls(T, smDisable, 1000, False);
    AssertEquals('disable stays plain', Ord(snPlain), Ord(Got));
    AssertEquals('nothing sent', '', T.Outbox);
  finally
    T.Free();
  end;
end;

procedure TTransportTests.TestNegotiateOpportunisticPlain;
var
  T: TScriptedTransport;
  Got: TPgsqlSslNegotiation;
begin
  T := TScriptedTransport.Create('N', 1);
  try
    Got := PgsqlNegotiateTls(T, smAllow, 1000, False);
    AssertEquals('allow plain', Ord(snPlain), Ord(Got));
    AssertEquals('sslrequest sent', PgsqlBuildSslRequest(), T.Outbox);
  finally
    T.Free();
  end;
  T := TScriptedTransport.Create('N', 1);
  try
    Got := PgsqlNegotiateTls(T, smPrefer, 1000, False);
    AssertEquals('prefer plain', Ord(snPlain), Ord(Got));
  finally
    T.Free();
  end;
end;

procedure TTransportTests.TestNegotiateRequireRefused;
var
  T: TScriptedTransport;
begin
  T := TScriptedTransport.Create('N', 1);
  try
    AssertRaises('require refused', 'EPgsqlTlsError',
      procedure
      var
        Got: TPgsqlSslNegotiation;
      begin
        Got := PgsqlNegotiateTls(T, smRequire, 1000, False);
      end);
    AssertEquals('sslrequest sent', PgsqlBuildSslRequest(), T.Outbox);
  finally
    T.Free();
  end;
end;

procedure TTransportTests.TestNegotiateTlsAccepted;
var
  T: TScriptedTransport;
  Got: TPgsqlSslNegotiation;
begin
  T := TScriptedTransport.Create('S', 1);
  try
    Got := PgsqlNegotiateTls(T, smPrefer, 1000, False);
    AssertEquals('prefer upgrades', Ord(snTls), Ord(Got));
  finally
    T.Free();
  end;
  T := TScriptedTransport.Create('S', 1);
  try
    Got := PgsqlNegotiateTls(T, smVerifyFull, 1000, False);
    AssertEquals('verify-full upgrades', Ord(snTls), Ord(Got));
  finally
    T.Free();
  end;
end;

procedure TTransportTests.TestNegotiateLocalTestGate;
var
  T: TScriptedTransport;
begin
  T := TScriptedTransport.Create('S', 1);
  try
    AssertRaises('local-test gated', 'EPgsqlTransportError',
      procedure
      var
        Got: TPgsqlSslNegotiation;
      begin
        Got := PgsqlNegotiateTls(T, smLocalTest, 1000, False);
      end);
    AssertEquals('nothing sent when gated', '', T.Outbox);
  finally
    T.Free();
  end;
  T := TScriptedTransport.Create('N', 1);
  try
    AssertRaises('local-test needs TLS', 'EPgsqlTlsError',
      procedure
      var
        Got: TPgsqlSslNegotiation;
      begin
        Got := PgsqlNegotiateTls(T, smLocalTest, 1000, True);
      end);
  finally
    T.Free();
  end;
end;

procedure TTransportTests.TestNegotiateEofRaises;
var
  T: TScriptedTransport;
begin
  T := TScriptedTransport.Create('', 1);
  try
    AssertRaises('eof during probe', 'EPgsqlTlsError',
      procedure
      var
        Got: TPgsqlSslNegotiation;
      begin
        Got := PgsqlNegotiateTls(T, smPrefer, 1000, False);
      end);
  finally
    T.Free();
  end;
end;

procedure TTransportTests.TestNegotiateBadByteRaises;
var
  T: TScriptedTransport;
begin
  T := TScriptedTransport.Create('X', 1);
  try
    AssertRaises('bad reply byte', 'EPgsqlTlsError',
      procedure
      var
        Got: TPgsqlSslNegotiation;
      begin
        Got := PgsqlNegotiateTls(T, smPrefer, 1000, False);
      end);
  finally
    T.Free();
  end;
end;

{ --- loopback echo: exact reads/writes over a real socket pair --- }

type
  TEchoHandler = class(IConnHandler)
    procedure Handle(AConn: TTcpConn);
  end;

procedure TEchoHandler.Handle(AConn: TTcpConn);
var
  Msg: string;
begin
  { The server framework owns the accepted connection (it closes and frees
    it when Handle returns): the handler only performs I/O. }
  Msg := AConn.ReadFull(5);
  AConn.Write('echo:' + Msg);
end;

var
  GEchoServer: TTcpServer;
  GEchoGot: string;

procedure EchoServeFiber(AArg: Pointer);
var
  H: TEchoHandler;
begin
  H := TEchoHandler.Create();
  try
    GEchoServer.Serve(H);
  finally
    H.Free();
  end;
end;

procedure EchoClientFiber(AArg: Pointer);
var
  Clock: TPgsqlSystemClock;
  T: TPgsqlTcpTransport;
  Deadline: Int64;
begin
  FiberSleep(3);
  Clock := TPgsqlSystemClock.Create();
  try
    T := PgsqlDialTcp('127.0.0.1', LoopbackEchoPort, 2000, Clock);
    try
      { Transport calls take ABSOLUTE deadlines; the dial timeout above is
        relative per the dial contract. }
      Deadline := PgsqlDeadlineFromTimeout(Clock.NowMs(), 2000);
      if T.WriteAll('hello', Deadline) then
        GEchoGot := T.ReadFull(10, Deadline);
    finally
      T.Close();
    end;
  finally
    Clock.Free();
  end;
  GEchoServer.Stop();
end;

procedure TTransportTests.TestTcpLoopbackExactIO;
begin
  GEchoServer := TTcpServer.Create(LoopbackEchoPort);
  try
    if not GEchoServer.Start() then
    begin
      Ignore('loopback port busy');
      Exit;
    end;
    GEchoGot := '';
    SpawnFiber(@EchoServeFiber, nil);
    SpawnFiber(@EchoClientFiber, nil);
    RunScheduler();
    AssertEquals('echo round trip', 'echo:hello', GEchoGot);
  finally
    GEchoServer.Free();
    GEchoServer := nil;
    ResetScheduler();
  end;
end;

procedure TTransportTests.TestTcpCloseFailsFast;
var
  Clock: TFakeClock;
  T: TScriptedTransport;
begin
  Clock := TFakeClock.Create(0);
  T := TScriptedTransport.Create('abc', 4);
  try
    AssertEquals('open flag', False, T.IsClosed());
    T.Close();
    AssertEquals('closed', True, T.IsClosed());
    AssertEquals('read after close', '', T.ReadFull(6, PgsqlNoDeadline));
    AssertEquals('write after close', False,
      T.WriteAll('Z', PgsqlNoDeadline));
    T.Close();
    AssertEquals('double close', True, T.IsClosed());
  finally
    T.Free();
    Clock.Free();
  end;
end;

{ --- stalled read: another fiber progresses, then cancels via Close --- }

var
  GStallServer: TTcpServer;
  GStallTransport: IPgsqlTransport;
  GStallClientTask: TFiberTask;
  GStallProgress: Int;
  GStallRead: string;
  GStallCancelled: Boolean;

type
  TStallHandler = class(IConnHandler)
    procedure Handle(AConn: TTcpConn);
  end;

procedure TStallHandler.Handle(AConn: TTcpConn);
begin
  { Hold the connection open past the test's close: the client must be
    released by the peer fiber's Close, not by server EOF. The framework
    frees the connection when Handle returns. }
  FiberSleep(400);
end;

procedure StallServeFiber(AArg: Pointer);
var
  H: TStallHandler;
begin
  H := TStallHandler.Create();
  try
    GStallServer.Serve(H);
  finally
    H.Free();
  end;
end;

procedure StallClientFiber(AArg: Pointer);
var
  Clock: TPgsqlSystemClock;
  T: TPgsqlTcpTransport;
begin
  FiberSleep(3);
  Clock := TPgsqlSystemClock.Create();
  try
    T := PgsqlDialTcp('127.0.0.1', LoopbackStallPort, 2000, Clock);
    GStallTransport := T;
    { No deadline: parks until the progress fiber cancels this fiber.
      Closing the fd alone does not wake a parked reader (the reactor
      drops the closed fd without an event), so the owner cancels. }
    try
      GStallRead := GStallTransport.ReadFull(4, PgsqlNoDeadline);
    except
      on E: EFiberCancelled do
        GStallCancelled := True;
    end;
  finally
    Clock.Free();
  end;
end;

procedure StallProgressFiber(AArg: Pointer);
var
  I: Int;
begin
  FiberSleep(3);
  I := 0;
  while I < 5 do
  begin
    GStallProgress := GStallProgress + 1;
    FiberSleep(20);
    I := I + 1;
  end;
  { Timed cancellation from another fiber while the read is stalled:
    release the parked reader, then clean up the transport. }
  FiberCancel(GStallClientTask);
  if GStallTransport <> nil then
    GStallTransport.Close();
  GStallServer.Stop();
end;

procedure TTransportTests.TestStalledReadLetsOtherFiberProgress;
begin
  GStallServer := TTcpServer.Create(LoopbackStallPort);
  try
    if not GStallServer.Start() then
    begin
      Ignore('loopback port busy');
      Exit;
    end;
    GStallProgress := 0;
    GStallRead := 'unset';
    GStallCancelled := False;
    GStallTransport := nil;
    GStallClientTask := nil;
    SpawnFiber(@StallServeFiber, nil);
    GStallClientTask := SpawnFiber(@StallClientFiber, nil);
    SpawnFiber(@StallProgressFiber, nil);
    RunScheduler();
    AssertEquals('other fiber progressed', 5, GStallProgress);
    AssertEquals('stalled read cancelled, not EOF', True, GStallCancelled);
    AssertEquals('no bytes delivered', 'unset', GStallRead);
    AssertEquals('transport closed', True, GStallTransport.IsClosed());
    GStallTransport := nil;
    GStallClientTask := nil;
  finally
    GStallServer.Free();
    GStallServer := nil;
    ResetScheduler();
  end;
end;

{ --- read deadline over a held-open connection --- }

var
  GTimeoutServer: TTcpServer;
  GTimeoutRaised: Boolean;

procedure TimeoutServeFiber(AArg: Pointer);
var
  H: TStallHandler;
begin
  H := TStallHandler.Create();
  try
    GTimeoutServer.Serve(H);
  finally
    H.Free();
  end;
end;

procedure TimeoutClientFiber(AArg: Pointer);
var
  Clock: TPgsqlSystemClock;
  T: TPgsqlTcpTransport;
  Deadline: Int64;
begin
  FiberSleep(3);
  Clock := TPgsqlSystemClock.Create();
  try
    T := PgsqlDialTcp('127.0.0.1', LoopbackStallPort, 2000, Clock);
    try
      Deadline := PgsqlDeadlineFromTimeout(Clock.NowMs(), 200);
      try
        T.ReadFull(4, Deadline);
      except
        on E: EPgsqlTimeout do
          GTimeoutRaised := True;
      end;
    finally
      T.Close();
    end;
  finally
    Clock.Free();
  end;
  GTimeoutServer.Stop();
end;

procedure TTransportTests.TestReadDeadlineRaisesTimeout;
begin
  GTimeoutServer := TTcpServer.Create(LoopbackStallPort);
  try
    if not GTimeoutServer.Start() then
    begin
      Ignore('loopback port busy');
      Exit;
    end;
    GTimeoutRaised := False;
    SpawnFiber(@TimeoutServeFiber, nil);
    SpawnFiber(@TimeoutClientFiber, nil);
    RunScheduler();
    AssertEquals('deadline raised, no short bytes', True, GTimeoutRaised);
  finally
    GTimeoutServer.Free();
    GTimeoutServer := nil;
    ResetScheduler();
  end;
end;

{ --- TLS upgrade against a fixture CA --- }

var
  GTlsCaFile: string;
  GTlsServer: TTcpServer;
  GTlsCtx: TTlsContext;
  GTlsServerOk: Boolean;
  GTlsClientGot: string;
  GTlsWrongRaised: Boolean;
  GTlsBadCaRaised: Boolean;

type
  TTlsProbeHandler = class(IConnHandler)
    procedure Handle(AConn: TTcpConn);
  end;

procedure TTlsProbeHandler.Handle(AConn: TTcpConn);
var
  Req: string;
  Tls: TTlsConn;
  Msg: string;
begin
  { The framework owns AConn (close + free on return); the TLS session is
    ours. Tls.Free tears down only the SSL state, never the fd. }
  Req := AConn.ReadFull(8);
  if Req <> PgsqlBuildSslRequest() then
    Exit;
  if not AConn.Write('S') then
    Exit;
  Tls := GTlsCtx.NewConn(AConn.Fd, '');
  if Tls = nil then
    Exit;
  try
    Tls.IoTimeoutMs := 3000;
    if not Tls.Handshake() then
      Exit;
    GTlsServerOk := True;
    Msg := Tls.Read(5);
    Tls.Write('srv:' + Msg);
  finally
    Tls.Close();
    Tls.Free();
  end;
end;

procedure TlsServeFiber(AArg: Pointer);
var
  H: TTlsProbeHandler;
begin
  H := TTlsProbeHandler.Create();
  try
    GTlsServer.Serve(H);
  finally
    H.Free();
  end;
end;

function TlsFixturePath(const AName: string): string;
begin
  { CWD depends on the runner: project root under pasbuild, or target/
    when the binary is launched directly (pasbuild stages test resources
    flat into target/, so the bare name works there too). }
  if FileExists('src/test/resources/' + AName) then
    Result := 'src/test/resources/' + AName
  else if FileExists('resources/' + AName) then
    Result := 'resources/' + AName
  else if FileExists(AName) then
    Result := AName
  else if FileExists('../src/test/resources/' + AName) then
    Result := '../src/test/resources/' + AName
  else
    Result := 'src/test/resources/' + AName;
end;

procedure TlsDialAndUpgrade(const AHost, ACaFile: string;
  out AGot: string; out ARaised: Boolean);
var
  Clock: TPgsqlSystemClock;
  Raw: TPgsqlTcpTransport;
  Conn: TTcpConn;
  Tls: IPgsqlTransport;
  Params: TPgsqlConnectionParams;
  Got: TPgsqlSslNegotiation;
  Deadline: Int64;
begin
  AGot := '';
  ARaised := False;
  Clock := TPgsqlSystemClock.Create();
  try
    Raw := PgsqlDialTcp('127.0.0.1', LoopbackTlsPort, 2000, Clock);
    try
      { Absolute deadlines on every transport call from here on. }
      Deadline := PgsqlDeadlineFromTimeout(Clock.NowMs(), 2000);
      Got := PgsqlNegotiateTls(Raw, smLocalTest, Deadline, True);
      if Got <> snTls then
      begin
        ARaised := True;
        Exit;
      end;
      Conn := Raw.Detach();
      Params := PgsqlDefaultParams('postgres', 'postgres');
      Params.Host := AHost;
      Params.SslMode := smLocalTest;
      try
        Tls := PgsqlUpgradeToTls(Params, Conn, ACaFile, 2000, Clock, True);
      except
        on E: EPgsqlError do
        begin
          ARaised := True;
          Exit;
        end;
      end;
      try
        if not Tls.WriteAll('hello', Deadline) then
        begin
          ARaised := True;
          Exit;
        end;
        AGot := Tls.ReadFull(9, Deadline);
      finally
        Tls.Close();
      end;
    finally
      Raw.Close();
    end;
  finally
    Clock.Free();
  end;
end;

procedure TlsGoodClientFiber(AArg: Pointer);
var
  Got: string;
  Raised: Boolean;
begin
  FiberSleep(3);
  TlsDialAndUpgrade('localhost', GTlsCaFile, Got, Raised);
  if Raised then
    GTlsClientGot := 'FAIL'
  else
    GTlsClientGot := Got;
  GTlsServer.Stop();
end;

procedure TlsBadClientsFiber(AArg: Pointer);
var
  Got: string;
  WrongRaised, BadCaRaised: Boolean;
begin
  FiberSleep(3);
  { Wrong hostname: the fixture cert carries localhost. }
  TlsDialAndUpgrade('wrong.invalid', GTlsCaFile, Got, WrongRaised);
  GTlsWrongRaised := WrongRaised and (Got = '');
  { Unknown CA: trust an unrelated CA instead of the fixture one. }
  TlsDialAndUpgrade('localhost', TlsFixturePath('other-ca.pem'),
    Got, BadCaRaised);
  GTlsBadCaRaised := BadCaRaised and (Got = '');
  GTlsServer.Stop();
end;

procedure TTransportTests.TestTlsUpgradeVerifiesPeer;
var
  Reason: string;
begin
  if not TryLoadOpenSSL(Reason) then
  begin
    Ignore('no OpenSSL 3 on this machine: ' + Reason);
    Exit;
  end;
  InstallOpenSSLProvider();
  if not FileExists(TlsFixturePath('fixture-ca.pem')) then
  begin
    Ignore('TLS fixture certificates missing');
    Exit;
  end;
  GTlsCaFile := TlsFixturePath('fixture-ca.pem');
  GTlsServer := TTcpServer.Create(LoopbackTlsPort);
  try
    GTlsCtx := GTlsProvider.CreateServerContext(
      TlsFixturePath('fixture-server.pem'),
      TlsFixturePath('fixture-server-key.pem'));
    if GTlsCtx = nil then
    begin
      Ignore('fixture server context unavailable');
      Exit;
    end;
    try
      if not GTlsServer.Start() then
      begin
        Ignore('loopback port busy');
        Exit;
      end;
      GTlsServerOk := False;
      GTlsClientGot := '';
      SpawnFiber(@TlsServeFiber, nil);
      SpawnFiber(@TlsGoodClientFiber, nil);
      RunScheduler();
      AssertEquals('server completed', True, GTlsServerOk);
      AssertEquals('tls echo', 'srv:hello', GTlsClientGot);
    finally
      GTlsCtx.Free();
      GTlsCtx := nil;
    end;
  finally
    GTlsServer.Free();
    GTlsServer := nil;
    ResetScheduler();
  end;
  { Negative cases against a fresh server: handshake must fail BEFORE any
    application byte crosses, so nothing is received on either side. }
  GTlsServer := TTcpServer.Create(LoopbackTlsPort);
  try
    GTlsCtx := GTlsProvider.CreateServerContext(
      TlsFixturePath('fixture-server.pem'),
      TlsFixturePath('fixture-server-key.pem'));
    if GTlsCtx = nil then
    begin
      Ignore('fixture server context unavailable');
      Exit;
    end;
    try
      if not GTlsServer.Start() then
      begin
        Ignore('loopback port busy');
        Exit;
      end;
      GTlsWrongRaised := False;
      GTlsBadCaRaised := False;
      SpawnFiber(@TlsServeFiber, nil);
      SpawnFiber(@TlsBadClientsFiber, nil);
      RunScheduler();
      AssertEquals('wrong host rejected', True, GTlsWrongRaised);
      AssertEquals('unknown ca rejected', True, GTlsBadCaRaised);
    finally
      GTlsCtx.Free();
      GTlsCtx := nil;
    end;
  finally
    GTlsServer.Free();
    GTlsServer := nil;
    ResetScheduler();
  end;
end;

initialization
  RegisterTest(TTransportTests);

end.
