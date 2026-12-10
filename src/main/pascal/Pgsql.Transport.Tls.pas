{ PostgreSQL wire driver — same-socket TLS upgrade.

  Completes the plaintext-to-TLS path Pgsql.Transport negotiates: after
  PgsqlNegotiateTls reports snTls, PgsqlUpgradeToTls performs the client
  handshake on the SAME connected socket and returns an IPgsqlTransport
  speaking encrypted PostgreSQL. Ownership of the raw TTcpConn moves into
  the upgrade in every path — success hands it to the TTlsStream, failure
  frees it before raising — so callers never double-close the fd.

  Mode policy (SNI = host, CA = fixture file and/or OS store):

  - smAllow / smPrefer / smRequire: encryption without peer verification
    (SNI still sent). smRequire differs from smPrefer only in that the
    negotiation already refused a plaintext downgrade.
  - smVerifyCA: peer chain verified against ACaFile (or the OS store when
    ACaFile is empty); no hostname pin.
  - smVerifyFull: chain verification plus hostname pin (SSL_set1_host).
  - smLocalTest: like smVerifyFull but demands a fixture CA file AND the
    explicit AAllowTestMode opt-in; used by tests against a fixture CA.

  This unit binds OpenSSL at RUNTIME (dlopen, never a load-time dependency:
  see Net.Tls.Provider), so importing it never changes the link closure —
  but a handshake needs OpenSSL 3 on the machine, and callers handle
  ETlsUnavailable/EPgsqlTlsError accordingly. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Transport.Tls;

interface

uses
  SysUtils, StrUtils, Async.Fibers, Net.Tcp, Net.Tls, Net.Tls.Provider,
  Net.Sockets,
  Pgsql.Proto.IO, Pgsql.Proto.Transport, Pgsql.Proto.Startup,
  Pgsql.Transport;

type
  { IPgsqlTransport over an established TTlsStream. Deadlines are enforced
    against the caller clock between reads and at the TLS layer (IoTimeout)
    during each call; a reached deadline raises EPgsqlTimeout, peer EOF
    returns short — same contract as the TCP transport. }
  TPgsqlTlsTransport = class(TObject, IPgsqlTransport)
  private
    FStream: TTlsStream;
    FTls: TTlsConn;
    FClock: IPgsqlClock;
  public
    constructor Create(AStream: TTlsStream; ATls: TTlsConn;
      AClock: IPgsqlClock);
    destructor Destroy; override;
    function ReadFull(ACount: Int; ADeadlineMs: Int64): string;
    function WriteAll(const AData: string; ADeadlineMs: Int64): Boolean;
    procedure Close;
    function IsClosed: Boolean;
  end;

{ Upgrade a detached, SSLRequest-accepted TTcpConn to TLS. Consumes AConn
  in every path (see unit contract). ACaFile adds fixture-CA trust on top
  of the OS store ('' = OS store only). AIoTimeoutMs bounds each wait
  inside the handshake (0 waits indefinitely). Raises EPgsqlTlsError on
  handshake failure and EPgsqlVerifyError when the peer or CA is rejected. }
function PgsqlUpgradeToTls(const AParams: TPgsqlConnectionParams;
  AConn: TTcpConn; const ACaFile: string; AIoTimeoutMs: Int64;
  AClock: IPgsqlClock; AAllowTestMode: Boolean): IPgsqlTransport;

implementation

{ TPgsqlTlsTransport }

constructor TPgsqlTlsTransport.Create(AStream: TTlsStream; ATls: TTlsConn;
  AClock: IPgsqlClock);
begin
  inherited Create();
  if AStream = nil then
    raise EPgsqlTransportError.Create('TLS transport needs a stream');
  if ATls = nil then
    raise EPgsqlTransportError.Create('TLS transport needs a TLS session');
  if AClock = nil then
    raise EPgsqlTransportError.Create('TLS transport needs a clock');
  FStream := AStream;
  FTls := ATls;
  FClock := AClock;
end;

destructor TPgsqlTlsTransport.Destroy;
begin
  Self.Close();
  inherited Destroy();
end;

function TPgsqlTlsTransport.ReadFull(ACount: Int; ADeadlineMs: Int64): string;
var
  SB: TStringBuilder;
  Need: Int;
  Chunk: string;
  Remain: Int64;
begin
  SB := TStringBuilder.Create();
  try
    Need := ACount;
    if Need < 0 then
      Need := 0;
    while Need > 0 do
    begin
      if (FStream = nil) or FStream.Closed then
        Break;
      if PgsqlExpired(ADeadlineMs, FClock.NowMs()) then
        raise EPgsqlTimeout.Create('PostgreSQL TLS read timed out');
      Remain := PgsqlNoDeadline;
      if ADeadlineMs <> PgsqlNoDeadline then
        Remain := ADeadlineMs - FClock.NowMs();
      if Remain = PgsqlNoDeadline then
        FTls.IoTimeoutMs := 0
      else
        FTls.IoTimeoutMs := Remain;
      Chunk := FStream.Read(Need);
      if Chunk = '' then
      begin
        if PgsqlExpired(ADeadlineMs, FClock.NowMs()) and
          (ADeadlineMs <> PgsqlNoDeadline) then
          raise EPgsqlTimeout.Create('PostgreSQL TLS read timed out');
        Break;
      end;
      SB.Append(Chunk);
      Need := Need - Length(Chunk);
    end;
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

function TPgsqlTlsTransport.WriteAll(const AData: string;
  ADeadlineMs: Int64): Boolean;
var
  Remain: Int64;
begin
  if Length(AData) = 0 then
  begin
    Result := True;
    Exit;
  end;
  if (FStream = nil) or FStream.Closed then
  begin
    Result := False;
    Exit;
  end;
  if PgsqlExpired(ADeadlineMs, FClock.NowMs()) then
    raise EPgsqlTimeout.Create('PostgreSQL TLS write timed out');
  Remain := PgsqlNoDeadline;
  if ADeadlineMs <> PgsqlNoDeadline then
    Remain := ADeadlineMs - FClock.NowMs();
  if Remain = PgsqlNoDeadline then
    FTls.IoTimeoutMs := 0
  else
    FTls.IoTimeoutMs := Remain;
  if FStream.Write(AData) then
  begin
    Result := True;
    Exit;
  end;
  if PgsqlExpired(ADeadlineMs, FClock.NowMs()) and
    (ADeadlineMs <> PgsqlNoDeadline) then
    raise EPgsqlTimeout.Create('PostgreSQL TLS write timed out');
  Result := False;
end;

procedure TPgsqlTlsTransport.Close;
begin
  if FStream <> nil then
  begin
    { Peer-observable EOF before teardown (same limit as the TCP
      transport: the owner releases a parked reader with FiberCancel). }
    if FTls <> nil then
      Shutdown(FTls.Fd, SHUT_RDWR);
    FStream.Close();
    FStream.Free();
    FStream := nil;
  end;
  FTls := nil;
end;

function TPgsqlTlsTransport.IsClosed: Boolean;
begin
  Result := (FStream = nil) or FStream.Closed;
end;

procedure FailUpgrade(AConn: TTcpConn; ACtx: TTlsContext; ATls: TTlsConn;
  const AMsg: string);
begin
  if ATls <> nil then
    ATls.Free();
  if ACtx <> nil then
    ACtx.Free();
  if AConn <> nil then
  begin
    AConn.Close();
    AConn.Free();
  end;
  raise EPgsqlTlsError.Create(AMsg);
end;

function PgsqlUpgradeToTls(const AParams: TPgsqlConnectionParams;
  AConn: TTcpConn; const ACaFile: string; AIoTimeoutMs: Int64;
  AClock: IPgsqlClock; AAllowTestMode: Boolean): IPgsqlTransport;
var
  Ctx: TTlsContext;
  Tls: TTlsConn;
  Stream: TTlsStream;
  Verify: Boolean;
  SniHost: string;
begin
  if AConn = nil then
    raise EPgsqlTransportError.Create('TLS upgrade needs a connection');
  if AClock = nil then
  begin
    AConn.Close();
    AConn.Free();
    raise EPgsqlTransportError.Create('TLS upgrade needs a clock');
  end;
  if AParams.SslMode = smDisable then
  begin
    AConn.Close();
    AConn.Free();
    raise EPgsqlTransportError.Create(
      'TLS upgrade refused: mode is smDisable');
  end;
  if (AParams.SslMode = smLocalTest) and (not AAllowTestMode) then
  begin
    AConn.Close();
    AConn.Free();
    raise EPgsqlTransportError.Create(
      'smLocalTest refused outside explicit test mode');
  end;
  if (AParams.SslMode = smLocalTest) and (ACaFile = '') then
  begin
    AConn.Close();
    AConn.Free();
    raise EPgsqlVerifyError.Create(
      'smLocalTest needs a fixture CA file');
  end;
  InstallOpenSSLProvider();
  if GTlsProvider = nil then
  begin
    AConn.Close();
    AConn.Free();
    raise EPgsqlTlsError.Create(
      'TLS requested but no TLS provider is installed');
  end;
  Verify := (AParams.SslMode = smVerifyCA) or
    (AParams.SslMode = smVerifyFull) or (AParams.SslMode = smLocalTest);
  SniHost := AParams.Host;
  if AParams.SslMode = smVerifyCA then
    SniHost := '';
  Ctx := GTlsProvider.CreateClientContext(Verify);
  if Ctx = nil then
    FailUpgrade(AConn, nil, nil,
      'TLS upgrade: could not create client context');
  if ACaFile <> '' then
  begin
    if not Ctx.TrustCertFile(ACaFile) then
      FailUpgrade(AConn, Ctx, nil,
        'TLS upgrade: fixture CA could not be loaded');
  end;
  Tls := Ctx.NewConn(AConn.Fd, SniHost);
  if Tls = nil then
    FailUpgrade(AConn, Ctx, nil, 'TLS upgrade: session failed');
  Tls.IoTimeoutMs := AIoTimeoutMs;
  if not Tls.Handshake() then
    FailUpgrade(AConn, Ctx, Tls,
      'TLS upgrade: handshake failed (peer rejected or unreachable)');
  Stream := TTlsStream.Create(AConn, Ctx, Tls);
  Result := TPgsqlTlsTransport.Create(Stream, Tls, AClock);
end;

end.
