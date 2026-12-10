{ PostgreSQL wire driver — TCP transport with caller-owned deadlines and
  TLS-negotiation policy.

  Owns plaintext I/O on top of the protocol transport contract
  (Pgsql.Proto.Transport: IPgsqlTransport/IPgsqlClock/deadline helpers)
  using the Blaise fiber-native TCP provider (Net.Tcp):

  - TPgsqlTcpTransport: exact reads/writes with caller-supplied absolute
    deadlines. Short reads happen ONLY at peer EOF; an expired deadline
    raises EPgsqlTimeout (a descendant of EPgsqlTransportError) instead of
    returning short bytes. After Close (idempotent) every call fails fast.
  - PgsqlDialTcp: DNS/connect with a per-attempt connect deadline; refused
    names and unreachable hosts raise EPgsqlTransportError, never nil.
  - PgsqlNegotiateTls: SSLRequest probe + single 'S'/'N' byte, enforcing the
    requested TPgsqlSslMode. smDisable never sends the probe; smAllow and
    smPrefer fall back to plaintext on 'N'; every other mode treats 'N' as
    a hard failure. smLocalTest additionally demands an explicit per-call
    opt-in so fixture CAs can never slip into production paths silently.
  - Detach/upgrade seam: Detach() releases the connected TTcpConn for the
    same-socket TLS upgrade performed by Pgsql.Transport.Tls. The TLS layer
    wraps the SAME connected socket — never a second connection.

  Blocking backend calls fit the bounded fiber executor by construction:
  Net.Tcp parks the calling fiber (never the worker), so another fiber makes
  progress during a stalled socket read; the transport tests prove it on a
  loopback pair. Timed cancellation is two halves: Close-from-another- fiber
  shuts the socket down (the peer observes EOF) and releases the fd with
  fail-fast afterwards, while a fiber parked in a NoDeadline read is released
  by its owner via the runtime's FiberCancel (observed as EFiberCancelled) or
  bounded up front by a deadline. Closing the fd alone does not wake a parked
  reader — the reactor drops the closed fd without an event — so the owner must
  cancel or bound every stall.

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Transport;

interface

uses
  SysUtils, StrUtils, Async.Fibers, Net.Tcp, Net.Sockets,
  Pgsql.Proto.IO, Pgsql.Proto.Transport, Pgsql.Proto.Startup,
  Pgsql.Proto.Wire;

type
  { Transport failure (connect refused, EOF mid-handshake, I/O error). }
  EPgsqlTransportError = class(EPgsqlError);

  { A caller-supplied deadline expired before the I/O completed. }
  EPgsqlTimeout = class(EPgsqlTransportError);

  { TLS negotiation or handshake failure (refused 'N', bad reply, EOF). }
  EPgsqlTlsError = class(EPgsqlTransportError);

  { Peer certificate or hostname verification failure. }
  EPgsqlVerifyError = class(EPgsqlTlsError);

  { Production monotonic clock (CLOCK_MONOTONIC via the fiber runtime). }
  TPgsqlSystemClock = class(TObject, IPgsqlClock)
  public
    function NowMs: Int64;
  end;

  { IPgsqlTransport over a connected TTcpConn with caller-aware deadlines.
    Owns the connection until Detach() releases it for the TLS upgrade. }
  TPgsqlTcpTransport = class(TObject, IPgsqlTransport)
  private
    FConn: TTcpConn;
    FClock: IPgsqlClock;
    function RemainingMs(ADeadlineMs: Int64): Int64;
  public
    constructor Create(AConn: TTcpConn; AClock: IPgsqlClock);
    destructor Destroy; override;
    function ReadFull(ACount: Int; ADeadlineMs: Int64): string;
    function WriteAll(const AData: string; ADeadlineMs: Int64): Boolean;
    procedure Close;
    function IsClosed: Boolean;
    { Release ownership of the live connection for the same-socket TLS
      upgrade. The transport reports closed afterwards. }
    function Detach: TTcpConn;
  end;

  { Outcome of the SSLRequest probe. snTls means the caller must upgrade
    the SAME socket via Pgsql.Transport.Tls before sending startup. }
  TPgsqlSslNegotiation = (snPlain, snTls);

{ Open a plaintext TCP session. Returns the concrete transport (assignable
  to IPgsqlTransport) so the caller can Detach() the socket for the TLS
  upgrade. Raises EPgsqlTransportError when the name does not resolve or
  no address accepts the connection, or when the port is out of range.
  AConnectTimeoutMs bounds each resolved-address attempt (0 waits on the
  OS). }
function PgsqlDialTcp(const AHost: string; APort: Int;
  AConnectTimeoutMs: Int64; AClock: IPgsqlClock): TPgsqlTcpTransport;

{ True when AMode requires TLS (any 'N' reply is fatal). }
function PgsqlModeRequiresTls(AMode: TPgsqlSslMode): Boolean;

{ Send SSLRequest and apply the mode policy to the single reply byte.
  Raises EPgsqlTlsError on EOF, unexpected bytes, or a refused handshake
  the mode forbids; EPgsqlTimeout on deadline; EPgsqlTransportError when
  smLocalTest is used without AAllowTestMode. }
function PgsqlNegotiateTls(ATransport: IPgsqlTransport; AMode: TPgsqlSslMode;
  ADeadlineMs: Int64; AAllowTestMode: Boolean): TPgsqlSslNegotiation;

implementation

function TPgsqlSystemClock.NowMs: Int64;
begin
  Result := MonotonicNowNs() div 1000000;
end;

{ TPgsqlTcpTransport }

constructor TPgsqlTcpTransport.Create(AConn: TTcpConn; AClock: IPgsqlClock);
begin
  inherited Create();
  if AConn = nil then
    raise EPgsqlTransportError.Create('TCP transport needs a connection');
  if AClock = nil then
    raise EPgsqlTransportError.Create('TCP transport needs a clock');
  FConn := AConn;
  FClock := AClock;
end;

destructor TPgsqlTcpTransport.Destroy;
begin
  Self.Close();
  inherited Destroy();
end;

function TPgsqlTcpTransport.RemainingMs(ADeadlineMs: Int64): Int64;
begin
  if ADeadlineMs = PgsqlNoDeadline then
    Result := PgsqlNoDeadline
  else
    Result := ADeadlineMs - FClock.NowMs();
end;

function TPgsqlTcpTransport.ReadFull(ACount: Int; ADeadlineMs: Int64): string;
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
      if (FConn = nil) or FConn.Closed then
        Break;
      if PgsqlExpired(ADeadlineMs, FClock.NowMs()) then
        raise EPgsqlTimeout.Create('PostgreSQL read timed out');
      Remain := RemainingMs(ADeadlineMs);
      if Remain = PgsqlNoDeadline then
        FConn.ReadTimeoutMs := 0
      else
        FConn.ReadTimeoutMs := Remain;
      Chunk := FConn.Read(Need);
      if Chunk = '' then
      begin
        { TTcpConn marks itself closed both on peer EOF and on its own
          read timeout. A reached caller deadline means timeout; anything
          else is EOF — short only at EOF. }
        if PgsqlExpired(ADeadlineMs, FClock.NowMs()) and
          (ADeadlineMs <> PgsqlNoDeadline) then
          raise EPgsqlTimeout.Create('PostgreSQL read timed out');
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

function TPgsqlTcpTransport.WriteAll(const AData: string;
  ADeadlineMs: Int64): Boolean;
var
  Remain: Int64;
begin
  if Length(AData) = 0 then
  begin
    Result := True;
    Exit;
  end;
  if (FConn = nil) or FConn.Closed then
  begin
    Result := False;
    Exit;
  end;
  if PgsqlExpired(ADeadlineMs, FClock.NowMs()) then
    raise EPgsqlTimeout.Create('PostgreSQL write timed out');
  Remain := RemainingMs(ADeadlineMs);
  if Remain = PgsqlNoDeadline then
    FConn.WriteTimeoutMs := 0
  else
    FConn.WriteTimeoutMs := Remain;
  if FConn.Write(AData) then
  begin
    Result := True;
    Exit;
  end;
  { TTcpConn reports False on peer close AND on its own write timeout; the
    caller deadline decides which one this was. NB: a prefix may already
    be on the wire — the framing layer must treat the session as broken. }
  if PgsqlExpired(ADeadlineMs, FClock.NowMs()) and
    (ADeadlineMs <> PgsqlNoDeadline) then
    raise EPgsqlTimeout.Create('PostgreSQL write timed out');
  Result := False;
end;

procedure TPgsqlTcpTransport.Close;
begin
  if FConn <> nil then
  begin
    { Shut the socket down first so the peer observes EOF promptly, then
      release the fd. This alone does NOT wake a fiber parked in a socket
      read on this fd (the reactor drops the closed fd without an event):
      the owner releases such a fiber with FiberCancel, or bounds the
      stall with a deadline. }
    Shutdown(FConn.Fd, SHUT_RDWR);
    FConn.Close();
    FConn.Free();
    FConn := nil;
  end;
end;

function TPgsqlTcpTransport.IsClosed: Boolean;
begin
  Result := (FConn = nil) or FConn.Closed;
end;

function TPgsqlTcpTransport.Detach: TTcpConn;
begin
  Result := FConn;
  FConn := nil;
end;

function PgsqlDialTcp(const AHost: string; APort: Int;
  AConnectTimeoutMs: Int64; AClock: IPgsqlClock): TPgsqlTcpTransport;
var
  Tcp: TTcpClient;
  Conn: TTcpConn;
  WaitMs: Int64;
begin
  if (APort < 1) or (APort > 65535) then
    raise EPgsqlTransportError.Create('Dial: port out of range');
  if AClock = nil then
    raise EPgsqlTransportError.Create('Dial: clock required');
  if AHost = '' then
    raise EPgsqlTransportError.Create('Dial: empty host');
  Tcp := TTcpClient.Create();
  try
    WaitMs := AConnectTimeoutMs;
    if WaitMs < 0 then
      WaitMs := 0;
    Tcp.ConnectTimeoutMs := WaitMs;
    Conn := Tcp.Connect(AHost, UInt16(APort));
  finally
    Tcp.Free();
  end;
  if Conn = nil then
    raise EPgsqlTransportError.Create('PostgreSQL connect failed: ' +
      AHost + ':' + IntToStr(APort));
  Result := TPgsqlTcpTransport.Create(Conn, AClock);
end;

function PgsqlModeRequiresTls(AMode: TPgsqlSslMode): Boolean;
begin
  Result := (AMode = smRequire) or (AMode = smVerifyCA) or
    (AMode = smVerifyFull) or (AMode = smLocalTest);
end;

function PgsqlNegotiateTls(ATransport: IPgsqlTransport; AMode: TPgsqlSslMode;
  ADeadlineMs: Int64; AAllowTestMode: Boolean): TPgsqlSslNegotiation;
var
  Reply: string;
  B: Byte;
begin
  if ATransport = nil then
    raise EPgsqlTransportError.Create('TLS negotiation needs a transport');
  if AMode = smDisable then
  begin
    Result := snPlain;
    Exit;
  end;
  if (AMode = smLocalTest) and (not AAllowTestMode) then
    raise EPgsqlTransportError.Create(
      'smLocalTest refused outside explicit test mode');
  if not ATransport.WriteAll(PgsqlBuildSslRequest(), ADeadlineMs) then
    raise EPgsqlTlsError.Create(
      'TLS negotiation: failed to send SSLRequest');
  Reply := ATransport.ReadFull(1, ADeadlineMs);
  if Length(Reply) <> 1 then
    raise EPgsqlTlsError.Create(
      'TLS negotiation: server closed the connection');
  B := Byte(Reply[0]);
  if B = 83 then
  begin
    { 'S': the server accepts TLS on this same socket. }
    Result := snTls;
    Exit;
  end;
  if B = 78 then
  begin
    { 'N': plaintext only. }
    if (AMode = smAllow) or (AMode = smPrefer) then
    begin
      Result := snPlain;
      Exit;
    end;
    raise EPgsqlTlsError.Create(
      'TLS negotiation: server refused TLS but the mode requires it');
  end;
  raise EPgsqlTlsError.Create('TLS negotiation: unexpected reply byte');
end;

end.
