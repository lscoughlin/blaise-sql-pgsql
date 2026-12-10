{ PostgreSQL wire driver — session ownership.

  TPgsqlConnection owns one backend session end to end: TCP dial,
  SSLRequest/TLS negotiation on the same socket (transport), the 3.0 startup
  pump (Pgsql.Startup: auth, notices, ParameterStatus, BackendKeyData,
  ReadyForQuery) and teardown. The connector (Pgsql.Connector) holds one
  of these until pooling (pool) owns multiplexing.

  Exactly one operation owns the reader/writer at a time (BeginOp/EndOp with
  the owner's name); a second concurrent BeginOp raises instead of interleaving
  frames. BackendPid/Secret expose the cancel identity cancellation keys its
  CancelRequest off. Disconnect is idempotent and safe when never connected;
  partial startup and EOF preserve the progress snapshot for lifecycle
  diagnostics.

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Connection;

interface

uses
  SysUtils, StrUtils,
  Pgsql.Proto.IO, Pgsql.Proto.Transport, Pgsql.Proto.Startup,
  Pgsql.Proto.Results,
  Pgsql.Transport, Pgsql.Transport.Tls, Pgsql.Startup;

type
  { Session failure: bad parameters, double connect, busy session,
    owner mismatch on release. Transport/auth/server errors propagate
    as their own typed descendants. }
  EPgsqlConnectionError = class(EPgsqlError);

  { One owned backend session. Create with the connection parameters and
    an optional clock (nil takes the monotonic system clock); Connect
    dials and handshakes, Disconnect tears down. ConnectOver runs the
    startup pump on a caller-supplied transport — the scripted-peer seam
    unit tests use instead of a socket. }
  TPgsqlConnection = class
  private
    FParams: TPgsqlConnectionParams;
    FClock: IPgsqlClock;
    FTransport: IPgsqlTransport;
    FProgress: TPgsqlStartupProgress;
    FParameters: array of TPgsqlParameter;
    FNotices: array of TPgsqlNotice;
    FBusy: Boolean;
    FOwner: string;
    procedure CheckParams;
    procedure TakeStartup(const AResult: TPgsqlStartupResult);
  public
    constructor Create(const AParams: TPgsqlConnectionParams;
      AClock: IPgsqlClock);
    destructor Destroy; override;
    { Dial, negotiate TLS, run startup. Raises EPgsqlConnectionError when
      already open; transport/auth/server errors propagate typed. }
    procedure Connect;
    { Run the startup pump over ATransport (no dial, no TLS upgrade).
      Raises EPgsqlConnectionError when already open. }
    procedure ConnectOver(ATransport: IPgsqlTransport);
    { Tear down the session; idempotent, safe when never connected. }
    procedure Disconnect;
    function IsOpen: Boolean;
    { Claim the reader/writer for one operation. Raises
      EPgsqlConnectionError when another owner holds it. }
    procedure BeginOp(const AOwner: string);
    { Release the reader/writer. Raises when not held or held by
      another owner. }
    procedure EndOp(const AOwner: string);
    function OpOwner: string;
    { Live transport for the G9 session pump (nil when closed). The
      session borrows it under BeginOp/EndOp; it never takes ownership. }
    function Transport: IPgsqlTransport;
    function Params: TPgsqlConnectionParams;
    function Progress: TPgsqlStartupProgress;
    function ReadyStatus: TPgsqlReadyStatus;
    function BackendPid: Int;
    function BackendSecret: Int;
    function FindParameter(const AName: string): string;
    function ParameterCount: Int;
    function NoticeCount: Int;
  end;

implementation

constructor TPgsqlConnection.Create(const AParams: TPgsqlConnectionParams;
  AClock: IPgsqlClock);
begin
  inherited Create();
  FParams := AParams;
  if AClock = nil then
    FClock := TPgsqlSystemClock.Create()
  else
    FClock := AClock;
  FTransport := nil;
  FProgress.State := ssInit;
  FProgress.AuthMethod := amUnknown;
  FProgress.ReadyStatus := rsIdle;
  FProgress.BackendPid := 0;
  FProgress.BackendSecret := 0;
  SetLength(FParameters, 0);
  SetLength(FNotices, 0);
  FBusy := False;
  FOwner := '';
end;

destructor TPgsqlConnection.Destroy;
begin
  Self.Disconnect();
  inherited Destroy();
end;

procedure TPgsqlConnection.CheckParams;
begin
  if FParams.Host = '' then
    raise EPgsqlConnectionError.Create(
      'PostgreSQL connect: empty host');
  if (FParams.Port < 1) or (FParams.Port > 65535) then
    raise EPgsqlConnectionError.Create(
      'PostgreSQL connect: port out of range');
  if FParams.User = '' then
    raise EPgsqlConnectionError.Create(
      'PostgreSQL connect: empty user');
  if FParams.Database = '' then
    raise EPgsqlConnectionError.Create(
      'PostgreSQL connect: empty database');
end;

procedure TPgsqlConnection.TakeStartup(const AResult: TPgsqlStartupResult);
var
  I: Int;
begin
  FProgress := AResult.Progress;
  SetLength(FParameters, Length(AResult.Parameters));
  I := 0;
  while I < Length(AResult.Parameters) do
  begin
    FParameters[I] := AResult.Parameters[I];
    I := I + 1;
  end;
  SetLength(FNotices, Length(AResult.Notices));
  I := 0;
  while I < Length(AResult.Notices) do
  begin
    FNotices[I] := AResult.Notices[I];
    I := I + 1;
  end;
end;

procedure TPgsqlConnection.Connect;
var
  Tcp: TPgsqlTcpTransport;
  Neg: TPgsqlSslNegotiation;
  Deadline: Int64;
  Res: TPgsqlStartupResult;
begin
  if FTransport <> nil then
    raise EPgsqlConnectionError.Create(
      'PostgreSQL connect: already open');
  CheckParams();
  if FParams.ConnectTimeoutMs < 0 then
    Deadline := PgsqlNoDeadline
  else
    Deadline := FClock.NowMs() + FParams.ConnectTimeoutMs;
  Tcp := PgsqlDialTcp(FParams.Host, FParams.Port, FParams.ConnectTimeoutMs,
    FClock);
  try
    Neg := PgsqlNegotiateTls(Tcp, FParams.SslMode, Deadline, False);
    if Neg = snTls then
    begin
      FTransport := PgsqlUpgradeToTls(FParams, Tcp.Detach(), '', 0,
        FClock, False);
      Tcp.Free();
      Tcp := nil;
    end
    else
    begin
      FTransport := Tcp;
      Tcp := nil;
    end;
  finally
    if Tcp <> nil then
      Tcp.Free();
  end;
  try
    Res := PgsqlRunStartup(FTransport, FParams, FClock);
  except
    on E: Exception do
    begin
      FTransport := nil;
      raise;
    end;
  end;
  TakeStartup(Res);
end;

procedure TPgsqlConnection.ConnectOver(ATransport: IPgsqlTransport);
var
  Res: TPgsqlStartupResult;
begin
  if FTransport <> nil then
    raise EPgsqlConnectionError.Create(
      'PostgreSQL connect: already open');
  if ATransport = nil then
    raise EPgsqlConnectionError.Create(
      'PostgreSQL connect: no transport');
  CheckParams();
  FTransport := ATransport;
  try
    Res := PgsqlRunStartup(FTransport, FParams, FClock);
  except
    on E: Exception do
    begin
      FTransport := nil;
      raise;
    end;
  end;
  TakeStartup(Res);
end;

procedure TPgsqlConnection.Disconnect;
begin
  if FTransport <> nil then
  begin
    FTransport := nil;
  end;
  FBusy := False;
  FOwner := '';
  FProgress.State := ssInit;
  FProgress.AuthMethod := amUnknown;
  FProgress.ReadyStatus := rsIdle;
  FProgress.BackendPid := 0;
  FProgress.BackendSecret := 0;
end;

function TPgsqlConnection.IsOpen: Boolean;
begin
  Result := (FTransport <> nil) and (FProgress.State = ssReady);
end;

procedure TPgsqlConnection.BeginOp(const AOwner: string);
begin
  if not IsOpen() then
    raise EPgsqlConnectionError.Create(
      'PostgreSQL op: session not open');
  if FBusy then
    raise EPgsqlConnectionError.Create(
      'PostgreSQL op: session busy, owned by ' + FOwner);
  if AOwner = '' then
    raise EPgsqlConnectionError.Create(
      'PostgreSQL op: empty owner');
  FBusy := True;
  FOwner := AOwner;
end;

procedure TPgsqlConnection.EndOp(const AOwner: string);
begin
  if not FBusy then
    raise EPgsqlConnectionError.Create(
      'PostgreSQL op: session not held');
  if FOwner <> AOwner then
    raise EPgsqlConnectionError.Create(
      'PostgreSQL op: owned by ' + FOwner);
  FBusy := False;
  FOwner := '';
end;

function TPgsqlConnection.OpOwner: string;
begin
  Result := FOwner;
end;

function TPgsqlConnection.Transport: IPgsqlTransport;
begin
  Result := FTransport;
end;

function TPgsqlConnection.Params: TPgsqlConnectionParams;
begin
  Result := FParams;
end;

function TPgsqlConnection.Progress: TPgsqlStartupProgress;
begin
  Result := FProgress;
end;

function TPgsqlConnection.ReadyStatus: TPgsqlReadyStatus;
begin
  Result := FProgress.ReadyStatus;
end;

function TPgsqlConnection.BackendPid: Int;
begin
  Result := FProgress.BackendPid;
end;

function TPgsqlConnection.BackendSecret: Int;
begin
  Result := FProgress.BackendSecret;
end;

function TPgsqlConnection.FindParameter(const AName: string): string;
var
  I: Int;
begin
  I := 0;
  while I < Length(FParameters) do
  begin
    if FParameters[I].Name = AName then
    begin
      Result := FParameters[I].Value;
      Exit;
    end;
    I := I + 1;
  end;
  Result := '';
end;

function TPgsqlConnection.ParameterCount: Int;
begin
  Result := Length(FParameters);
end;

function TPgsqlConnection.NoticeCount: Int;
begin
  Result := Length(FNotices);
end;

end.
