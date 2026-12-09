{ PostgreSQL wire driver — public connector facade (card G0 scaffold,
  G7 session wiring).

  This unit is deliberately separated from Pgsql.Proto.* so frame,
  transport and codec tests run before K0 (blaise-sql core contracts)
  merges. It owns the driver's public entry points and nothing else:

  - G7 wires Connect/startup/auth onto these parameters through
    TPgsqlConnection (single active session per connector until pooling
    in P1 owns multiplexing).
  - G9 adds the session/cursor and the Sql.Pgsql integration.
  - The K0 join check (compile this facade against the merged core) runs at
    the first core/driver join; the facade imports no Sql.* unit until K0
    freezes those names. }

unit Pgsql.Connector;

interface

uses
  SysUtils, Pgsql.Proto.IO, Pgsql.Proto.Startup, Pgsql.Connection;

const
  PgsqlDriverName = 'blaise-sql-pgsql';
  PgsqlDriverVersion = '0.1.0-SNAPSHOT';

type
  { Driver entry point. Owns its connection parameters and the single
    session once G7 lands (single active session per connector until
    pooling in P1 owns multiplexing). }
  TPgsqlConnector = class
  private
    FParams: TPgsqlConnectionParams;
    FConn: TPgsqlConnection;
    function GetConnected: Boolean;
  public
    constructor Create(const AParams: TPgsqlConnectionParams);
    destructor Destroy; override;
    { Open the session: TCP/TLS + startup + auth + ReadyForQuery. Raises
      EPgsqlConnectionError on bad parameters or double connect;
      transport/auth/server errors propagate typed. }
    procedure Connect;
    { Tear down the session; idempotent, safe when never connected. }
    procedure Disconnect;
    property Params: TPgsqlConnectionParams read FParams;
    property Connected: Boolean read GetConnected;
  end;

implementation

constructor TPgsqlConnector.Create(const AParams: TPgsqlConnectionParams);
begin
  inherited Create();
  FParams := AParams;
  FConn := nil;
end;

destructor TPgsqlConnector.Destroy;
begin
  Disconnect();
  inherited Destroy();
end;

procedure TPgsqlConnector.Connect;
var
  C: TPgsqlConnection;
begin
  if FConn <> nil then
    raise EPgsqlConnectionError.Create(
      'TPgsqlConnector.Connect: already connected');
  C := TPgsqlConnection.Create(FParams, nil);
  try
    C.Connect();
  except
    on E: Exception do
    begin
      C.Free();
      raise;
    end;
  end;
  FConn := C;
end;

procedure TPgsqlConnector.Disconnect;
begin
  if FConn <> nil then
  begin
    FConn.Free();
    FConn := nil;
  end;
end;

function TPgsqlConnector.GetConnected: Boolean;
begin
  Result := (FConn <> nil) and FConn.IsOpen();
end;

end.
