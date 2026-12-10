{ PostgreSQL wire driver — low-level connector facade.

  TPgsqlConnector owns one set of connection parameters and, after
  Connect, one non-pooled TPgsqlConnection. TCP/TLS startup, authentication,
  notices, ParameterStatus, BackendKeyData and ReadyForQuery handling are
  implemented by Pgsql.Connection and Pgsql.Startup.

  This facade is kept independent of the Sql.* units: protocol, transport
  and codec code can be tested without the driver-neutral core. The
  higher-level TPgsqlDriverConnector in Sql.Pgsql adapts physical sessions
  to the core connector contract, and Sql.Pool provides pooling over it.

  Design context: docs/design.adoc. }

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
