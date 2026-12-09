{ PostgreSQL wire driver — public connector facade (card G0 scaffold).
  This unit is deliberately separated from Pgsql.Proto.* so frame, transport
  and codec tests run before K0 (blaise-sql core contracts) merges. It owns
  the driver's public entry points and nothing else:

  - G7 wires Connect/startup/auth onto these parameters.
  - G9 adds the session/cursor and the Sql.Pgsql integration. Until then
    Connect raises EPgsqlError so no caller mistakes the scaffold for a
    working driver.
  - The K0 join check (compile this facade against the merged core) runs at
    the first core/driver join; the facade imports no Sql.* unit until K0
    freezes those names. }

unit Pgsql.Connector;

interface

uses
  SysUtils, Pgsql.Proto.IO, Pgsql.Proto.Startup;

const
  PgsqlDriverName = 'blaise-sql-pgsql';
  PgsqlDriverVersion = '0.1.0-SNAPSHOT';

type
  { Driver entry point. Owns its connection parameters; owns the session
    once G7 lands (single active session per connector until pooling in P1
    owns multiplexing). }
  TPgsqlConnector = class
  private
    FParams: TPgsqlConnectionParams;
    FConnected: Boolean;
    function GetConnected: Boolean;
  public
    constructor Create(const AParams: TPgsqlConnectionParams);
    destructor Destroy; override;
    { Open the session (G7: TCP/TLS + startup + auth + ReadyForQuery).
      G0 always raises — connecting is not scaffolded. }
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
  FConnected := False;
end;

destructor TPgsqlConnector.Destroy;
begin
  Disconnect();
  inherited Destroy();
end;

procedure TPgsqlConnector.Connect;
begin
  raise EPgsqlError.Create('TPgsqlConnector.Connect not implemented (card G7)');
end;

procedure TPgsqlConnector.Disconnect;
begin
  FConnected := False;
end;

function TPgsqlConnector.GetConnected: Boolean;
begin
  Result := FConnected;
end;

end.
