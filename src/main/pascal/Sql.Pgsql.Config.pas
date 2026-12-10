{ PostgreSQL configuration and named pools.

  This unit maps TPoolConfig values to TPgsqlConnectionParams, provides
  the connector factory registered for type = "postgres" (alias
  "pgsql"), exposes TPgsqlConfiguration as a typed view over parsed
  configuration, and builds TPoolSet instances whose pools are retrieved
  by datasource name (for example PoolSet['primary_db']).

  Linking Sql.Pgsql, which uses this unit, registers the driver;
  application code does not register it explicitly.

  Known PostgreSQL keys are host, database and username (required and
  non-empty), port (1..65535, default 5432), password, ssl_mode
  (disable|allow|prefer|require|verify-ca|verify-full, default prefer),
  connect_timeout_ms (default -1) and require_channel_binding. Unknown
  keys raise an error naming the key and datasource. Core-owned type,
  max_connections, named_variable_pattern and acquire_timeout_ms keys
  are handled by Sql.Config / Sql.Pool.

  Design context: docs/design.adoc. Application use: docs/userguide.adoc. }

unit Sql.Pgsql.Config;

interface

uses
  Generics.Collections, Sql.Config, Sql.Driver, Sql.Pool, Sql.Types,
  SysUtils, Pgsql.Proto.Startup;

type
  TPoolSet = class;

  { Typed view: adds no fields, so a TPgsqlConfiguration may be
    obtained by casting any TConfiguration whose sections are all
    PostgreSQL (for example the result of SqlReadConfiguration). }
  TPgsqlConfiguration = class(TConfiguration)
  public
    function Params(const AName: string): TPgsqlConnectionParams;
    function CreatePoolSet: TPoolSet;
  end;

  TPoolSet = class(TDictionary<string, TSqlPool>)
  public
    destructor Destroy; override;
    { Raising lookup with the available names in the message;
      the inherited default indexer PoolSet['name'] also works. }
    function Pool(const AName: string): TSqlPool;
    function Names: TStringArray;
  end;

  TPgsqlConnectorFactory = class(TSqlConnectorFactory)
  public
    function CreateConnector(const AConfig: TPoolConfig):
      TSqlConnector; override;
  end;

function PgsqlConnectorFactory: TPgsqlConnectorFactory;
function PgsqlParamsFromConfig(const AConfig: TPoolConfig;
  const ASection: string): TPgsqlConnectionParams;

implementation

uses
  Sql.Pgsql;

function PgsqlConnectorFactory: TPgsqlConnectorFactory;
begin
  Result := TPgsqlConnectorFactory.Create();
end;

function RequireKey(const AConfig: TPoolConfig; const ASection,
  AKey: string): string;
begin
  Result := AConfig.GetString(AKey, '');
  if Result = '' then
    raise SqlConfigError('datasource "' + ASection +
      '" requires a non-empty "' + AKey + '" key');
end;

function PgsqlParamsFromConfig(const AConfig: TPoolConfig;
  const ASection: string): TPgsqlConnectionParams;
var
  Ssl: string;
begin
  SqlCheckKnownKeys(AConfig, ASection, [
    'host', 'port', 'database', 'username', 'password', 'ssl_mode',
    'connect_timeout_ms', 'require_channel_binding']);
  Result := PgsqlDefaultParams('', '');
  Result.Host := RequireKey(AConfig, ASection, 'host');
  Result.Database := RequireKey(AConfig, ASection, 'database');
  Result.User := RequireKey(AConfig, ASection, 'username');
  Result.Password := AConfig.GetString('password', '');
  Result.Port := AConfig.GetInt('port', Result.Port);
  if (Result.Port < 1) or (Result.Port > 65535) then
    raise SqlConfigError('"port" in datasource "' + ASection +
      '" must be between 1 and 65535');
  Ssl := AConfig.GetString('ssl_mode', 'prefer');
  if Ssl = 'disable' then
    Result.SslMode := smDisable
  else if Ssl = 'allow' then
    Result.SslMode := smAllow
  else if Ssl = 'prefer' then
    Result.SslMode := smPrefer
  else if Ssl = 'require' then
    Result.SslMode := smRequire
  else if Ssl = 'verify-ca' then
    Result.SslMode := smVerifyCA
  else if Ssl = 'verify-full' then
    Result.SslMode := smVerifyFull
  else
    raise SqlConfigError('"ssl_mode" in datasource "' + ASection +
      '" must be disable, allow, prefer, require, verify-ca or ' +
      'verify-full, got "' + Ssl + '"');
  Result.ConnectTimeoutMs :=
    AConfig.GetInt('connect_timeout_ms', -1);
  if Result.ConnectTimeoutMs < -1 then
    raise SqlConfigError('"connect_timeout_ms" in datasource "' +
      ASection + '" must be -1 or greater');
  Result.RequireChannelBinding :=
    AConfig.GetBool('require_channel_binding', False);
end;

function TPgsqlConnectorFactory.CreateConnector(
  const AConfig: TPoolConfig): TSqlConnector;
var
  Params: TPgsqlConnectionParams;
begin
  Params := PgsqlParamsFromConfig(AConfig, '(pool config)');
  Result := TPgsqlDriverConnector.Create(Params, nil);
end;

{ --- TPgsqlConfiguration ----------------------------------------- }

function TPgsqlConfiguration.Params(
  const AName: string): TPgsqlConnectionParams;
begin
  Result := PgsqlParamsFromConfig(PoolConfig(AName), AName);
end;

function TPgsqlConfiguration.CreatePoolSet: TPoolSet;
var
  A: TStringArray;
  I: Int;
  Pool: TSqlPool;
begin
  Result := TPoolSet.Create();
  A := Names();
  try
    for I := 0 to High(A) do
    begin
      Pool := SqlCreatePool(Self, A[I]);
      Result.Add(A[I], Pool);
    end;
  except
    Result.Free();
    raise;
  end;
end;

{ --- TPoolSet ----------------------------------------------------- }

destructor TPoolSet.Destroy;
var
  V: TList<TSqlPool>;
  I: Int;
begin
  V := Values();
  try
    for I := 0 to V.Count - 1 do
    begin
      V[I].Close();
      V[I].Free();
    end;
  finally
    V.Free();
  end;
  inherited Destroy();
end;

function TPoolSet.Names: TStringArray;
var
  K: TList<string>;
  I: Int;
begin
  K := Keys();
  try
    SetLength(Result, K.Count);
    for I := 0 to K.Count - 1 do
      Result[I] := K[I];
  finally
    K.Free();
  end;
end;

function TPoolSet.Pool(const AName: string): TSqlPool;
var
  A: TStringArray;
  List: string;
  I: Int;
begin
  if TryGetValue(AName, Result) then
    Exit;
  A := Names();
  List := '';
  for I := 0 to High(A) do
  begin
    if I > 0 then
      List := List + ', ';
    List := List + A[I];
  end;
  raise SqlConfigError('unknown pool "' + AName +
    '" in pool set (pools: ' + List + ')');
end;

initialization
  SqlDriverRegistry().Register('postgres', PgsqlConnectorFactory());
  SqlDriverRegistry().Register('pgsql', PgsqlConnectorFactory());

end.
