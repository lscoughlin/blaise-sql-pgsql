{
  Driver-neutral initialization (lsc/plan/sql-fix, P1 acceptance).

  This unit deliberately imports no PostgreSQL configuration type:
  no TPgsqlConfiguration, no TPoolSet, no TPgsqlConnectionParams and
  no connector class. It links Sql.Pgsql only — registration must
  happen through that unit's initialization chain — and then uses
  nothing but core Sql.Config APIs (registry, TOML parse, pool
  creation) with type = "postgres" as inert data.

  A host that cannot be routed is used on purpose: building a pool
  must open no sockets, so these tests need no server and never
  Acquire.
}

unit Pgsql.Test.NeutralInit;

interface

uses
  blaise.testing, Sql.Config, Sql.Pool, Sql.Types, SysUtils, Sql.Pgsql;

type
  TNeutralInitTests = class(TTestCase)
  published
    procedure TestRegisteredByLinkingOnly;
    procedure TestCreatePoolFromFileText;
    procedure TestCreatePoolFromMap;
    procedure TestUnknownTypeStillRaises;
  end;

implementation

const
  NeutralToml =
    '[datasource.primary_db]'#10 +
    'type = "postgres"'#10 +
    'host = "unroutable.invalid"'#10 +
    'port = 5432'#10 +
    'database = "app_prod"'#10 +
    'username = "app_user"'#10 +
    'password = "secret"'#10 +
    'ssl_mode = "require"'#10 +
    'max_connections = 7'#10;

procedure TNeutralInitTests.TestRegisteredByLinkingOnly;
begin
  AssertTrue('postgres registered by linking Sql.Pgsql',
    SqlDriverRegistry().Has('postgres'));
  AssertTrue('pgsql alias registered by linking Sql.Pgsql',
    SqlDriverRegistry().Has('pgsql'));
end;

procedure TNeutralInitTests.TestCreatePoolFromFileText;
var
  C: TConfiguration;
  Pool: TSqlPool;
begin
  C := SqlParseConfiguration(NeutralToml);
  try
    Pool := SqlCreatePool(C, 'primary_db');
    try
      AssertTrue('pool built through core API only', Pool <> nil);
      AssertEquals('max_connections mapped without driver code',
        7, Pool.Options.MaxSessions);
    finally
      Pool.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TNeutralInitTests.TestCreatePoolFromMap;
var
  Map: TPoolConfig;
  Pool: TSqlPool;
begin
  Map := TPoolConfig.Create();
  try
    Map.Add('type', 'postgres');
    Map.Add('host', 'unroutable.invalid');
    Map.Add('database', 'app_prod');
    Map.Add('username', 'app_user');
    Map.Add('max_connections', '3');
    Pool := SqlCreatePool(Map);
    try
      AssertTrue('pool built from hand map', Pool <> nil);
      AssertEquals('map max_connections mapped', 3,
        Pool.Options.MaxSessions);
    finally
      Pool.Free();
    end;
  finally
    Map.Free();
  end;
end;

procedure TNeutralInitTests.TestUnknownTypeStillRaises;
var
  Map: TPoolConfig;
  Pool: TSqlPool;
  Raised: Boolean;
begin
  Map := TPoolConfig.Create();
  try
    Map.Add('type', 'not-a-driver');
    Raised := False;
    try
      Pool := SqlCreatePool(Map);
      Pool.Free();
    except
      on E: ESqlConfigError do
        Raised := True;
    end;
    AssertTrue('unknown type raises before any pool', Raised);
  finally
    Map.Free();
  end;
end;

initialization
  RegisterTest(TNeutralInitTests);
end.
