{
  PostgreSQL configuration tests (cards P1-P2): registration by
  initialization, key mapping to TPgsqlConnectionParams, unknown
  key / bad value rejection, TPoolSet construction (no server).
}

unit Pgsql.Test.Config;

interface

uses
  blaise.testing, Sql.Config, Sql.Pool, Sql.Types, SysUtils,
  Pgsql.Proto.Startup, Sql.Pgsql, Sql.Pgsql.Config;

type
  TPgsqlConfigTests = class(TTestCase)
  published
    procedure TestRegisteredByLinking;
    procedure TestExampleParams;
    procedure TestDefaultsAndBadValues;
    procedure TestPoolSetFromConfig;
  end;

implementation

const
  ExampleToml =
    '[datasource.primary_db]'#10 +
    'type = "postgres"'#10 +
    'host = "db-primary.internal"'#10 +
    'port = 5432'#10 +
    'database = "app_prod"'#10 +
    'username = "app_user"'#10 +
    'password = "${HOME}"'#10 +
    'ssl_mode = "require"'#10 +
    'max_connections = 25'#10 +
    '[datasource.replica]'#10 +
    'type = "pgsql"'#10 +
    'host = "db-replica.internal"'#10 +
    'database = "app_prod"'#10 +
    'username = "app_ro"'#10;

procedure TPgsqlConfigTests.TestRegisteredByLinking;
begin
  AssertTrue('postgres registered',
    SqlDriverRegistry().Has('postgres'));
  AssertTrue('pgsql alias registered',
    SqlDriverRegistry().Has('pgsql'));
end;

procedure TPgsqlConfigTests.TestExampleParams;
var
  C: TConfiguration;
  Pg: TPgsqlConfiguration;
  P: TPgsqlConnectionParams;
begin
  C := SqlParseConfiguration(ExampleToml);
  try
    Pg := TPgsqlConfiguration(C);
    P := Pg.Params('primary_db');
    AssertEquals('host', 'db-primary.internal', P.Host);
    AssertEquals('port', 5432, P.Port);
    AssertEquals('database', 'app_prod', P.Database);
    AssertEquals('user', 'app_user', P.User);
    AssertEquals('password expanded', GetEnvironmentVariable('HOME'),
      P.Password);
    AssertTrue('ssl require', P.SslMode = smRequire);
  finally
    C.Free();
  end;
end;

procedure TPgsqlConfigTests.TestDefaultsAndBadValues;
var
  C: TConfiguration;
  Pg: TPgsqlConfiguration;
  P: TPgsqlConnectionParams;
  Raised: Int;
begin
  C := SqlParseConfiguration(ExampleToml);
  try
    Pg := TPgsqlConfiguration(C);
    P := Pg.Params('replica');
    AssertEquals('default port', 5432, P.Port);
    AssertTrue('default ssl prefer', P.SslMode = smPrefer);
  finally
    C.Free();
  end;
  Raised := 0;
  C := SqlParseConfiguration(
    '[datasource.x]'#10'type = "postgres"'#10'host = "h"'#10 +
    'database = "d"'#10'username = "u"'#10'ssl_mode = "bogus"'#10);
  try
    try
      TPgsqlConfiguration(C).Params('x');
    except
      on E: ESqlConfigError do
        Raised := Raised + 1;
    end;
  finally
    C.Free();
  end;
  C := SqlParseConfiguration(
    '[datasource.x]'#10'type = "postgres"'#10'host = "h"'#10 +
    'database = "d"'#10'username = "u"'#10'bogus_key = 1'#10);
  try
    try
      TPgsqlConfiguration(C).Params('x');
    except
      on E: ESqlConfigError do
        Raised := Raised + 1;
    end;
  finally
    C.Free();
  end;
  AssertEquals('bad ssl and unknown key rejected', 2, Raised);
end;

procedure TPgsqlConfigTests.TestPoolSetFromConfig;
var
  C: TConfiguration;
  Set_: TPoolSet;
  Pool: TSqlPool;
  Raised: Boolean;
begin
  C := SqlParseConfiguration(ExampleToml);
  try
    Set_ := TPgsqlConfiguration(C).CreatePoolSet();
    try
      Pool := Set_['primary_db'];
      AssertTrue('pool by indexer', Pool <> nil);
      AssertEquals('primary max sessions', 25,
        Pool.Options.MaxSessions);
      Pool := Set_.Pool('replica');
      AssertEquals('replica default max', 10,
        Pool.Options.MaxSessions);
      Raised := False;
      try
        Set_.Pool('nope');
      except
        on E: ESqlConfigError do
          Raised := True;
      end;
      AssertTrue('unknown pool raises', Raised);
    finally
      Set_.Free();
    end;
  finally
    C.Free();
  end;
end;

initialization
  RegisterTest(TPgsqlConfigTests);
end.
