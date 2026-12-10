{ P3 clean consumer (lsc/plan/sql-fix, card P3).

  Imports only the installed units. Reads a TOML configuration file
  (path from APP_CONFIG, default app.toml beside the working dir),
  builds the PostgreSQL pool set and prints deterministic CONFIG
  lines. With BLAISE_PGSQL_LIVE set it also acquires
  PoolSet['primary_db'] and runs one query.

  Expected TOML: a [datasource.primary_db] table with type, host,
  port, database, username, password (env expansion), ssl_mode and
  max_connections keys, as in lsc/plan/sql-fix/README.adoc.
}

program ConfigConsumer;

uses
  Sql.Client, Sql.Config, Sql.Pool, Sql.Types, SysUtils,
  Sql.Pgsql, Sql.Pgsql.Config;

var
  CfgPath: string;
  C: TConfiguration;
  Pg: TPgsqlConfiguration;
  Set_: TPoolSet;
  Pool: TSqlPool;
  Conn: TSqlConnection;
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Who: string;
begin
  CfgPath := GetEnvironmentVariable('APP_CONFIG');
  if CfgPath = '' then
    CfgPath := 'app.toml';
  C := SqlReadConfiguration(CfgPath);
  try
    Pg := TPgsqlConfiguration(C);
    WriteLn('CONFIG count=', Pg.Count);
    Set_ := Pg.CreatePoolSet();
    try
      Pool := Set_['primary_db'];
      WriteLn('CONFIG primary max=', Pool.Options.MaxSessions);
      if GetEnvironmentVariable('BLAISE_PGSQL_LIVE') <> '' then
      begin
        Conn := Pool.Acquire(SqlNoDeadline());
        try
          Stmt := Conn.Prepare('SELECT current_user AS who');
          try
            Rows := Stmt.Query(SqlNoDeadline());
            try
              for Row in Rows do
              begin
                if Row.ReadString('who', Who) then
                  WriteLn('CONFIG user=', Who);
                Row.Free();
              end;
            finally
              Rows.Free();
            end;
          finally
            Stmt.Free();
          end;
        finally
          Conn.Free();
        end;
      end;
    finally
      Set_.Free();
    end;
  finally
    C.Free();
  end;
end.
