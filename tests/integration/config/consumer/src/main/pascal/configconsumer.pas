{ PostgreSQL configuration consumer.

  This independent consumer imports only the installed blaise-sql and
  blaise-sql-pgsql units. It reads a TOML configuration file selected by
  APP_CONFIG (default app.toml in the working directory), builds a named
  PostgreSQL pool set, and prints deterministic CONFIG lines. When
  BLAISE_PGSQL_LIVE is set, it acquires the primary_db pool and runs one
  query.

  The TOML file uses a [datasource.primary_db] table with type, host,
  port, database, username, password, ssl_mode and max_connections
  keys. Configuration syntax and behavior are described in
  docs/userguide.adoc in the blaise-sql-pgsql repository.

  Design context: docs/design.adoc in this repository. }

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
