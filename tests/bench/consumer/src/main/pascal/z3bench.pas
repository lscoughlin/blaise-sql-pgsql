{ PostgreSQL performance and capability benchmark consumer.

  Performance and capabilities evidence through the public entry points: warm
  scalar vs UNNEST batch throughput on the same table, a wide row with one
  accessed column, a million-row streaming scan that frees every row, and a
  guarded COPY load. Prints one public-facade acceptance bench line per
  measurement with versions. The harness requires the tokens (timings vary run
  to run); any failed proof reports failure and exits nonzero.

  Connection from the environment (same names as the basic live consumer):
  BLAISE_PGSQL_HOST/PORT/USER/PASSWORD/DB, all with local defaults. 

  Design context: docs/design.adoc in this repository. }

program Z3Bench;

uses
  Sql.Client, Sql.Types, SysUtils,
  Pgsql.Proto.Startup, Pgsql.Transport, Sql.Pgsql;

var
  GFailed: Int;

function Env(const AName, ADefault: string): string;
begin
  Result := GetEnvironmentVariable(AName);
  if Result = '' then
    Result := ADefault;
end;

procedure Fail(const AName: string);
begin
  WriteLn('Z3 FAIL ', AName);
  GFailed := GFailed + 1;
end;

function ConnParams: TPgsqlConnectionParams;
var
  PortS: string;
begin
  Result.Host := Env('BLAISE_PGSQL_HOST', '127.0.0.1');
  PortS := Env('BLAISE_PGSQL_PORT', '55432');
  Result.Port := StrToIntDef(PortS, 55432);
  Result.User := Env('BLAISE_PGSQL_USER', 'postgres');
  Result.Password := Env('BLAISE_PGSQL_PASSWORD', 'postgres');
  Result.Database := Env('BLAISE_PGSQL_DB', 'postgres');
  Result.SslMode := smPrefer;
  Result.ConnectTimeoutMs := 10000;
  Result.RequireChannelBinding := False;
end;

function NoParams: TSqlParamArray;
begin
  SetLength(Result, 0);
end;

procedure VersionsLine(Conn: TSqlConnection);
var
  Rows: TSqlRowSet;
  Row: TSqlRow;
  S: string;
  Found: Boolean;
begin
  Found := False;
  Rows := Conn.Query(
    'SELECT ''Z3 bench pg18='' || ' +
    '((current_setting(''server_version_num'')::bigint / 10000)::bigint = 18) || ' +
    ''' ssl='' || ssl ' +
    'FROM pg_stat_ssl WHERE pid = pg_backend_pid()',
    NoParams(), SqlNoDeadline());
  try
    for Row in Rows do
    begin
      if Row.ReadString(0, S) then
      begin
        WriteLn(S);
        Found := True;
      end;
      Row.Free();
    end;
  finally
    Rows.Free();
  end;
  if not Found then
    Fail('versions');
end;

{ Warm scalar vs UNNEST: 600 identical inserts per path on the same
  table, correctness asserted on both counts. }
procedure InsertBench(DB: TSqlConnection);
var
  B: TBatchStatement;
  Res: TSqlCommandResultArray;
  R: TSqlCommandResult;
  Params: TSqlParamArray;
  Clock: TPgsqlSystemClock;
  T0, BatchMs, ScalarMs: Int64;
  I: Int;
  BatchRows, ScalarRows: Int64;
  RS: TSqlRowSet;
  Row: TSqlRow;
begin
  DB.Exec('CREATE TABLE IF NOT EXISTS batch_exec_orders ' +
    '(id BIGINT PRIMARY KEY, total NUMERIC, note TEXT)',
    NoParams(), SqlNoDeadline());
  DB.Exec('DELETE FROM batch_exec_orders WHERE id >= 2000 AND id < 4000',
    NoParams(), SqlNoDeadline());
  Clock := TPgsqlSystemClock.Create();
  try
    B := DB.PrepareBatch(
      'INSERT INTO batch_exec_orders (id, total) VALUES (:id, :total)');
    try
      I := 0;
      while I < 600 do
      begin
        B.Bind('id', SqlInt64(2000 + I));
        B.Bind('total', SqlInt64(I));
        B.AddBatch();
        I := I + 1;
      end;
      T0 := Clock.NowMs();
      Res := B.Exec();
      BatchMs := Clock.NowMs() - T0;
      try
        if Length(Res) <> 600 then
          Fail('batch count');
      finally
      end;
    finally
      B.Free();
    end;
    RS := DB.Query('SELECT count(*) FROM batch_exec_orders ' +
      'WHERE id >= 2000 AND id < 4000', NoParams(), SqlNoDeadline());
    try
      for Row in RS do
      begin
        if (not Row.ReadInt64(0, BatchRows)) or (BatchRows <> 600) then
          Fail('batch rows');
        Row.Free();
      end;
    finally
      RS.Free();
    end;
    DB.Exec('DELETE FROM batch_exec_orders WHERE id >= 2000 AND id < 4000',
      NoParams(), SqlNoDeadline());
    SetLength(Params, 2);
    T0 := Clock.NowMs();
    I := 0;
    while I < 600 do
    begin
      Params[0] := SqlParam('id', SqlInt64(2000 + I));
      Params[1] := SqlParam('total', SqlInt64(I));
      R := DB.Exec(
        'INSERT INTO batch_exec_orders (id, total) VALUES (:id, :total)',
        Params, SqlNoDeadline());
      if R.RowsAffected <> 1 then
        Fail('scalar insert');
      I := I + 1;
    end;
    ScalarMs := Clock.NowMs() - T0;
    RS := DB.Query('SELECT count(*) FROM batch_exec_orders ' +
      'WHERE id >= 2000 AND id < 4000', NoParams(), SqlNoDeadline());
    try
      for Row in RS do
      begin
        if (not Row.ReadInt64(0, ScalarRows)) or (ScalarRows <> 600) then
          Fail('scalar rows');
        Row.Free();
      end;
    finally
      RS.Free();
    end;
    DB.Exec('DELETE FROM batch_exec_orders WHERE id >= 2000 AND id < 4000',
      NoParams(), SqlNoDeadline());
  finally
    Clock.Free();
  end;
  WriteLn('Z3 bench rows=600 batch_ms=' + IntToStr(BatchMs) +
    ' scalar_ms=' + IntToStr(ScalarMs));
end;

{ Wide row: 51 columns, one accessed. The scan below frees every row,
  so the client holds at most one row at a time. }
procedure WideAndScanBench(DB: TSqlConnection);
var
  Ddl: string;
  I: Int;
  Params: TSqlParamArray;
  R: TSqlCommandResult;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  V: Int64;
  Count: Int64;
  Clock: TPgsqlSystemClock;
  ScanMs: Int64;
  T0: Int64;
begin
  Ddl := 'CREATE TEMP TABLE z3wide (a int';
  I := 1;
  while I <= 50 do
  begin
    Ddl := Ddl + ', b' + IntToStr(I) + ' text';
    I := I + 1;
  end;
  Ddl := Ddl + ')';
  DB.Exec('DROP TABLE IF EXISTS z3wide', NoParams(), SqlNoDeadline());
  DB.Exec(Ddl, NoParams(), SqlNoDeadline());
  SetLength(Params, 51);
  Params[0] := SqlParam('a', SqlInt64(7));
  I := 1;
  while I <= 50 do
  begin
    Params[I] := SqlParam('b' + IntToStr(I), SqlText('wide'));
    I := I + 1;
  end;
  R := DB.Exec('INSERT INTO z3wide VALUES (' +
    ':a, :b1, :b2, :b3, :b4, :b5, :b6, :b7, :b8, :b9, :b10,' +
    ':b11, :b12, :b13, :b14, :b15, :b16, :b17, :b18, :b19, :b20,' +
    ':b21, :b22, :b23, :b24, :b25, :b26, :b27, :b28, :b29, :b30,' +
    ':b31, :b32, :b33, :b34, :b35, :b36, :b37, :b38, :b39, :b40,' +
    ':b41, :b42, :b43, :b44, :b45, :b46, :b47, :b48, :b49, :b50)',
    Params, SqlNoDeadline());
  if R.RowsAffected <> 1 then
    Fail('wide insert');
  Rows := DB.Query('SELECT * FROM z3wide', NoParams(), SqlNoDeadline());
  try
    for Row in Rows do
    begin
      if (not Row.ReadInt64(0, V)) or (V <> 7) then
        Fail('wide read');
      Row.Free();
    end;
  finally
    Rows.Free();
  end;
  WriteLn('Z3 bench wide_cols=51 read_ok=true');
  Clock := TPgsqlSystemClock.Create();
  try
    Count := 0;
    T0 := Clock.NowMs();
    Rows := DB.Query(
      'SELECT v FROM generate_series(1, 1000000) AS v',
      NoParams(), SqlNoDeadline());
    try
      for Row in Rows do
      begin
        Count := Count + 1;
        Row.Free();
      end;
    finally
      Rows.Free();
    end;
    ScanMs := Clock.NowMs() - T0;
  finally
    Clock.Free();
  end;
  if Count <> 1000000 then
    Fail('scan count');
  WriteLn('Z3 bench scan_rows=' + IntToStr(Count) +
    ' scan_ms=' + IntToStr(ScanMs));
end;

{ Guarded COPY load: 2000 text rows through the native entry point.
  The native handle needs a PgConnect session, so the TEMP table is
  created on that same session. }
procedure CopyBench(AConnector: TPgsqlDriverConnector);
var
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Copy: TPgCopyIn;
  Res: TSqlCommandResult;
  Clock: TPgsqlSystemClock;
  T0, CopyMs: Int64;
  I: Int;
begin
  Conn := PgConnect(AConnector, SqlNoDeadline());
  try
    Conn.Exec('CREATE TEMP TABLE z3copy (a int, b text)', NoParams(),
      SqlNoDeadline());
    Native := PgNativeCommands(Conn);
    try
      Clock := TPgsqlSystemClock.Create();
      try
        Copy := Native.BeginCopyIn('COPY z3copy (a, b) FROM STDIN',
          SqlNoDeadline());
        try
          T0 := Clock.NowMs();
          I := 0;
          while I < 2000 do
          begin
            Copy.WriteChunk(IntToStr(I) + Chr(9) + 'bench' + Chr(10),
              SqlNoDeadline());
            I := I + 1;
          end;
          Res := Copy.Finish(SqlNoDeadline());
          CopyMs := Clock.NowMs() - T0;
        finally
          Copy.Free();
        end;
      finally
        Clock.Free();
      end;
    finally
      Native.Free();
    end;
  finally
    Conn.Free();
  end;
  if (not Res.HasRowsAffected) or (Res.RowsAffected <> 2000) then
    Fail('copy rows');
  WriteLn('Z3 bench copy_rows=' + IntToStr(Res.RowsAffected) +
    ' copy_ms=' + IntToStr(CopyMs));
end;

var
  Connector: TPgsqlDriverConnector;
  DB: TSqlConnection;

begin
  GFailed := 0;
  Connector := TPgsqlDriverConnector.Create(ConnParams(), nil);
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    try
      VersionsLine(DB);
      InsertBench(DB);
      WideAndScanBench(DB);
      CopyBench(Connector);
    finally
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
  WriteLn('Z3 bench done failed=' + IntToStr(GFailed));
  if GFailed <> 0 then
    Halt(1);
end.
