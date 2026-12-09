{ Z3 deterministic bench consumer (card Z3-BENCH, relocated from
  tests/bench/consumer by the Z3+Z3-BENCH merge: that path now holds
  the Z3 capability consumer wired into run_tests.sh).

  An independent program: it imports only the installed units
  (Sql.Client, Sql.Types, Sql.Pgsql plus the driver's public clock and
  connection-parameter units) and connects through the native
  connector. It inserts the same 600 rows twice into its own table:
  once through a single PrepareBatch queue (one B.Exec call; the
  driver owns the queue and executes one binary-array chunk at a time,
  at most 512 entries per chunk) and once through 600 scalar
  Conn.Exec calls. After each phase it reads count(*) and sum(total)
  back through the driver and prints one deterministic `Z3 bench`
  line per fact; the bench harness diffs those lines and records the
  single timing line separately. An independent psql observer checks
  the final table state.

  Connection from the environment (same names as the live suites):
  BLAISE_PGSQL_HOST/PORT/USER/PASSWORD/DB, all with local defaults. }

program Z3Bench;

uses
  Numerics.Decimal, Sql.Client, Sql.Types, SysUtils,
  Pgsql.Proto.Startup, Pgsql.Transport, Sql.Pgsql;

const
  CEntries = 600;
  CFirstId = 2000;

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
  WriteLn('Z3 bench FAIL ' + AName);
  GFailed := GFailed + 1;
end;

function ConnParams(): TPgsqlConnectionParams;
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

procedure NoArgs(out AArgs: TSqlParamArray);
begin
  SetLength(AArgs, 0);
end;

procedure SetupTable(DB: TSqlConnection);
var
  Args: TSqlParamArray;
  R: TSqlCommandResult;
begin
  NoArgs(Args);
  R := DB.Exec('CREATE TABLE IF NOT EXISTS z3bench_orders ' +
    '(id BIGINT PRIMARY KEY, total NUMERIC)', Args,
    SqlNoDeadline());
  R := DB.Exec('DELETE FROM z3bench_orders', Args,
    SqlNoDeadline());
end;

procedure ReadCountSum(DB: TSqlConnection; out ACount, ASum: string);
var
  Args: TSqlParamArray;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  N: Int64;
  Dec: TDecimal;
begin
  ACount := '';
  ASum := '';
  NoArgs(Args);
  Rows := DB.Query('SELECT count(*) AS n, sum(total) AS s ' +
    'FROM z3bench_orders', Args, SqlNoDeadline());
  try
    for Row in Rows do
    begin
      if not Row.ReadInt64(0, N) then
        Fail('count read');
      ACount := IntToStr(N);
      if not Row.ReadDecimal(1, Dec) then
        Fail('sum read');
      ASum := Dec.ToPlainString();
      Row.Free();
    end;
  finally
    Rows.Free();
  end;
end;

procedure BatchPhase(DB: TSqlConnection; Clock: TPgsqlSystemClock;
  out ABatchMs: Int64);
var
  B: TBatchStatement;
  Res: TSqlCommandResults;
  T0, T1: Int64;
  I: Int;
  CountS, SumS: string;
begin
  B := DB.PrepareBatch(
    'INSERT INTO z3bench_orders (id, total) ' +
    'VALUES (:id, :total)');
  try
    I := 0;
    while I < CEntries do
    begin
      B.Bind('id', SqlInt64(CFirstId + I));
      B.Bind('total', SqlInt64(I));
      B.AddBatch();
      I := I + 1;
    end;
    WriteLn('Z3 bench entries=' + IntToStr(CEntries));
    T0 := Clock.NowMs();
    Res := B.Exec();
    T1 := Clock.NowMs();
    ABatchMs := T1 - T0;
    try
      WriteLn('Z3 bench batch exec_calls=1 batch results=' +
        IntToStr(Res.Count));
      if Res.Count <> CEntries then
        Fail('batch result count');
    finally
      Res.Free();
    end;
  finally
    B.Free();
  end;
  ReadCountSum(DB, CountS, SumS);
  WriteLn('Z3 bench batch rows=' + CountS + ' sum=' + SumS);
  if CountS <> IntToStr(CEntries) then
    Fail('batch rows');
  if SumS <> '179700' then
    Fail('batch sum');
end;

procedure ScalarPhase(DB: TSqlConnection; out AScalarMs: Int64;
  out AAffected: Int64);
var
  Clock: TPgsqlSystemClock;
  Args: TSqlParamArray;
  R: TSqlCommandResult;
  T0, T1: Int64;
  I: Int;
begin
  Clock := TPgsqlSystemClock.Create();
  try
    AAffected := 0;
    T0 := Clock.NowMs();
    I := 0;
    while I < CEntries do
    begin
      SetLength(Args, 2);
      Args[0] := SqlParam('id', SqlInt64(CFirstId + I));
      Args[1] := SqlParam('total', SqlInt64(I));
      R := DB.Exec('INSERT INTO z3bench_orders (id, total) ' +
        'VALUES (:id, :total)', Args, SqlNoDeadline());
      if (not R.HasRowsAffected) or (R.RowsAffected <> 1) then
        Fail('scalar affected');
      AAffected := AAffected + R.RowsAffected;
      I := I + 1;
    end;
    T1 := Clock.NowMs();
    AScalarMs := T1 - T0;
  finally
    Clock.Free();
  end;
end;

var
  Connector: TPgsqlDriverConnector;
  Clock: TPgsqlSystemClock;
  DB: TSqlConnection;
  Args: TSqlParamArray;
  R: TSqlCommandResult;
  BatchMs, ScalarMs, Affected: Int64;
  CountS, SumS: string;

begin
  GFailed := 0;
  Connector := TPgsqlDriverConnector.Create(ConnParams(), nil);
  Clock := TPgsqlSystemClock.Create();
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    try
      SetupTable(DB);
      BatchPhase(DB, Clock, BatchMs);
      NoArgs(Args);
      R := DB.Exec('DELETE FROM z3bench_orders', Args,
        SqlNoDeadline());
      ScalarPhase(DB, ScalarMs, Affected);
      WriteLn('Z3 bench scalar exec_calls=' + IntToStr(CEntries) +
        ' scalar affected=' + IntToStr(Affected));
      if Affected <> CEntries then
        Fail('scalar affected total');
      ReadCountSum(DB, CountS, SumS);
      WriteLn('Z3 bench scalar rows=' + CountS + ' sum=' + SumS);
      if CountS <> IntToStr(CEntries) then
        Fail('scalar rows');
      if SumS <> '179700' then
        Fail('scalar sum');
      WriteLn('Z3 bench batch_ms=' + IntToStr(BatchMs) +
        ' scalar_ms=' + IntToStr(ScalarMs));
    finally
      DB.Free();
    end;
  finally
    Clock.Free();
    Connector.Free();
  end;
  WriteLn('Z3 done failed=' + IntToStr(GFailed));
  if GFailed <> 0 then
    Halt(1);
end.
