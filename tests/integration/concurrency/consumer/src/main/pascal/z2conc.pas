{ PostgreSQL pool concurrency consumer.

  Proves size-one pool reuse and reset, waiter deadline accounting,
  server-side statement-timeout cancel of a parked query with
  same-session reuse and unread-result abandonment onto a fresh
  session. Prints one deterministic proof line; the harness
  diffs them against static expected output. Any failed proof prints
  failure and exits nonzero.

  Connection from the environment (same names as the basic live consumer):
  BLAISE_PGSQL_HOST/PORT/USER/PASSWORD/DB, all with local defaults. 

  Design context: docs/design.adoc in this repository. }

program Z2Conc;

uses
  Async.Fibers,
  Sql.Client, Sql.Pool, Sql.Types, SysUtils,
  Pgsql.Proto.Startup, Sql.Pgsql;

var
  GFailed: Int;
  GConnector: TPgsqlDriverConnector;

function Env(const AName, ADefault: string): string;
begin
  Result := GetEnvironmentVariable(AName);
  if Result = '' then
    Result := ADefault;
end;

function Tf(AValue: Boolean): string;
begin
  if AValue then
    Result := 'true'
  else
    Result := 'false';
end;

procedure Fail(const AName: string);
begin
  WriteLn('Z2 FAIL ', AName);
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

procedure ExecDdl(Cmds: TSqlCommands; const ASql: string);
var
  Res: TSqlCommandResult;
begin
  Res := Cmds.Exec(ASql, NoParams(), SqlNoDeadline());
  if Res.HasRowsAffected then
    Fail('ddl count');
end;

procedure ExecOne(Cmds: TSqlCommands; const ASql: string);
var
  Res: TSqlCommandResult;
begin
  Res := Cmds.Exec(ASql, NoParams(), SqlNoDeadline());
  if Res.RowsAffected <> 1 then
    Fail('row count');
end;

function BackendPid(Cmds: TSqlCommands): Int64;
var
  Rows: TSqlRowSet;
  Row: TSqlRow;
begin
  Result := -1;
  Rows := Cmds.Query('SELECT pg_backend_pid()::bigint AS pid',
    NoParams(), SqlNoDeadline());
  try
    for Row in Rows do
    begin
      if not Row.ReadInt64(0, Result) then
        Result := -1;
      Row.Free();
    end;
  finally
    Rows.Free();
  end;
end;

{ Same session is reused and returns with clean state. }
procedure ReuseProbe(Pool: TSqlPool);
var
  C1, C2: TSqlConnection;
  P1, P2: Int64;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Raised: Boolean;
  St: string;
begin
  C1 := Pool.Acquire(SqlNoDeadline());
  try
    P1 := BackendPid(C1);
    ExecDdl(C1, 'CREATE TEMP TABLE z2t (id int)');
    ExecOne(C1, 'INSERT INTO z2t (id) VALUES (1)');
  finally
    C1.Free();
  end;
  C2 := Pool.Acquire(SqlNoDeadline());
  try
    P2 := BackendPid(C2);
    WriteLn('Z2 conc reuse=' + Tf(P1 = P2));
    if P1 <> P2 then
      Fail('pool reuse');
    Raised := False;
    St := '';
    try
      Rows := C2.Query('SELECT count(*) FROM z2t', NoParams(),
        SqlNoDeadline());
      try
        for Row in Rows do
          Row.Free();
      finally
        Rows.Free();
      end;
    except
      on E: ESqlError do
      begin
        Raised := True;
        St := E.SqlState;
      end;
    end;
    WriteLn('Z2 conc reset_clean=' + Tf(Raised and (St = '42P01')));
    if not (Raised and (St = '42P01')) then
      Fail('reset clean');
  finally
    C2.Free();
  end;
end;

{ A deadline waiter never borrows the held session; accounting stays
  exact and the pool remains usable. }
procedure WaiterProbe(Pool: TSqlPool);
var
  A, B: TSqlConnection;
  Raised: Boolean;
  Op: TSqlOperation;
begin
  A := Pool.Acquire(SqlNoDeadline());
  try
    Op := SqlDeadline(MonotonicNowNs() + Int64(300) * Int64(1000000));
    Raised := False;
    try
      B := Pool.Acquire(Op);
      B.Free();
    except
      on E: ESqlTimeoutError do
        Raised := True;
    end;
    WriteLn('Z2 conc waiter_timeout=' + Tf(Raised) +
      ' waiters=' + IntToStr(Pool.WaitingWaiters()) +
      ' active=' + IntToStr(Pool.ActiveSessions()));
    if not Raised then
      Fail('waiter timeout');
    if Pool.WaitingWaiters() <> 0 then
      Fail('waiter accounting');
    if Pool.ActiveSessions() <> 1 then
      Fail('slot accounting');
  finally
    A.Free();
  end;
  B := Pool.Acquire(SqlNoDeadline());
  try
    if BackendPid(B) <= 0 then
      Fail('pool usable');
  finally
    B.Free();
  end;
end;

{ Server-side cancel of a parked query: statement_timeout fires while
  pg_sleep parks, proving the 57014 survival path. The session
  survives and is reused. }
procedure CancelProbe;
var
  DB: TSqlConnection;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Raised: Boolean;
  St: string;
  P1, P2: Int64;
  One: Int64;
begin
  DB := SqlConnect(GConnector, SqlNoDeadline());
  try
    P1 := BackendPid(DB);
    ExecDdl(DB, 'SET statement_timeout = ''2s''');
    Raised := False;
    St := '';
    Rows := DB.Query('SELECT pg_sleep(20)', NoParams(),
      SqlNoDeadline());
    try
      try
        for Row in Rows do
          Row.Free();
      except
        on E: ESqlError do
        begin
          Raised := True;
          St := E.SqlState;
        end;
      end;
    finally
      Rows.Free();
    end;
    if not Raised then
      Fail('victim cancel');
    WriteLn('Z2 conc cancel_sqlstate=' + St);
    if St <> '57014' then
      Fail('cancel state');
    ExecDdl(DB, 'SET statement_timeout = ''0''');
    One := -1;
    Rows := DB.Query('SELECT 1::bigint AS one', NoParams(),
      SqlNoDeadline());
    try
      for Row in Rows do
      begin
        if not Row.ReadInt64(0, One) then
          One := -1;
        Row.Free();
      end;
    finally
      Rows.Free();
    end;
    if One <> 1 then
      Fail('session works');
    P2 := BackendPid(DB);
    WriteLn('Z2 conc cancel_reuse=' + Tf(P1 = P2));
    if P1 <> P2 then
      Fail('cancel reuse');
  finally
    DB.Free();
  end;
end;

{ Unread results retire the session: the next borrower gets a fresh
  backend that works. }
procedure AbandonProbe(Pool: TSqlPool);
var
  C1, C2: TSqlConnection;
  P1, P2: Int64;
  Rows: TSqlRowSet;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  One: Int64;
begin
  C1 := Pool.Acquire(SqlNoDeadline());
  P1 := BackendPid(C1);
  Rows := C1.Query('SELECT generate_series(1, 100000) AS v',
    NoParams(), SqlNoDeadline());
  E := Rows.GetEnumerator();
  if E.MoveNext() then
  begin
    R := E.GetCurrent();
    R.Free();
  end;
  E.Free();
  C1.Free();
  Rows.Free();
  C2 := Pool.Acquire(SqlNoDeadline());
  try
    P2 := BackendPid(C2);
    WriteLn('Z2 conc abandon_fresh=' + Tf(P1 <> P2));
    if P1 = P2 then
      Fail('abandon fresh');
    Rows := C2.Query('SELECT 1::bigint AS one', NoParams(),
      SqlNoDeadline());
    try
      One := -1;
      for R in Rows do
      begin
        if not R.ReadInt64(0, One) then
          One := -1;
        R.Free();
      end;
      if One <> 1 then
        Fail('fresh works');
    finally
      Rows.Free();
    end;
  finally
    C2.Free();
  end;
end;

var
  Connector: TPgsqlDriverConnector;
  Pool: TSqlPool;
  Opts: TSqlPoolOptions;

begin
  GFailed := 0;
  Connector := TPgsqlDriverConnector.Create(ConnParams(), nil);
  GConnector := Connector;
  Opts := SqlDefaultPoolOptions();
  Opts.MaxSessions := 1;
  Pool := TSqlPool.Create(Connector, Opts);
  try
    ReuseProbe(Pool);
    WaiterProbe(Pool);
    CancelProbe();
    AbandonProbe(Pool);
    Pool.Close();
  finally
    Pool.Free();
    Connector.Free();
  end;
  WriteLn('Z2 conc done failed=' + IntToStr(GFailed));
  if GFailed <> 0 then
    Halt(1);
end.
