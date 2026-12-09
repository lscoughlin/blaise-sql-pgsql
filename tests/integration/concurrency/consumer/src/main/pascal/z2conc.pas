{ Z2 concurrency consumer (card Z2).

  Proves size-one pool reuse and reset, waiter deadline accounting,
  server-side cancel of a blocked query with same-session reuse and
  unread-result abandonment onto a fresh session. Prints one
  deterministic Z2 line per proof; the harness diffs them against
  static expected output. Any failed proof prints Z2 FAIL and exits
  nonzero.

  Connection from the environment (same names as the Z1 consumer):
  BLAISE_PGSQL_HOST/PORT/USER/PASSWORD/DB, all with local defaults. }

program Z2Conc;

uses
  Async.Fibers, async.executors, async.promise,
  Sql.Client, Sql.Pool, Sql.Types, SysUtils,
  Pgsql.Proto.Startup, Sql.Pgsql;

var
  GFailed: Int;
  GConnector: TPgsqlDriverConnector;
  GCancelRaised: Boolean;
  GCancelState: string;
  GCancelPid: Int64;
  GCancelReusePid: Int64;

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

function WaitWaiters(APool: TSqlPool; ATarget, AMs: Int): Boolean;
var
  I: Int;
begin
  I := 0;
  while (APool.WaitingWaiters() < ATarget) and (I < AMs) do
  begin
    Sleep(1);
    I := I + 1;
  end;
  Result := APool.WaitingWaiters() >= ATarget;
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
    C1.Exec('CREATE TEMP TABLE z2t (id int)', NoParams(),
      SqlNoDeadline());
    C1.Exec('INSERT INTO z2t (id) VALUES (1)', NoParams(),
      SqlNoDeadline());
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

{ Cancel worker as a task closure: parks in pg_sleep, reports the
  cancel SQLSTATE and the reuse pid through the G* globals. }

{ Server-side cancel of a blocked query: 57014, same session reused. }
procedure CancelProbe;
var
  Obs: TSqlConnection;
  Threads: TThreadPool;
  P: IPromise<Int>;
  V: Int;
  WorkerF: TTaskFunc<Int>;
  Params: TSqlParamArray;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  N: Int64;
  Cancelled: Boolean;
  I: Int;
begin
  Obs := SqlConnect(GConnector, SqlNoDeadline());
  Threads := TThreadPool.Create(2, 0);
  try
    GCancelRaised := False;
    GCancelState := '';
    GCancelPid := -1;
    GCancelReusePid := -1;
    WorkerF := function: Int
      var
        DB: TSqlConnection;
        Rows: TSqlRowSet;
        Row: TSqlRow;
        One: Int64;
      begin
        Result := 0;
        DB := SqlConnect(GConnector, SqlNoDeadline());
        try
          GCancelPid := BackendPid(DB);
          Rows := DB.Query('SELECT pg_sleep(20)', NoParams(),
            SqlNoDeadline());
          try
            try
              for Row in Rows do
                Row.Free();
            except
              on E: ESqlError do
              begin
                GCancelRaised := True;
                GCancelState := E.SqlState;
              end;
            end;
          finally
            Rows.Free();
          end;
          GCancelReusePid := BackendPid(DB);
          Rows := DB.Query('SELECT 1::bigint AS one', NoParams(),
            SqlNoDeadline());
          try
            for Row in Rows do
            begin
              if not Row.ReadInt64(0, One) then
                One := -1;
              if One <> 1 then
                GCancelRaised := False;
              Row.Free();
            end;
          finally
            Rows.Free();
          end;
        finally
          DB.Free();
        end;
      end;
    P := Submit<Int>(Threads, WorkerF);
    I := 0;
    while (GCancelPid < 0) and (I < 10000) do
    begin
      Sleep(1);
      I := I + 1;
    end;
    if GCancelPid <= 0 then
      Fail('worker pid');
    I := 0;
    N := 0;
    while (N < 1) and (I < 30000) do
    begin
      SetLength(Params, 1);
      Params[0] := SqlParam('pid', SqlInt64(GCancelPid));
      Rows := Obs.Query('SELECT count(*) AS c FROM pg_stat_activity ' +
        'WHERE pid = :pid::int AND state = ''active''', Params,
        SqlNoDeadline());
      try
        for Row in Rows do
        begin
          if not Row.ReadInt64(0, N) then
            N := 0;
          Row.Free();
        end;
      finally
        Rows.Free();
      end;
      if N < 1 then
        Sleep(50);
      I := I + 50;
    end;
    if N < 1 then
      Fail('worker active');
    SetLength(Params, 1);
    Params[0] := SqlParam('pid', SqlInt64(GCancelPid));
    Rows := Obs.Query('SELECT pg_cancel_backend(:pid::int) AS ok',
      Params, SqlNoDeadline());
    try
      Cancelled := False;
      for Row in Rows do
      begin
        if not Row.ReadBoolean(0, Cancelled) then
          Cancelled := False;
        Row.Free();
      end;
    finally
      Rows.Free();
    end;
    if not Cancelled then
      Fail('cancel delivered');
    if not P.GetWithin(30000, V) then
      Fail('worker done');
    if not GCancelRaised then
      Fail('victim cancel');
    WriteLn('Z2 conc cancel_sqlstate=' + GCancelState);
    if GCancelState <> '57014' then
      Fail('cancel state');
    WriteLn('Z2 conc cancel_reuse=' +
      Tf(GCancelReusePid = GCancelPid));
    if GCancelReusePid <> GCancelPid then
      Fail('cancel reuse');
  finally
    Obs.Free();
    Threads.Shutdown();
    Threads.AwaitTermination(10000);
    Threads.Free();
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
