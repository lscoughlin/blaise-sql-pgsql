{ PostgreSQL batch public-API consumer.

  Final acceptance through the public entry points and prints one deterministic
  proof line. The integration harness diffs the lines against static expected
  output and verifies the final server state independently with psql. Any
  failed proof reports failure and exits nonzero.

  Connection from the environment (same names as the basic live consumer):
  BLAISE_PGSQL_HOST/PORT/USER/PASSWORD/DB, all with local defaults. 

  Design context: docs/design.adoc in this repository. }

program Z3Batches;

uses
  Sql.Client, Sql.Pool, Sql.Types, SysUtils,
  Pgsql.Proto.Startup, Sql.Pgsql;

var
  GFailed: Int;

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

{ One-line query helpers: the SQL renders the whole deterministic line
  so the consumer prints exactly what the server reported. }

procedure PrintOneLine(Conn: TSqlConnection; const ASql: string;
  const ATag: string);
var
  Rows: TSqlRowSet;
  Row: TSqlRow;
  S: string;
  Found: Boolean;
begin
  Found := False;
  Rows := Conn.Query(ASql, NoParams(), SqlNoDeadline());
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
    Fail(ATag);
end;

procedure VersionsLine(Conn: TSqlConnection);
begin
  PrintOneLine(Conn,
    'SELECT ''Z3 versions pg18='' || ' +
    '((current_setting(''server_version_num'')::bigint / 10000)::bigint = 18) || ' +
    ''' ssl='' || ssl || '' scram='' || ' +
    '(current_setting(''password_encryption'') = ''scram-sha-256'') ' +
    'FROM pg_stat_ssl WHERE pid = pg_backend_pid()',
    'versions');
end;

function ProbeCount(Conn: TSqlConnection; const AWhere: string): Int64;
var
  Rows: TSqlRowSet;
  Row: TSqlRow;
begin
  Result := -1;
  Rows := Conn.Query('SELECT count(*) AS c FROM batch_exec_orders ' +
    AWhere, NoParams(), SqlNoDeadline());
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

function ProbeIds(Conn: TSqlConnection; const AWhere: string): string;
var
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Id: Int64;
begin
  Result := '';
  Rows := Conn.Query('SELECT id FROM batch_exec_orders ' + AWhere +
    ' ORDER BY id', NoParams(), SqlNoDeadline());
  try
    for Row in Rows do
    begin
      if Row.ReadInt64(0, Id) then
      begin
        if Result <> '' then
          Result := Result + ',';
        Result := Result + IntToStr(Id);
      end;
      Row.Free();
    end;
  finally
    Rows.Free();
  end;
end;

procedure InsertOrder(Cmds: TSqlCommands; AId, ATotal: Int64);
var
  Params: TSqlParamArray;
  Res: TSqlCommandResult;
begin
  SetLength(Params, 2);
  Params[0] := SqlParam('id', SqlInt64(AId));
  Params[1] := SqlParam('total', SqlInt64(ATotal));
  Res := Cmds.Exec(
    'INSERT INTO batch_exec_orders (id, total) VALUES (:id, :total)',
    Params, SqlNoDeadline());
  if Res.RowsAffected <> 1 then
    Fail('insert count');
end;

procedure SetupWork(DB: TSqlConnection);
begin
  DB.Exec('CREATE TABLE IF NOT EXISTS batch_exec_orders ' +
    '(id BIGINT PRIMARY KEY, total NUMERIC, note TEXT)',
    NoParams(), SqlNoDeadline());
  DB.Exec('CREATE TABLE IF NOT EXISTS batch_exec_parents ' +
    '(id BIGINT PRIMARY KEY, total NUMERIC)',
    NoParams(), SqlNoDeadline());
  DB.Exec('CREATE TABLE IF NOT EXISTS batch_exec_children ' +
    '(id BIGINT PRIMARY KEY, parent_id BIGINT NOT NULL ' +
    'REFERENCES batch_exec_parents(id))',
    NoParams(), SqlNoDeadline());
  { Rerun-safe: the consumer owns the 9xxx/copy ranges it asserts. }
  DB.Exec('DELETE FROM batch_exec_children', NoParams(),
    SqlNoDeadline());
  DB.Exec('DELETE FROM batch_exec_parents', NoParams(),
    SqlNoDeadline());
  DB.Exec('DELETE FROM batch_exec_orders WHERE id >= 9000',
    NoParams(), SqlNoDeadline());
end;

{ Z2 essence on the shared work table: acknowledged commit is
  observer-visible, confirmed rollback is not. }
procedure CommitRollbackProbe(DB, Obs: TSqlConnection);
var
  Tx: TSqlTransaction;
begin
  Tx := DB.BeginTransaction(SqlDefaultTxOptions(), SqlNoDeadline());
  try
    InsertOrder(Tx, 9801, 1);
    Tx.Commit(SqlNoDeadline());
  finally
    Tx.Free();
  end;
  WriteLn('Z3 tx committed_visible=' +
    IntToStr(ProbeCount(Obs, 'WHERE id = 9801')));
  if ProbeCount(Obs, 'WHERE id = 9801') <> 1 then
    Fail('committed visible');
  Tx := DB.BeginTransaction(SqlDefaultTxOptions(), SqlNoDeadline());
  try
    InsertOrder(Tx, 9802, 2);
    Tx.Rollback(SqlNoDeadline());
  finally
    Tx.Free();
  end;
  WriteLn('Z3 tx rolledback_invisible=' +
    IntToStr(ProbeCount(Obs, 'WHERE id = 9802')));
  if ProbeCount(Obs, 'WHERE id = 9802') <> 0 then
    Fail('rolled back invisible');
end;

{ Headline: multi-statement named set, ordinary INSERT (B) then a
  batch DELETE that fails on the child foreign key. The set raises
  once, reports caller ownership, leaves the caller active, and C
  commits with A. }
procedure NamedSetProbe(DB, Obs: TSqlConnection);
var
  Tx: TSqlTransaction;
  StmtB: TSqlStatement;
  Batch, Seed: TBatchStatement;
  CS: TSqlCommandSet;
  Res: TSqlCommandResultArray;
  I: Int;
  Raised: Boolean;
  State, Outcome, Active, Ids: string;
  Params: TSqlParamArray;
  ChildRes: TSqlCommandResult;
begin
  Seed := DB.PrepareBatch(
    'INSERT INTO batch_exec_parents (id, total) VALUES (:id, :total)');
  try
    I := 0;
    while I < 50 do
    begin
      Seed.Bind('id', SqlInt64(I + 1));
      Seed.Bind('total', SqlInt64(I));
      Seed.AddBatch();
      I := I + 1;
    end;
    Res := Seed.Exec();
  finally
    Seed.Free();
  end;
  SetLength(Params, 2);
  Params[0] := SqlParam('id', SqlInt64(1));
  Params[1] := SqlParam('parent', SqlInt64(49));
  ChildRes := DB.Exec('INSERT INTO batch_exec_children (id, parent_id) ' +
    'VALUES (:id, :parent)', Params, SqlNoDeadline());
  if ChildRes.RowsAffected <> 1 then
    Fail('child seed');
  Tx := DB.BeginTransaction(SqlDefaultTxOptions(), SqlNoDeadline());
  try
    InsertOrder(Tx, 9001, 1);
    CS := Tx.CreateCommandSet('z3batch', SqlNoDeadline());
    try
      InsertOrder(Tx, 9002, 2);
      StmtB := Tx.Prepare(
        'INSERT INTO batch_exec_orders (id, total) ' +
        'VALUES (:id, :total)');
      StmtB.Bind('id', Int64(9003));
      StmtB.Bind('total', Int64(3));
      CS.Add(StmtB);
      Batch := Tx.PrepareBatch(
        'DELETE FROM batch_exec_parents WHERE id = :id');
      try
        I := 0;
        while I < 50 do
        begin
          Batch.Bind('id', SqlInt64(I + 1));
          Batch.AddBatch();
          I := I + 1;
        end;
        CS.Add(Batch);
      finally
        Batch.Free();
      end;
      Raised := False;
      State := '';
      try
        Res := CS.Exec();
      except
        on E: ESqlError do
        begin
          Raised := True;
          State := E.SqlState;
        end;
      end;
      if CS.Outcome = scoCallerOwned then
        Outcome := 'scoCallerOwned'
      else
        Outcome := 'other';
      if Tx.State = stActive then
        Active := 'true'
      else
        Active := 'false';
      InsertOrder(Tx, 9004, 4);
      Tx.Commit(SqlNoDeadline());
    finally
      CS.Free();
    end;
  finally
    Tx.Free();
  end;
  Ids := ProbeIds(Obs, 'WHERE id >= 9000 AND id < 9500');
  WriteLn('Z3 set failed_once=' + Tf(Raised) + ' sqlstate=' + State +
    ' outcome=' + Outcome + ' caller_active=' + Active +
    ' survivors=' + Ids);
  if (not Raised) or (State <> '23503') then
    Fail('set failure');
  if Outcome <> 'scoCallerOwned' then
    Fail('joined outcome');
  if Active <> 'true' then
    Fail('caller usable');
  if Ids <> '9001,9004' then
    Fail('set survivors');
end;

{ Guarded COPY through the native entry point: 50 text rows, the tag
  count matches the observer count, and the rows stay for psql. }
procedure CopyProbe(AConnector: TPgsqlDriverConnector; Obs: TSqlConnection);
var
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Copy: TPgCopyIn;
  Res: TSqlCommandResult;
  I: Int;
  Observed: Int64;
begin
  Conn := PgConnect(AConnector, SqlNoDeadline());
  try
    Native := PgNativeCommands(Conn);
    try
      Copy := Native.BeginCopyIn(
        'COPY batch_exec_orders (id, total) FROM STDIN',
        SqlNoDeadline());
      try
        I := 0;
        while I < 50 do
        begin
          Copy.WriteChunk(IntToStr(9501 + I) + Chr(9) +
            IntToStr(I) + Chr(10), SqlNoDeadline());
          I := I + 1;
        end;
        Res := Copy.Finish(SqlNoDeadline());
      finally
        Copy.Free();
      end;
    finally
      Native.Free();
    end;
  finally
    Conn.Free();
  end;
  Observed := ProbeCount(Obs, 'WHERE id >= 9500 AND id < 9700');
  WriteLn('Z3 copy rows=' + IntToStr(Res.RowsAffected) +
    ' observed=' + IntToStr(Observed));
  if (not Res.HasRowsAffected) or (Res.RowsAffected <> 50) then
    Fail('copy tag');
  if Observed <> 50 then
    Fail('copy observed');
end;

var
  Connector: TPgsqlDriverConnector;
  DB, Obs: TSqlConnection;

begin
  GFailed := 0;
  Connector := TPgsqlDriverConnector.Create(ConnParams(), nil);
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    Obs := SqlConnect(Connector, SqlNoDeadline());
    try
      SetupWork(DB);
      VersionsLine(DB);
      CommitRollbackProbe(DB, Obs);
      NamedSetProbe(DB, Obs);
      CopyProbe(Connector, Obs);
    finally
      Obs.Free();
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
  WriteLn('Z3 done failed=' + IntToStr(GFailed));
  if GFailed <> 0 then
    Halt(1);
end.
