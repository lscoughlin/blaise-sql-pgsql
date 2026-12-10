{ PostgreSQL transaction public-API consumer.

  Runs the acknowledgement matrix through the public Sql.Client
  surface and prints one deterministic proof line. The
  integration harness diffs the lines against static expected output
  and verifies the final server state independently with psql.
  Any failed proof prints failure and exits nonzero.

  Connection from the environment (same names as the basic live consumer):
  BLAISE_PGSQL_HOST/PORT/USER/PASSWORD/DB, all with local defaults. 

  Design context: docs/design.adoc in this repository. }

program Z2Tx;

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

function ProbeCount(DB: TSqlConnection): Int64;
var
  Rows: TSqlRowSet;
  Row: TSqlRow;
begin
  Result := -1;
  Rows := DB.Query('SELECT count(*) AS c FROM z2_probe', NoParams(),
    SqlNoDeadline());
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

function ProbeIds(DB: TSqlConnection): string;
var
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Id: Int64;
begin
  Result := '';
  Rows := DB.Query('SELECT id FROM z2_probe ORDER BY id', NoParams(),
    SqlNoDeadline());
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

procedure InsertRow(Cmds: TSqlCommands; AId: Int64; const ABody: string);
var
  Params: TSqlParamArray;
  Res: TSqlCommandResult;
begin
  SetLength(Params, 2);
  Params[0] := SqlParam('id', SqlInt64(AId));
  Params[1] := SqlParam('body', SqlText(ABody));
  Res := Cmds.Exec('INSERT INTO z2_probe (id, body) VALUES (:id, :body)',
    Params, SqlNoDeadline());
  if Res.RowsAffected <> 1 then
    Fail('insert count');
end;

procedure ClearProbe(DB: TSqlConnection);
var
  Res: TSqlCommandResult;
begin
  Res := DB.Exec('DELETE FROM z2_probe', NoParams(), SqlNoDeadline());
  if Res.RowsAffected < 0 then
    Fail('clear probe');
end;

{ Acknowledged commit is observer-visible; confirmed rollback is not. }
procedure CommitRollbackProbe(DB, Obs: TSqlConnection);
var
  Tx: TSqlTransaction;
begin
  ClearProbe(DB);
  Tx := DB.BeginTransaction(SqlDefaultTxOptions(), SqlNoDeadline());
  try
    InsertRow(Tx, 1, 'one');
    Tx.Commit(SqlNoDeadline());
  finally
    Tx.Free();
  end;
  WriteLn('Z2 tx committed_visible=' + IntToStr(ProbeCount(Obs)));
  if ProbeCount(Obs) <> 1 then
    Fail('committed visible');
  Tx := DB.BeginTransaction(SqlDefaultTxOptions(), SqlNoDeadline());
  try
    InsertRow(Tx, 2, 'two');
    Tx.Rollback(SqlNoDeadline());
  finally
    Tx.Free();
  end;
  WriteLn('Z2 tx rolledback_invisible=' + IntToStr(ProbeCount(Obs)));
  if ProbeCount(Obs) <> 1 then
    Fail('rolled back invisible');
end;

{ Joined caller-transaction set: the caller owns the commit. }
procedure JoinedProbe(DB, Obs: TSqlConnection);
var
  Tx: TSqlTransaction;
  Stmt: TSqlStatement;
  Cmds: TSqlCommandSet;
  Res: TSqlCommandResultArray;
  Outcome: string;
begin
  Tx := DB.BeginTransaction(SqlDefaultTxOptions(), SqlNoDeadline());
  try
    Stmt := Tx.Prepare(
      'INSERT INTO z2_probe (id, body) VALUES (:id, :body)');
    Stmt.Bind('id', Int64(3));
    Stmt.Bind('body', 'three');
    Cmds := Tx.CreateCommandSet('z2join', SqlNoDeadline());
    try
      Cmds.Add(Stmt);
      Res := Cmds.Exec();
      if Cmds.Outcome = scoCallerOwned then
        Outcome := 'scoCallerOwned'
      else
        Outcome := 'other';
      if ProbeCount(Obs) <> 1 then
        Fail('uncommitted invisible');
      Tx.Commit(SqlNoDeadline());
    finally
      Cmds.Free();
    end;
  finally
    Tx.Free();
  end;
  WriteLn('Z2 tx joined_outcome=' + Outcome +
    ' caller_visible=' + IntToStr(ProbeCount(Obs)));
  if (Outcome <> 'scoCallerOwned') or (ProbeCount(Obs) <> 2) then
    Fail('joined commit');
end;

{ Savepoint pattern: A and C survive, D and B disappear. }
procedure SavepointProbe(DB, Obs: TSqlConnection);
var
  Tx: TSqlTransaction;
  StmtB: TSqlStatement;
  Cmds: TSqlCommandSet;
  Res: TSqlCommandResultArray;
  Raised: Boolean;
  Ids: string;
begin
  ClearProbe(DB);
  Tx := DB.BeginTransaction(SqlDefaultTxOptions(), SqlNoDeadline());
  try
    InsertRow(Tx, 1, 'a');
    Cmds := Tx.CreateCommandSet('z2sp', SqlNoDeadline());
    try
      InsertRow(Tx, 2, 'd');
      StmtB := Tx.Prepare(
        'INSERT INTO z2_probe (id, body) VALUES (:id, :body)');
      StmtB.Bind('id', Int64(2));
      StmtB.Bind('body', 'b-dup');
      Cmds.Add(StmtB);
      Raised := False;
      try
        Res := Cmds.Exec();
      except
        on E: Exception do
          Raised := True;
      end;
      if not Raised then
        Fail('set failure');
      if Cmds.Outcome <> scoCallerOwned then
        Fail('joined outcome');
      if Tx.State <> stActive then
        Fail('caller usable');
      InsertRow(Tx, 3, 'c');
      Tx.Commit(SqlNoDeadline());
    finally
      Cmds.Free();
    end;
  finally
    Tx.Free();
  end;
  Ids := ProbeIds(Obs);
  WriteLn('Z2 tx savepoint_ids=' + Ids);
  if Ids <> '1,3' then
    Fail('savepoint survivors');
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
      CommitRollbackProbe(DB, Obs);
      JoinedProbe(DB, Obs);
      SavepointProbe(DB, Obs);
    finally
      Obs.Free();
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
  WriteLn('Z2 tx done failed=' + IntToStr(GFailed));
  if GFailed <> 0 then
    Halt(1);
end.
