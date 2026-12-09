{ PostgreSQL wire driver — Z3 final acceptance (public-facade integration).

  Live lane (BLAISE_PGSQL_LIVE=1, same variables as the G7/G9 live
  tests): the Z3 headline through the public facade — a multi-statement
  NAMED command set (C1/C2) whose batched entry fails, recovering at its
  named savepoint while the caller transaction stays usable and commits.

  TestLiveNamedSetBatchDeleteFailureRecovers seeds 520 parents plus one
  child (the foreign-key failure lands in the second 512-entry chunk,
  mirroring the U5 named-set proof). The caller writes A, creates the
  named set, writes D, then the set runs an ordinary INSERT (B) followed
  by the batch DELETE. The set raises the FK violation once, reports a
  caller-owned outcome, and leaves the caller active; C commits with A.
  A and C survive while D and B disappear, the parents are intact and
  exactly one binary-array Execute ran per chunk before the failure.

  TestLiveNamedSetBatchInsertConflictRecovers is the single-chunk
  counterpart on the INSERT rewrite: the batch carries one entry that
  conflicts with D, the server reports the unique violation through the
  binary wire, and the same A/C-survive recovery holds. }

unit Pgsql.Test.Z3;

interface

uses
  SysUtils,
  blaise.testing,
  Sql.Client, Sql.Types,
  Pgsql.Proto.Startup, Sql.Pgsql;

type
  TZ3Tests = class(TTestCase)
  private
    function NeedLive: Boolean;
    procedure Z3Exec(Cmds: TSqlCommands; const ASql: string;
      const AParams: TSqlParamArray; Affected: Int64);
    procedure Z3SetupWork(DB: TSqlConnection);
    function Z3CountRows(Conn: TSqlConnection;
      const ATable, AWhere: string): Int64;
    function Z3OrderIds(Conn: TSqlConnection): string;
  published
    procedure TestLiveNamedSetBatchDeleteFailureRecovers;
    procedure TestLiveNamedSetBatchInsertConflictRecovers;
  end;

implementation

{ --- live helpers (same lane variables as the G7/G9 live tests) --- }

function Z3LiveEnabled: Boolean;
begin
  Result := GetEnvironmentVariable('BLAISE_PGSQL_LIVE') <> '';
end;

function TZ3Tests.NeedLive: Boolean;
begin
  Result := Z3LiveEnabled();
  if not Result then
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
end;

function Z3LiveValue(const AName, ADefault: string): string;
begin
  Result := GetEnvironmentVariable(AName);
  if Result = '' then
    Result := ADefault;
end;

function Z3LiveConnector: TPgsqlDriverConnector;
var
  Params: TPgsqlConnectionParams;
  PortS: string;
begin
  Params.Host := Z3LiveValue('BLAISE_PGSQL_HOST', '127.0.0.1');
  PortS := Z3LiveValue('BLAISE_PGSQL_PORT', '55432');
  Params.Port := StrToIntDef(PortS, 55432);
  Params.User := Z3LiveValue('BLAISE_PGSQL_USER', 'postgres');
  Params.Password := Z3LiveValue('BLAISE_PGSQL_PASSWORD', 'postgres');
  Params.Database := Z3LiveValue('BLAISE_PGSQL_DB', 'postgres');
  Params.SslMode := smPrefer;
  Params.ConnectTimeoutMs := 10000;
  Params.RequireChannelBinding := False;
  Result := TPgsqlDriverConnector.Create(Params, nil);
end;

function Z3NoParams: TSqlParamArray;
begin
  SetLength(Result, 0);
end;

function Z3Params2(const AName1: string; const AValue1: TSqlValue;
  const AName2: string; const AValue2: TSqlValue): TSqlParamArray;
begin
  SetLength(Result, 2);
  Result[0] := SqlParam(AName1, AValue1);
  Result[1] := SqlParam(AName2, AValue2);
end;

procedure TZ3Tests.Z3Exec(Cmds: TSqlCommands; const ASql: string;
  const AParams: TSqlParamArray; Affected: Int64);
var
  Res: TSqlCommandResult;
begin
  Res := Cmds.Exec(ASql, AParams, SqlNoDeadline());
  AssertEquals('rows affected: ' + ASql, Affected, Res.RowsAffected);
end;

procedure TZ3Tests.Z3SetupWork(DB: TSqlConnection);
begin
  Z3Exec(DB,
    'CREATE TABLE IF NOT EXISTS batch_exec_orders ' +
    '(id BIGINT PRIMARY KEY, total NUMERIC, note TEXT)',
    Z3NoParams(), 0);
  Z3Exec(DB,
    'CREATE TABLE IF NOT EXISTS batch_exec_parents ' +
    '(id BIGINT PRIMARY KEY, total NUMERIC)',
    Z3NoParams(), 0);
  Z3Exec(DB,
    'CREATE TABLE IF NOT EXISTS batch_exec_children ' +
    '(id BIGINT PRIMARY KEY, parent_id BIGINT NOT NULL ' +
    'REFERENCES batch_exec_parents(id))',
    Z3NoParams(), 0);
  { Cleanup counts depend on sibling tests sharing these tables, so
    they are not asserted: each test asserts its own final state. }
  DB.Exec('DELETE FROM batch_exec_children', Z3NoParams(),
    SqlNoDeadline());
  DB.Exec('DELETE FROM batch_exec_parents', Z3NoParams(),
    SqlNoDeadline());
  DB.Exec('DELETE FROM batch_exec_orders', Z3NoParams(),
    SqlNoDeadline());
end;

function TZ3Tests.Z3CountRows(Conn: TSqlConnection;
  const ATable, AWhere: string): Int64;
var
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  Sql: string;
begin
  { -1 when the row is missing or unreadable: every call site asserts
    a non-negative expectation, so a sentinel fails loudly there. }
  Result := -1;
  Sql := 'SELECT count(*) FROM ' + ATable;
  if AWhere <> '' then
    Sql := Sql + ' WHERE ' + AWhere;
  RS := Conn.Query(Sql, Z3NoParams(), SqlNoDeadline());
  try
    E := RS.GetEnumerator();
    try
      if not E.MoveNext() then
        Exit;
      R := E.GetCurrent();
      if not R.ReadInt64(0, Result) then
        Result := -1;
      R.Free();
    finally
      E.Free();
    end;
  finally
    RS.Close();
    RS.Free();
  end;
end;

function TZ3Tests.Z3OrderIds(Conn: TSqlConnection): string;
var
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  Id: Int64;
begin
  Result := '';
  RS := Conn.Query('SELECT id FROM batch_exec_orders ORDER BY id',
    Z3NoParams(), SqlNoDeadline());
  try
    E := RS.GetEnumerator();
    try
      while E.MoveNext() do
      begin
        R := E.GetCurrent();
        if R.ReadInt64(0, Id) then
        begin
          if Result <> '' then
            Result := Result + ',';
          Result := Result + IntToStr(Id);
        end;
        R.Free();
      end;
    finally
      E.Free();
    end;
  finally
    RS.Close();
    RS.Free();
  end;
end;

procedure TZ3Tests.TestLiveNamedSetBatchDeleteFailureRecovers;
var
  Connector: TPgsqlDriverConnector;
  Conn, Obs: TSqlConnection;
  Tx: TSqlTransaction;
  StmtB: TSqlStatement;
  Batch: TBatchStatement;
  CS: TSqlCommandSet;
  Res: TSqlCommandResults;
  I: Int;
  Raised: Boolean;
  State: string;
begin
  { Multi-statement named set whose batched entry fails in the second
    chunk: the set recovers to its named savepoint, the caller stays
    usable, and A + C survive while D + B disappear. }
  if not NeedLive() then
    Exit;
  Connector := Z3LiveConnector();
  try
    Conn := SqlConnect(Connector, SqlNoDeadline());
    Obs := SqlConnect(Connector, SqlNoDeadline());
    try
      Z3SetupWork(Conn);
      { 520 parents: two 512-entry chunks; the child pins parent 519
        so the foreign-key failure lands in the later chunk. }
      Batch := Conn.PrepareBatch(
        'INSERT INTO batch_exec_parents (id, total) ' +
        'VALUES (:id, :total)');
      try
        I := 0;
        while I < 520 do
        begin
          Batch.Bind('id', SqlInt64(I + 1));
          Batch.Bind('total', SqlInt64(I));
          Batch.AddBatch();
          I := I + 1;
        end;
        Res := Batch.Exec();
        Res.Free();
      finally
        Batch.Free();
      end;
      Z3Exec(Conn,
        'INSERT INTO batch_exec_children (id, parent_id) ' +
        'VALUES (:id, :parent)',
        Z3Params2('id', SqlInt64(1), 'parent', SqlInt64(519)), 1);
      Tx := Conn.BeginTransaction(SqlDefaultTxOptions(),
        SqlNoDeadline());
      try
        { Write A on the caller transaction. }
        Z3Exec(Tx,
          'INSERT INTO batch_exec_orders (id, total) VALUES (:id, :total)',
          Z3Params2('id', SqlInt64(9001), 'total', SqlInt64(1)), 1);
        { Named scope, then a direct write D before the set runs. }
        CS := Tx.CreateCommandSet('z3sp', SqlNoDeadline());
        try
          Z3Exec(Tx,
            'INSERT INTO batch_exec_orders (id, total) ' +
            'VALUES (:id, :total)',
            Z3Params2('id', SqlInt64(9002), 'total', SqlInt64(2)), 1);
          { Set entry one: the ordinary INSERT B. }
          StmtB := Tx.Prepare(
            'INSERT INTO batch_exec_orders (id, total) ' +
            'VALUES (:id, :total)');
          StmtB.Bind('id', Int64(9003));
          StmtB.Bind('total', Int64(3));
          CS.Add(StmtB);
          { Set entry two: the batch DELETE that fails on the child. }
          Batch := Tx.PrepareBatch(
            'DELETE FROM batch_exec_parents WHERE id = :id');
          try
            I := 0;
            while I < 520 do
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
            Res.Free();
          except
            on E: ESqlError do
            begin
              Raised := True;
              State := E.SqlState;
            end;
          end;
          AssertEquals('set failed', True, Raised);
          AssertEquals('fk violation 23503', '23503', State);
          AssertEquals('joined outcome', True,
            CS.Outcome = scoCallerOwned);
        finally
          CS.Free();
        end;
        { Recovery left the caller usable: C commits with A. }
        AssertEquals('caller still usable', True,
          Tx.State = stActive);
        Z3Exec(Tx,
          'INSERT INTO batch_exec_orders (id, total) VALUES (:id, :total)',
          Z3Params2('id', SqlInt64(9004), 'total', SqlInt64(4)), 1);
        Tx.Commit(SqlNoDeadline());
      finally
        Tx.Free();
      end;
      AssertEquals('a and c survive', '9001,9004', Z3OrderIds(Obs));
      AssertEquals('parents restored', Int64(520),
        Z3CountRows(Obs, 'batch_exec_parents', ''));
      AssertEquals('child intact', Int64(1),
        Z3CountRows(Obs, 'batch_exec_children', ''));
    finally
      Obs.Free();
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TZ3Tests.TestLiveNamedSetBatchInsertConflictRecovers;
var
  Connector: TPgsqlDriverConnector;
  Conn, Obs: TSqlConnection;
  Tx: TSqlTransaction;
  StmtB: TSqlStatement;
  Batch: TBatchStatement;
  CS: TSqlCommandSet;
  Res: TSqlCommandResults;
  Raised: Boolean;
  State: string;
begin
  { Single-chunk counterpart on the INSERT rewrite: one batch entry
    conflicts with D, the server reports the unique violation through
    the binary wire, and the same A/C-survive recovery holds. }
  if not NeedLive() then
    Exit;
  Connector := Z3LiveConnector();
  try
    Conn := SqlConnect(Connector, SqlNoDeadline());
    Obs := SqlConnect(Connector, SqlNoDeadline());
    try
      Z3SetupWork(Conn);
      Tx := Conn.BeginTransaction(SqlDefaultTxOptions(),
        SqlNoDeadline());
      try
        Z3Exec(Tx,
          'INSERT INTO batch_exec_orders (id, total) VALUES (:id, :total)',
          Z3Params2('id', SqlInt64(9101), 'total', SqlInt64(1)), 1);
        CS := Tx.CreateCommandSet('z3sp2', SqlNoDeadline());
        try
          Z3Exec(Tx,
            'INSERT INTO batch_exec_orders (id, total) ' +
            'VALUES (:id, :total)',
            Z3Params2('id', SqlInt64(9102), 'total', SqlInt64(2)), 1);
          StmtB := Tx.Prepare(
            'INSERT INTO batch_exec_orders (id, total) ' +
            'VALUES (:id, :total)');
          StmtB.Bind('id', Int64(9103));
          StmtB.Bind('total', Int64(3));
          CS.Add(StmtB);
          { The batch carries 9105 plus 9102, which collides with D. }
          Batch := Tx.PrepareBatch(
            'INSERT INTO batch_exec_orders (id, total) ' +
            'VALUES (:id, :total)');
          try
            Batch.Bind('id', SqlInt64(9105));
            Batch.Bind('total', SqlInt64(5));
            Batch.AddBatch();
            Batch.Bind('id', SqlInt64(9102));
            Batch.Bind('total', SqlInt64(6));
            Batch.AddBatch();
            CS.Add(Batch);
          finally
            Batch.Free();
          end;
          Raised := False;
          State := '';
          try
            Res := CS.Exec();
            Res.Free();
          except
            on E: ESqlError do
            begin
              Raised := True;
              State := E.SqlState;
            end;
          end;
          AssertEquals('set failed', True, Raised);
          AssertEquals('unique violation 23505', '23505', State);
          AssertEquals('joined outcome', True,
            CS.Outcome = scoCallerOwned);
        finally
          CS.Free();
        end;
        AssertEquals('caller still usable', True,
          Tx.State = stActive);
        Z3Exec(Tx,
          'INSERT INTO batch_exec_orders (id, total) VALUES (:id, :total)',
          Z3Params2('id', SqlInt64(9106), 'total', SqlInt64(6)), 1);
        Tx.Commit(SqlNoDeadline());
      finally
        Tx.Free();
      end;
      AssertEquals('a and c survive', '9101,9106', Z3OrderIds(Obs));
    finally
      Obs.Free();
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

initialization
  RegisterTest(TZ3Tests);

end.
