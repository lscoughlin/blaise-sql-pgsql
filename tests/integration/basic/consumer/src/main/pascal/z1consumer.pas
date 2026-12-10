{ PostgreSQL basic public-API consumer.

  A third, independent program: it imports only the installed units
  (Sql.Client, Sql.Pool, Sql.Types, Sql.Pgsql) and connects through the
  native connector. It exercises TSqlCommands.Prepare,
  TSqlStatement.Query and nested `for Row in Rows` / `for Value in Row`
  loops with TSqlRow and TSqlValue loop variables, on a direct
  connection and on the registered pool path, plus one native-handle
  probe. Every probe prints one deterministic `basic live ...` line; the
  integration harness diffs them against independent psql output, so
  booleans print as true/false (psql text casts) and floats never
  print: equality is decided server-side.

  Connection from the environment (same names as the live suites):
  BLAISE_PGSQL_HOST/PORT/USER/PASSWORD/DB, all with local defaults. 

  Design context: docs/design.adoc in this repository. }

program Z1Consumer;

uses
  DateUtils, Json.Types, Numerics.Decimal, Sql.Client, Sql.Driver,
  Sql.Pool, Sql.Types, SysUtils, Uuid, Xml.Types,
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
  WriteLn('Z1 FAIL ', AName);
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

{ Session proof: the login identity matches the environment, the
  server is PG18 and the session negotiated TLS. }

procedure SessionProbe(DB: TSqlConnection);
var
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  User, DbName: string;
  Num: Int64;
  Ssl: Boolean;
begin
  Stmt := DB.Prepare(
    'SELECT current_user, current_database(), ' +
    '(current_setting(''server_version_num'')::bigint / 10000)::bigint');
  try
    Rows := Stmt.Query(SqlNoDeadline());
    try
      for Row in Rows do
      begin
        if not Row.ReadString(0, User) then
          Fail('session user');
        if not Row.ReadString(1, DbName) then
          Fail('session db');
        if not Row.ReadInt64(2, Num) then
          Fail('session version');
        WriteLn('Z1 session user=' + User);
        WriteLn('Z1 session db=' + DbName);
        WriteLn('Z1 session version18=' + Tf(Num = 18));
        Row.Free();
      end;
    finally
      Rows.Free();
    end;
  finally
    Stmt.Free();
  end;
  Stmt := DB.Prepare(
    'SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()');
  try
    Rows := Stmt.Query(SqlNoDeadline());
    try
      for Row in Rows do
      begin
        if not Row.ReadBoolean(0, Ssl) then
          Fail('session ssl');
        WriteLn('Z1 session ssl=' + Tf(Ssl));
        Row.Free();
      end;
    finally
      Rows.Free();
    end;
  finally
    Stmt.Free();
  end;
end;

{ Scalar binds echoed back; the nested for-in loops are the reading
  mechanism: every printed value is read through a TSqlValue cell. }

procedure ScalarProbe(DB: TSqlConnection);
var
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Value: TSqlValue;
  Flag, FMatch: Boolean;
  Num, Unum: Int64;
  U: UInt64;
  Txt, Hex: string;
  Raw: array of Byte;
  Dec: TDecimal;
begin
  Stmt := DB.Prepare(
    'SELECT :b AS flag, :i AS num, :u AS unum, ' +
    '(:f = 1.5) AS fmatch, :t AS txt, encode(:by, ''hex'') AS hexed, ' +
    ':bigu AS bigun');
  try
    Stmt.Bind('b', True);
    Stmt.Bind('i', Int64(-42));
    Stmt.Bind('u', UInt64(42));
    Stmt.Bind('f', 1.5);
    Stmt.Bind('t', 'z1-text');
    SetLength(Raw, 4);
    Raw[0] := 0;
    Raw[1] := 1;
    Raw[2] := 250;
    Raw[3] := 255;
    Stmt.Bind('by', Raw);
    U := UInt64(10000000000) * UInt64(1000000000);
    Stmt.Bind('bigu', U);
    Rows := Stmt.Query(SqlNoDeadline());
    try
      for Row in Rows do
      begin
        for Value in Row do
        begin
          if Value.Name = 'flag' then
          begin
            if not Value.ReadBoolean(Flag) then
              Fail('scalar flag');
          end;
          if Value.Name = 'num' then
          begin
            if not Value.ReadInt64(Num) then
              Fail('scalar num');
          end;
          if Value.Name = 'unum' then
          begin
            if not Value.ReadInt64(Unum) then
              Fail('scalar unum');
          end;
          if Value.Name = 'fmatch' then
          begin
            if not Value.ReadBoolean(FMatch) then
              Fail('scalar fmatch');
          end;
          if Value.Name = 'txt' then
          begin
            if not Value.ReadString(Txt) then
              Fail('scalar txt');
          end;
          if Value.Name = 'hexed' then
          begin
            if not Value.ReadString(Hex) then
              Fail('scalar hex');
          end;
        end;
        if not Row.ReadDecimal('bigun', Dec) then
          Fail('scalar bigun');
        WriteLn('Z1 scalar flag=' + Tf(Flag) + ' num=' +
          IntToStr(Num) + ' unum=' + IntToStr(Unum) +
          ' fmatch=' + Tf(FMatch) + ' txt=' + Txt + ' hex=' + Hex +
          ' bigun=' + Dec.ToPlainString());
        Row.Free();
      end;
    finally
      Rows.Free();
    end;
  finally
    Stmt.Free();
  end;
end;

procedure NullProbe(DB: TSqlConnection);
var
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  IsNullFlag, NilInt, LitEmpty, LitNull: Boolean;
  Len: Int64;
  Empty: array of Byte;
begin
  Stmt := DB.Prepare(
    'SELECT :n IS NULL AS nisnull, octet_length(:e) AS elen, ' +
    '(NULL::int IS NULL) AS nilint, (''''::bytea IS NULL) AS lit0, ' +
    '(NULL::bytea IS NULL) AS litnull');
  try
    Stmt.Bind('n', SqlNull(skInt64));
    SetLength(Empty, 0);
    Stmt.Bind('e', Empty);
    Rows := Stmt.Query(SqlNoDeadline());
    try
      for Row in Rows do
      begin
        if not Row.ReadBoolean(0, IsNullFlag) then
          Fail('null nisnull');
        if not Row.ReadInt64(1, Len) then
          Fail('null elen');
        if not Row.ReadBoolean(2, NilInt) then
          Fail('null nilint');
        if not Row.ReadBoolean(3, LitEmpty) then
          Fail('null lit0');
        if not Row.ReadBoolean(4, LitNull) then
          Fail('null litnull');
        WriteLn('Z1 nulls nisnull=' + Tf(IsNullFlag) + ' elen=' +
          IntToStr(Len) + ' nilint_null=' + Tf(NilInt) +
          ' lit0_null=' + Tf(LitEmpty) + ' litnull_null=' +
          Tf(LitNull));
        Row.Free();
      end;
    finally
      Rows.Free();
    end;
  finally
    Stmt.Free();
  end;
end;

procedure RichProbe(DB: TSqlConnection);
var
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Dec: TDecimal;
  Big, Scaled: string;
  D: TDate;
  T: TTime;
  DT: TDateTime;
  Ins: TInstant;
  Dur: TDuration;
  U: TUuid;
  Obj: TJSONObject;
  Doc: TXMLDocument;
  Root: TXMLElement;
  Epoch, DSecs: Int64;
  Ds, Ts, Us, Ja, Xt: string;
begin
  D := MakeDate(2024, 2, 29);
  T := MakeTimeNano(9, 30, 5, 123456000);
  DT.Date := D;
  DT.Time := T;
  Ins.Nanoseconds := Int64(1709208000) * Int64(1000000000);
  Dur.Nanoseconds := Int64(90) * Int64(1000000000);
  U := TUuid.Parse('123e4567-e89b-12d3-a456-426614174000');
  Stmt := DB.Prepare(
    'SELECT :d::text AS d, :t::text AS t, ' +
    '(extract(epoch FROM :i))::bigint AS epoch, ' +
    '(extract(epoch FROM :v))::bigint AS dsecs, :u::text AS u, ' +
    '((:j::jsonb)->>''a'') AS ja, ' +
    '((xpath(''/order/total/text()'', :x))[1]::text) AS xt, ' +
    ':big AS big, :scaled AS scaled');
  try
    Stmt.Bind('d', D);
    Stmt.Bind('t', T);
    Stmt.Bind('i', Ins);
    Stmt.Bind('v', Dur);
    Stmt.Bind('u', U);
    Obj := TJSONObject.Create();
    Obj.Add('a', Int64(1));
    Stmt.Bind('j', Obj);
    Doc := TXMLDocument.Create();
    Root := TXMLElement.Create('order');
    Root.SetAttribute('id', '7');
    Root.AddElement('total', '19.99');
    Doc.Root := Root;
    Stmt.Bind('x', Doc);
    Stmt.Bind('big', DecFromStr(
      '12345678901234567890123456789.123456789'));
    Stmt.Bind('scaled', DecFromStr('1.10'));
    Rows := Stmt.Query(SqlNoDeadline());
    try
      for Row in Rows do
      begin
        if not Row.ReadString('d', Ds) then
          Fail('rich date');
        if not Row.ReadString('t', Ts) then
          Fail('rich time');
        if not Row.ReadInt64('epoch', Epoch) then
          Fail('rich epoch');
        if not Row.ReadInt64('dsecs', DSecs) then
          Fail('rich dsecs');
        if not Row.ReadString('u', Us) then
          Fail('rich uuid');
        if not Row.ReadString('ja', Ja) then
          Fail('rich json');
        if not Row.ReadString('xt', Xt) then
          Fail('rich xml');
        if not Row.ReadDecimal('big', Dec) then
          Fail('rich big');
        Big := Dec.ToPlainString();
        if not Row.ReadDecimal('scaled', Dec) then
          Fail('rich scaled');
        Scaled := Dec.ToPlainString();
        WriteLn('Z1 rich date=' + Ds + ' time=' + Ts + ' epoch=' +
          IntToStr(Epoch) + ' dsecs=' + IntToStr(DSecs) + ' uuid=' +
          Us + ' json_a=' + Ja + ' xml_total=' + Xt + ' big=' + Big +
          ' scaled=' + Scaled);
        Row.Free();
      end;
    finally
      Rows.Free();
    end;
    Obj.Free();
    Doc.Free();
  finally
    Stmt.Free();
  end;
end;

procedure StreamProbe(DB: TSqlConnection);
var
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  I: Int64;
  Count, Sum: Int64;
begin
  Stmt := DB.Prepare('SELECT generate_series(1, :n) AS v');
  try
    Stmt.Bind('n', Int64(200000));
    Rows := Stmt.Query(SqlNoDeadline());
    try
      Count := 0;
      Sum := 0;
      for Row in Rows do
      begin
        if not Row.ReadInt64(0, I) then
          Fail('stream value');
        Count := Count + 1;
        Sum := Sum + I;
        Row.Free();
      end;
      WriteLn('Z1 stream count=' + IntToStr(Count) + ' sum=' +
        IntToStr(Sum));
    finally
      Rows.Free();
    end;
  finally
    Stmt.Free();
  end;
end;

procedure PoolProbe(Connector: TPgsqlDriverConnector);
var
  Pool: TSqlPool;
  Conn: TSqlConnection;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Params: array of TSqlParam;
  S: string;
  Opts: TSqlPoolOptions;
begin
  Opts := SqlDefaultPoolOptions();
  Opts.MaxSessions := 2;
  Pool := TSqlPool.Create(Connector, Opts);
  try
    SetLength(Params, 1);
    Params[0] := SqlParam('x', SqlText('pool-one-shot'));
    Rows := Pool.Query('SELECT :x AS v', Params, SqlNoDeadline());
    try
      for Row in Rows do
      begin
        if not Row.ReadString(0, S) then
          Fail('pool value');
        WriteLn('Z1 pool txt=' + S);
        Row.Free();
      end;
    finally
      Rows.Free();
    end;
    Conn := Pool.Acquire(SqlNoDeadline());
    try
      SetLength(Params, 0);
      Rows := Conn.Query('SELECT 1 AS v', Params,
        SqlNoDeadline());
      try
        for Row in Rows do
        begin
          Row.Free();
        end;
      finally
        Rows.Free();
      end;
    finally
      Conn.Free();
    end;
    Pool.Close();
  finally
    Pool.Free();
  end;
end;

procedure NativeProbe(Connector: TPgsqlDriverConnector);
var
  Conn: TPgConnection;
  Cap: TPgNativeCommands;
  Cur: TSqlDriverCursor;
  V: TSqlValue;
  NoArgs: array of TSqlValue;
  One: Int64;
begin
  Conn := PgConnect(Connector, SqlNoDeadline());
  try
    Cap := PgNativeCommands(Conn);
    try
      SetLength(NoArgs, 0);
      Cur := Cap.QueryNative('SELECT 1 AS one', NoArgs,
        SqlNoDeadline());
      try
        if Cur.ColumnCount() <> 1 then
          Fail('native columns');
        if Cur.Fetch(SqlNoDeadline()) then
        begin
          V := Cur.Value(0);
          if not V.ReadInt64(One) then
            Fail('native value');
          WriteLn('Z1 native one=' + IntToStr(One));
        end
        else
          Fail('native row');
        Cur.Finish(SqlNoDeadline());
      finally
        Cur.Free();
      end;
    finally
      Cap.Free();
    end;
  finally
    Conn.Free();
  end;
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
      SessionProbe(DB);
      ScalarProbe(DB);
      NullProbe(DB);
      RichProbe(DB);
      StreamProbe(DB);
    finally
      DB.Free();
    end;
    PoolProbe(Connector);
    NativeProbe(Connector);
  finally
    Connector.Free();
  end;
  WriteLn('Z1 done failed=' + IntToStr(GFailed));
  if GFailed <> 0 then
    Halt(1);
end.
