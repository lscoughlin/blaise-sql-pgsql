{ PostgreSQL wire driver — Z1 first live consumer (Pgsql.Test.Basic).

  Live coverage (BLAISE_PGSQL_LIVE=1, same variables as the G7 live
  test) through the public Sql.Client surface: a SCRAM/TLS session
  proof, binary scalar bind/read round trips, typed NULL vs empty
  bytea, exact decimals, temporal/UUID/document values, pg_catalog OID
  checks, one long streamed query, row-lifetime rules and the direct
  plus pooled paths. Every query test uses TSqlCommands.Prepare,
  TSqlStatement.Query and nested `for Row in Rows` / `for Value in Row`
  loops with TSqlRow and TSqlValue loop variables. }

unit Pgsql.Test.Basic;

interface

uses
  blaise.testing, DateUtils, Json.Types, Numerics.Decimal, Sql.Client,
  Sql.Pool, Sql.Types, SysUtils, Uuid, Xml.Types,
  Pgsql.Proto.Startup, Sql.Pgsql;

type
  TBasicTests = class(TTestCase)
  private
    function NeedLive: Boolean;
  published
    procedure TestLiveTlsScramSession;
    procedure TestLiveScalarBindRead;
    procedure TestLiveNullAndEmptyBytea;
    procedure TestLiveDecimalsTemporalUuidDoc;
    procedure TestLivePositionalUuidBindRead;
    procedure TestLivePgCatalog;
    procedure TestLiveLongStream;
    procedure TestLiveDirectOverloadProbe;
    procedure TestLivePoolPath;
    procedure TestLiveRowLifetime;
  end;

implementation

function LiveEnabled: Boolean;
begin
  Result := GetEnvironmentVariable('BLAISE_PGSQL_LIVE') <> '';
end;

function LiveValue(const AName, ADefault: string): string;
begin
  Result := GetEnvironmentVariable(AName);
  if Result = '' then
    Result := ADefault;
end;

function LiveParams: TPgsqlConnectionParams;
var
  PortS: string;
begin
  Result.Host := LiveValue('BLAISE_PGSQL_HOST', '127.0.0.1');
  PortS := LiveValue('BLAISE_PGSQL_PORT', '55432');
  Result.Port := StrToIntDef(PortS, 55432);
  Result.User := LiveValue('BLAISE_PGSQL_USER', 'postgres');
  Result.Password := LiveValue('BLAISE_PGSQL_PASSWORD', 'postgres');
  Result.Database := LiveValue('BLAISE_PGSQL_DB', 'postgres');
  Result.SslMode := smPrefer;
  Result.ConnectTimeoutMs := 10000;
  Result.RequireChannelBinding := False;
end;

function LiveConnector: TPgsqlDriverConnector;
begin
  Result := TPgsqlDriverConnector.Create(LiveParams(), nil);
end;

function LivePool(AConnector: TPgsqlDriverConnector): TSqlPool;
var
  Opts: TSqlPoolOptions;
begin
  Opts := SqlDefaultPoolOptions();
  Opts.MaxSessions := 2;
  Result := TSqlPool.Create(AConnector, Opts);
end;

{ Require the live lane; Ignore (not failure) when it is absent. }

function TBasicTests.NeedLive: Boolean;
begin
  if LiveEnabled() then
  begin
    Result := True;
    Exit;
  end;
  Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
  Result := False;
end;

{ SCRAM password auth plus an actually encrypted session: the harness
  cluster only offers scram-sha-256 on TCP and rejects plaintext, so a
  successful password login is SCRAM, and pg_stat_ssl proves TLS. }

procedure TBasicTests.TestLiveTlsScramSession;
var
  Connector: TPgsqlDriverConnector;
  DB: TSqlConnection;
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  User, DbName: string;
  Num: Int64;
  Ssl: Boolean;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    try
      Stmt := DB.Prepare(
        'SELECT current_user, current_database(), ' +
        '(current_setting(''server_version_num'')::bigint / 10000)::bigint');
      try
        Rows := Stmt.Query(SqlNoDeadline());
        try
          for Row in Rows do
          begin
            AssertTrue('user reads', Row.ReadString(0, User));
            AssertTrue('db reads', Row.ReadString(1, DbName));
            AssertTrue('version reads', Row.ReadInt64(2, Num));
            AssertEquals('user matches env',
              LiveValue('BLAISE_PGSQL_USER', 'postgres'), User);
            AssertEquals('db matches env',
              LiveValue('BLAISE_PGSQL_DB', 'postgres'), DbName);
            AssertEquals('server is PG18', Int64(18), Num);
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
            AssertTrue('ssl reads', Row.ReadBoolean(0, Ssl));
            AssertTrue('session is encrypted', Ssl);
            Row.Free();
          end;
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
    finally
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
end;

{ Binary scalar bind/read round trips through Prepare + named and
  positional binds, read back by ordinal and by name. The nested
  for-in loop uses TSqlRow/TSqlValue loop variables and checks the
  per-cell metadata the R1 contract promises. }

procedure TBasicTests.TestLiveScalarBindRead;
var
  Connector: TPgsqlDriverConnector;
  DB: TSqlConnection;
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Value: TSqlValue;
  B: Boolean;
  I: Int64;
  U: UInt64;
  F: Float64;
  S, Hex: string;
  Raw: array of Byte;
  Dec: TDecimal;
  Count, NonNull: Int;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    try
      Stmt := DB.Prepare(
        'SELECT :b AS flag, :i AS num, :u AS unum, :f AS fnum, ' +
        ':t AS txt, encode(:by, ''hex'') AS hexed, :bigu AS bigun');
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
          AssertEquals('seven columns', 7, Rows.ColumnCount());
          AssertEquals('descriptor count matches', 7,
            Length(Rows.Columns));
          Count := 0;
          NonNull := 0;
          for Row in Rows do
          begin
            Count := Count + 1;
            AssertEquals('row width matches', 7, Row.ColumnCount);
            AssertEquals('names match width', 7, Length(Row.Names));
            for Value in Row do
            begin
              AssertTrue('cell exists', Value.Exists);
              AssertTrue('cell named', Value.Name <> '');
              AssertTrue('cell ordinal sane',
                (Value.Ordinal >= 0) and (Value.Ordinal < 7));
              if not Value.IsNull then
                NonNull := NonNull + 1;
            end;
            AssertTrue('flag reads', Row.ReadBoolean(0, B));
            AssertTrue('flag true', B);
            AssertTrue('flag reads by name', Row.ReadBoolean('flag', B));
            AssertTrue('flag true by name', B);
            AssertTrue('num reads', Row.ReadInt64(1, I));
            AssertEquals('num kept', Int64(-42), I);
            AssertTrue('num reads by name', Row.ReadInt64('num', I));
            AssertEquals('num kept by name', Int64(-42), I);
            AssertTrue('unum reads as int8', Row.ReadInt64(2, I));
            AssertEquals('unum kept', Int64(42), I);
            AssertTrue('fnum reads', Row.ReadFloat64(3, F));
            AssertTrue('fnum kept', F = 1.5);
            AssertTrue('txt reads', Row.ReadString(4, S));
            AssertEquals('txt kept', 'z1-text', S);
            AssertTrue('hexed reads', Row.ReadString('hexed', Hex));
            AssertEquals('bytea kept', '0001faff', Hex);
            AssertTrue('bigun reads', Row.ReadDecimal('bigun', Dec));
            AssertEquals('big unum exact', '10000000000000000000',
              Dec.ToPlainString());
            AssertEquals('cell name matches label', 'num',
              Row.GetItem(1).Name);
            Value := Row.GetItem('num');
            AssertTrue('ordinal value reads', Value.ReadInt64(I));
            AssertEquals('ordinal lookup matches', Int64(-42), I);
            Row.Free();
          end;
          AssertEquals('one row', 1, Count);
          AssertEquals('no nulls', 7, NonNull);
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
      Stmt := DB.Prepare('SELECT :a + :b AS total');
      try
        Stmt.Bind(0, SqlInt64(20));
        Stmt.Bind(1, SqlInt64(22));
        Rows := Stmt.Query();
        try
          for Row in Rows do
          begin
            AssertTrue('total reads', Row.ReadInt64(0, I));
            AssertEquals('positional binds add', Int64(42), I);
            Row.Free();
          end;
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
    finally
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
end;

{ Typed NULLs stay NULL (with their kind), empty bytea stays empty and
  distinct from NULL, on both the bind and the literal paths. }

procedure TBasicTests.TestLiveNullAndEmptyBytea;
var
  Connector: TPgsqlDriverConnector;
  DB: TSqlConnection;
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Value: TSqlValue;
  I: Int64;
  IsNullFlag: Boolean;
  Empty: array of Byte;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    try
      Stmt := DB.Prepare(
        'SELECT :n IS NULL AS nisnull, ' +
        'octet_length(:e) AS elen, NULL::int AS nilint, ' +
        '''''::bytea AS lit0, NULL::bytea AS litnull, ' +
        'NULL::numeric AS nilnum, NULL::uuid AS niluuid, ' +
        'NULL::timestamptz AS nilts, NULL::jsonb AS niljson, ' +
        'NULL::xml AS nilxml');
      try
        Stmt.Bind('n', SqlNull(skInt64));
        SetLength(Empty, 0);
        Stmt.Bind('e', Empty);
        Rows := Stmt.Query(SqlNoDeadline());
        try
          for Row in Rows do
          begin
            AssertTrue('null marker reads',
              Row.ReadBoolean(0, IsNullFlag));
            AssertTrue('typed null binds null', IsNullFlag);
            AssertTrue('empty length reads', Row.ReadInt64(1, I));
            AssertEquals('empty length zero', Int64(0), I);
            Value := Row.GetItem(2);
            AssertTrue('nil int exists', Value.Exists);
            AssertTrue('nil int null', Value.IsNull);
            AssertTrue('nil int kind kept', Value.SqlKind = skInt64);
            AssertTrue('nil int reads null',
              not Row.ReadInt64(2, I));
            Value := Row.GetItem(3);
            AssertTrue('literal empty exists', Value.Exists);
            AssertTrue('literal empty not null', not Value.IsNull);
            AssertTrue('literal empty kind',
              Value.SqlKind = skBinary);
            Value := Row.GetItem(4);
            AssertTrue('literal bytea null exists', Value.Exists);
            AssertTrue('literal bytea null', Value.IsNull);
            Value := Row.GetItem(5);
            AssertTrue('numeric null kind', Value.SqlKind = skDecimal);
            AssertTrue('numeric null', Value.IsNull);
            Value := Row.GetItem(6);
            AssertTrue('uuid null kind', Value.SqlKind = skUuid);
            AssertTrue('uuid null', Value.IsNull);
            Value := Row.GetItem(7);
            AssertTrue('timestamptz null kind',
              Value.SqlKind = skInstant);
            AssertTrue('timestamptz null', Value.IsNull);
            Value := Row.GetItem(8);
            AssertTrue('jsonb null kind', Value.SqlKind = skJson);
            AssertTrue('jsonb null', Value.IsNull);
            Value := Row.GetItem(9);
            AssertTrue('xml null kind', Value.SqlKind = skXml);
            AssertTrue('xml null', Value.IsNull);
            Row.Free();
          end;
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
    finally
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
end;

{ Exact decimals (scale preserved, never via Float64), temporal values
  with microsecond precision, UUID identity and JSON/XML documents.
  Server-side equality against literals proves the binary binds; the
  typed reads prove the binary decode. }

procedure TBasicTests.TestLiveDecimalsTemporalUuidDoc;
var
  Connector: TPgsqlDriverConnector;
  DB: TSqlConnection;
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  B: Boolean;
  I: Int64;
  Dec: TDecimal;
  U, UBack: TUuid;
  D: TDate;
  DBack: TDate;
  T: TTime;
  TBack: TTime;
  DT: TDateTime;
  DTBack: TDateTime;
  Ins: TInstant;
  InsBack: TInstant;
  Dur: TDuration;
  DurBack: TDuration;
  Obj: TJSONObject;
  Back: TJSONObject;
  Doc: TXMLDocument;
  BackDoc: TXMLDocument;
  Root: TXMLElement;
  E: TSqlRowEnumerator;
  Raised: Boolean;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    try
      Dec := DecFromStr('12345678901234567890123456789.123456789');
      Stmt := DB.Prepare(
        'SELECT (:d = numeric ''12345678901234567890123456789.123456789'') ' +
        'AS bigok, (:s = numeric ''1.10'') AS scaleok, :d AS big, ' +
        ':s AS scaled');
      try
        Stmt.Bind('d', Dec);
        Stmt.Bind('s', DecFromStr('1.10'));
        Rows := Stmt.Query(SqlNoDeadline());
        try
          for Row in Rows do
          begin
            AssertTrue('big decimal equal', Row.ReadBoolean(0, B));
            AssertTrue('big decimal kept', B);
            AssertTrue('scale marker equal', Row.ReadBoolean(1, B));
            AssertTrue('scale kept', B);
            AssertTrue('big reads', Row.ReadDecimal(2, Dec));
            AssertEquals('big exact',
              '12345678901234567890123456789.123456789',
              Dec.ToPlainString());
            AssertTrue('scaled reads', Row.ReadDecimal('scaled', Dec));
            AssertEquals('scale preserved', '1.10',
              Dec.ToPlainString());
            Row.Free();
          end;
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
      D := MakeDate(2024, 2, 29);
      T := MakeTimeNano(9, 30, 5, 123456000);
      DT.Date := D;
      DT.Time := T;
      Ins.Nanoseconds := Int64(1709208000) * Int64(1000000000);
      Dur.Nanoseconds := Int64(90) * Int64(1000000000);
      U := TUuid.Parse('123e4567-e89b-12d3-a456-426614174000');
      Stmt := DB.Prepare(
        'SELECT (:d = date ''2024-02-29'') AS dateok, ' +
        '(:t = time ''09:30:05.123456'') AS timeok, ' +
        '(:dt = timestamp ''2024-02-29 09:30:05.123456'') AS dtok, ' +
        '(:i = timestamptz ''2024-02-29 12:00:00+00'') AS instantok, ' +
        '(extract(epoch FROM timestamptz ''2024-02-29 12:00:00+00''))' +
        '::bigint AS epoch, ' +
        '(:v = interval ''90 seconds'') AS duroK, ' +
        '(:u = uuid ''123e4567-e89b-12d3-a456-426614174000'') AS uuidok, ' +
        '(:j::jsonb = ''{"a":1,"b":"x"}''::jsonb) AS jsonok, :d AS d, ' +
        ':t AS t, :dt AS dt, :i AS i, :v AS v, :u AS u, :j AS j, ' +
        ':x AS x');
      try
        Stmt.Bind('d', D);
        Stmt.Bind('t', T);
        Stmt.Bind('dt', DT);
        Stmt.Bind('i', Ins);
        Stmt.Bind('v', Dur);
        Stmt.Bind('u', U);
        Obj := TJSONObject.Create();
        Obj.Add('a', Int64(1));
        Obj.Add('b', 'x');
        Stmt.Bind('j', Obj);
        Doc := TXMLDocument.Create();
        Root := TXMLElement.Create('order');
        Root.SetAttribute('id', '7');
        Root.AddElement('total', '19.99');
        Doc.Root := Root;
        Stmt.Bind('x', Doc);
        Rows := Stmt.Query(SqlNoDeadline());
        try
          for Row in Rows do
          begin
            AssertTrue('date equal', Row.ReadBoolean(0, B));
            AssertTrue('date kept', B);
            AssertTrue('time equal', Row.ReadBoolean(1, B));
            AssertTrue('time kept', B);
            AssertTrue('timestamp equal', Row.ReadBoolean(2, B));
            AssertTrue('timestamp kept', B);
            AssertTrue('instant equal', Row.ReadBoolean(3, B));
            AssertTrue('instant kept', B);
            AssertTrue('epoch reads', Row.ReadInt64(4, I));
            AssertEquals('epoch matches bind basis',
              Int64(1709208000), I);
            AssertTrue('duration equal', Row.ReadBoolean(5, B));
            AssertTrue('duration kept', B);
            AssertTrue('uuid equal', Row.ReadBoolean(6, B));
            AssertTrue('uuid kept', B);
            AssertTrue('json equal', Row.ReadBoolean(7, B));
            AssertTrue('json kept', B);
            AssertTrue('date reads', Row.ReadDate('d', DBack));
            AssertTrue('date round trip',
              (DBack.Year = 2024) and (DBack.Month = 2) and
              (DBack.Day = 29));
            AssertTrue('time reads', Row.ReadTime('t', TBack));
            AssertTrue('time round trip',
              (TBack.Hour = 9) and (TBack.Minute = 30) and
              (TBack.Second = 5) and
              (TBack.Nanosecond = 123456000));
            AssertTrue('timestamp reads',
              Row.ReadDateTime('dt', DTBack));
            AssertTrue('timestamp round trip',
              (DTBack.Date.Year = 2024) and
              (DTBack.Time.Nanosecond = 123456000));
            AssertTrue('instant reads', Row.ReadInstant('i', InsBack));
            AssertEquals('instant round trip', Ins.Nanoseconds,
              InsBack.Nanoseconds);
            AssertTrue('duration reads',
              Row.ReadDuration('v', DurBack));
            AssertEquals('duration round trip', Dur.Nanoseconds,
              DurBack.Nanoseconds);
            AssertTrue('uuid reads', Row.ReadUuid('u', UBack));
            AssertEquals('uuid round trip', U.ToString(),
              UBack.ToString());
            AssertTrue('json reads',
              Row.ReadJSONObject('j', Back));
            try
              AssertEquals('json member', Int64(1),
                Back.GetIntegers('a'));
              AssertEquals('json text', 'x', Back.GetStrings('b'));
            finally
              Back.Free();
            end;
            AssertTrue('xml reads',
              Row.ReadXMLDocument('x', BackDoc));
            try
              AssertEquals('xml root', 'order', BackDoc.Root.Name);
              AssertEquals('xml attr', '7',
                BackDoc.Root.GetAttribute('id'));
              AssertEquals('xml child', '19.99',
                BackDoc.Root.ChildText('total'));
            finally
              BackDoc.Free();
            end;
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
      Stmt := DB.Prepare('SELECT interval ''1 day'' AS cal');
      try
        Rows := Stmt.Query(SqlNoDeadline());
        try
          E := Rows.GetEnumerator();
          try
            Raised := False;
            try
              E.MoveNext();
            except
              on Er: ESqlConversionError do
                Raised := True;
            end;
            AssertTrue('calendar interval rejected at fetch', Raised);
          finally
            E.Free();
          end;
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
    finally
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
end;

{ The server is the oracle for the OIDs the codecs assume: every type
  the driver encodes or decodes must resolve to its fixed catalog OID. }

procedure TBasicTests.TestLivePositionalUuidBindRead;
var
  Connector: TPgsqlDriverConnector;
  DB: TSqlConnection;
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  U, Back: TUuid;
  B: Boolean;
  Count: Int;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    try
      U := TUuid.Parse('123e4567-e89b-12d3-a456-426614174000');
      Stmt := DB.Prepare(
        'SELECT :u AS u, ' +
        '(:u = uuid ''123e4567-e89b-12d3-a456-426614174000'') AS eq');
      try
        Stmt.Bind(0, U);
        Rows := Stmt.Query(SqlNoDeadline());
        try
          Count := 0;
          for Row in Rows do
          begin
            Count := Count + 1;
            AssertTrue('uuid reads by ordinal', Row.ReadUuid(0, Back));
            AssertEquals('uuid round trips by ordinal',
              U.ToString(), Back.ToString());
            AssertTrue('uuid reads by name', Row.ReadUuid('u', Back));
            AssertEquals('uuid round trips by name',
              U.ToString(), Back.ToString());
            AssertTrue('cell uuid reads',
              Row.GetItem(0).ReadUuid(Back));
            AssertEquals('cell uuid kept', U.ToString(), Back.ToString());
            AssertTrue('uuid equal reads', Row.ReadBoolean('eq', B));
            AssertTrue('uuid kept on wire', B);
            Row.Free();
          end;
          AssertEquals('one row', 1, Count);
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
    finally
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TBasicTests.TestLivePgCatalog;
var
  Connector: TPgsqlDriverConnector;
  DB: TSqlConnection;
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  I: Int64;
  Seen: Int;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    try
      Stmt := DB.Prepare(
        'SELECT (SELECT oid FROM pg_type WHERE typname = :n) AS oid');
      try
        Stmt.Bind('n', 'int4');
        Rows := Stmt.Query(SqlNoDeadline());
        try
          Seen := 0;
          for Row in Rows do
          begin
            AssertTrue('oid reads', Row.ReadInt64(0, I));
            AssertEquals('int4 oid', Int64(23), I);
            Seen := Seen + 1;
            Row.Free();
          end;
          AssertEquals('one int4 row', 1, Seen);
        finally
          Rows.Free();
        end;
        Stmt.Bind('n', 'bool');
        Rows := Stmt.Query();
        try
          for Row in Rows do
          begin
            AssertTrue('bool oid reads', Row.ReadInt64('oid', I));
            AssertEquals('bool oid', Int64(16), I);
            Row.Free();
          end;
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
      Stmt := DB.Prepare(
        'SELECT (SELECT oid FROM pg_type WHERE typname = ''int8'') ' +
        'AS i8, (SELECT oid FROM pg_type WHERE typname = ''float8'') ' +
        'AS f8, (SELECT oid FROM pg_type WHERE typname = ''text'') ' +
        'AS tx, (SELECT oid FROM pg_type WHERE typname = ''bytea'') ' +
        'AS by, (SELECT oid FROM pg_type WHERE typname = ''uuid'') ' +
        'AS uu, (SELECT oid FROM pg_type WHERE typname = ''numeric'') ' +
        'AS nm, (SELECT oid FROM pg_type WHERE typname = ''date'') ' +
        'AS dt, (SELECT oid FROM pg_type WHERE typname = ''timestamp'') ' +
        'AS ts, (SELECT oid FROM pg_type WHERE typname = ' +
        '''timestamptz'') AS tz, (SELECT oid FROM pg_type WHERE ' +
        'typname = ''interval'') AS iv, (SELECT oid FROM pg_type ' +
        'WHERE typname = ''json'') AS js, (SELECT oid FROM pg_type ' +
        'WHERE typname = ''jsonb'') AS jb, (SELECT oid FROM pg_type ' +
        'WHERE typname = ''xml'') AS xm');
      try
        Rows := Stmt.Query(SqlNoDeadline());
        try
          AssertEquals('thirteen columns', 13, Rows.ColumnCount());
          for Row in Rows do
          begin
            AssertTrue('i8 reads', Row.ReadInt64('i8', I));
            AssertEquals('int8 oid', Int64(20), I);
            AssertTrue('f8 reads', Row.ReadInt64('f8', I));
            AssertEquals('float8 oid', Int64(701), I);
            AssertTrue('tx reads', Row.ReadInt64('tx', I));
            AssertEquals('text oid', Int64(25), I);
            AssertTrue('by reads', Row.ReadInt64('by', I));
            AssertEquals('bytea oid', Int64(17), I);
            AssertTrue('uu reads', Row.ReadInt64('uu', I));
            AssertEquals('uuid oid', Int64(2950), I);
            AssertTrue('nm reads', Row.ReadInt64('nm', I));
            AssertEquals('numeric oid', Int64(1700), I);
            AssertTrue('dt reads', Row.ReadInt64('dt', I));
            AssertEquals('date oid', Int64(1082), I);
            AssertTrue('ts reads', Row.ReadInt64('ts', I));
            AssertEquals('timestamp oid', Int64(1114), I);
            AssertTrue('tz reads', Row.ReadInt64('tz', I));
            AssertEquals('timestamptz oid', Int64(1184), I);
            AssertTrue('iv reads', Row.ReadInt64('iv', I));
            AssertEquals('interval oid', Int64(1186), I);
            AssertTrue('js reads', Row.ReadInt64('js', I));
            AssertEquals('json oid', Int64(114), I);
            AssertTrue('jb reads', Row.ReadInt64('jb', I));
            AssertEquals('jsonb oid', Int64(3802), I);
            AssertTrue('xm reads', Row.ReadInt64('xm', I));
            AssertEquals('xml oid', Int64(142), I);
            Row.Free();
          end;
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
    finally
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
end;

{ One long streamed query: 200k rows flow through the nested for-in
  loop without retaining them. Count and sum prove nothing was lost. }

procedure TBasicTests.TestLiveLongStream;
var
  Connector: TPgsqlDriverConnector;
  DB: TSqlConnection;
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  I: Int64;
  Count, Sum: Int64;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    try
      Stmt := DB.Prepare(
        'SELECT generate_series(1, :n) AS v');
      try
        Stmt.Bind('n', Int64(200000));
        Rows := Stmt.Query(SqlNoDeadline());
        try
          Count := 0;
          Sum := 0;
          for Row in Rows do
          begin
            AssertTrue('value reads', Row.ReadInt64(0, I));
            Count := Count + 1;
            Sum := Sum + I;
            Row.Free();
          end;
          AssertEquals('200k rows streamed', Int64(200000), Count);
          AssertEquals('stream sum kept', Int64(20000100000), Sum);
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
    finally
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
end;

{ Overload probes through the base-typed factories: default and
  explicit operations on Query/Exec, named and positional binds,
  one-shot Exec/Query with TSqlParam arrays. }

procedure TBasicTests.TestLiveDirectOverloadProbe;
var
  Connector: TPgsqlDriverConnector;
  DB: TSqlConnection;
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Value: TSqlValue;
  Params: array of TSqlParam;
  Res: TSqlCommandResult;
  I: Int64;
  S: string;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    try
      Stmt := DB.Prepare('SELECT :x AS v');
      try
        Stmt.Bind('x', Int64(7));
        Rows := Stmt.Query();
        try
          for Row in Rows do
          begin
            AssertTrue('default-op query reads',
              Row.ReadInt64('v', I));
            AssertEquals('default-op query kept', Int64(7), I);
            Row.Free();
          end;
        finally
          Rows.Free();
        end;
        Stmt.Bind('x', Int64(8));
        Rows := Stmt.Query(SqlNoDeadline());
        try
          for Row in Rows do
          begin
            AssertTrue('rebind reads', Row.ReadInt64(0, I));
            AssertEquals('rebind kept', Int64(8), I);
            Row.Free();
          end;
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
      SetLength(Params, 1);
      Params[0] := SqlParam('x', SqlInt64(9));
      Rows := DB.Query('SELECT :x AS v', Params, SqlNoDeadline());
      try
        for Row in Rows do
        begin
          for Value in Row do
          begin
            AssertTrue('one-shot cell reads', Value.ReadInt64(I));
            AssertEquals('one-shot kept', Int64(9), I);
          end;
          Row.Free();
        end;
      finally
        Rows.Free();
      end;
      SetLength(Params, 0);
      Res := DB.Exec(
        'CREATE TEMP TABLE z1probe (n int)', Params,
        SqlNoDeadline());
      AssertTrue('ddl uncounted', not Res.HasRowsAffected);
      SetLength(Params, 1);
      Params[0] := SqlParam('n', SqlInt64(3));
      Res := DB.Exec('INSERT INTO z1probe VALUES (:n)', Params,
        SqlNoDeadline());
      AssertEquals('one row inserted', Int64(1), Res.RowsAffected);
      SetLength(Params, 0);
      Res := DB.Exec('UPDATE z1probe SET n = 4', Params,
        SqlNoDeadline());
      AssertEquals('one row updated', Int64(1), Res.RowsAffected);
      SetLength(Params, 0);
      Rows := DB.Query('SELECT n FROM z1probe', Params,
        SqlNoDeadline());
      try
        for Row in Rows do
        begin
          AssertTrue('ddl row reads', Row.ReadInt64(0, I));
          AssertEquals('update kept', Int64(4), I);
          AssertTrue('name reads', Row.ReadInt64('n', I));
          AssertEquals('name kept', Int64(4), I);
          S := Row.GetItem(0).Name;
          AssertEquals('label matches', 'n', S);
          Row.Free();
        end;
      finally
        Rows.Free();
      end;
    finally
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
end;

{ The same scalar probe through the registered pool path: an acquired
  connection and the pool-level one-shot factories. }

procedure TBasicTests.TestLivePoolPath;
var
  Connector: TPgsqlDriverConnector;
  Pool: TSqlPool;
  Conn: TSqlConnection;
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Row: TSqlRow;
  Params: array of TSqlParam;
  I: Int64;
  S: string;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  try
    Pool := LivePool(Connector);
    try
      Conn := Pool.Acquire(SqlNoDeadline());
      try
        Stmt := Conn.Prepare('SELECT :x AS v');
        try
          Stmt.Bind('x', Int64(11));
          Rows := Stmt.Query(SqlNoDeadline());
          try
            for Row in Rows do
            begin
              AssertTrue('pooled stmt reads', Row.ReadInt64(0, I));
              AssertEquals('pooled stmt kept', Int64(11), I);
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
      SetLength(Params, 1);
      Params[0] := SqlParam('x', SqlText('pool-one-shot'));
      Rows := Pool.Query('SELECT :x AS v', Params, SqlNoDeadline());
      try
        for Row in Rows do
        begin
          AssertTrue('pool one-shot reads', Row.ReadString(0, S));
          AssertEquals('pool one-shot kept', 'pool-one-shot', S);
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
            AssertTrue('reuse reads', Row.ReadInt64(0, I));
            AssertEquals('reuse kept', Int64(1), I);
            Row.Free();
          end;
        finally
          Rows.Free();
        end;
      finally
        Conn.Free();
      end;
      AssertTrue('pool drained', Pool.IdleSessions() >= 1);
      Pool.Close();
    finally
      Pool.Free();
    end;
  finally
    Connector.Free();
  end;
end;

{ Row lifetime: Columns before the first fetch, descriptor/label
  agreement including duplicates, retained rows surviving Close and
  session reuse, and Missing for unknown names and bad ordinals. }

procedure TBasicTests.TestLiveRowLifetime;
var
  Connector: TPgsqlDriverConnector;
  DB: TSqlConnection;
  Stmt: TSqlStatement;
  Rows: TSqlRowSet;
  Cols: TSqlColumnArray;
  Row, Kept: TSqlRow;
  E: TSqlRowEnumerator;
  I: Int64;
  Count: Int;
begin
  if not NeedLive() then
    Exit;
  Connector := LiveConnector();
  try
    DB := SqlConnect(Connector, SqlNoDeadline());
    try
      Stmt := DB.Prepare('SELECT 1 AS total, 2 AS total');
      try
        Rows := Stmt.Query(SqlNoDeadline());
        try
          AssertEquals('two columns before fetch', 2,
            Rows.ColumnCount());
          Cols := Rows.Columns;
          AssertEquals('columns length matches', 2, Length(Cols));
          AssertEquals('first label', 'total', Cols[0].Name);
          AssertEquals('second label', 'total', Cols[1].Name);
          AssertEquals('descriptor agrees', 'total',
            Rows.Column(1).Name);
          E := Rows.GetEnumerator();
          try
            AssertTrue('first row', E.MoveNext());
            Row := E.GetCurrent();
            Kept := Row;
            AssertEquals('width matches', 2, Row.ColumnCount);
            AssertEquals('names match width', 2,
              Length(Row.Names));
            AssertEquals('names agree', 'total', Row.Names[0]);
            AssertEquals('names mirror labels', Row.Names[1],
              Row.GetItem(1).Name);
            AssertTrue('first duplicate reads',
              Row.GetItem('total').ReadInt64(I));
            AssertEquals('first duplicate wins by name', Int64(1), I);
            AssertTrue('ordinal 1 reads', Row.ReadInt64(1, I));
            AssertEquals('second kept', Int64(2), I);
            AssertTrue('negative index missing',
              not Row.GetItem(-1).Exists);
            AssertTrue('unknown label missing',
              not Row.GetItem('nope').Exists);
          finally
            E.Free();
          end;
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
      Stmt := DB.Prepare('SELECT 3 AS v');
      try
        Rows := Stmt.Query(SqlNoDeadline());
        try
          Count := 0;
          for Row in Rows do
          begin
            Count := Count + 1;
            Row.Free();
          end;
          AssertEquals('reuse query runs', 1, Count);
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
      AssertTrue('kept row reads after reuse',
        Kept.ReadInt64(0, I));
      AssertEquals('kept row kept', Int64(1), I);
      AssertTrue('kept name agrees', Kept.ReadInt64('total', I));
      AssertEquals('kept name kept', Int64(1), I);
      Kept.Free();
      Stmt := DB.Prepare('SELECT 1 AS a WHERE 1 = 0');
      try
        Rows := Stmt.Query(SqlNoDeadline());
        try
          AssertEquals('zero-row columns', 1, Rows.ColumnCount());
          AssertEquals('zero-row length matches', 1,
            Length(Rows.Columns));
          E := Rows.GetEnumerator();
          try
            AssertEquals('zero rows', False, E.MoveNext());
          finally
            E.Free();
          end;
        finally
          Rows.Free();
        end;
      finally
        Stmt.Free();
      end;
    finally
      DB.Free();
    end;
  finally
    Connector.Free();
  end;
end;

initialization
  RegisterTest(TBasicTests);

end.
