{ PostgreSQL wire driver — G8 extended-query pump tests (Pgsql.Extended).

  Scripted-transcript coverage (no live server): frontend batch goldens
  with format-code-1 scalar bytes on both sides (hand-encoded int4 42:
  Bind param bytes and DataRow cell bytes compared raw — G5 codecs wire
  into the same TPgsqlExtendedParam shape later); prepare-once cache
  behavior; unknown command tag vs zero count; stale-plan and second-
  shape errors; drain-to-Sync after ErrorResponse with no replay. }

unit Pgsql.Test.Extended;

interface

uses
  SysUtils, StrUtils,
  blaise.testing,
  Pgsql.Proto.IO,
  Pgsql.Proto.Messages,
  Pgsql.Proto.Wire,
  Pgsql.Proto.Results,
  Pgsql.Proto.Oids,
  Pgsql.Extended;

type
  TExtendedTests = class(TTestCase)
  published
    procedure TestBatchOrderAndGolden;
    procedure TestPrepareOnce;
    procedure TestCacheKeysAndBounds;
    procedure TestSelectPumpLiveShape;
    procedure TestPortalFormatMismatch;
    procedure TestCacheHitPump;
    procedure TestUnknownTagVsZeroCount;
    procedure TestRowCountMismatch;
    procedure TestDataRowBeforeDescribe;
    procedure TestSecondShape;
    procedure TestErrorDrainNoReplay;
    procedure TestStalePlanStates;
    procedure TestBatchValidation;
    procedure TestSplitFeed;
  end;

implementation

function Contains(const Hay, Needle: string): Boolean;
var
  I, J: Int;
  Found: Boolean;
begin
  if Length(Needle) = 0 then
  begin
    Result := True;
    Exit;
  end;
  I := 0;
  while I + Length(Needle) <= Length(Hay) do
  begin
    Found := True;
    J := 0;
    while J < Length(Needle) do
    begin
      if Byte(Hay[I + J]) <> Byte(Needle[J]) then
      begin
        Found := False;
        Break;
      end;
      J := J + 1;
    end;
    if Found then
    begin
      Result := True;
      Exit;
    end;
    I := I + 1;
  end;
  Result := False;
end;

{ --- scripted backend frames (test-local; G1 owns Wire goldens) --- }

function NoInts: array of Int;
begin
  SetLength(Result, 0);
end;

function NoParams: array of TPgsqlExtendedParam;
begin
  SetLength(Result, 0);
end;

function ScriptParseComplete: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagParseComplete, '');
end;

function ScriptParamDesc(const AOids: array of Int): string;
var
  W: TPgsqlWriter;
  I: Int;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(Length(AOids));
    I := 0;
    while I < Length(AOids) do
    begin
      W.WriteInt32BE(AOids[I]);
      I := I + 1;
    end;
    Result := PgsqlEncodeTaggedFrame(PgsqlTagParameterDescription,
      W.ToBytes());
  finally
    W.Free();
  end;
end;

function ScriptRowDescInt4(const AName: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(1);
    W.WriteCString(AName);
    W.WriteInt32BE(0);
    W.WriteInt16BE(0);
    W.WriteInt32BE(PgsqlOidInt4);
    W.WriteInt16BE(4);
    W.WriteInt32BE(-1);
    W.WriteInt16BE(1);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagRowDescription, W.ToBytes());
  finally
    W.Free();
  end;
end;

function ScriptRowDescText(const AName: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(1);
    W.WriteCString(AName);
    W.WriteInt32BE(0);
    W.WriteInt16BE(0);
    W.WriteInt32BE(PgsqlOidText);
    W.WriteInt16BE(-1);
    W.WriteInt32BE(-1);
    W.WriteInt16BE(0);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagRowDescription, W.ToBytes());
  finally
    W.Free();
  end;
end;

function ScriptRowDescCol(const AName: string; AOid, AFmt: Int): string;
var
  W: TPgsqlWriter;
begin
  { typelen is type metadata (4 for int4), identical in the statement
    and portal describes — only Format varies between them. }
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(1);
    W.WriteCString(AName);
    W.WriteInt32BE(0);
    W.WriteInt16BE(0);
    W.WriteInt32BE(AOid);
    W.WriteInt16BE(4);
    W.WriteInt32BE(-1);
    W.WriteInt16BE(AFmt);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagRowDescription, W.ToBytes());
  finally
    W.Free();
  end;
end;

function ScriptNoData: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagNoData, '');
end;

function ScriptBindComplete: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagBindComplete, '');
end;

function ScriptDataRowInt4(AValue: Int): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(1);
    W.WriteInt32BE(4);
    W.WriteInt32BE(AValue);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagDataRow, W.ToBytes());
  finally
    W.Free();
  end;
end;

function ScriptCommand(const ATag: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteCString(ATag);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagCommandComplete, W.ToBytes());
  finally
    W.Free();
  end;
end;

function ScriptError(const ASqlState, AMessage: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(PgsqlNoticeSeverity);
    W.WriteCString('ERROR');
    W.WriteByte(PgsqlNoticeCode);
    W.WriteCString(ASqlState);
    W.WriteByte(PgsqlNoticeMessage);
    W.WriteCString(AMessage);
    W.WriteByte(0);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagErrorResponse, W.ToBytes());
  finally
    W.Free();
  end;
end;

function ScriptNoticeMsg(const AMessage: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(PgsqlNoticeSeverity);
    W.WriteCString('NOTICE');
    W.WriteByte(PgsqlNoticeMessage);
    W.WriteCString(AMessage);
    W.WriteByte(0);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagNoticeResponse, W.ToBytes());
  finally
    W.Free();
  end;
end;

function ScriptReady(AStatus: Byte): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(AStatus);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagReadyForQuery, W.ToBytes());
  finally
    W.Free();
  end;
end;

{ Collect frontend tags of one batch in send order. }
function BatchTags(const ABatch: string): string;
var
  R: TPgsqlReader;
  Msg: TPgsqlOwnedMessage;
  SB: TStringBuilder;
begin
  SB := TStringBuilder.Create();
  R := TPgsqlReader.Create();
  try
    R.Feed(ABatch);
    while PgsqlTakeFrontendFrame(R, Msg) do
    begin
      try
        SB.AppendByte(Msg.Tag);
      finally
        Msg.Free();
      end;
    end;
    if not R.AtEnd() then
      raise EPgsqlError.Create('batch trailing bytes');
    Result := SB.ToString();
  finally
    R.Free();
    SB.Free();
  end;
end;

procedure TExtendedTests.TestBatchOrderAndGolden;
var
  Params: array of TPgsqlExtendedParam;
  Oids: array of Int;
  Batch, Tags, Portal, Stmt: string;
  R: TPgsqlReader;
  Msg: TPgsqlOwnedMessage;
  N, Fmt, Len: Int;
  Data, Expect: string;
  W: TPgsqlWriter;
begin
  SetLength(Params, 1);
  Params[0] := PgsqlBinaryParam('');
  SetLength(Oids, 1);
  Oids[0] := PgsqlOidInt4;
  { Hand-encoded format-1 int4 42 (G5 will produce these bytes later). }
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(42);
    Params[0] := PgsqlBinaryParam(W.ToBytes());
  finally
    W.Free();
  end;
  Batch := PgsqlBuildExtendedBatch('g8s1', 'SELECT $1', Oids, Params,
    True, 0, True);
  Tags := BatchTags(Batch);
  AssertEquals('prepare order P/D/B/D/E/S', 'PDBDES', Tags);
  Batch := PgsqlBuildExtendedBatch('g8s1', 'SELECT $1', Oids, Params,
    True, 0, False);
  AssertEquals('hit order B/D/E/S', 'BDES', BatchTags(Batch));
  { Decode the Bind body: unnamed portal, g8s1, one format-1 param of
    4 bytes, single result format 1. The payload needs its own reader:
    R still holds the Describe/Execute/Sync frames after the Bind. }
  R := TPgsqlReader.Create();
  try
    R.Feed(Batch);
    if not PgsqlTakeFrontendFrame(R, Msg) then
      Fail('no bind');
    try
      AssertEquals('bind tag', Int32(PgsqlTagBind), Int32(Msg.Tag));
      R.Free();
      R := TPgsqlReader.Create();
      R.Feed(Msg.Payload);
    finally
      Msg.Free();
    end;
    if not R.TryReadCString(Portal) then Fail('portal');
    AssertEquals('unnamed portal', '', Portal);
    if not R.TryReadCString(Stmt) then Fail('stmt');
    AssertEquals('stmt name', 'g8s1', Stmt);
    if not R.TryReadInt16BE(N) then Fail('nformats');
    AssertEquals('one param format', 1, N);
    if not R.TryReadInt16BE(Fmt) then Fail('format');
    AssertEquals('format code 1', 1, Fmt);
    if not R.TryReadInt16BE(N) then Fail('nparams');
    AssertEquals('one param', 1, N);
    if not R.TryReadInt32BE(Len) then Fail('len');
    AssertEquals('int4 length', 4, Len);
    if not R.TryReadBytes(4, Data) then Fail('data');
    W := TPgsqlWriter.Create();
    try
      W.WriteInt32BE(42);
      Expect := W.ToBytes();
    finally
      W.Free();
    end;
    AssertEquals('bind bytes are int4 42', Expect, Data);
    if not R.TryReadInt16BE(N) then Fail('nresformats');
    AssertEquals('one result format', 1, N);
    if not R.TryReadInt16BE(Fmt) then Fail('resformat');
    AssertEquals('result format 1', 1, Fmt);
  finally
    R.Free();
  end;
end;

procedure TExtendedTests.TestPrepareOnce;
var
  Cache: TPgsqlPrepareCache;
  Key, Stmt: string;
  Oids: array of Int;
  Params: array of TPgsqlExtendedParam;
  Batch: string;
  Found: Boolean;
  W: TPgsqlWriter;
begin
  Cache := TPgsqlPrepareCache.Create(PgsqlExtendedCacheDefaultMax);
  try
    SetLength(Oids, 1);
    Oids[0] := PgsqlOidInt4;
    SetLength(Params, 1);
    W := TPgsqlWriter.Create();
    try
      W.WriteInt32BE(7);
      Params[0] := PgsqlBinaryParam(W.ToBytes());
    finally
      W.Free();
    end;
    Key := PgsqlExtendedCacheKey('SELECT $1', Oids, True, '');
    Found := Cache.Lookup(Key, Stmt);
    AssertEquals('first use misses', False, Found);
    Stmt := Cache.Store(Key);
    Batch := PgsqlBuildExtendedBatch(Stmt, 'SELECT $1', Oids, Params,
      True, 0, True);
    AssertEquals('miss batch prepares', 'PDBDES', BatchTags(Batch));
    Found := Cache.Lookup(Key, Stmt);
    AssertEquals('second use hits', True, Found);
    Batch := PgsqlBuildExtendedBatch(Stmt, 'SELECT $1', Oids, Params,
      True, 0, False);
    AssertEquals('hit batch skips parse', 'BDES', BatchTags(Batch));
    AssertEquals('one entry', 1, Cache.Count());
  finally
    Cache.Free();
  end;
end;

procedure TExtendedTests.TestCacheKeysAndBounds;
var
  Cache: TPgsqlPrepareCache;
  OidsA, OidsB: array of Int;
  KeyA, KeyB, Stmt: string;
  Found: Boolean;
begin
  SetLength(OidsA, 1);
  OidsA[0] := PgsqlOidInt4;
  SetLength(OidsB, 1);
  OidsB[0] := PgsqlOidText;
  KeyA := PgsqlExtendedCacheKey('SELECT $1', OidsA, True, 's=1');
  AssertEquals('same input same key', KeyA,
    PgsqlExtendedCacheKey('SELECT $1', OidsA, True, 's=1'));
  KeyB := PgsqlExtendedCacheKey('SELECT $1', OidsA, True, 's=2');
  AssertEquals('settings split the key', False, KeyA = KeyB);
  KeyB := PgsqlExtendedCacheKey('SELECT $1', OidsB, True, 's=1');
  AssertEquals('oids split the key', False, KeyA = KeyB);
  KeyB := PgsqlExtendedCacheKey('SELECT $1', OidsA, False, 's=1');
  AssertEquals('format splits the key', False, KeyA = KeyB);
  Cache := TPgsqlPrepareCache.Create(2);
  try
    Cache.Store(KeyA);
    Cache.Store(KeyB);
    AssertEquals('two entries', 2, Cache.Count());
    Cache.Store(PgsqlExtendedCacheKey('SELECT 1', OidsA, True, 's=1'));
    AssertEquals('bound holds', 2, Cache.Count());
    Found := Cache.Lookup(KeyA, Stmt);
    AssertEquals('oldest evicted', False, Found);
    Found := Cache.Lookup(KeyB, Stmt);
    AssertEquals('newer kept', True, Found);
    Cache.DropByName(Stmt);
    Found := Cache.Lookup(KeyB, Stmt);
    AssertEquals('drop removes', False, Found);
    Cache.Reset();
    AssertEquals('reset clears', 0, Cache.Count());
    AssertEquals('generation bumps', Int64(1), Cache.Generation);
  finally
    Cache.Free();
  end;
end;

procedure TExtendedTests.TestSelectPumpLiveShape;
var
  Pump: TPgsqlExtendedPump;
  Script: string;
  W: TPgsqlWriter;
  Expect42: string;
begin
  Pump := TPgsqlExtendedPump.Create(True, 1, True);
  try
    { Live PG18 shape: the statement describe reports default (text)
      formats while the portal describe reports the bound binary ones. }
    Script := ScriptParseComplete() +
      ScriptParamDesc([PgsqlOidInt4]) +
      ScriptRowDescCol('?column?', PgsqlOidInt4, 0) +
      ScriptBindComplete() +
      ScriptRowDescInt4('?column?') +
      ScriptDataRowInt4(42) +
      ScriptDataRowInt4(43) +
      ScriptCommand('SELECT 2') +
      ScriptReady(PgsqlReadyIdle);
    Pump.Feed(Script);
    Pump.RunToReady();
    AssertEquals('done', True, Pump.Done);
    AssertEquals('no failure', False, Pump.HasFailure);
    AssertEquals('one column', 1, Length(Pump.Outcome.Columns));
    AssertEquals('col name', '?column?', Pump.Outcome.Columns[0].Name);
    AssertEquals('col oid int4', PgsqlOidInt4,
      Pump.Outcome.Columns[0].TypeOid);
    AssertEquals('col binary', 1, Pump.Outcome.Columns[0].Format);
    AssertEquals('two rows', 2, Length(Pump.Outcome.Rows));
    W := TPgsqlWriter.Create();
    try
      W.WriteInt32BE(42);
      Expect42 := W.ToBytes();
    finally
      W.Free();
    end;
    { Format-code-1 bytes on the backend side match the Bind side. }
    AssertEquals('row0 raw int4 42', Expect42,
      Pump.Outcome.Rows[0][0].Data);
    AssertEquals('row0 not null', False, Pump.Outcome.Rows[0][0].IsNull);
    AssertEquals('tag', 'SELECT 2', Pump.Outcome.Tag.Tag);
    AssertEquals('tag rows', Int64(2), Pump.Outcome.Tag.Rows);
    AssertEquals('ready idle', Int32(PgsqlReadyIdle),
      Int32(Pump.Outcome.ReadyStatus));
  finally
    Pump.Free();
  end;
end;

procedure TExtendedTests.TestCacheHitPump;
var
  Pump: TPgsqlExtendedPump;
  Raised: Boolean;
begin
  Pump := TPgsqlExtendedPump.Create(False, 0, True);
  try
    Pump.Feed(ScriptBindComplete() +
      ScriptRowDescInt4('?column?') +
      ScriptDataRowInt4(1) +
      ScriptCommand('SELECT 1') +
      ScriptReady(PgsqlReadyInTx));
    Pump.RunToReady();
    AssertEquals('done', True, Pump.Done);
    AssertEquals('one row', 1, Length(Pump.Outcome.Rows));
    AssertEquals('ready in-tx', Int32(PgsqlReadyInTx),
      Int32(Pump.Outcome.ReadyStatus));
  finally
    Pump.Free();
  end;
  { A ParseComplete on the hit path is a protocol violation. }
  Pump := TPgsqlExtendedPump.Create(False, 0, True);
  try
    Raised := False;
    try
      Pump.Feed(ScriptParseComplete());
      Pump.Step();
    except
      on E: EPgsqlExtendedError do
        Raised := True;
    end;
    AssertEquals('stray parse rejected', True, Raised);
  finally
    Pump.Free();
  end;
end;

procedure TExtendedTests.TestUnknownTagVsZeroCount;
var
  Pump: TPgsqlExtendedPump;
begin
  { DML with zero affected rows: counted tag, no DataRows. }
  Pump := TPgsqlExtendedPump.Create(True, 0, True);
  try
    Pump.Feed(ScriptParseComplete() +
      ScriptParamDesc(NoInts()) +
      ScriptNoData() +
      ScriptBindComplete() +
      ScriptNoData() +
      ScriptCommand('UPDATE 0') +
      ScriptReady(PgsqlReadyIdle));
    Pump.RunToReady();
    AssertEquals('zero count ok', Int64(0), Pump.Outcome.Tag.Rows);
    AssertEquals('no columns', False, Pump.Outcome.HasColumns);
  finally
    Pump.Free();
  end;
  { Unknown command tag: Rows stays -1, distinguished from zero. }
  Pump := TPgsqlExtendedPump.Create(True, 0, True);
  try
    Pump.Feed(ScriptParseComplete() +
      ScriptParamDesc(NoInts()) +
      ScriptNoData() +
      ScriptBindComplete() +
      ScriptNoData() +
      ScriptCommand('FOOBAR') +
      ScriptReady(PgsqlReadyIdle));
    Pump.RunToReady();
    AssertEquals('unknown tag kept', 'FOOBAR', Pump.Outcome.Tag.Tag);
    AssertEquals('unknown tag rows -1', Int64(-1), Pump.Outcome.Tag.Rows);
  finally
    Pump.Free();
  end;
end;

procedure TExtendedTests.TestRowCountMismatch;
var
  Pump: TPgsqlExtendedPump;
  Raised: Boolean;
begin
  Pump := TPgsqlExtendedPump.Create(True, 0, True);
  try
    Pump.Feed(ScriptParseComplete() +
      ScriptParamDesc(NoInts()) +
      ScriptRowDescCol('n', PgsqlOidInt4, 0) +
      ScriptBindComplete() +
      ScriptRowDescInt4('n') +
      ScriptDataRowInt4(1) +
      ScriptDataRowInt4(2) +
      ScriptCommand('SELECT 5') +
      ScriptReady(PgsqlReadyIdle));
    Raised := False;
    try
      Pump.RunToReady();
    except
      on E: EPgsqlExtendedError do
        Raised := Contains(E.Message, 'row count mismatch');
    end;
    AssertEquals('count mismatch fails', True, Raised);
  finally
    Pump.Free();
  end;
end;

procedure TExtendedTests.TestDataRowBeforeDescribe;
var
  Pump: TPgsqlExtendedPump;
  Raised: Boolean;
begin
  Pump := TPgsqlExtendedPump.Create(False, 0, True);
  try
    Pump.Feed(ScriptBindComplete() + ScriptDataRowInt4(1));
    Raised := False;
    try
      Pump.Step();
      Pump.Step();
    except
      on E: EPgsqlExtendedError do
        Raised := Contains(E.Message, 'before RowDescription');
    end;
    AssertEquals('early datarow fails', True, Raised);
  finally
    Pump.Free();
  end;
end;

procedure TExtendedTests.TestSecondShape;
var
  Pump: TPgsqlExtendedPump;
  Raised: Boolean;
begin
  { Same formats, renamed column: a genuine second result shape. }
  Pump := TPgsqlExtendedPump.Create(True, 0, True);
  try
    Pump.Feed(ScriptParseComplete() +
      ScriptParamDesc(NoInts()) +
      ScriptRowDescInt4('a') +
      ScriptBindComplete() +
      ScriptRowDescCol('b', PgsqlOidInt4, 1) +
      ScriptCommand('SELECT 0') +
      ScriptReady(PgsqlReadyIdle));
    Raised := False;
    try
      Pump.RunToReady();
    except
      on E: EPgsqlExtendedError do
        Raised := Contains(E.Message, 'second result shape');
    end;
    AssertEquals('changed shape fails', True, Raised);
  finally
    Pump.Free();
  end;
end;

procedure TExtendedTests.TestPortalFormatMismatch;
var
  Pump: TPgsqlExtendedPump;
  Raised: Boolean;
begin
  { Same shape, wrong bound format: the portal must carry what Bind
    asked for (binary here); a text portal is a format mismatch, not
    a shape change. }
  Pump := TPgsqlExtendedPump.Create(True, 0, True);
  try
    Pump.Feed(ScriptParseComplete() +
      ScriptParamDesc(NoInts()) +
      ScriptRowDescCol('a', PgsqlOidInt4, 0) +
      ScriptBindComplete() +
      ScriptRowDescCol('a', PgsqlOidInt4, 0) +
      ScriptCommand('SELECT 0') +
      ScriptReady(PgsqlReadyIdle));
    Raised := False;
    try
      Pump.RunToReady();
    except
      on E: EPgsqlExtendedError do
        Raised := Contains(E.Message, 'result format mismatch');
    end;
    AssertEquals('wrong portal format fails', True, Raised);
  finally
    Pump.Free();
  end;
end;

procedure TExtendedTests.TestErrorDrainNoReplay;
var
  Pump: TPgsqlExtendedPump;
  Cache: TPgsqlPrepareCache;
  Key, Stmt: string;
  Raised, Named: Boolean;
  Oids: array of Int;
begin
  SetLength(Oids, 0);
  Cache := TPgsqlPrepareCache.Create(PgsqlExtendedCacheDefaultMax);
  try
    Key := PgsqlExtendedCacheKey('SELECT bad', Oids, True, '');
    Stmt := Cache.Store(Key);
    Pump := TPgsqlExtendedPump.Create(True, 0, True);
    try
      Pump.Feed(ScriptParseComplete() +
        ScriptParamDesc(NoInts()) +
        ScriptRowDescInt4('n') +
        ScriptBindComplete() +
        ScriptDataRowInt4(9) +
        ScriptError('42P01', 'relation "bad" does not exist') +
        ScriptNoticeMsg('late notice') +
        ScriptCommand('SELECT 9') +
        ScriptReady(PgsqlReadyFailed));
      Pump.RunToReady();
      AssertEquals('no escape: check raises', True, False);
    except
      on E: EPgsqlExtendedError do
      begin
        Raised := Contains(E.Message, '42P01');
        AssertEquals('sqlstate surfaces', True, Raised);
      end;
    end;
    AssertEquals('pump done after drain', True, Pump.Done);
    AssertEquals('failure retained', True, Pump.HasFailure);
    AssertEquals('failure state', '42P01', Pump.Failure.SqlState);
    AssertEquals('drained frames counted', True, Pump.Drained >= 2);
    AssertEquals('ready failed-tx', Int32(PgsqlReadyFailed),
      Int32(Pump.Outcome.ReadyStatus));
    { Session drops the stale entry by name; nothing replays. }
    if PgsqlIsStalePlanState(Pump.Failure.SqlState) then
      Cache.DropByName(Stmt);
    Named := Cache.Lookup(Key, Stmt);
    AssertEquals('stale entry dropped', False, Named);
    { The pump is single-use: further input raises instead of replaying. }
    Raised := False;
    try
      Pump.Feed(ScriptReady(PgsqlReadyIdle));
    except
      on E: EPgsqlExtendedError do
        Raised := True;
    end;
    AssertEquals('no replay after drain', True, Raised);
    Pump.Free();
  finally
    Cache.Free();
  end;
end;

procedure TExtendedTests.TestStalePlanStates;
begin
  AssertEquals('26000 stale', True, PgsqlIsStalePlanState('26000'));
  AssertEquals('42P01 stale', True, PgsqlIsStalePlanState('42P01'));
  AssertEquals('42601 stale', True, PgsqlIsStalePlanState('42601'));
  AssertEquals('unique violation kept', False,
    PgsqlIsStalePlanState('23505'));
  AssertEquals('conn failure kept', False,
    PgsqlIsStalePlanState('08006'));
  AssertEquals('empty kept', False, PgsqlIsStalePlanState(''));
  AssertEquals('short kept', False, PgsqlIsStalePlanState('42'));
end;

procedure TExtendedTests.TestBatchValidation;
begin
  AssertRaises('empty sql', 'EPgsqlExtendedError',
    procedure
    var
      S: string;
    begin
      S := PgsqlBuildExtendedBatch('g8s1', '', NoInts(), NoParams(), True, 0, True);
    end);
  AssertRaises('empty stmt', 'EPgsqlExtendedError',
    procedure
    var
      S: string;
    begin
      S := PgsqlBuildExtendedBatch('', 'SELECT 1', NoInts(), NoParams(), True, 0, True);
    end);
  AssertRaises('oid/param mismatch', 'EPgsqlExtendedError',
    procedure
    var
      S: string;
      P: array of TPgsqlExtendedParam;
    begin
      SetLength(P, 1);
      P[0] := PgsqlNullParam();
      S := PgsqlBuildExtendedBatch('g8s1', 'SELECT $1', NoInts(), P,
        True, 0, True);
    end);
  AssertRaises('negative max rows', 'EPgsqlExtendedError',
    procedure
    var
      S: string;
    begin
      S := PgsqlBuildExtendedBatch('g8s1', 'SELECT 1', NoInts(), NoParams(), True, -1,
        True);
    end);
  AssertRaises('tiny cache bound', 'EPgsqlExtendedError',
    procedure
    var
      C: TPgsqlPrepareCache;
    begin
      C := TPgsqlPrepareCache.Create(0);
    end);
end;

procedure TExtendedTests.TestSplitFeed;
var
  Pump: TPgsqlExtendedPump;
  Script: string;
  I, Steps: Int;
begin
  Steps := 0;
  Pump := TPgsqlExtendedPump.Create(False, 0, True);
  try
    { Hit path: Bind, one portal Describe (single NoData), Execute. }
    Script := ScriptBindComplete() +
      ScriptNoData() +
      ScriptCommand('DELETE 3') +
      ScriptReady(PgsqlReadyIdle);
    { One byte at a time: Step reports need-more until each frame
      completes, then the pump finishes. Stop feeding once Done: a
      complete pump rejects further input (single-use). }
    I := 0;
    while not Pump.Done do
    begin
      if I < Length(Script) then
      begin
        Pump.Feed(PgsqlSlice(Script, I, 1));
        I := I + 1;
      end;
      if Pump.Step() then
        Steps := Steps + 1
      else if I >= Length(Script) then
        Fail('pump stalled');
    end;
    AssertEquals('split done', True, Pump.Done);
    AssertEquals('frames stepped', True, Steps > 0);
    AssertEquals('delete count', Int64(3), Pump.Outcome.Tag.Rows);
  finally
    Pump.Free();
  end;
end;

initialization
  RegisterTest(TExtendedTests);

end.
