{ PostgreSQL wire driver — G0 scaffold tests.
  Executable acceptance for card G0: build an executable using protocol units
  alone (this runner links no Sql.* core unit) and replay one hand-checked
  backend frame sequence over one-byte reads.

  Per-card suite anchors: later cards add their own test unit to the runner
  uses clause (G1 wire goldens, G2 transport, G3 SCRAM vectors, G5/G6
  codecs, G7 startup transcripts, G8 extended flow). }

unit Pgsql.Test.G0;

interface

uses
  SysUtils,
  StrUtils,
  blaise.testing,
  Pgsql.Proto.IO,
  Pgsql.Proto.Messages,
  Pgsql.Proto.Transport,
  Pgsql.Proto.Startup,
  Pgsql.Proto.Oids,
  Pgsql.Proto.Results,
  Pgsql.Transport,
  Pgsql.Connection,
  Pgsql.Connector,
  Pgsql.Test.Harness;

type
  TG0ScaffoldTests = class(TTestCase)
  published
    procedure TestSslRequestGolden;
    procedure TestStartupMessageRoundTrip;
    procedure TestWriterReaderRoundTrip;
    procedure TestCStringSplitAcrossFeeds;
    procedure TestBackendReplayOverOneByteReads;
    procedure TestScriptedTransportChunking;
    procedure TestPartialFrameWaitsForRest;
    procedure TestBadLengthRaisesAndRewinds;
    procedure TestNullVsEmptyCell;
    procedure TestRowDescriptionDecode;
    procedure TestCommandTagParse;
    procedure TestNoticeDecode;
    procedure TestCodecRegistryUnknown;
    procedure TestDeadlineHelpers;
    procedure TestConnectorScaffold;
  end;

implementation

{ Hand-checked wire bytes (PostgreSQL 18 message formats).
  SSLRequest: length 8, code 80877103 = 0x04D2162F, i.e. raw bytes
  00 00 00 08 04 D2 16 2F. NB: #210 is NOT a raw byte in this dialect (it
  encodes U+00D2 as UTF-8), so the golden is built byte by byte. }
function GoldenSslRequest: string;
var
  SB: TStringBuilder;
begin
  SB := TStringBuilder.Create();
  try
    SB.AppendByte(0);
    SB.AppendByte(0);
    SB.AppendByte(0);
    SB.AppendByte(8);
    SB.AppendByte(4);
    SB.AppendByte(210);
    SB.AppendByte(22);
    SB.AppendByte(47);
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

{ AuthenticationOk: 'R', length 8, auth code 0. }
function GoldenAuthOk: string;
begin
  Result := 'R' + #0#0#0#8 + #0#0#0#0;
end;

{ ReadyForQuery idle: 'Z', length 5, status 'I'. }
function GoldenReadyIdle: string;
begin
  Result := 'Z' + #0#0#0#5 + 'I';
end;

procedure TG0ScaffoldTests.TestSslRequestGolden;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(8);
    W.WriteInt32BE(PgsqlSslRequestCode);
    AssertEquals('ssl request bytes', GoldenSslRequest(), W.ToBytes());
  finally
    W.Free();
  end;
end;

procedure TG0ScaffoldTests.TestStartupMessageRoundTrip;
var
  W: TPgsqlWriter;
  R: TPgsqlReader;
  Body: string;
  V, Code: Int;
  Term: Byte;
  S: string;
begin
  { StartupMessage: untagged, length + protocol 3.0 + params + NUL. }
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(PgsqlProtocol30);
    W.WriteCString('user');
    W.WriteCString('postgres');
    W.WriteCString('database');
    W.WriteCString('postgres');
    W.WriteByte(0);
    Body := W.ToBytes();
  finally
    W.Free();
  end;
  R := TPgsqlReader.Create();
  try
    R.Feed(PgsqlEncodeUntaggedFrame(Body));
    if not R.TryReadInt32BE(V) then
      Fail('startup length missing');
    AssertEquals('startup total', 4 + Length(Body), V);
    if not R.TryReadInt32BE(Code) then
      Fail('protocol missing');
    AssertEquals('protocol 3.0', PgsqlProtocol30, Code);
    if not R.TryReadCString(S) then
      Fail('param key missing');
    AssertEquals('first key', 'user', S);
    if not R.TryReadCString(S) then
      Fail('param value missing');
    AssertEquals('user value', 'postgres', S);
    if not R.TryReadCString(S) then
      Fail('second key missing');
    AssertEquals('second key', 'database', S);
    if not R.TryReadCString(S) then
      Fail('second value missing');
    AssertEquals('database value', 'postgres', S);
    if not R.TryReadByte(Term) then
      Fail('terminator missing');
    AssertEquals('terminator', 0, Int32(Term));
    AssertEquals('consumed', True, R.AtEnd());
  finally
    R.Free();
  end;
end;

procedure TG0ScaffoldTests.TestWriterReaderRoundTrip;
var
  W: TPgsqlWriter;
  R: TPgsqlReader;
  Bytes: string;
  B: Byte;
  I16, I32: Int;
  S: string;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(65);
    W.WriteInt16BE(511);
    W.WriteInt32BE(16909060);
    W.WriteBytes('xy');
    W.WriteCString('hi');
    W.WriteCounted('yo');
    Bytes := W.ToBytes();
  finally
    W.Free();
  end;
  R := TPgsqlReader.Create();
  try
    R.Feed(Bytes);
    if not R.TryReadByte(B) then Fail('byte');
    AssertEquals('byte', 65, Int32(B));
    if not R.TryReadInt16BE(I16) then Fail('i16');
    AssertEquals('i16', 511, I16);
    if not R.TryReadInt32BE(I32) then Fail('i32');
    AssertEquals('i32', 16909060, I32);
    if not R.TryReadBytes(2, S) then Fail('bytes');
    AssertEquals('bytes', 'xy', S);
    if not R.TryReadCString(S) then Fail('cstring');
    AssertEquals('cstring', 'hi', S);
    if not R.TryReadInt32BE(I32) then Fail('counted len');
    AssertEquals('counted len', 2, I32);
    if not R.TryReadBytes(2, S) then Fail('counted');
    AssertEquals('counted', 'yo', S);
    AssertEquals('consumed', True, R.AtEnd());
  finally
    R.Free();
  end;
end;

procedure TG0ScaffoldTests.TestCStringSplitAcrossFeeds;
var
  R: TPgsqlReader;
  S: string;
begin
  R := TPgsqlReader.Create();
  try
    R.Feed('ab');
    AssertEquals('no NUL yet', False, R.TryReadCString(S));
    R.Feed(#0);
    AssertEquals('NUL arrives', True, R.TryReadCString(S));
    AssertEquals('value', 'ab', S);
  finally
    R.Free();
  end;
end;

procedure TG0ScaffoldTests.TestBackendReplayOverOneByteReads;
var
  Script: string;
  R: TPgsqlReader;
  T: TScriptedTransport;
  Chunk: string;
  Frames: array of TPgsqlOwnedMessage;
  I: Int;
  M: TPgsqlOwnedMessage;
begin
  { Hand-checked backend sequence: AuthenticationOk then ReadyForQuery. }
  Script := GoldenAuthOk() + GoldenReadyIdle();
  T := TScriptedTransport.Create(Script, 1);
  R := TPgsqlReader.Create();
  try
    SetLength(Frames, 0);
    while T.InboundRemaining > 0 do
    begin
      { One-byte reads, as a slow path would deliver them. }
      Chunk := T.ReadFull(1, PgsqlNoDeadline);
      AssertEquals('one byte per read', 1, Length(Chunk));
      R.Feed(Chunk);
      if PgsqlTakeTaggedFrame(R, M) then
      begin
        SetLength(Frames, Length(Frames) + 1);
        Frames[High(Frames)] := M;
      end;
    end;
    AssertEquals('two frames', 2, Length(Frames));
    AssertEquals('first tag R', Int32(Ord('R')), Int32(Frames[0].Tag));
    AssertEquals('auth body', #0#0#0#0, Frames[0].Payload);
    AssertEquals('second tag Z', Int32(Ord('Z')), Int32(Frames[1].Tag));
    AssertEquals('ready body', 'I', Frames[1].Payload);
    AssertEquals('reader drained', True, R.AtEnd());
    I := 0;
    while I < Length(Frames) do
    begin
      Frames[I].Free();
      I := I + 1;
    end;
  finally
    R.Free();
    T.Free();
  end;
end;

procedure TG0ScaffoldTests.TestScriptedTransportChunking;
var
  T: TScriptedTransport;
  Got: string;
begin
  T := TScriptedTransport.Create('abcdef', 4);
  try
    Got := T.ReadFull(6, PgsqlNoDeadline);
    AssertEquals('coalesced', 'abcdef', Got);
    AssertEquals('eof short', '', T.ReadFull(1, PgsqlNoDeadline));
    AssertEquals('write ok', True, T.WriteAll('Z', PgsqlNoDeadline));
    AssertEquals('outbox', 'Z', T.Outbox);
    T.Close();
    AssertEquals('closed', True, T.IsClosed());
    AssertEquals('write after close', False, T.WriteAll('Z', PgsqlNoDeadline));
    AssertEquals('read after close', '', T.ReadFull(6, PgsqlNoDeadline));
  finally
    T.Free();
  end;
end;

procedure TG0ScaffoldTests.TestPartialFrameWaitsForRest;
var
  R: TPgsqlReader;
  M: TPgsqlOwnedMessage;
  Full: string;
begin
  Full := GoldenReadyIdle();
  R := TPgsqlReader.Create();
  try
    R.Feed(Copy(Full, 0, 3));
    AssertEquals('incomplete waits', False, PgsqlTakeTaggedFrame(R, M));
    R.Feed(Copy(Full, 3, Length(Full) - 3));
    AssertEquals('complete takes', True, PgsqlTakeTaggedFrame(R, M));
    try
      AssertEquals('tag', Int32(Ord('Z')), Int32(M.Tag));
      AssertEquals('body', 'I', M.Payload);
    finally
      M.Free();
    end;
  finally
    R.Free();
  end;
end;

procedure TG0ScaffoldTests.TestBadLengthRaisesAndRewinds;
var
  R: TPgsqlReader;
  M: TPgsqlOwnedMessage;
begin
  R := TPgsqlReader.Create();
  try
    { Tag 'Z' with impossible length 2 (< 4). }
    R.Feed('Z' + #0#0#0#2 + 'xx');
    AssertRaises('bad length', 'EPgsqlFrameError',
      procedure
      begin
        PgsqlTakeTaggedFrame(R, M);
      end);
    { Reader rewound so the bytes are still available for diagnosis. }
    AssertEquals('rewound', 7, R.Buffered());
  finally
    R.Free();
  end;
end;

procedure TG0ScaffoldTests.TestNullVsEmptyCell;
var
  W: TPgsqlWriter;
  Cells: TPgsqlRowCells;
begin
  { DataRow with 2 columns: NULL (-1) then zero-length (0). }
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(2);
    W.WriteInt32BE(-1);
    W.WriteInt32BE(0);
    Cells := PgsqlDecodeDataRow(W.ToBytes(), 2);
  finally
    W.Free();
  end;
  AssertEquals('two cells', 2, Length(Cells));
  AssertEquals('first is null', True, Cells[0].IsNull);
  AssertEquals('second present', False, Cells[1].IsNull);
  AssertEquals('empty stays empty', '', Cells[1].Data);
end;

procedure TG0ScaffoldTests.TestRowDescriptionDecode;
var
  W: TPgsqlWriter;
  Cols: TPgsqlRowColumns;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(1);
    W.WriteCString('id');
    W.WriteInt32BE(0);
    W.WriteInt16BE(1);
    W.WriteInt32BE(PgsqlOidInt4);
    W.WriteInt16BE(4);
    W.WriteInt32BE(-1);
    W.WriteInt16BE(1);
    Cols := PgsqlDecodeRowDescription(W.ToBytes());
  finally
    W.Free();
  end;
  AssertEquals('one column', 1, Length(Cols));
  AssertEquals('name', 'id', Cols[0].Name);
  AssertEquals('oid', PgsqlOidInt4, Cols[0].TypeOid);
  AssertEquals('binary', 1, Cols[0].Format);
end;

procedure TG0ScaffoldTests.TestCommandTagParse;
var
  Tag: TPgsqlCommandResult;
begin
  Tag := PgsqlParseCommandTag('SELECT 1' + #0);
  AssertEquals('select tag', 'SELECT 1', Tag.Tag);
  AssertEquals('select rows', Int64(1), Tag.Rows);
  Tag := PgsqlParseCommandTag('DELETE 3' + #0);
  AssertEquals('delete rows', Int64(3), Tag.Rows);
  Tag := PgsqlParseCommandTag('INSERT 0 5' + #0);
  AssertEquals('insert tag', 'INSERT 0 5', Tag.Tag);
  AssertEquals('insert rows', Int64(5), Tag.Rows);
  Tag := PgsqlParseCommandTag('BEGIN' + #0);
  AssertEquals('unknown rows', Int64(-1), Tag.Rows);
end;

procedure TG0ScaffoldTests.TestNoticeDecode;
var
  W: TPgsqlWriter;
  N: TPgsqlNotice;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(83); W.WriteCString('FATAL');
    W.WriteByte(67); W.WriteCString('28P01');
    W.WriteByte(77); W.WriteCString('password authentication failed');
    W.WriteByte(0);
    N := PgsqlDecodeNotice(W.ToBytes());
  finally
    W.Free();
  end;
  AssertEquals('severity', 'FATAL', N.Severity);
  AssertEquals('sqlstate', '28P01', N.SqlState);
  AssertEquals('message', 'password authentication failed', N.Message);
end;

procedure TG0ScaffoldTests.TestCodecRegistryUnknown;
var
  Reg: TPgsqlCodecRegistry;
  Found: IPgsqlCodec;
begin
  Reg := TPgsqlCodecRegistry.Create();
  try
    AssertEquals('empty', 0, Reg.Count);
    Found := Reg.Find(99999, fmtBinary);
    AssertEquals('unknown oid', True, Found = nil);
    AssertEquals('known name', 'int4', PgsqlOidName(PgsqlOidInt4));
    AssertEquals('unknown name', '', PgsqlOidName(99999));
  finally
    Reg.Free();
  end;
end;

procedure TG0ScaffoldTests.TestDeadlineHelpers;
var
  Clock: TFakeClock;
begin
  AssertEquals('no deadline never expires', False, PgsqlExpired(PgsqlNoDeadline, 999999));
  AssertEquals('before', False, PgsqlExpired(1000, 999));
  AssertEquals('at', True, PgsqlExpired(1000, 1000));
  AssertEquals('timeout none', PgsqlNoDeadline, PgsqlDeadlineFromTimeout(500, -1));
  AssertEquals('timeout sum', Int64(1500), PgsqlDeadlineFromTimeout(500, 1000));
  Clock := TFakeClock.Create(0);
  try
    Clock.Advance(750);
    AssertEquals('fake now', Int64(750), Clock.NowMs());
    AssertEquals('fake expired', True, PgsqlExpired(500, Clock.NowMs()));
  finally
    Clock.Free();
  end;
end;

procedure TG0ScaffoldTests.TestConnectorScaffold;
var
  C: TPgsqlConnector;
  P: TPgsqlConnectionParams;
begin
  { G7 wires Connect through TPgsqlConnection: parameter validation is
    deterministic (no I/O), dial failures surface typed transport errors.
    Port 1 on loopback is refused exactly like the G2 dial tests use. }
  P := PgsqlDefaultParams('postgres', 'postgres');
  AssertEquals('default port', PgsqlDefaultPort, P.Port);
  P.Host := '';
  C := TPgsqlConnector.Create(P);
  try
    AssertEquals('starts disconnected', False, C.Connected);
    AssertRaises('empty host raises', 'EPgsqlConnectionError',
      procedure
      begin
        C.Connect();
      end);
    AssertEquals('still disconnected', False, C.Connected);
    C.Disconnect();
    AssertEquals('disconnect idempotent', False, C.Connected);
  finally
    C.Free();
  end;
  P := PgsqlDefaultParams('postgres', 'postgres');
  P.Host := '127.0.0.1';
  P.Port := 1;
  C := TPgsqlConnector.Create(P);
  try
    AssertRaises('refused raises', 'EPgsqlTransportError',
      procedure
      begin
        C.Connect();
      end);
  finally
    C.Free();
  end;
end;

initialization
  RegisterTest(TG0ScaffoldTests);

end.
