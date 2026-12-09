{ PostgreSQL wire driver — G1 wire tests (Pgsql.Wire).

  Golden bytes for SSLRequest, StartupMessage, Parse/Bind, NULL vs
  zero-length DataRow values and ReadyForQuery; split-at-every-byte intake
  over partial or coalesced packets with deterministic errors on
  truncation, impossible lengths and unsupported tags; incremental
  field-body streaming for a single large Bind/DataRow value. }

unit Pgsql.Test.Wire;

interface

uses
  SysUtils, StrUtils,
  blaise.testing,
  Pgsql.Proto.IO,
  Pgsql.Proto.Messages,
  Pgsql.Proto.Wire,
  Pgsql.Proto.Results,
  Pgsql.Proto.Startup;

type
  TWireTests = class(TTestCase)
  published
    procedure TestSslRequestGolden;
    procedure TestStartupMessageGolden;
    procedure TestCancelRequestRoundTrip;
    procedure TestParseGolden;
    procedure TestBindGolden;
    procedure TestDataRowGoldenNullVsEmpty;
    procedure TestReadyForQueryGolden;
    procedure TestSplitAtEveryByte;
    procedure TestCoalescedFrames;
    procedure TestTruncatedWaits;
    procedure TestBadLengthRaisesAndRewinds;
    procedure TestUnsupportedTagRaisesAndRewinds;
    procedure TestFrontendTake;
    procedure TestLargeFieldStreaming;
    procedure TestFieldCapRefusedBeforeAllocation;
    procedure TestTagRegistry;
  end;

implementation

function ExpectedSslRequest: string;
var
  SB: TStringBuilder;
begin
  { 00 00 00 08 04 D2 16 2F. Byte 210 needs AppendByte: #210 would encode
    U+00D2 as UTF-8 instead of the raw byte. }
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

procedure TWireTests.TestSslRequestGolden;
begin
  AssertEquals('ssl request', ExpectedSslRequest(), PgsqlBuildSslRequest());
end;

procedure TWireTests.TestStartupMessageGolden;
var
  Golden: string;
begin
  { Length 41, protocol 3.0 (00 03 00 00), user/database pairs, NUL end.
    Every byte is ASCII so a literal golden is exact. }
  Golden := #0#0#0#41 + #0#3#0#0 + 'user' + #0 + 'postgres' + #0 +
    'database' + #0 + 'postgres' + #0 + #0;
  AssertEquals('startup golden',
    Golden, PgsqlBuildStartupMessage('postgres', 'postgres'));
end;

procedure TWireTests.TestCancelRequestRoundTrip;
var
  R: TPgsqlReader;
  Total, Code, Pid, Secret: Int;
begin
  R := TPgsqlReader.Create();
  try
    R.Feed(PgsqlBuildCancelRequest(1234, 5678));
    if not R.TryReadInt32BE(Total) then Fail('cancel length');
    AssertEquals('cancel total', 16, Total);
    if not R.TryReadInt32BE(Code) then Fail('cancel code');
    AssertEquals('cancel magic', PgsqlCancelRequestCode, Code);
    if not R.TryReadInt32BE(Pid) then Fail('cancel pid');
    AssertEquals('cancel pid', 1234, Pid);
    if not R.TryReadInt32BE(Secret) then Fail('cancel secret');
    AssertEquals('cancel secret', 5678, Secret);
    AssertEquals('drained', True, R.AtEnd());
  finally
    R.Free();
  end;
end;

procedure TWireTests.TestParseGolden;
var
  Golden: string;
  R: TPgsqlReader;
  Tag: Byte;
  Len: Int;
  Name, Query: string;
  Count: Int;
  Oid: Int;
begin
  { Parse('', 'SELECT $1', [23]): body 17 bytes, frame 21. }
  Golden := 'P' + #0#0#0#21 + #0 + 'SELECT $1' + #0 + #0#1 + #0#0#0#23;
  AssertEquals('parse golden', Golden,
    PgsqlBuildParse('', 'SELECT $1', [23]));
  R := TPgsqlReader.Create();
  try
    R.Feed(Golden);
    if not R.TryReadByte(Tag) then Fail('tag');
    AssertEquals('tag P', 80, Int32(Tag));
    if not R.TryReadInt32BE(Len) then Fail('len');
    AssertEquals('len', 21, Len);
    if not R.TryReadCString(Name) then Fail('name');
    AssertEquals('name', '', Name);
    if not R.TryReadCString(Query) then Fail('query');
    AssertEquals('query', 'SELECT $1', Query);
    if not R.TryReadInt16BE(Count) then Fail('count');
    AssertEquals('one oid', 1, Count);
    if not R.TryReadInt32BE(Oid) then Fail('oid');
    AssertEquals('int4', 23, Oid);
  finally
    R.Free();
  end;
end;

procedure TWireTests.TestBindGolden;
var
  Golden: string;
begin
  { Bind('', stmt, [1], ['AB'], [1]): body 18 bytes, frame 22. }
  Golden := 'B' + #0#0#0#22 + #0 + #0 + #0#1 + #0#1 + #0#1 +
    #0#0#0#2 + 'AB' + #0#1 + #0#1;
  AssertEquals('bind golden', Golden, PgsqlBuildBind('', '',
    [1], [PgsqlBytesValue('AB')], [1]));
end;

procedure TWireTests.TestDataRowGoldenNullVsEmpty;
var
  Golden: string;
  R: TPgsqlReader;
  Len: Int;
begin
  { DataRow(['', 'A']): count 2, len 0, len 1 + 'A'. }
  Golden := 'D' + #0#0#0#15 + #0#2 + #0#0#0#0 + #0#0#0#1 + 'A';
  AssertEquals('datarow golden', Golden, PgsqlBuildDataRow(
    [PgsqlBytesValue(''), PgsqlBytesValue('A')]));
  { NULL (-1) is only the marker — an empty value stays length 0.
    (The marker bytes are 0xFF, which cannot be written as #255 literals:
    non-ASCII escapes encode UTF-8. Decoded structurally instead.) }
  R := TPgsqlReader.Create();
  try
    R.Feed(PgsqlEncodeNullField());
    if not R.TryReadInt32BE(Len) then Fail('null marker');
    AssertEquals('null is -1', -1, Len);
  finally
    R.Free();
  end;
end;

procedure TWireTests.TestReadyForQueryGolden;
begin
  AssertEquals('ready idle', 'Z' + #0#0#0#5 + 'I',
    PgsqlBuildReadyForQuery(PgsqlReadyIdle));
  AssertEquals('decode idle', PgsqlReadyIdle,
    PgsqlDecodeReadyStatus('I'));
  AssertEquals('decode failed', PgsqlReadyFailed,
    PgsqlDecodeReadyStatus('E'));
  AssertRaises('bad status builds', 'EPgsqlFrameError',
    procedure
    begin
      PgsqlBuildReadyForQuery(81);
    end);
  AssertRaises('bad status decodes', 'EPgsqlFrameError',
    procedure
    begin
      PgsqlDecodeReadyStatus('Q');
    end);
end;

function BackendSequence: string;
begin
  Result := PgsqlEncodeTaggedFrame(49, '') +
    PgsqlEncodeTaggedFrame(50, '') +
    PgsqlBuildDataRow([PgsqlBytesValue('hi')]) +
    PgsqlEncodeTaggedFrame(67, 'SELECT 1' + #0) +
    PgsqlBuildReadyForQuery(PgsqlReadyIdle);
end;

procedure TWireTests.TestSplitAtEveryByte;
var
  Script, Chunk: string;
  R: TPgsqlReader;
  M: TPgsqlOwnedMessage;
  Tags: string;
  Cells: TPgsqlRowCells;
  I: Int;
begin
  Script := BackendSequence();
  R := TPgsqlReader.Create();
  try
    Tags := '';
    I := 0;
    while I < Length(Script) do
    begin
      R.Feed(PgsqlSlice(Script, I, 1));
      while PgsqlTakeBackendFrame(R, M) do
      try
        Tags := Tags + Chr(M.Tag);
        if M.Tag = 68 then
        begin
          Cells := PgsqlDecodeDataRow(M.Payload, 1);
          AssertEquals('one cell', 1, Length(Cells));
          AssertEquals('cell present', False, Cells[0].IsNull);
          AssertEquals('row body', 'hi', Cells[0].Data);
        end;
      finally
        M.Free();
      end;
      I := I + 1;
    end;
    AssertEquals('frame order', '12D' + 'CZ', Tags);
    AssertEquals('drained', True, R.AtEnd());
  finally
    R.Free();
  end;
end;

procedure TWireTests.TestCoalescedFrames;
var
  R: TPgsqlReader;
  M: TPgsqlOwnedMessage;
  Count: Int;
begin
  R := TPgsqlReader.Create();
  try
    R.Feed(BackendSequence());
    Count := 0;
    while PgsqlTakeBackendFrame(R, M) do
    try
      Count := Count + 1;
    finally
      M.Free();
    end;
    AssertEquals('five frames', 5, Count);
    AssertEquals('drained', True, R.AtEnd());
    AssertEquals('nothing more', False, PgsqlTakeBackendFrame(R, M));
  finally
    R.Free();
  end;
end;

procedure TWireTests.TestTruncatedWaits;
var
  R: TPgsqlReader;
  M: TPgsqlOwnedMessage;
  Full: string;
begin
  Full := PgsqlBuildReadyForQuery(PgsqlReadyIdle);
  R := TPgsqlReader.Create();
  try
    R.Feed(PgsqlSlice(Full, 0, 3));
    AssertEquals('tag only waits', False, PgsqlTakeBackendFrame(R, M));
    R.Feed(PgsqlSlice(Full, 3, 2));
    AssertEquals('length only waits', False, PgsqlTakeBackendFrame(R, M));
    R.Feed(PgsqlSlice(Full, 5, Length(Full) - 5));
    AssertEquals('complete takes', True, PgsqlTakeBackendFrame(R, M));
    try
      AssertEquals('tag', 90, Int32(M.Tag));
    finally
      M.Free();
    end;
  finally
    R.Free();
  end;
end;

procedure TWireTests.TestBadLengthRaisesAndRewinds;
var
  R: TPgsqlReader;
  M: TPgsqlOwnedMessage;
  W: TPgsqlWriter;
begin
  R := TPgsqlReader.Create();
  try
    R.Feed('Z' + #0#0#0#2 + 'xx');
    AssertRaises('impossible length', 'EPgsqlFrameError',
      procedure
      begin
        PgsqlTakeBackendFrame(R, M);
      end);
    AssertEquals('rewound', 7, R.Buffered());
  finally
    R.Free();
  end;
  R := TPgsqlReader.Create();
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(90);
    W.WriteInt32BE(2147483647);
    W.WriteBytes('xx');
    R.Feed(W.ToBytes());
  finally
    W.Free();
  end;
  try
    AssertRaises('huge length', 'EPgsqlFrameError',
      procedure
      begin
        PgsqlTakeBackendFrame(R, M);
      end);
    AssertEquals('huge rewound', 7, R.Buffered());
  finally
    R.Free();
  end;
end;

procedure TWireTests.TestUnsupportedTagRaisesAndRewinds;
var
  R: TPgsqlReader;
  M: TPgsqlOwnedMessage;
begin
  R := TPgsqlReader.Create();
  try
    R.Feed('X' + #0#0#0#4);
    AssertRaises('unknown backend tag', 'EPgsqlFrameError',
      procedure
      begin
        PgsqlTakeBackendFrame(R, M);
      end);
    AssertEquals('bytes kept', 5, R.Buffered());
    AssertEquals('no tag name', '', PgsqlBackendTagName(88));
    R.Feed('Q' + #0#0#0#5 + 'x');
    AssertRaises('frontend tag rejected', 'EPgsqlFrameError',
      procedure
      begin
        PgsqlTakeBackendFrame(R, M);
      end);
  finally
    R.Free();
  end;
end;

procedure TWireTests.TestFrontendTake;
var
  R: TPgsqlReader;
  M: TPgsqlOwnedMessage;
  Full: string;
begin
  Full := PgsqlBuildSimpleQuery('SELECT 1');
  R := TPgsqlReader.Create();
  try
    R.Feed(PgsqlSlice(Full, 0, 4));
    AssertEquals('partial waits', False, PgsqlTakeFrontendFrame(R, M));
    R.Feed(PgsqlSlice(Full, 4, Length(Full) - 4));
    AssertEquals('complete takes', True, PgsqlTakeFrontendFrame(R, M));
    try
      AssertEquals('tag Q', 81, Int32(M.Tag));
      AssertEquals('query body', 'SELECT 1' + #0, M.Payload);
    finally
      M.Free();
    end;
    R.Feed('Z' + #0#0#0#5 + 'I');
    AssertRaises('backend tag rejected', 'EPgsqlFrameError',
      procedure
      begin
        PgsqlTakeFrontendFrame(R, M);
      end);
  finally
    R.Free();
  end;
end;

function BigPattern(ACount: Int): string;
var
  S: string;
begin
  S := 'abcdefgh';
  while Length(S) < ACount do
    S := S + S;
  Result := PgsqlSlice(S, 0, ACount);
end;

procedure TWireTests.TestLargeFieldStreaming;
var
  Big, FieldBytes, OneShot, Full, Body, Piece, Rebuilt: string;
  F: TPgsqlChunkedField;
  C: TPgsqlDataRowCursor;
  IsNull: Boolean;
  Len, Off: Int;
begin
  Big := BigPattern(200000);
  F := TPgsqlChunkedField.Create();
  try
    Off := 0;
    while Off < Length(Big) do
    begin
      if Off + 7000 <= Length(Big) then
        Piece := PgsqlSlice(Big, Off, 7000)
      else
        Piece := PgsqlSlice(Big, Off, Length(Big) - Off);
      F.AddChunk(Piece);
      Off := Off + Length(Piece);
    end;
    AssertEquals('tracked', 200000, F.TotalBytes);
    FieldBytes := F.Finish();
  finally
    F.Free();
  end;
  OneShot := PgsqlEncodeFieldValue(PgsqlBytesValue(Big));
  AssertEquals('chunked equals one-shot', OneShot, FieldBytes);
  Full := PgsqlBuildDataRow(
    [PgsqlBytesValue(Big), PgsqlNullValue(), PgsqlBytesValue('')]);
  Body := PgsqlSlice(Full, 5, Length(Full) - 5);
  C := TPgsqlDataRowCursor.Create(3);
  try
    Off := 0;
    Rebuilt := '';
    while Off < Length(Body) do
    begin
      if Off + 7 <= Length(Body) then
        Piece := PgsqlSlice(Body, Off, 7)
      else
        Piece := PgsqlSlice(Body, Off, Length(Body) - Off);
      C.Feed(Piece);
      Off := Off + Length(Piece);
      while C.TryNextCell(IsNull, Len) do
      begin
        if IsNull then
        begin
          AssertEquals('null marker', -1, Len);
          Continue;
        end;
        if Len = 200000 then
          AssertEquals('big length', 200000, Len)
        else
          AssertEquals('empty length', 0, Len);
      end;
      while C.TryTakeFieldChunk(1000, Piece) do
        Rebuilt := Rebuilt + Piece;
    end;
    while C.TryNextCell(IsNull, Len) do
    begin
      if not IsNull then
        while C.TryTakeFieldChunk(1000, Piece) do
          Rebuilt := Rebuilt + Piece;
    end;
    while C.TryTakeFieldChunk(1000, Piece) do
      Rebuilt := Rebuilt + Piece;
    AssertEquals('cells seen', 3, C.CellsSeen());
    AssertEquals('row complete', True, C.RowComplete());
    AssertEquals('big value intact', Big, Rebuilt);
  finally
    C.Free();
  end;
end;

procedure TWireTests.TestFieldCapRefusedBeforeAllocation;
var
  C: TPgsqlDataRowCursor;
  W: TPgsqlWriter;
  IsNull: Boolean;
  Len: Int;
  F: TPgsqlChunkedField;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(1);
    W.WriteInt32BE(PgsqlMaxFieldBytes + 1);
    C := TPgsqlDataRowCursor.Create(1);
    try
      C.Feed(W.ToBytes());
      AssertRaises('over-cap cell', 'EPgsqlFrameError',
        procedure
        begin
          C.TryNextCell(IsNull, Len);
        end);
    finally
      C.Free();
    end;
  finally
    W.Free();
  end;
  C := TPgsqlDataRowCursor.Create(1);
  try
    C.Feed(#0#2);
    AssertRaises('count mismatch', 'EPgsqlFrameError',
      procedure
      begin
        C.TryNextCell(IsNull, Len);
      end);
  finally
    C.Free();
  end;
  F := TPgsqlChunkedField.Create();
  try
    AssertRaises('chunked cap', 'EPgsqlFrameError',
      procedure
      begin
        F.AddChunk(BigPattern(PgsqlMaxFieldBytes + 1));
      end);
  finally
    F.Free();
  end;
end;

procedure TWireTests.TestTagRegistry;
begin
  AssertEquals('datarow known', True, PgsqlIsBackendTag(PgsqlTagDataRow));
  AssertEquals('ready known', True, PgsqlIsBackendTag(PgsqlTagReadyForQuery));
  AssertEquals('auth known', True, PgsqlIsBackendTag(PgsqlTagAuthentication));
  AssertEquals('query unknown backend', False, PgsqlIsBackendTag(81));
  AssertEquals('x unknown backend', False, PgsqlIsBackendTag(88));
  AssertEquals('bind known frontend', True, PgsqlIsFrontendTag(PgsqlTagBind));
  AssertEquals('ready unknown frontend', False,
    PgsqlIsFrontendTag(PgsqlTagReadyForQuery));
  AssertEquals('name', 'DataRow', PgsqlBackendTagName(PgsqlTagDataRow));
end;

initialization
  RegisterTest(TWireTests);

end.
