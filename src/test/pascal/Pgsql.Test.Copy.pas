{ PostgreSQL wire driver — G12 COPY FROM STDIN tests (Pgsql.Copy).

  Scripted-transcript coverage (no live server): CopyInResponse golden
  decoding and rejection, the caller-SQL gate (transaction control,
  multi-command, markers, direction and shape), Query submission with
  busy enforcement, exact two-chunk streaming, empty-chunk skipping,
  bounded large-chunk splitting, CopyFail abort with drain and reuse,
  server refusal before CopyInResponse, mid-stream errors, wrong
  directions and order violations (all invalidating), stale generation,
  inert owner cancel, notice retention, and the native-handle lease
  (stale after close, write-after-finish, busy-at-driver-level).

  The live lane runs the card acceptance against PostgreSQL 18 when
  BLAISE_PGSQL_LIVE=1 (same variables as the G7 live test): two text
  chunks commit with row count and readable data, a failed source
  aborts with CopyFail and the session rolls back and reuses, a
  lock-blocked COPY is cancelled server-side with 57014 and the same
  session copies again, and a retained handle fails after close without
  touching a later borrower. }

unit Pgsql.Test.Copy;

interface

uses
  SysUtils, Async.Fibers,
  blaise.testing,
  Sql.Client, Sql.Core, Sql.Driver, Sql.Types,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Oids,
  Pgsql.Proto.Results, Pgsql.Proto.Startup, Pgsql.Proto.Transport,
  Pgsql.Proto.Wire, Pgsql.Copy, Pgsql.Cancel, Pgsql.Connection,
  Pgsql.Placeholders, Pgsql.Session, Pgsql.Startup, Pgsql.Transactions,
  Pgsql.Test.Harness, Pgsql.Transport,
  Sql.Pgsql;

type
  TCopyTests = class(TTestCase)
  published
    procedure TestDecodeCopyInGolden;
    procedure TestDecodeCopyInRejects;
    procedure TestGateRejects;
    procedure TestGateRejectsParams;
    procedure TestGateAccepts;
    procedure TestBeginSendsQueryAndHoldsBusy;
    procedure TestStreamTwoChunks;
    procedure TestAbortEmptyReason;
    procedure TestEmptyChunkSkipped;
    procedure TestLargeChunkSplit;
    procedure TestCopyFailAbortAndReuse;
    procedure TestServerRefusesCopy;
    procedure TestMidStreamError;
    procedure TestWrongDirectionInvalidates;
    procedure TestCommandBeforeDoneInvalidates;
    procedure TestReadyWithoutCompletionInvalidates;
    procedure TestPumpNotices;
    procedure TestStaleGeneration;
    procedure TestRequestCancelInert;
    procedure TestDriverCopyRoundTrip;
    procedure TestDriverGateFailsClean;
    procedure TestDriverStaleAfterClose;
    procedure TestDriverWriteAfterFinish;
    procedure TestDriverBusyCopy;
    procedure TestLiveCopyTwoChunksCommit;
    procedure TestLiveCopyFailRollbackReuse;
    procedure TestLiveCopyCancelLockBlocked;
    procedure TestLiveCopyStaleAfterClose;
  end;

implementation

{ --- scripted backend frames (test-local scaffolding) --- }

function NoOids: array of Int;
begin
  SetLength(Result, 0);
end;

function TrustScript: string;
begin
  Result := PgsqlBuildAuthenticationOk() +
    PgsqlBuildParameterStatus('client_encoding', 'UTF8') +
    PgsqlBuildParameterStatus('server_version', '18.0') +
    PgsqlBuildBackendKeyData(1234, 5678) +
    PgsqlBuildReadyForQuery(PgsqlReadyIdle);
end;

function SCopyIn(AFormat: Int; ACount, F0, F1: Int): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(Byte(AFormat));
    W.WriteInt16BE(ACount);
    if ACount > 0 then
      W.WriteInt16BE(F0);
    if ACount > 1 then
      W.WriteInt16BE(F1);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagCopyInResponse, W.ToBytes());
  finally
    W.Free();
  end;
end;

function SCopyInText2: string;
begin
  Result := SCopyIn(0, 2, 0, 0);
end;

function SCommand(const ATag: string): string;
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

function SError(const ASqlState, AMessage: string): string;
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

function SNotice: string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(PgsqlNoticeSeverity);
    W.WriteCString('NOTICE');
    W.WriteByte(PgsqlNoticeCode);
    W.WriteCString('00000');
    W.WriteByte(PgsqlNoticeMessage);
    W.WriteCString('hi');
    W.WriteByte(0);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagNoticeResponse, W.ToBytes());
  finally
    W.Free();
  end;
end;

function SReady(AStatus: Byte): string;
begin
  Result := PgsqlBuildReadyForQuery(AStatus);
end;

function ScriptParams: TPgsqlConnectionParams;
begin
  Result := PgsqlDefaultParams('u', 'd');
  Result.Host := '127.0.0.1';
  Result.Port := 55432;
  Result.ConnectTimeoutMs := 5000;
end;

function OpenScripted(const AScript: string; AChunk: Int;
  out S: TPgsqlSession; out T: TScriptedTransport;
  out Clock: TFakeClock): Boolean;
begin
  T := TScriptedTransport.Create(AScript, AChunk);
  Clock := TFakeClock.Create(1000);
  S := TPgsqlSession.Create(ScriptParams(), Clock);
  S.ConnectOver(T);
  Result := S.IsOpen();
end;

{ Count frontend frames of one tag in a wire tail (the caller slices
  off the startup handshake first, so every frame here is tagged). }
function CountTag(const AOutbox: string; ATag: Byte): Int;
var
  R: TPgsqlReader;
  Tag: Byte;
  Len, I: Int;
  Skip: string;
begin
  Result := 0;
  R := TPgsqlReader.Create();
  try
    R.Feed(AOutbox);
    while not R.AtEnd() do
    begin
      if not R.TryReadByte(Tag) then
        Exit;
      if not R.TryReadInt32BE(Len) then
        Exit;
      if Tag = ATag then
        Result := Result + 1;
      I := 0;
      while I < Len - 4 do
      begin
        if not R.TryReadBytes(1, Skip) then
          Exit;
        I := I + 1;
      end;
    end;
  finally
    R.Free();
  end;
end;

function OutboxTail(const AOutbox: string; AFrom: Int): string;
begin
  Result := PgsqlSlice(AOutbox, AFrom, Length(AOutbox) - AFrom);
end;

const
  CopySql = 'COPY g12copy (a, b) FROM STDIN';

{ --- CopyInResponse decoding --- }

function SCopyInText2Payload: string;
var
  R: TPgsqlReader;
  Msg: TPgsqlOwnedMessage;
begin
  R := TPgsqlReader.Create();
  try
    R.Feed(SCopyInText2());
    if not PgsqlTakeBackendFrame(R, Msg) then
      raise EPgsqlCopyError.Create('test: scripted CopyIn vanished');
    try
      Result := Msg.Payload;
    finally
      Msg.Free();
    end;
  finally
    R.Free();
  end;
end;

procedure TCopyTests.TestDecodeCopyInGolden;
var
  F: TPgsqlCopyFormat;
  W: TPgsqlWriter;
  Payload: string;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(1);
    W.WriteInt16BE(2);
    W.WriteInt16BE(0);
    W.WriteInt16BE(1);
    Payload := W.ToBytes();
  finally
    W.Free();
  end;
  F := PgsqlDecodeCopyInResponse(Payload);
  AssertEquals('binary overall', 1, F.OverallFormat);
  AssertEquals('two columns', 2, Length(F.ColumnFormats));
  AssertEquals('first text', 0, F.ColumnFormats[0]);
  AssertEquals('second binary', 1, F.ColumnFormats[1]);
  F := PgsqlDecodeCopyInResponse(SCopyInText2Payload());
  AssertEquals('text overall', 0, F.OverallFormat);
  AssertEquals('text cols', 2, Length(F.ColumnFormats));
end;

procedure TCopyTests.TestDecodeCopyInRejects;
var
  W: TPgsqlWriter;
  BadFormat, Truncated, BadCount: string;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(7);
    W.WriteInt16BE(0);
    BadFormat := W.ToBytes();
  finally
    W.Free();
  end;
  AssertRaises('bad format', 'EPgsqlCopyError',
    procedure
    var
      F: TPgsqlCopyFormat;
    begin
      F := PgsqlDecodeCopyInResponse(BadFormat);
    end);
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(0);
    Truncated := W.ToBytes();
  finally
    W.Free();
  end;
  AssertRaises('truncated', 'EPgsqlCopyError',
    procedure
    var
      F: TPgsqlCopyFormat;
    begin
      F := PgsqlDecodeCopyInResponse(Truncated);
    end);
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(0);
    W.WriteInt16BE(1);
    W.WriteInt16BE(7);
    BadCount := W.ToBytes();
  finally
    W.Free();
  end;
  AssertRaises('bad column format', 'EPgsqlCopyError',
    procedure
    var
      F: TPgsqlCopyFormat;
    begin
      F := PgsqlDecodeCopyInResponse(BadCount);
    end);
  AssertRaises('empty', 'EPgsqlCopyError',
    procedure
    var
      F: TPgsqlCopyFormat;
    begin
      F := PgsqlDecodeCopyInResponse('');
    end);
end;

{ --- caller-SQL gate --- }

procedure TCopyTests.TestGateRejects;
begin
  AssertRaises('begin', 'EPgsqlTxError',
    procedure
    begin
      PgsqlCheckCopySql('BEGIN');
    end);
  AssertRaises('multi', 'EPgsqlTxError',
    procedure
    begin
      PgsqlCheckCopySql('COPY t (a) FROM STDIN; SELECT 1');
    end);
  AssertRaises('empty', 'EPgsqlTxError',
    procedure
    begin
      PgsqlCheckCopySql('-- nothing here');
    end);
  AssertRaises('select', 'EPgsqlCopyError',
    procedure
    begin
      PgsqlCheckCopySql('SELECT 1');
    end);
  AssertRaises('copy to', 'EPgsqlCopyError',
    procedure
    begin
      PgsqlCheckCopySql('COPY t (a) TO STDOUT');
    end);
  AssertRaises('query to', 'EPgsqlCopyError',
    procedure
    begin
      PgsqlCheckCopySql('COPY (SELECT x FROM stdin) TO STDOUT');
    end);
  AssertRaises('copy file', 'EPgsqlCopyError',
    procedure
    begin
      PgsqlCheckCopySql('COPY t (a) FROM ''/tmp/x.csv''');
    end);
  AssertRaises('named marker', 'EPgsqlCopyError',
    procedure
    begin
      PgsqlCheckCopySql('COPY t (a) FROM STDIN WHERE a = :x');
    end);
end;

procedure TCopyTests.TestGateRejectsParams;
begin
  { Markers in binding positions are rejected, never kept. }
  AssertRaises('positional marker', 'EPgsqlCopyError',
    procedure
    begin
      PgsqlCheckCopySql('COPY t (a) FROM STDIN WHERE a = $1');
    end);
end;

procedure TCopyTests.TestGateAccepts;
begin
  { Plain FROM STDIN passes, including an inline comment naming the
    other direction (comments never classify) and binary format. }
  PgsqlCheckCopySql(CopySql);
  AssertEquals('plain passes', True, True);
  PgsqlCheckCopySql('COPY t (a) FROM STDIN -- to stdout one day');
  AssertEquals('comment passes', True, True);
  PgsqlCheckCopySql('copy t(a,b) from stdin with (format binary)');
  AssertEquals('binary passes', True, True);
end;

{ --- streaming over a scripted session --- }

procedure TCopyTests.TestBeginSendsQueryAndHoldsBusy;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  W1: TPgsqlCopyWriter;
  Script: string;
  Before: Int;
begin
  Script := TrustScript() + SCopyInText2() + SCommand('COPY 2') +
    SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 3, S, T, Clock));
  try
    Before := Length(T.Outbox);
    W1 := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
    try
      AssertEquals('one query', 1,
        CountTag(OutboxTail(T.Outbox, Before), PgsqlTagQuery));
      AssertEquals('busy', True, S.ExecutionActive());
      AssertRaises('second writer busy', 'EPgsqlConnectionError',
        procedure
        var
          W2: TPgsqlCopyWriter;
        begin
          W2 := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
          W2.Free();
        end);
      AssertEquals('no second query', 1,
        CountTag(OutboxTail(T.Outbox, Before), PgsqlTagQuery));
      W1.Finish(PgsqlNoDeadline);
      AssertEquals('tag rows', Int64(2), W1.Tag().Rows);
      AssertEquals('idle', True, S.ReadyStatus() = rsIdle);
      AssertEquals('released', False, S.ExecutionActive());
    finally
      W1.Free();
    end;
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCopyTests.TestStreamTwoChunks;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  W: TPgsqlCopyWriter;
  Script: string;
  Before: Int;
  Tail, Want: string;
  Gen: Int64;
begin
  Script := TrustScript() + SCopyInText2() + SCommand('COPY 2') +
    SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 1, S, T, Clock));
  try
    Gen := S.Generation();
    Before := Length(T.Outbox);
    W := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
    try
      AssertEquals('text format', 0, W.CopyFormat().OverallFormat);
      AssertEquals('two cols', 2, Length(W.CopyFormat().ColumnFormats));
      W.WriteChunk('1' + Chr(9) + 'hello' + Chr(10), PgsqlNoDeadline);
      W.WriteChunk('2' + Chr(9) + 'world' + Chr(10), PgsqlNoDeadline);
      W.Finish(PgsqlNoDeadline);
      AssertEquals('finished', True, W.IsFinished());
      AssertEquals('tag', 'COPY 2', W.Tag().Tag);
      AssertEquals('rows', Int64(2), W.Tag().Rows);
    finally
      W.Free();
    end;
    AssertEquals('same generation', Gen, S.Generation());
    Tail := OutboxTail(T.Outbox, Before);
    Want := PgsqlBuildSimpleQuery(CopySql) +
      PgsqlBuildCopyData('1' + Chr(9) + 'hello' + Chr(10)) +
      PgsqlBuildCopyData('2' + Chr(9) + 'world' + Chr(10)) +
      PgsqlBuildCopyDone();
    AssertEquals('exact wire', Want, Tail);
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCopyTests.TestEmptyChunkSkipped;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  W: TPgsqlCopyWriter;
  Script: string;
  Before: Int;
begin
  Script := TrustScript() + SCopyInText2() + SCommand('COPY 1') +
    SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 2, S, T, Clock));
  try
    Before := Length(T.Outbox);
    W := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
    try
      W.WriteChunk('', PgsqlNoDeadline);
      W.WriteChunk('1' + Chr(9) + 'x' + Chr(10), PgsqlNoDeadline);
      W.WriteChunk('', PgsqlNoDeadline);
      W.Finish(PgsqlNoDeadline);
      AssertEquals('rows', Int64(1), W.Tag().Rows);
    finally
      W.Free();
    end;
    AssertEquals('one data frame', 1,
      CountTag(OutboxTail(T.Outbox, Before), PgsqlTagCopyData));
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCopyTests.TestLargeChunkSplit;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  W: TPgsqlCopyWriter;
  Script: string;
  Before: Int;
  Big, Tail, Want: string;
  I: Int;
begin
  Big := '';
  I := 0;
  while I < 70000 do
  begin
    Big := Big + 'abcdefghij';
    I := I + 10;
  end;
  Script := TrustScript() + SCopyInText2() + SCommand('COPY 70000') +
    SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 5, S, T, Clock));
  try
    Before := Length(T.Outbox);
    W := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
    try
      W.WriteChunk(Big, PgsqlNoDeadline);
      W.Finish(PgsqlNoDeadline);
      AssertEquals('rows', Int64(70000), W.Tag().Rows);
    finally
      W.Free();
    end;
    AssertEquals('three frames', 3,
      CountTag(OutboxTail(T.Outbox, Before), PgsqlTagCopyData));
    Tail := OutboxTail(T.Outbox, Before);
    Want := PgsqlBuildSimpleQuery(CopySql) +
      PgsqlBuildCopyData(PgsqlSlice(Big, 0, 32768)) +
      PgsqlBuildCopyData(PgsqlSlice(Big, 32768, 32768)) +
      PgsqlBuildCopyData(PgsqlSlice(Big, 65536, 70000 - 65536)) +
      PgsqlBuildCopyDone();
    AssertEquals('bounded wire', Want, Tail);
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

{ --- abort, refusal and mid-stream errors --- }

procedure TCopyTests.TestCopyFailAbortAndReuse;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  W: TPgsqlCopyWriter;
  Script: string;
  Before: Int;
  Tail, Want: string;
  Gen: Int64;
  Raised: Boolean;
  Code: string;
begin
  Script := TrustScript() + SCopyInText2() +
    SError('22P04', 'bad copy data') + SReady(PgsqlReadyIdle) +
    SCopyInText2() + SCommand('COPY 1') + SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 2, S, T, Clock));
  try
    Gen := S.Generation();
    Before := Length(T.Outbox);
    W := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
    try
      W.WriteChunk('1' + Chr(9) + 'x' + Chr(10), PgsqlNoDeadline);
      Raised := False;
      Code := '';
      try
        W.AbortCopy('source failed', PgsqlNoDeadline);
      except
        on E: EPgsqlServerError do
        begin
          Raised := True;
          Code := E.SqlState;
        end;
      end;
      AssertEquals('abort raised', True, Raised);
      AssertEquals('state', '22P04', Code);
      AssertEquals('finished', True, W.IsFinished());
    finally
      W.Free();
    end;
    { A clean server failure keeps the session usable at the same
      generation: only the outcome status is recorded. }
    AssertEquals('still open', True, S.IsOpen());
    AssertEquals('same generation', Gen, S.Generation());
    Tail := OutboxTail(T.Outbox, Before);
    Want := PgsqlBuildSimpleQuery(CopySql) +
      PgsqlBuildCopyData('1' + Chr(9) + 'x' + Chr(10)) +
      PgsqlBuildCopyFail('source failed');
    AssertEquals('fail wire', Want, Tail);
    { The session retires nothing: a fresh COPY runs on it. }
    Before := Length(T.Outbox);
    W := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
    try
      W.WriteChunk('9' + Chr(9) + 'y' + Chr(10), PgsqlNoDeadline);
      W.Finish(PgsqlNoDeadline);
      AssertEquals('reused rows', Int64(1), W.Tag().Rows);
    finally
      W.Free();
    end;
    Tail := OutboxTail(T.Outbox, Before);
    Want := PgsqlBuildSimpleQuery(CopySql) +
      PgsqlBuildCopyData('9' + Chr(9) + 'y' + Chr(10)) +
      PgsqlBuildCopyDone();
    AssertEquals('reuse wire', Want, Tail);
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCopyTests.TestAbortEmptyReason;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  W: TPgsqlCopyWriter;
  Script: string;
begin
  Script := TrustScript() + SCopyInText2() + SCommand('COPY 0') +
    SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenScripted(Script, 2, S, T, Clock));
  try
    W := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
    try
      AssertRaises('empty reason', 'EPgsqlCopyError',
        procedure
        begin
          W.AbortCopy('', PgsqlNoDeadline);
        end);
      AssertEquals('still live', False, W.IsFinished());
      W.Finish(PgsqlNoDeadline);
      AssertEquals('rows', Int64(0), W.Tag().Rows);
    finally
      W.Free();
    end;
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCopyTests.TestServerRefusesCopy;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  W: TPgsqlCopyWriter;
  Raised: Boolean;
  Code: string;
  Gen: Int64;
begin
  AssertEquals('open', True, OpenScripted(TrustScript() +
    SError('42P01', 'no such table') + SReady(PgsqlReadyIdle),
    1, S, T, Clock));
  try
    Gen := S.Generation();
    Raised := False;
    Code := '';
    W := nil;
    try
      W := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
    except
      on E: EPgsqlServerError do
      begin
        Raised := True;
        Code := E.SqlState;
      end;
    end;
    if W <> nil then
      W.Free();
    AssertEquals('refusal raised', True, Raised);
    AssertEquals('state', '42P01', Code);
    AssertEquals('usable', True, S.IsOpen());
    AssertEquals('same generation', Gen, S.Generation());
    AssertEquals('op released', False, S.ExecutionActive());
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCopyTests.TestMidStreamError;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  W: TPgsqlCopyWriter;
  Raised: Boolean;
  Code: string;
begin
  AssertEquals('open', True, OpenScripted(TrustScript() + SCopyInText2() +
    SError('22P04', 'bad copy data') + SReady(PgsqlReadyFailed),
    2, S, T, Clock));
  try
    W := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
    try
      W.WriteChunk('junk', PgsqlNoDeadline);
      Raised := False;
      Code := '';
      try
        W.Finish(PgsqlNoDeadline);
      except
        on E: EPgsqlServerError do
        begin
          Raised := True;
          Code := E.SqlState;
        end;
      end;
      AssertEquals('finish raised', True, Raised);
      AssertEquals('state', '22P04', Code);
      AssertEquals('failed tx', True,
        S.ReadyStatus() = rsFailedTransaction);
    finally
      W.Free();
    end;
    AssertEquals('still open', True, S.IsOpen());
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

{ --- order and direction violations retire the session --- }

procedure TCopyTests.TestWrongDirectionInvalidates;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  W: TPgsqlCopyWriter;
  Gen: Int64;
begin
  { The server answers the COPY Query with CopyOutResponse: the wrong
    direction for a FROM STDIN writer. }
  AssertEquals('open', True, OpenScripted(TrustScript() +
    PgsqlEncodeTaggedFrame(PgsqlTagCopyOutResponse,
      Chr(0) + Chr(0) + Chr(1) + Chr(0)),
    1, S, T, Clock));
  try
    Gen := S.Generation();
    W := nil;
    try
      W := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
      AssertEquals('must raise', True, False);
    except
      on E: EPgsqlCopyError do
        AssertEquals('direction named', True, True);
    end;
    if W <> nil then
      W.Free();
    AssertEquals('retired', False, S.IsOpen());
    AssertEquals('bumped', Gen + 1, S.Generation());
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCopyTests.TestCommandBeforeDoneInvalidates;
var
  P: TPgsqlCopyPump;
  Raised: Boolean;
begin
  { CommandComplete before the client sent CopyDone is a protocol
    violation the writer can never produce (it marks the pump when it
    sends CopyDone), so this is proven at the pump level. }
  P := TPgsqlCopyPump.Create();
  try
    Raised := False;
    P.Feed(SCopyInText2() + SCommand('COPY 1'));
    AssertEquals('copyin step', True, P.Step());
    try
      P.Step();
    except
      on E: EPgsqlCopyError do
        Raised := True;
    end;
    AssertEquals('order enforced', True, Raised);
  finally
    P.Free();
  end;
  { Without any CopyInResponse the same frame is rejected earlier. }
  P := TPgsqlCopyPump.Create();
  try
    Raised := False;
    P.Feed(SCommand('COPY 1'));
    try
      P.Step();
    except
      on E: EPgsqlCopyError do
        Raised := True;
    end;
    AssertEquals('shape first', True, Raised);
  finally
    P.Free();
  end;
end;

procedure TCopyTests.TestReadyWithoutCompletionInvalidates;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  W: TPgsqlCopyWriter;
  Gen: Int64;
begin
  { ReadyForQuery with neither CopyInResponse nor a command: the pump
    cannot prove its position, so the session retires. }
  AssertEquals('open', True, OpenScripted(TrustScript() +
    SReady(PgsqlReadyIdle), 1, S, T, Clock));
  try
    Gen := S.Generation();
    W := nil;
    try
      W := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
      AssertEquals('must raise', True, False);
    except
      on E: EPgsqlCopyError do
        AssertEquals('completion required', True, True);
    end;
    if W <> nil then
      W.Free();
    AssertEquals('retired', False, S.IsOpen());
    AssertEquals('bumped', Gen + 1, S.Generation());
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCopyTests.TestPumpNotices;
var
  P: TPgsqlCopyPump;
begin
  { Notices ride along without disturbing the order checks. }
  P := TPgsqlCopyPump.Create();
  try
    P.Feed(SCopyInText2() + SNotice());
    AssertEquals('copy ready', True, P.Step());
    AssertEquals('notice step', True, P.Step());
    AssertEquals('not done', False, P.Done);
    P.NoteClientDone();
    P.Feed(SCommand('COPY 1') + SReady(PgsqlReadyIdle));
    AssertEquals('command step', True, P.Step());
    AssertEquals('ready step', True, P.Step());
    AssertEquals('done', True, P.Done);
    P.Check();
    AssertEquals('tag', 'COPY 1', P.Outcome.Tag.Tag);
    AssertEquals('rows', Int64(1), P.Outcome.Tag.Rows);
    AssertEquals('notice counted', 1, P.Outcome.NoticeTotal);
  finally
    P.Free();
  end;
  { A second CommandComplete is rejected while the pump is live. }
  P := TPgsqlCopyPump.Create();
  try
    P.Feed(SCopyInText2());
    AssertEquals('copyin step', True, P.Step());
    P.NoteClientDone();
    P.Feed(SCommand('COPY 1') + SCommand('COPY 1'));
    AssertEquals('first command', True, P.Step());
    AssertRaises('second command', 'EPgsqlCopyError',
      procedure
      begin
        P.Step();
      end);
  finally
    P.Free();
  end;
end;

procedure TCopyTests.TestStaleGeneration;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  W: TPgsqlCopyWriter;
begin
  AssertEquals('open', True, OpenScripted(TrustScript() + SCopyInText2(),
    2, S, T, Clock));
  try
    W := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
    try
      S.Invalidate();
      AssertRaises('stale write', 'EPgsqlCopyError',
        procedure
        begin
          W.WriteChunk('1' + Chr(10), PgsqlNoDeadline);
        end);
      AssertRaises('stale finish', 'EPgsqlCopyError',
        procedure
        begin
          W.Finish(PgsqlNoDeadline);
        end);
    finally
      W.Free();
    end;
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCopyTests.TestRequestCancelInert;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  W: TPgsqlCopyWriter;
begin
  AssertEquals('open', True, OpenScripted(TrustScript() + SCopyInText2() +
    SCommand('COPY 1') + SReady(PgsqlReadyIdle), 1, S, T, Clock));
  try
    W := TPgsqlCopyWriter.Create(S, CopySql, PgsqlNoDeadline);
    try
      { No parked reader: the owner cancel is inert and the copy
        still settles cleanly. }
      S.RequestCancel();
      AssertEquals('still open', True, S.IsOpen());
      W.WriteChunk('1' + Chr(10), PgsqlNoDeadline);
      W.Finish(PgsqlNoDeadline);
      AssertEquals('rows', Int64(1), W.Tag().Rows);
    finally
      W.Free();
    end;
  finally
    S.Free();
    Clock.Free();
    T.Free();
  end;
end;

{ --- native-handle lease behavior (scripted) --- }

function OpenNative(const AScript: string; AChunk: Int;
  out S: TPgsqlSession; out T: TScriptedTransport;
  out Clock: TFakeClock; out DS: TPgsqlDriverSession;
  out Conn: TPgConnection; out Native: TPgNativeCommands;
  out Before: Int): Boolean;
begin
  Result := OpenScripted(AScript, AChunk, S, T, Clock);
  if not Result then
    Exit;
  Before := Length(T.Outbox);
  DS := TPgsqlDriverSession.Create(S);
  S := nil;
  Conn := TPgConnection.Create(DS, ColonPrefix);
  Native := PgNativeCommands(Conn);
end;

procedure TCopyTests.TestDriverCopyRoundTrip;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Copy: TPgCopyIn;
  Res: TSqlCommandResult;
  Before: Int;
  Script: string;
begin
  Script := TrustScript() + SCopyInText2() + SCommand('COPY 2') +
    SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenNative(Script, 1, S, T, Clock, DS, Conn, Native, Before));
  try
    Copy := Native.BeginCopyIn(CopySql, SqlNoDeadline());
    try
      AssertEquals('handle live', False, Copy.IsFinished());
      Copy.WriteChunk('1' + Chr(9) + 'a' + Chr(10), SqlNoDeadline());
      Copy.WriteChunk('2' + Chr(9) + 'b' + Chr(10), SqlNoDeadline());
      Res := Copy.Finish(SqlNoDeadline());
      AssertEquals('counted', True, Res.HasRowsAffected);
      AssertEquals('two', Int64(2), Res.RowsAffected);
      AssertEquals('handle done', True, Copy.IsFinished());
      { A second Finish returns the stored tag without touching
        the wire. }
      Res := Copy.Finish(SqlNoDeadline());
      AssertEquals('idempotent', Int64(2), Res.RowsAffected);
    finally
      Copy.Free();
    end;
    AssertEquals('exact wire', PgsqlBuildSimpleQuery(CopySql) +
      PgsqlBuildCopyData('1' + Chr(9) + 'a' + Chr(10)) +
      PgsqlBuildCopyData('2' + Chr(9) + 'b' + Chr(10)) +
      PgsqlBuildCopyDone(), OutboxTail(T.Outbox, Before));
    AssertEquals('usable', True, DS.InnerSession.IsOpen());
  finally
    Native.Free();
    Conn.Free();
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCopyTests.TestDriverGateFailsClean;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Before: Int;
begin
  AssertEquals('open', True, OpenNative(TrustScript(), 1, S, T, Clock, DS, Conn, Native, Before));
  try
    AssertRaises('tx control', 'ESqlBindingError',
      procedure
      var
        C: TPgCopyIn;
      begin
        C := Native.BeginCopyIn('BEGIN', SqlNoDeadline());
        C.Free();
      end);
    AssertRaises('copy to', 'ESqlBindingError',
      procedure
      var
        C: TPgCopyIn;
      begin
        C := Native.BeginCopyIn('COPY t (a) TO STDOUT',
          SqlNoDeadline());
        C.Free();
      end);
    AssertEquals('nothing sent', Before, Length(T.Outbox));
    AssertEquals('usable', True, DS.InnerSession.IsOpen());
  finally
    Native.Free();
    Conn.Free();
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCopyTests.TestDriverStaleAfterClose;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Copy: TPgCopyIn;
  Before: Int;
  Script: string;
begin
  Script := TrustScript() + SCopyInText2() + SCommand('COPY 1') +
    SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenNative(Script, 1, S, T, Clock, DS, Conn, Native, Before));
  try
    Copy := Native.BeginCopyIn(CopySql, SqlNoDeadline());
    try
      Copy.WriteChunk('1' + Chr(9) + 'a' + Chr(10), SqlNoDeadline());
      Conn.Close();
      AssertRaises('stale write', 'ESqlStateError',
        procedure
        begin
          Copy.WriteChunk('late', SqlNoDeadline());
        end);
      AssertRaises('stale finish', 'ESqlStateError',
        procedure
        var
          R: TSqlCommandResult;
        begin
          R := Copy.Finish(SqlNoDeadline());
        end);
      AssertRaises('stale begin', 'ESqlStateError',
        procedure
        var
          C: TPgCopyIn;
        begin
          C := Native.BeginCopyIn(CopySql, SqlNoDeadline());
          C.Free();
        end);
    finally
      Copy.Free();
    end;
    { The retained handle failed before any byte: the outbox holds
      only the one Query plus its single CopyData. }
    AssertEquals('untouched', PgsqlBuildSimpleQuery(CopySql) +
      PgsqlBuildCopyData('1' + Chr(9) + 'a' + Chr(10)),
      OutboxTail(T.Outbox, Before));
  finally
    Native.Free();
    Conn.Free();
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCopyTests.TestDriverWriteAfterFinish;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Copy: TPgCopyIn;
  Before: Int;
  Script: string;
  Res: TSqlCommandResult;
begin
  Script := TrustScript() + SCopyInText2() + SCommand('COPY 1') +
    SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenNative(Script, 1, S, T, Clock, DS, Conn, Native, Before));
  try
    Copy := Native.BeginCopyIn(CopySql, SqlNoDeadline());
    try
      Copy.WriteChunk('1' + Chr(9) + 'a' + Chr(10), SqlNoDeadline());
      Res := Copy.Finish(SqlNoDeadline());
      AssertEquals('one', Int64(1), Res.RowsAffected);
      AssertRaises('write after finish', 'ESqlStateError',
        procedure
        begin
          Copy.WriteChunk('late', SqlNoDeadline());
        end);
    finally
      Copy.Free();
    end;
    AssertEquals('exact wire', PgsqlBuildSimpleQuery(CopySql) +
      PgsqlBuildCopyData('1' + Chr(9) + 'a' + Chr(10)) +
      PgsqlBuildCopyDone(), OutboxTail(T.Outbox, Before));
    AssertEquals('usable', True, DS.InnerSession.IsOpen());
  finally
    Native.Free();
    Conn.Free();
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

procedure TCopyTests.TestDriverBusyCopy;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  First: TPgCopyIn;
  Res: TSqlCommandResult;
  Before: Int;
  Script: string;
begin
  Script := TrustScript() + SCopyInText2() + SCommand('COPY 1') +
    SReady(PgsqlReadyIdle);
  AssertEquals('open', True, OpenNative(Script, 1, S, T, Clock, DS, Conn, Native, Before));
  try
    AssertEquals('handshake only', True, Before > 0);
    First := Native.BeginCopyIn(CopySql, SqlNoDeadline());
    try
      { The session op is held: a second COPY is rejected as busy
        (a state failure — the session cannot prove race-free reuse),
        and the first still settles cleanly. }
      AssertRaises('second copy busy', 'ESqlStateError',
        procedure
        var
          C: TPgCopyIn;
        begin
          C := Native.BeginCopyIn(CopySql, SqlNoDeadline());
          C.Free();
        end);
      First.WriteChunk('1' + Chr(9) + 'a' + Chr(10), SqlNoDeadline());
      Res := First.Finish(SqlNoDeadline());
      AssertEquals('one', Int64(1), Res.RowsAffected);
    finally
      First.Free();
    end;
  finally
    Native.Free();
    Conn.Free();
    if S <> nil then
      S.Free();
    Clock.Free();
    T.Free();
  end;
end;

{ --- live acceptance (BLAISE_PGSQL_LIVE=1, docker postgres:18) --- }

function LiveEnabled: Boolean;
begin
  Result := GetEnvironmentVariable('BLAISE_PGSQL_LIVE') <> '';
end;

function LiveValue(const AName, ADefault: string): string;
var
  V: string;
begin
  V := GetEnvironmentVariable(AName);
  if V = '' then
    Result := ADefault
  else
    Result := V;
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

function NoSqlParams: array of TSqlParam;
begin
  SetLength(Result, 0);
end;

procedure TCopyTests.TestLiveCopyTwoChunksCommit;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Copy: TPgCopyIn;
  Res: TSqlCommandResult;
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  V: Int64;
  SV: string;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      Res := Conn.Exec('CREATE TEMP TABLE g12copy (a int, b text)',
        NoSqlParams(), SqlNoDeadline());
      Native := PgNativeCommands(Conn);
      try
        Native.BeginTx(SqlNoDeadline());
        Copy := Native.BeginCopyIn(
          'COPY g12copy (a, b) FROM STDIN', SqlNoDeadline());
        try
          Copy.WriteChunk('1' + Chr(9) + 'hello' + Chr(10),
            SqlNoDeadline());
          Copy.WriteChunk('2' + Chr(9) + 'world' + Chr(10),
            SqlNoDeadline());
          Res := Copy.Finish(SqlNoDeadline());
          AssertEquals('counted', True, Res.HasRowsAffected);
          AssertEquals('two rows', Int64(2), Res.RowsAffected);
        finally
          Copy.Free();
        end;
        Native.CommitTx(SqlNoDeadline());
        AssertEquals('tx closed', False, Native.TxActive());
      finally
        Native.Free();
      end;
      RS := Conn.Query('SELECT a, b FROM g12copy ORDER BY a',
        NoSqlParams(), SqlNoDeadline());
      try
        E := RS.GetEnumerator();
        try
          AssertEquals('row 1', True, E.MoveNext());
          R := E.GetCurrent();
          AssertEquals('read a1', True, R.ReadInt64(0, V));
          AssertEquals('a1', Int64(1), V);
          AssertEquals('read b1', True, R.ReadString(1, SV));
          AssertEquals('b1', 'hello', SV);
          R.Free();
          AssertEquals('row 2', True, E.MoveNext());
          R := E.GetCurrent();
          AssertEquals('read a2', True, R.ReadInt64(0, V));
          AssertEquals('a2', Int64(2), V);
          AssertEquals('read b2', True, R.ReadString(1, SV));
          AssertEquals('b2', 'world', SV);
          R.Free();
          AssertEquals('eof', False, E.MoveNext());
        finally
          E.Free();
        end;
      finally
        RS.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TCopyTests.TestLiveCopyFailRollbackReuse;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Copy: TPgCopyIn;
  Res: TSqlCommandResult;
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  Raised: Boolean;
  V: Int64;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      Res := Conn.Exec('CREATE TEMP TABLE g12fail (a int)',
        NoSqlParams(), SqlNoDeadline());
      Native := PgNativeCommands(Conn);
      try
        { A failed source aborts the COPY: CopyFail, drain, and the
          server error surfaces for the caller to roll back. }
        Native.BeginTx(SqlNoDeadline());
        Copy := Native.BeginCopyIn('COPY g12fail (a) FROM STDIN',
          SqlNoDeadline());
        try
          Copy.WriteChunk('1' + Chr(10), SqlNoDeadline());
          Raised := False;
          try
            Copy.AbortCopy('simulated source failure',
              SqlNoDeadline());
          except
            on E2: ESqlError do
              Raised := True;
          end;
          AssertEquals('abort raised', True, Raised);
        finally
          Copy.Free();
        end;
        Native.RollbackTx(SqlNoDeadline());
        AssertEquals('idle', True,
          Conn.DriverSession().InnerSession.ReadyStatus() = rsIdle);
        RS := Conn.Query('SELECT count(*) AS n FROM g12fail',
          NoSqlParams(), SqlNoDeadline());
        try
          E := RS.GetEnumerator();
          try
            AssertEquals('row', True, E.MoveNext());
            R := E.GetCurrent();
            AssertEquals('read', True, R.ReadInt64(0, V));
            AssertEquals('empty', Int64(0), V);
            R.Free();
          finally
            E.Free();
          end;
        finally
          RS.Free();
        end;
        { The same session copies again after the rollback. }
        Native.BeginTx(SqlNoDeadline());
        Copy := Native.BeginCopyIn('COPY g12fail (a) FROM STDIN',
          SqlNoDeadline());
        try
          Copy.WriteChunk('7' + Chr(10), SqlNoDeadline());
          Res := Copy.Finish(SqlNoDeadline());
          AssertEquals('one row', Int64(1), Res.RowsAffected);
        finally
          Copy.Free();
        end;
        Native.CommitTx(SqlNoDeadline());
        RS := Conn.Query('SELECT a FROM g12fail',
          NoSqlParams(), SqlNoDeadline());
        try
          E := RS.GetEnumerator();
          try
            AssertEquals('row', True, E.MoveNext());
            R := E.GetCurrent();
            AssertEquals('read', True, R.ReadInt64(0, V));
            AssertEquals('seven', Int64(7), V);
            R.Free();
            AssertEquals('eof', False, E.MoveNext());
          finally
            E.Free();
          end;
        finally
          RS.Free();
        end;
      finally
        Native.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

{ --- live cancel lane: lock holder, blocked COPY victim, canceller --- }

var
  G12Params: TPgsqlConnectionParams;
  G12VictimPid: Int;
  G12VictimSecret: Int;
  G12VictimStarted: Boolean;
  G12VictimRaised: Boolean;
  G12VictimClass: string;
  G12VictimState: string;
  G12VictimReused: Boolean;
  G12VictimError: string;
  G12HolderReady: Boolean;
  G12HolderDone: Boolean;
  G12HolderError: string;
  G12CancelSent: Boolean;
  G12CancelError: string;

procedure G12HolderFiber(AArg: Pointer);
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Args: array of TSqlValue;
  Res: TSqlCommandResult;
begin
  Connector := TPgsqlDriverConnector.Create(G12Params, nil);
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      Native := PgNativeCommands(Conn);
      try
        Native.BeginTx(SqlNoDeadline());
        SetLength(Args, 0);
        Res := Native.ExecNative(
          'LOCK TABLE g12cancel IN ACCESS EXCLUSIVE MODE', Args,
          SqlNoDeadline());
        G12HolderReady := True;
        { Hold the lock past the victim's block and the canceller,
          then commit so the victim's reuse copy can proceed. }
        FiberSleep(8000);
        Native.CommitTx(SqlNoDeadline());
        G12HolderDone := True;
      finally
        Native.Free();
      end;
    finally
      Conn.Free();
    end;
  except
    on E: Exception do
      G12HolderError := E.ClassName + ': ' + E.Message;
  end;
  Connector.Free();
end;

procedure G12VictimFiber(AArg: Pointer);
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Copy: TPgCopyIn;
  Res: TSqlCommandResult;
begin
  Connector := TPgsqlDriverConnector.Create(G12Params, nil);
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      Native := PgNativeCommands(Conn);
      try
        G12VictimPid :=
          Conn.DriverSession().InnerSession.BackendPid();
        G12VictimSecret :=
          Conn.DriverSession().InnerSession.BackendSecret();
        { Wait for the holder's lock: the COPY below must block
          server-side, so the cancel has a parked target. Without
          this the victim could win the race and never block. }
        while not G12HolderReady do
          FiberSleep(50);
        G12VictimStarted := True;
        try
          Copy := Native.BeginCopyIn(
            'COPY g12cancel (a) FROM STDIN', SqlNoDeadline());
          Copy.Free();
        except
          on E: ESqlError do
          begin
            G12VictimRaised := True;
            G12VictimClass := E.ClassName;
            G12VictimState := E.SqlState;
          end;
          on E2: Exception do
          begin
            G12VictimRaised := True;
            G12VictimClass := E2.ClassName;
          end;
        end;
        { Wait for the holder's commit, then prove the same session
          copies again with an exact count. }
        while not G12HolderDone do
          FiberSleep(100);
        Copy := Native.BeginCopyIn('COPY g12cancel (a) FROM STDIN',
          SqlNoDeadline());
        try
          Copy.WriteChunk('1' + Chr(10), SqlNoDeadline());
          Copy.WriteChunk('2' + Chr(10), SqlNoDeadline());
          Res := Copy.Finish(SqlNoDeadline());
          G12VictimReused := Res.HasRowsAffected and
            (Res.RowsAffected = Int64(2));
        finally
          Copy.Free();
        end;
      finally
        Native.Free();
      end;
    finally
      Conn.Free();
    end;
  except
    on E: Exception do
      G12VictimError := E.ClassName + ': ' + E.Message;
  end;
  Connector.Free();
end;

procedure G12CancellerFiber(AArg: Pointer);
var
  Clock: TPgsqlSystemClock;
begin
  Clock := TPgsqlSystemClock.Create();
  try
    while not G12VictimStarted do
      FiberSleep(50);
    { The victim blocks on the holder's lock; fire well inside the
      holder's 8s window. }
    FiberSleep(2000);
    try
      PgsqlRequestCancel(G12Params.Host, G12Params.Port, G12VictimPid,
        G12VictimSecret, Clock, 5000);
      G12CancelSent := True;
    except
      on E: Exception do
        G12CancelError := E.ClassName + ': ' + E.Message;
    end;
  finally
    Clock.Free();
  end;
end;

procedure TCopyTests.TestLiveCopyCancelLockBlocked;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  G12Params := LiveParams();
  G12VictimPid := 0;
  G12VictimSecret := 0;
  G12VictimStarted := False;
  G12VictimRaised := False;
  G12VictimClass := '';
  G12VictimState := '';
  G12VictimReused := False;
  G12VictimError := '';
  G12HolderReady := False;
  G12HolderDone := False;
  G12HolderError := '';
  G12CancelSent := False;
  G12CancelError := '';
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      Conn.Exec('DROP TABLE IF EXISTS g12cancel', NoSqlParams(),
        SqlNoDeadline());
      Conn.Exec('CREATE TABLE g12cancel (a int)', NoSqlParams(),
        SqlNoDeadline());
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
  SpawnFiber(@G12HolderFiber, nil);
  SpawnFiber(@G12VictimFiber, nil);
  SpawnFiber(@G12CancellerFiber, nil);
  RunScheduler();
  ResetScheduler();
  AssertEquals('holder locked: ' + G12HolderError, True, G12HolderReady);
  AssertEquals('holder done', True, G12HolderDone);
  AssertEquals('cancel sent: ' + G12CancelError, True, G12CancelSent);
  AssertEquals('victim raised', True, G12VictimRaised);
  AssertEquals('victim class', 'ESqlError', G12VictimClass);
  AssertEquals('victim saw 57014', '57014', G12VictimState);
  AssertEquals('victim error: ' + G12VictimError, '', G12VictimError);
  AssertEquals('same session reused', True, G12VictimReused);
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      Conn.Exec('DROP TABLE g12cancel', NoSqlParams(),
        SqlNoDeadline());
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

procedure TCopyTests.TestLiveCopyStaleAfterClose;
var
  Connector: TPgsqlDriverConnector;
  Conn: TPgConnection;
  Native: TPgNativeCommands;
  Copy: TPgCopyIn;
  Res: TSqlCommandResult;
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  R2: TSqlRow;
  V: Int64;
begin
  if not LiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  Connector := LiveConnector();
  try
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      Conn.Exec('CREATE TEMP TABLE g12stale (a int)', NoSqlParams(),
        SqlNoDeadline());
      Native := PgNativeCommands(Conn);
      try
        Conn.Close();
        AssertRaises('stale begin', 'ESqlStateError',
          procedure
          var
            C: TPgCopyIn;
          begin
            C := Native.BeginCopyIn('COPY g12stale (a) FROM STDIN',
              SqlNoDeadline());
            C.Free();
          end);
      finally
        Native.Free();
      end;
    finally
      Conn.Free();
    end;
    { A later borrower on the same connector is untouched. }
    Conn := PgConnect(Connector, SqlNoDeadline());
    try
      Conn.Exec('CREATE TEMP TABLE g12stale (a int)', NoSqlParams(),
        SqlNoDeadline());
      Native := PgNativeCommands(Conn);
      try
        Copy := Native.BeginCopyIn('COPY g12stale (a) FROM STDIN',
          SqlNoDeadline());
        try
          Copy.WriteChunk('5' + Chr(10), SqlNoDeadline());
          Res := Copy.Finish(SqlNoDeadline());
          AssertEquals('one row', Int64(1), Res.RowsAffected);
        finally
          Copy.Free();
        end;
      finally
        Native.Free();
      end;
      RS := Conn.Query('SELECT a FROM g12stale', NoSqlParams(),
        SqlNoDeadline());
      try
        E := RS.GetEnumerator();
        try
          AssertEquals('row', True, E.MoveNext());
          R2 := E.GetCurrent();
          AssertEquals('read', True, R2.ReadInt64(0, V));
          AssertEquals('five', Int64(5), V);
          R2.Free();
          AssertEquals('eof', False, E.MoveNext());
        finally
          E.Free();
        end;
      finally
        RS.Free();
      end;
    finally
      Conn.Free();
    end;
  finally
    Connector.Free();
  end;
end;

initialization
  RegisterTest(TCopyTests);

end.
