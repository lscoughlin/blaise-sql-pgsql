{ PostgreSQL wire driver — COPY FROM STDIN.

  One guarded extension end to end: streaming COPY FROM STDIN over an
  already-authenticated physical session (Pgsql.Connection owns the socket;
  Pgsql.Session owns the live session object):

  - Gate: PgsqlCheckCopySql runs PgsqlCheckUserSql first (caller-issued
    transaction/savepoint control and multi-command input are rejected
    before submission, exactly like every other SQL path), then requires
    a single COPY ... FROM STDIN statement with no bind markers. COPY TO
    (the server streams CopyData back) and COPY to/from files or program
    output are rejected: additional native result/COPY modes are separate
    API work and get their own pump, not a flag on this one.
  - Wire: the writer sends one simple-protocol Query, expects
    CopyInResponse (overall format + per-column formats, decoded by
    PgsqlDecodeCopyInResponse), streams bounded CopyData frames, and
    settles with CopyDone (or CopyFail on a failed source) followed by
    CommandComplete ('COPY n') and ReadyForQuery. Notices are retained
    (capped); the first ErrorResponse is retained and the drain runs to
    ReadyForQuery with no automatic replay.
  - Ownership: the writer holds the session op from Create to
    Finish/AbortCopy, so the one-reader rule rejects a concurrent
    execution (busy). Every call re-checks the session generation: a
    reconnect or invalidation between calls makes the writer stale
    instead of writing onto a new backend. Reads go through the session
    RecvFrame path, so an owner-side RequestCancel releases a parked
    COPY read exactly like a parked cursor read (and invalidates the
    session — bytes may be in flight). Server-side cancellation lands as
    a typed 57014 failure and the session stays usable. The final
    ReadyForQuery status is always recorded via NoteReadyStatus, so the
    transaction tracker sees the same I/T/E the cursor path reports.
  - Destructor: best-effort quiet abort (CopyFail + drain), never raises.

  Empty chunks are skipped (no zero-length CopyData on the wire), so a
  two-chunk stream emits exactly two CopyData frames. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Copy;

interface

uses
  SysUtils, StrUtils,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Results,
  Pgsql.Proto.Transport, Pgsql.Proto.Wire, Pgsql.Placeholders,
  Pgsql.Transactions, Pgsql.Session, Pgsql.Startup;

const
  { Cap on retained NoticeResponse entries per COPY execution (total still
    counted). Mirrors the G8 notice cap. }
  PgsqlCopyMaxNotices = 16;
  { Largest single CopyData payload this writer emits. Larger caller
    buffers are split into consecutive bounded frames, so no single
    write exceeds this bound. }
  PgsqlCopyChunkMax = 32768;
  { Largest column count accepted in a CopyInResponse body. Mirrors the
    RowDescription bound: length words are validated before allocation. }
  PgsqlCopyMaxColumns = 4096;

type
  { COPY failure: gate rejections, order violations, unexpected backend
    frames, stale generation, misuse. Post-send server failures surface
    as EPgsqlServerError (typed diagnostic with SQLSTATE) instead, so
    callers catch one class for every server refusal. Transport loss,
    timeouts and fiber cancellation propagate untouched from the
    session (and invalidate it). }
  EPgsqlCopyError = class(EPgsqlError);

  { Decoded CopyInResponse: the overall stream format (0 text, 1 binary)
    plus one format code per target column. }
  TPgsqlCopyFormat = record
    OverallFormat: Int;
    ColumnFormats: array of Int;
  end;

  { Owned outcome of one COPY execution. }
  TPgsqlCopyOutcome = record
    Tag: TPgsqlCommandResult;
    HasTag: Boolean;
    Notices: array of TPgsqlNotice;
    NoticeTotal: Int;
    ReadyStatus: Byte;
  end;

{ Decode a CopyInResponse body (after the tag+length): Int8 format,
  Int16 column count, Int16 per-column formats. Raises EPgsqlCopyError
  on truncation, bad format codes or an out-of-range column count. }
function PgsqlDecodeCopyInResponse(const APayload: string): TPgsqlCopyFormat;

{ Gate one caller-issued COPY statement before submission: rejects
  transaction control and multi-command input (EPgsqlTxError, the same
  gate every SQL path shares), bind markers, non-COPY statements,
  anything but FROM STDIN, and any TO direction (EPgsqlCopyError).
  Raises before a single byte is sent. }
procedure PgsqlCheckCopySql(const ASql: string);

type
  { One COPY FROM STDIN backend classifier. Feed backend bytes (any
    split); Step consumes one frame when complete and returns False when
    more bytes are needed. CopyReady is True once CopyInResponse
    arrives; RunToReady loops until ReadyForQuery, then Check raises the
    retained server failure, if any — exactly once, as EPgsqlServerError
    with the SQLSTATE. After Done, further Feed/Step calls raise (a new
    execution needs a new pump). }
  TPgsqlCopyPump = class
  private
    FReader: TPgsqlReader;
    FDone: Boolean;
    FFailed: Boolean;
    FFailure: TPgsqlNotice;
    FDraining: Boolean;
    FDrained: Int;
    FGotCopyIn: Boolean;
    FFormat: TPgsqlCopyFormat;
    FClientDone: Boolean;
    FAborted: Boolean;
    FGotCommand: Boolean;
    FResult: TPgsqlCopyOutcome;
    procedure TakeFrame(out AMsg: TPgsqlOwnedMessage);
    procedure OnFrame(AMsg: TPgsqlOwnedMessage);
    procedure OnCopyIn(const APayload: string);
    procedure OnCommandComplete(const APayload: string);
    procedure OnError(const APayload: string);
    procedure OnNotice(const APayload: string);
    procedure OnReady(const APayload: string);
    procedure AddNotice(const ANotice: TPgsqlNotice);
  public
    constructor Create;
    destructor Destroy; override;
    procedure Feed(const AChunk: string);
    { Consume one frame; False when the next frame is still partial.
      Raises EPgsqlCopyError / EPgsqlFrameError on violations. }
    function Step: Boolean;
    { Loops Step until Done, then Check. Raises EPgsqlFrameError when
      the fed bytes end mid-frame. }
    procedure RunToReady;
    { Raise the retained server failure (EPgsqlServerError with
      SQLSTATE). No-op when the execution succeeded. Sticky. }
    procedure Check;
    { Record that the client sent CopyDone: a CommandComplete before
      this point is a protocol violation. }
    procedure NoteClientDone;
    { Record that the client sent CopyFail: ReadyForQuery without a
      CommandComplete is then a clean abort, not a violation. }
    procedure NoteAborted;
    property Done: Boolean read FDone;
    property HasFailure: Boolean read FFailed;
    property Failure: TPgsqlNotice read FFailure;
    { True once CopyInResponse arrived (the writer may stream data). }
    property CopyReady: Boolean read FGotCopyIn;
    property CopyFormat: TPgsqlCopyFormat read FFormat;
    { Frames discarded after the error while draining to ReadyForQuery. }
    property Drained: Int read FDrained;
    property Outcome: TPgsqlCopyOutcome read FResult;
  end;

type
  { One streaming COPY FROM STDIN execution on a TPgsqlSession. Create
    sends the Query and pumps to CopyInResponse; WriteChunk streams
    bounded CopyData frames; Finish settles with CopyDone (returning the
    'COPY n' tag); AbortCopy settles with CopyFail (raising the server
    error). The session op is held throughout; Finish and AbortCopy are
    single-shot (a second call is a quiet no-op) and always release the
    op and record the final ReadyForQuery status, even on failure. }
  TPgsqlCopyWriter = class
  private
    FSession: TPgsqlSession;
    FPump: TPgsqlCopyPump;
    FReader: TPgsqlReader;
    FFinished: Boolean;
    FOpHeld: Boolean;
    FGeneration: Int64;
    FDeadlineMs: Int64;
    FFormat: TPgsqlCopyFormat;
    FTag: TPgsqlCommandResult;
    FHasTag: Boolean;
    procedure CheckLive(const AOp: string);
    procedure PumpOneFrame(const AState: string; ADeadlineMs: Int64);
    procedure NoteOutcomeStatus;
    procedure ReleaseOp;
    procedure QuietAbort;
  public
    constructor Create(ASession: TPgsqlSession; const ASql: string;
      ADeadlineMs: Int64);
    destructor Destroy; override;
    { Stream one chunk as bounded CopyData frames. Empty chunks are
      skipped. Raises when finished or the session generation moved. }
    procedure WriteChunk(const AData: string; ADeadlineMs: Int64);
    { Send CopyDone and pump to CommandComplete + ReadyForQuery.
      Raises the retained server failure, if any. }
    procedure Finish(ADeadlineMs: Int64);
    { Send CopyFail and drain to ErrorResponse + ReadyForQuery, then
      raise the server error. Quiet when already finished. }
    procedure AbortCopy(const AReason: string; ADeadlineMs: Int64);
    function IsFinished: Boolean;
    function CopyFormat: TPgsqlCopyFormat;
    { The 'COPY n' tag of the finished execution (Rows = -1 until
      Finish settles the tag). }
    function Tag: TPgsqlCommandResult;
  end;

implementation

function PgsqlDecodeCopyInResponse(const APayload: string): TPgsqlCopyFormat;
var
  R: TPgsqlReader;
  FmtB: Byte;
  Fmt, N, I, C: Int;
begin
  Result.OverallFormat := 0;
  SetLength(Result.ColumnFormats, 0);
  R := TPgsqlReader.Create();
  try
    R.Feed(APayload);
    if not R.TryReadByte(FmtB) then
      raise EPgsqlCopyError.Create(
        'G12: CopyInResponse truncated: no format');
    Fmt := Int(FmtB);
    if (Fmt <> 0) and (Fmt <> 1) then
      raise EPgsqlCopyError.Create(
        'G12: CopyInResponse bad overall format: ' + IntToStr(Fmt));
    if not R.TryReadInt16BE(N) then
      raise EPgsqlCopyError.Create(
        'G12: CopyInResponse truncated: no column count');
    if (N < 0) or (N > PgsqlCopyMaxColumns) then
      raise EPgsqlCopyError.Create(
        'G12: CopyInResponse bad column count: ' + IntToStr(N));
    SetLength(Result.ColumnFormats, N);
    I := 0;
    while I < N do
    begin
      if not R.TryReadInt16BE(C) then
        raise EPgsqlCopyError.Create(
          'G12: CopyInResponse truncated: column format');
      if (C <> 0) and (C <> 1) then
        raise EPgsqlCopyError.Create(
          'G12: CopyInResponse bad column format: ' + IntToStr(C));
      Result.ColumnFormats[I] := C;
      I := I + 1;
    end;
    Result.OverallFormat := Fmt;
  finally
    R.Free();
  end;
end;

{ Lowercase one ASCII word (the gate compares code words only; the
  backend treats keywords case-insensitively). }
function LowerWord(const S: string): string;
var
  SB: TStringBuilder;
  I: Int;
  B: Byte;
begin
  SB := TStringBuilder.Create();
  try
    I := 0;
    while I < Length(S) do
    begin
      B := Byte(S[I]);
      if (B >= 65) and (B <= 90) then
        SB.AppendByte(B + 32)
      else
        SB.AppendByte(B);
      I := I + 1;
    end;
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

function IsWordByte(B: Byte): Boolean;
begin
  Result := ((B >= 65) and (B <= 90)) or
    ((B >= 97) and (B <= 122)) or
    ((B >= 48) and (B <= 57)) or (B = 95);
end;

{ Lowercased code words of the first command (up to the first ';').
  Only tkText spans contribute: quoted identifiers, literals,
  dollar-quoted bodies and comments never classify a statement, so a
  table literally named 'stdin' or a '-- to stdout' comment cannot fake
  or break the direction check. Unquoted identifiers live inside tkText
  spans, so an unquoted column named 'to' reads as a direction word:
  quote such identifiers. }
function CopyCodeWords(const ATr: TPgsqlTranslation): array of string;
var
  Words: array of string;
  I, P, Q, WStart: Int;
  Tok: TPgsqlToken;
begin
  SetLength(Words, 0);
  I := 0;
  while I < Length(ATr.Tokens) do
  begin
    Tok := ATr.Tokens[I];
    if Tok.Kind = tkSemicolon then
      Break;
    if Tok.Kind = tkText then
    begin
      P := Tok.Start;
      Q := P + Tok.Length;
      while P < Q do
      begin
        while (P < Q) and
          (not IsWordByte(Byte(ATr.Source[P]))) do
          P := P + 1;
        if P >= Q then
          Break;
        WStart := P;
        while (P < Q) and IsWordByte(Byte(ATr.Source[P])) do
          P := P + 1;
        SetLength(Words, Length(Words) + 1);
        Words[High(Words)] :=
          LowerWord(Copy(ATr.Source, WStart, P - WStart));
      end;
    end;
    I := I + 1;
  end;
  Result := Words;
end;

procedure PgsqlCheckCopySql(const ASql: string);
var
  Tr: TPgsqlTranslation;
  Words: array of string;
  I: Int;
  HasFromStdin: Boolean;
begin
  { Transaction control, multi-command and empty input are rejected
    here with the same gate every SQL path shares. }
  PgsqlCheckUserSql(ASql, ppColon, PgsqlDefaultLexicalSettings());
  Tr := PgsqlTokenize(ASql, ppColon, PgsqlDefaultLexicalSettings());
  { COPY carries no bind parameters in either spelling: markers in
    binding positions are rejected, not silently kept. }
  if (Length(Tr.Names) > 0) or (Tr.NativeCount > 0) then
    raise EPgsqlCopyError.Create(
      'G12: COPY takes no bind parameters');
  Words := CopyCodeWords(Tr);
  if (Length(Words) = 0) or (Words[0] <> 'copy') then
    raise EPgsqlCopyError.Create('G12: not a COPY statement');
  HasFromStdin := False;
  I := 0;
  while I + 1 < Length(Words) do
  begin
    if (Words[I] = 'from') and (Words[I + 1] = 'stdin') then
      HasFromStdin := True;
    I := I + 1;
  end;
  if not HasFromStdin then
    raise EPgsqlCopyError.Create('G12: COPY must read FROM STDIN');
  { Any TO direction word means the server would stream rows back
    (COPY TO STDOUT) — a different pump and separate API work. }
  I := 0;
  while I < Length(Words) do
  begin
    if Words[I] = 'to' then
      raise EPgsqlCopyError.Create(
        'G12: COPY TO is separate API work');
    I := I + 1;
  end;
end;

{ TPgsqlCopyPump }

constructor TPgsqlCopyPump.Create;
begin
  inherited Create();
  FReader := TPgsqlReader.Create();
  FDone := False;
  FFailed := False;
  FDraining := False;
  FDrained := 0;
  FGotCopyIn := False;
  FClientDone := False;
  FAborted := False;
  FGotCommand := False;
  FFormat.OverallFormat := 0;
  SetLength(FFormat.ColumnFormats, 0);
  FResult.Tag.Tag := '';
  FResult.Tag.Rows := -1;
  FResult.HasTag := False;
  SetLength(FResult.Notices, 0);
  FResult.NoticeTotal := 0;
  FResult.ReadyStatus := PgsqlReadyIdle;
  FFailure.Severity := '';
  FFailure.SqlState := '';
  FFailure.Message := '';
  FFailure.Detail := '';
  FFailure.Hint := '';
end;

destructor TPgsqlCopyPump.Destroy;
begin
  FReader.Free();
  inherited Destroy();
end;

procedure TPgsqlCopyPump.Feed(const AChunk: string);
begin
  if FDone then
    raise EPgsqlCopyError.Create('G12: copy pump already complete');
  FReader.Feed(AChunk);
end;

procedure TPgsqlCopyPump.TakeFrame(out AMsg: TPgsqlOwnedMessage);
begin
  if not PgsqlTakeBackendFrame(FReader, AMsg) then
  begin
    AMsg := nil;
    raise EPgsqlFrameError.Create('G12: backend bytes end mid-frame');
  end;
end;

function TPgsqlCopyPump.Step: Boolean;
var
  Msg: TPgsqlOwnedMessage;
begin
  if FDone then
    raise EPgsqlCopyError.Create('G12: copy pump already complete');
  Msg := nil;
  if not PgsqlTakeBackendFrame(FReader, Msg) then
  begin
    Result := False;
    Exit;
  end;
  try
    OnFrame(Msg);
  finally
    Msg.Free();
  end;
  Result := True;
end;

procedure TPgsqlCopyPump.RunToReady;
begin
  while not FDone do
    if not Step() then
      raise EPgsqlFrameError.Create('G12: backend bytes end mid-frame');
  Check();
end;

procedure TPgsqlCopyPump.Check;
begin
  if not FFailed then
    Exit;
  raise EPgsqlServerError.CreateFromNotice(FFailure);
end;

procedure TPgsqlCopyPump.NoteClientDone;
begin
  if FDone then
    raise EPgsqlCopyError.Create('G12: copy pump already complete');
  if FAborted then
    raise EPgsqlCopyError.Create('G12: copy already aborted');
  FClientDone := True;
end;

procedure TPgsqlCopyPump.NoteAborted;
begin
  if FDone then
    raise EPgsqlCopyError.Create('G12: copy pump already complete');
  if FClientDone then
    raise EPgsqlCopyError.Create('G12: copy already finished');
  FAborted := True;
end;

procedure TPgsqlCopyPump.AddNotice(const ANotice: TPgsqlNotice);
begin
  FResult.NoticeTotal := FResult.NoticeTotal + 1;
  if Length(FResult.Notices) < PgsqlCopyMaxNotices then
  begin
    SetLength(FResult.Notices, Length(FResult.Notices) + 1);
    FResult.Notices[High(FResult.Notices)] := ANotice;
  end;
end;

procedure TPgsqlCopyPump.OnCopyIn(const APayload: string);
begin
  if FDraining then
  begin
    FDrained := FDrained + 1;
    Exit;
  end;
  if FGotCopyIn then
    raise EPgsqlCopyError.Create('G12: second CopyInResponse');
  FFormat := PgsqlDecodeCopyInResponse(APayload);
  FGotCopyIn := True;
end;

procedure TPgsqlCopyPump.OnCommandComplete(const APayload: string);
begin
  if FDraining then
  begin
    FDrained := FDrained + 1;
    Exit;
  end;
  if not FGotCopyIn then
    raise EPgsqlCopyError.Create(
      'G12: CommandComplete before CopyInResponse');
  if not FClientDone then
    raise EPgsqlCopyError.Create(
      'G12: CommandComplete before CopyDone');
  if FGotCommand then
    raise EPgsqlCopyError.Create('G12: second CommandComplete');
  FResult.Tag := PgsqlParseCommandTag(APayload);
  FResult.HasTag := True;
  FGotCommand := True;
end;

procedure TPgsqlCopyPump.OnError(const APayload: string);
begin
  if FFailed then
  begin
    FDrained := FDrained + 1;
    Exit;
  end;
  FFailure := PgsqlDecodeNotice(APayload);
  FFailed := True;
  FDraining := True;
end;

procedure TPgsqlCopyPump.OnNotice(const APayload: string);
begin
  if FDraining then
  begin
    FDrained := FDrained + 1;
    Exit;
  end;
  AddNotice(PgsqlDecodeNotice(APayload));
end;

procedure TPgsqlCopyPump.OnReady(const APayload: string);
begin
  FResult.ReadyStatus := PgsqlDecodeReadyStatus(APayload);
  if FFailed or FAborted then
  begin
    { A refused or aborted COPY settles without a command tag: the
      drain reached ReadyForQuery, so the outcome status is observed. }
    FDone := True;
    Exit;
  end;
  if not FGotCommand then
    raise EPgsqlCopyError.Create(
      'G12: ReadyForQuery without completion');
  FDone := True;
end;

procedure TPgsqlCopyPump.OnFrame(AMsg: TPgsqlOwnedMessage);
var
  What: string;
begin
  What := PgsqlBackendTagName(AMsg.Tag);
  if What = '' then
    What := 'tag ' + IntToStr(Int(AMsg.Tag));
  if AMsg.Tag = PgsqlTagCopyInResponse then
    OnCopyIn(AMsg.Payload)
  else if AMsg.Tag = PgsqlTagCommandComplete then
    OnCommandComplete(AMsg.Payload)
  else if AMsg.Tag = PgsqlTagErrorResponse then
    OnError(AMsg.Payload)
  else if AMsg.Tag = PgsqlTagNoticeResponse then
    OnNotice(AMsg.Payload)
  else if AMsg.Tag = PgsqlTagNotification then
    { Asynchronous notification: legal at any time, carries no COPY
      state — ignored like the G10 control pump ignores it. }
    { No-op. }
  else if AMsg.Tag = PgsqlTagParameterStatus then
    { No settings state rides a COPY execution; reported server
      settings belong to the startup and control paths. }
    { No-op. }
  else if AMsg.Tag = PgsqlTagReadyForQuery then
    OnReady(AMsg.Payload)
  else if AMsg.Tag = PgsqlTagEmptyQuery then
    raise EPgsqlCopyError.Create(
      'G12: EmptyQueryResponse for a COPY statement')
  else if (AMsg.Tag = PgsqlTagCopyOutResponse) or
    (AMsg.Tag = PgsqlTagCopyBothResponse) then
    raise EPgsqlCopyError.Create(
      'G12: wrong COPY direction: ' + PgsqlBackendTagName(AMsg.Tag))
  else
    raise EPgsqlCopyError.Create('G12: unexpected message ' + What);
end;

{ TPgsqlCopyWriter }

constructor TPgsqlCopyWriter.Create(ASession: TPgsqlSession;
  const ASql: string; ADeadlineMs: Int64);
begin
  inherited Create();
  if ASession = nil then
    raise EPgsqlCopyError.Create('G12: COPY needs a session');
  FSession := ASession;
  FPump := nil;
  FReader := nil;
  FFinished := False;
  FOpHeld := False;
  FGeneration := 0;
  FDeadlineMs := ADeadlineMs;
  FFormat.OverallFormat := 0;
  SetLength(FFormat.ColumnFormats, 0);
  FTag.Tag := '';
  FTag.Rows := -1;
  FHasTag := False;
  { Validate before claiming the op: a rejected statement touches no
    bytes, so the session stays usable. }
  PgsqlCheckCopySql(ASql);
  FReader := TPgsqlReader.Create();
  try
    FSession.BeginExecution();
    FOpHeld := True;
    FGeneration := FSession.Generation();
    FSession.SendBatch(PgsqlBuildSimpleQuery(ASql), FDeadlineMs);
    FPump := TPgsqlCopyPump.Create();
    try
      while (not FPump.CopyReady) and (not FPump.Done) do
        PumpOneFrame('copy-begin', FDeadlineMs);
      if FPump.Done then
      begin
        { The server refused before CopyInResponse (bad table, lost
          role, cancelled while blocked): a clean server failure, so
          the session stays usable and only the status is recorded. }
        NoteOutcomeStatus();
        ReleaseOp();
        FFinished := True;
        FPump.Check();
      end;
      FFormat := FPump.CopyFormat;
    except
      on E: Exception do
      begin
        if FPump <> nil then
        begin
          FPump.Free();
          FPump := nil;
        end;
        ReleaseOp();
        FFinished := True;
        raise;
      end;
    end;
  except
    on E: Exception do
    begin
      if FReader <> nil then
      begin
        FReader.Free();
        FReader := nil;
      end;
      raise;
    end;
  end;
end;

destructor TPgsqlCopyWriter.Destroy;
begin
  try
    if not FFinished then
      QuietAbort();
  except
    on E: Exception do
      ;
  end;
  if FPump <> nil then
  begin
    FPump.Free();
    FPump := nil;
  end;
  if FReader <> nil then
  begin
    FReader.Free();
    FReader := nil;
  end;
  inherited Destroy();
end;

procedure TPgsqlCopyWriter.CheckLive(const AOp: string);
begin
  if FFinished then
    raise EPgsqlCopyError.Create(
      'G12: COPY writer is finished in ' + AOp);
  if FPump = nil then
    raise EPgsqlCopyError.Create(
      'G12: COPY writer has no execution in ' + AOp);
  if FSession.Generation() <> FGeneration then
    raise EPgsqlCopyError.Create(
      'G12: COPY writer is stale (session generation moved) in ' + AOp);
end;

procedure TPgsqlCopyWriter.ReleaseOp;
begin
  if FOpHeld then
  begin
    FOpHeld := False;
    try
      FSession.EndExecution();
    except
      on E: Exception do
        ;
    end;
  end;
end;

procedure TPgsqlCopyWriter.PumpOneFrame(const AState: string;
  ADeadlineMs: Int64);
var
  Msg: TPgsqlOwnedMessage;
begin
  Msg := FSession.RecvFrame(FReader, ADeadlineMs, AState);
  try
    FPump.Feed(Msg.Encode());
  finally
    Msg.Free();
  end;
  try
    if not FPump.Step() then
      raise EPgsqlCopyError.Create(
        'G12: COPY fed a whole frame but the pump wants more');
  except
    on E: EPgsqlCopyError do
    begin
      { Framing lost: the session can no longer prove its position. }
      FSession.Invalidate();
      raise;
    end;
  end;
end;

procedure TPgsqlCopyWriter.NoteOutcomeStatus;
begin
  FSession.NoteReadyStatus(FPump.Outcome.ReadyStatus);
end;

procedure TPgsqlCopyWriter.WriteChunk(const AData: string;
  ADeadlineMs: Int64);
var
  Off, Take: Int;
begin
  CheckLive('write');
  if Length(AData) = 0 then
    Exit;
  { Bounded writes: split the caller buffer into fixed-size CopyData
    frames so no single frame exceeds the chunk bound. }
  Off := 0;
  while Off < Length(AData) do
  begin
    Take := Length(AData) - Off;
    if Take > PgsqlCopyChunkMax then
      Take := PgsqlCopyChunkMax;
    FSession.SendBatch(
      PgsqlBuildCopyData(PgsqlSlice(AData, Off, Take)), ADeadlineMs);
    Off := Off + Take;
  end;
end;

procedure TPgsqlCopyWriter.Finish(ADeadlineMs: Int64);
begin
  { Single-shot: a second Finish is a quiet no-op with the stored tag,
    so cleanup paths can call it unconditionally. }
  if FFinished then
    Exit;
  CheckLive('finish');
  try
    FSession.SendBatch(PgsqlBuildCopyDone(), ADeadlineMs);
    FPump.NoteClientDone();
    while not FPump.Done do
      PumpOneFrame('copy-finish', ADeadlineMs);
    NoteOutcomeStatus();
  finally
    FFinished := True;
    ReleaseOp();
  end;
  if FPump.Outcome.HasTag then
  begin
    FTag := FPump.Outcome.Tag;
    FHasTag := True;
  end;
  FPump.Check();
end;

procedure TPgsqlCopyWriter.AbortCopy(const AReason: string;
  ADeadlineMs: Int64);
begin
  { Quiet when already finished: destruction and cleanup paths call
    this unconditionally. }
  if FFinished then
    Exit;
  if Length(AReason) = 0 then
    raise EPgsqlCopyError.Create('G12: COPY abort needs a reason');
  CheckLive('abort');
  try
    FSession.SendBatch(PgsqlBuildCopyFail(AReason), ADeadlineMs);
    FPump.NoteAborted();
    while not FPump.Done do
      PumpOneFrame('copy-abort', ADeadlineMs);
    NoteOutcomeStatus();
  finally
    FFinished := True;
    ReleaseOp();
  end;
  FPump.Check();
end;

procedure TPgsqlCopyWriter.QuietAbort;
begin
  if FFinished or (FPump = nil) then
  begin
    FFinished := True;
    ReleaseOp();
    Exit;
  end;
  try
    try
      FSession.SendBatch(PgsqlBuildCopyFail('copy abandoned'),
        FDeadlineMs);
      FPump.NoteAborted();
      while not FPump.Done do
        PumpOneFrame('copy-abandon', FDeadlineMs);
      NoteOutcomeStatus();
    finally
      FFinished := True;
      ReleaseOp();
    end;
    try
      FPump.Check();
    except
      on E: Exception do
        ;
    end;
  except
    on E: Exception do
    begin
      FFinished := True;
      ReleaseOp();
    end;
  end;
end;

function TPgsqlCopyWriter.IsFinished: Boolean;
begin
  Result := FFinished;
end;

function TPgsqlCopyWriter.CopyFormat: TPgsqlCopyFormat;
begin
  Result := FFormat;
end;

function TPgsqlCopyWriter.Tag: TPgsqlCommandResult;
begin
  if FHasTag then
    Result := FTag
  else
  begin
    Result.Tag := '';
    Result.Rows := -1;
  end;
end;

end.
