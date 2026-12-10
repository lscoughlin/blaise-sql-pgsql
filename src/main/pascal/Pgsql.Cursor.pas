{ PostgreSQL wire driver — streaming cursor.

  TPgsqlCursor runs one extended-query execution on a TPgsqlSession and streams
  DataRow frames on demand with bounded read-ahead: the extended-query pump
  classifies one backend frame per transport read, and newly arrived rows are
  published as they arrive — the first row is publishable before the execution
  is fully buffered. Each published row is discarded from the pump, so a
  streaming scan holds at most its read-ahead bound plus the current row
  instead of the whole result.

  RowDescription is required before the first fetch, even for an empty
  result (the pump enforces this at the classifier level). Large fields
  are completed into the cursor-owned spool before their row is
  published: fields at or above the threshold are appended in bounded
  chunks, and the spool is retained for the cursor's lifetime so open
  readers survive pool reuse. Published cells are owned copies — never
  views into session or pump buffers.

  Exactly one reader is allowed per execution: the cursor holds the
  session op from creation to Finish/Abort, and the session rejects a
  second BeginExecution while it is held. Finish on an unfinished
  execution abandons it with a bounded drain (bytes capped); past the
  cap the session invalidates instead of draining. A retained server
  failure surfaces typed (EPgsqlServerError, SQLSTATE preserved) at
  Finish and on the fetch that exhausts the rows already received
  (delayed error). Transport errors, timeouts, cancellation and
  protocol violations invalidate the session: bytes may be in flight,
  so race-free reuse can no longer be proved. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Cursor;

interface

uses
  SysUtils, Async.Fibers,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Results,
  Pgsql.Proto.Transport, Pgsql.Proto.Wire,
  Pgsql.Connection, Pgsql.Extended, Pgsql.Session, Pgsql.Startup;

const
  { Fields at or above this size complete through the spool. }
  PgsqlCursorSpoolThreshold = 65536;
  { Largest single append while completing a spooled field. }
  PgsqlCursorSpoolChunk = 32768;
  { Read-ahead bound: at most this many frames are pulled from the wire
    per Fetch before the caller consumes what arrived. }
  PgsqlCursorReadAhead = 16;

type
  { Cursor failure: misuse, abandonment, unwinding errors. Server and
    transport failures propagate as their own typed errors. }
  EPgsqlCursorError = class(EPgsqlError);

  { One streaming execution. Create sends the batch and pumps to the
    first shape frame; Fetch streams rows; Finish settles (raising any
    retained server failure) and releases the session op. }
  TPgsqlCursor = class
  private
    FSession: TPgsqlSession;
    FPump: TPgsqlExtendedPump;
    FReader: TPgsqlReader;
    FDeadlineMs: Int64;
    FColumns: TPgsqlRowColumns;
    FHasColumns: Boolean;
    FShapePublished: Boolean;
    FRowCount: Int64;
    FCurrent: TPgsqlRowCells;
    FHasCurrent: Boolean;
    FSpool: array of string;
    FFinished: Boolean;
    FFinishCalled: Boolean;
    FOpHeld: Boolean;
    FStmtName: string;
    FCacheHit: Boolean;
    procedure CheckLive(const AOp: string);
    procedure PumpOneFrame(const AState: string);
    procedure PumpUntilShape;
    procedure PublishColumns;
    procedure PublishNextRow;
    function SpoolField(const AData: string): string;
    procedure NoteOutcomeStatus;
    procedure RaiseStored;
    procedure Abandon;
    procedure ReleaseOp;
  public
    constructor Create(ASession: TPgsqlSession; const ASql: string;
      const AParamOids: array of Int;
      const AParams: array of TPgsqlExtendedParam; AResultBinary: Boolean;
      ADeadlineMs: Int64);
    destructor Destroy; override;
    { True after RowDescription/NoData; columns are fixed from here. }
    function HasColumns: Boolean;
    function Columns: TPgsqlRowColumns;
    function ColumnCount: Int;
    function RowCount: Int64;
    { Advance to the next owned row. False at clean EOF; raises the
      retained server failure once received rows are exhausted. }
    function Fetch: Boolean;
    { Current row cell (owned). Raises when not positioned. }
    function Value(AIndex: Int): TPgsqlCell;
    function HasCurrent: Boolean;
    { Settle the execution, raising any retained server failure.
      Unfinished output is abandoned with a bounded drain. Idempotent. }
    procedure Finish;
    { Settle quietly: abandon with a bounded drain, never raise. }
    procedure Abort;
    function Done: Boolean;
    { CommandComplete tag of the finished execution (Rows = -1 when the
      tag carries no count). Valid once Done; zero before. }
    function Tag: TPgsqlCommandResult;
    function LastStmtName: string;
    function LastCacheHit: Boolean;
  end;

implementation

constructor TPgsqlCursor.Create(ASession: TPgsqlSession; const ASql: string;
  const AParamOids: array of Int;
  const AParams: array of TPgsqlExtendedParam; AResultBinary: Boolean;
  ADeadlineMs: Int64);
var
  Key, Batch: string;
  Hit: Boolean;
  Retried: Boolean;
begin
  inherited Create();
  if ASession = nil then
    raise EPgsqlCursorError.Create('PostgreSQL cursor needs a session');
  FSession := ASession;
  FPump := nil;
  FReader := nil;
  FDeadlineMs := ADeadlineMs;
  FRowCount := 0;
  FHasCurrent := False;
  FShapePublished := False;
  FFinished := True;
  FFinishCalled := False;
  FOpHeld := False;
  FHasColumns := False;
  SetLength(FColumns, 0);
  SetLength(FCurrent, 0);
  SetLength(FSpool, 0);
  FReader := TPgsqlReader.Create();
  try
    FSession.BeginExecution();
    FOpHeld := True;
    FFinished := False;
    Key := PgsqlExtendedCacheKey(ASql, AParamOids, AResultBinary, '');
    Hit := FSession.PrepareLookup(Key, FStmtName);
    FCacheHit := Hit;
    if not Hit then
      FStmtName := FSession.PrepareStore(Key);
    Batch := PgsqlBuildExtendedBatch(FStmtName, ASql, AParamOids, AParams,
      AResultBinary, 0, not Hit);
    FSession.SendBatch(Batch, FDeadlineMs);
    FPump := TPgsqlExtendedPump.Create(not Hit, Length(AParams),
      AResultBinary);
    try
      PumpUntilShape();
      if FPump.Done then
      begin
        { Failed before any shape frame, or NoData: settle status now
          so the session reflects the finished execution. A retained
          failure raises here (and is retried below when stale). }
        NoteOutcomeStatus();
        if FPump.HasFailure then
          RaiseStored();
      end;
    except
      on E: EPgsqlServerError do
      begin
        { Stale-plan retry, once, on the cache-hit path only: drop the
          dead entry and resubmit as a plain re-Parse. The failed
          execution's effects never ran, so this is not a replay. }
        Retried := False;
        if Hit and PgsqlIsStalePlanState(E.SqlState) then
        begin
          FSession.PrepareDrop(FStmtName);
          FPump.Free();
          FPump := nil;
          FStmtName := FSession.PrepareStore(Key);
          FCacheHit := False;
          Batch := PgsqlBuildExtendedBatch(FStmtName, ASql, AParamOids,
            AParams, AResultBinary, 0, True);
          FSession.SendBatch(Batch, FDeadlineMs);
          FPump := TPgsqlExtendedPump.Create(True, Length(AParams),
            AResultBinary);
          PumpUntilShape();
          if FPump.Done then
          begin
            NoteOutcomeStatus();
            if FPump.HasFailure then
              RaiseStored();
          end;
          Retried := True;
        end;
        if not Retried then
          raise;
      end;
    end;
  except
    on E: Exception do
    begin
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
      ReleaseOp();
      FFinished := True;
      raise;
    end;
  end;
end;

destructor TPgsqlCursor.Destroy;
begin
  try
    Self.Abort();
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

procedure TPgsqlCursor.CheckLive(const AOp: string);
begin
  if FFinished then
    raise EPgsqlCursorError.Create(
      'PostgreSQL cursor is finished in ' + AOp);
  if FPump = nil then
    raise EPgsqlCursorError.Create(
      'PostgreSQL cursor has no execution in ' + AOp);
end;

procedure TPgsqlCursor.ReleaseOp;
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

procedure TPgsqlCursor.PumpOneFrame(const AState: string);
var
  Msg: TPgsqlOwnedMessage;
begin
  Msg := FSession.RecvFrame(FReader, FDeadlineMs, AState);
  try
    FPump.Feed(Msg.Encode());
  finally
    Msg.Free();
  end;
  try
    if not FPump.Step() then
      raise EPgsqlCursorError.Create(
        'PostgreSQL cursor: fed a whole frame but the pump wants more');
  except
    on E: EPgsqlExtendedError do
    begin
      { Framing lost: the session can no longer prove its position. }
      FSession.Invalidate();
      raise;
    end;
  end;
  if FPump.ShapeFinal() and (not FShapePublished) then
    PublishColumns();
end;

procedure TPgsqlCursor.PumpUntilShape;
begin
  while (not FPump.Done) and (not FPump.ShapeFinal()) do
    PumpOneFrame('extended-shape');
  if FPump.ShapeFinal() then
    PublishColumns();
end;

procedure TPgsqlCursor.PublishColumns;
var
  I: Int;
begin
  if FShapePublished then
    Exit;
  FShapePublished := True;
  SetLength(FColumns, Length(FPump.Outcome.Columns));
  I := 0;
  while I < Length(FColumns) do
  begin
    FColumns[I] := FPump.Outcome.Columns[I];
    I := I + 1;
  end;
  { NoData shapes publish zero columns without marking row-bearing;
    only a real RowDescription sets HasColumns. Exec uses this to tell
    row statements (use Query) from count statements apart. }
  FHasColumns := FPump.Outcome.HasColumns;
end;

function TPgsqlCursor.SpoolField(const AData: string): string;
var
  Slot, Off, Take: Int;
begin
  { Bounded writes: complete the field in fixed-size appends so no
    single concatenation exceeds the chunk bound. }
  Slot := Length(FSpool);
  SetLength(FSpool, Slot + 1);
  FSpool[Slot] := '';
  Off := 0;
  while Off < Length(AData) do
  begin
    Take := Length(AData) - Off;
    if Take > PgsqlCursorSpoolChunk then
      Take := PgsqlCursorSpoolChunk;
    FSpool[Slot] := FSpool[Slot] + PgsqlSlice(AData, Off, Take);
    Off := Off + Take;
  end;
  Result := FSpool[Slot];
end;

procedure TPgsqlCursor.PublishNextRow;
var
  Src: TPgsqlRowCells;
  I: Int;
begin
  Src := FPump.Outcome.Rows[0];
  SetLength(FCurrent, Length(Src));
  I := 0;
  while I < Length(Src) do
  begin
    FCurrent[I].IsNull := Src[I].IsNull;
    if Src[I].IsNull then
      FCurrent[I].Data := ''
    else if Length(Src[I].Data) >= PgsqlCursorSpoolThreshold then
      FCurrent[I].Data := SpoolField(Src[I].Data)
    else
      FCurrent[I].Data := Src[I].Data;
    I := I + 1;
  end;
  { The published row is now owned (inline copies or spool entries):
    discard it from the pump so a scan holds at most its read-ahead. }
  FPump.DiscardRows(1);
  FRowCount := FRowCount + 1;
  FHasCurrent := True;
end;

procedure TPgsqlCursor.NoteOutcomeStatus;
begin
  FSession.NoteReadyStatus(FPump.Outcome.ReadyStatus);
end;

procedure TPgsqlCursor.RaiseStored;
var
  N: TPgsqlNotice;
begin
  if (FPump <> nil) and FPump.HasFailure then
  begin
    { Typed server diagnostic: SQLSTATE and message survive; the pump's
      own framing error stays EPgsqlExtendedError for protocol loss. }
    N := FPump.Failure;
    raise EPgsqlServerError.CreateFromNotice(N);
  end;
end;

function TPgsqlCursor.HasColumns: Boolean;
begin
  Result := FHasColumns;
end;

function TPgsqlCursor.Columns: TPgsqlRowColumns;
var
  I: Int;
begin
  SetLength(Result, Length(FColumns));
  I := 0;
  while I < Length(Result) do
  begin
    Result[I] := FColumns[I];
    I := I + 1;
  end;
end;

function TPgsqlCursor.ColumnCount: Int;
begin
  Result := Length(FColumns);
end;

function TPgsqlCursor.RowCount: Int64;
begin
  Result := FRowCount;
end;

function TPgsqlCursor.Fetch: Boolean;
var
  Guard: Int;
begin
  if FFinished then
  begin
    Result := False;
    Exit;
  end;
  CheckLive('fetch');
  try
    { Bounded read-ahead: pull frames until one unpublished row exists,
      EOF, or the bound is reached; the caller consumes before more is
      pulled. }
    Guard := 0;
    while (Length(FPump.Outcome.Rows) = 0) and (not FPump.Done) and
      (Guard < PgsqlCursorReadAhead) do
    begin
      PumpOneFrame('extended-row');
      Guard := Guard + 1;
    end;
    if Length(FPump.Outcome.Rows) > 0 then
    begin
      PublishNextRow();
      Result := True;
      Exit;
    end;
    { No more rows buffered: run to ReadyForQuery so status and any
      delayed failure are final, then settle. }
    while not FPump.Done do
      PumpOneFrame('extended-tail');
    NoteOutcomeStatus();
    FFinished := True;
    ReleaseOp();
    RaiseStored();
    Result := False;
  except
    on E: Exception do
    begin
      FFinished := True;
      ReleaseOp();
      raise;
    end;
  end;
end;

function TPgsqlCursor.Value(AIndex: Int): TPgsqlCell;
begin
  if (not FHasCurrent) or (AIndex < 0) or (AIndex >= Length(FCurrent)) then
    raise EPgsqlCursorError.Create(
      'PostgreSQL cursor: no current row cell ' + IntToStr(AIndex));
  Result := FCurrent[AIndex];
end;

function TPgsqlCursor.HasCurrent: Boolean;
begin
  Result := FHasCurrent and (not FFinished);
end;

procedure TPgsqlCursor.Abandon;
var
  Msg: TPgsqlOwnedMessage;
  Drained: Int64;
begin
  if FPump = nil then
    Exit;
  Drained := 0;
  try
    while (not FPump.Done) and (Drained <= PgsqlSessionAbandonByteCap) do
    begin
      Msg := FSession.RecvFrame(FReader, FDeadlineMs, 'extended-abandon');
      try
        Drained := Drained + Int64(Length(Msg.Encode()));
        FPump.Feed(Msg.Encode());
      finally
        Msg.Free();
      end;
      if not FPump.Step() then
        Break;
    end;
  except
    on E: Exception do
    begin
      FSession.Invalidate();
      raise;
    end;
  end;
  if not FPump.Done then
  begin
    { Cap exceeded: stop draining and retire the session — unread bytes
      may still be in flight. }
    FSession.Invalidate();
  end
  else
    NoteOutcomeStatus();
end;

procedure TPgsqlCursor.Finish;
var
  PumpGone: Boolean;
begin
  { The first Finish always reports the retained server failure — even
    when a fetch already surfaced it — so callers that only call Finish
    still observe the failure. Later calls are quiet no-ops. }
  if FFinishCalled then
    Exit;
  FFinishCalled := True;
  PumpGone := (FPump = nil);
  try
    if (not PumpGone) and (not FPump.Done) and (not FFinished) then
      Abandon();
  finally
    FFinished := True;
    FHasCurrent := False;
    ReleaseOp();
  end;
  if not PumpGone then
    RaiseStored();
end;

procedure TPgsqlCursor.Abort;
begin
  if FFinished then
  begin
    FFinishCalled := True;
    Exit;
  end;
  try
    try
      if (FPump <> nil) and (not FPump.Done) then
        Abandon();
    except
      on E: Exception do
        ;
    end;
  finally
    FFinished := True;
    FFinishCalled := True;
    FHasCurrent := False;
    ReleaseOp();
  end;
end;

function TPgsqlCursor.Done: Boolean;
begin
  if FFinished then
  begin
    Result := True;
    Exit;
  end;
  if FPump = nil then
  begin
    Result := True;
    Exit;
  end;
  Result := FPump.Done;
end;

function TPgsqlCursor.Tag: TPgsqlCommandResult;
begin
  Result.Tag := '';
  Result.Rows := -1;
  if (FPump <> nil) and FPump.Done and FPump.Outcome.HasTag then
    Result := FPump.Outcome.Tag;
end;

function TPgsqlCursor.LastStmtName: string;
begin
  Result := FStmtName;
end;

function TPgsqlCursor.LastCacheHit: Boolean;
begin
  Result := FCacheHit;
end;

end.
