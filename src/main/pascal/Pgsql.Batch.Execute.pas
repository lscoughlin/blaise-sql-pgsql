{ PostgreSQL wire driver — batch Execute orchestration.

  Chunking/size/deadline policy plus ordered execution over the batch
  INSERT, UPDATE and DELETE implementations. The core dispatches only
  nonempty PrepareBatch queues (or their
  command-set snapshots) to the driver hook; this unit accepts those
  queues, checks statement shape, types and size thresholds before
  submission, and declines (return False, nothing batch-shaped sent) when
  the rewrite does not apply — the core then runs its ordered scalar
  fallback. Post-send failure raises with no fallback or replay.

  Policy:
  - At most MaxEntriesPerChunk entries per chunk and at most
    MaxPayloadBytesPerChunk estimated payload bytes per chunk. Estimates
    use bound-value sizes (PayloadSize for text/binary snapshots and
    inline text, fixed widths otherwise) plus the per-element length
    prefix; the per-chunk plan encode stays the exact gate.
  - One streamed text/bytea value larger than a whole chunk budget can
    never fit: decline with OVERSIZE_VALUE before submission so the
    caller uses the streaming scalar path instead of buffering an
    oversized array.
  - Whole-batch duplicate/null key proof (shared batch-key validator) runs
    before chunking, so duplicates can never split across chunk
    boundaries: DUP_KEYS/NULL_KEY decline the whole batch to the ordered
    scalar fallback, which preserves the later value.
  - Every chunk runs back to back on the same session object under the
    caller's lease. The unit never issues transaction control, so the
    caller's transaction context (autocommit, explicit transaction or a
    command set's owned/joined transaction with its savepoint
    boundaries) is preserved. In autocommit, earlier acknowledged chunks
    can remain committed if a later chunk fails.
  - One Parse+Bind per chunk, each carrying one binary array per target
    column (format code 1). The rewrite SQL is N-independent: values
    never enter the shape cache key, and every chunk reuses the same
    parsed statement text, so the prepare cache serves one server plan.
  - Per-entry results assemble in AddBatch order across chunk boundaries
    (chunkStart + (ord - 1) for UPDATE/DELETE; per-chunk key mapping for
    INSERT). Never claim an ordinal or acknowledged count the server did
    not supply: on a later-chunk failure the error carries the known
    acknowledged prefix (AckedEntries = chunkStart) and an unknown input
    index (EntryIndex = -1).
  - The catalog probe runs once per batch; every chunk re-checks the
    session generation, so a mid-batch reset (new backend generation)
    raises instead of running against stale relation/type facts. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Batch.Execute;

interface

uses
  SysUtils, Async.Fibers,
  Sql.Types, Sql.Driver,
  Pgsql.Placeholders, Pgsql.Proto.Transport, Pgsql.Startup,
  Pgsql.Batch.Shape, Pgsql.Batch.Keys,
  Pgsql.Batch.Insert, Pgsql.Batch.Update, Pgsql.Batch.Delete,
  Pgsql.Session;

const
  { Driver name carried on batch-facing errors (mirrors the Keys unit,
    which owns the batch error constructor). }
  PgsqlExecDriver = 'blaise-sql-pgsql';

const
  { Largest batch slice per Parse+Bind. Bounds one Bind message and the
    client memory held per chunk independently of the queue length. }
  PgsqlBatchMaxEntriesPerChunk = 512;
  { Estimated payload budget per chunk (4 MiB). Keeps one Bind well
    under frame/buffer budgets; the plan encode stays the exact gate. }
  PgsqlBatchMaxPayloadBytesPerChunk = 4194304;

type
  { Local dynamic value list for the whole-batch key proof (open-array
    parameters cannot be resized). }
  TPgsqlBatchValueList = array of TSqlValue;

  { Chunking thresholds for one Execute call. }
  TPgsqlBatchPolicy = record
    MaxEntriesPerChunk: Int;
    MaxPayloadBytesPerChunk: Int64;
  end;

  { Observable outcome of one Execute call: the fixture path recording.
    Accepted True means the driver owned every entry (Chunks executions,
    one Parse+Bind each); False means nothing batch-shaped was sent and
    Decline names the stable reason for the scalar fallback. }
  TPgsqlBatchOutcome = record
    Accepted: Boolean;
    Chunks: Int;
    Entries: Int;
    Decline: string;
  end;

{ Default chunking thresholds. }
function PgsqlDefaultBatchPolicy: TPgsqlBatchPolicy;

{ Estimated encoded bytes for one entry's bound values (element payloads
  plus per-element length prefixes and a fixed per-entry overhead).
  Never raises; unknown kinds use a conservative constant. }
function PgsqlEstimateBatchEntryBytes(
  const AEntry: TSqlBoundCommand): Int64;

{ Execute a PrepareBatch queue (or its command-set snapshot) through the
  UNNEST rewrites. Returns True with one ordered result per input when
  the driver owns the batch, False with a stable Decline when the caller
  must use the scalar path. Raises on post-send failure (no fallback or
  replay); a later-chunk failure reports AckedEntries = chunkStart and
  EntryIndex = -1. Uses one catalog probe, one session, and the caller's
  absolute deadline for every chunk. }
function PgsqlExecBatch(ASession: TPgsqlSession;
  AShapes: TPgsqlShapeCache;
  const AEntries: array of TSqlBoundCommand;
  const APolicy: TPgsqlBatchPolicy; ADeadlineMs: Int64;
  out AResults: TSqlCommandResultArray;
  out AOutcome: TPgsqlBatchOutcome): Boolean;

implementation

function ExecFail(const AMsg: string): ESqlError;
begin
  Result := PgsqlBatchError('batch-exec', AMsg);
end;

{ Convert a post-send server refusal into the batch-facing error, tagged
  with the known acknowledged prefix and an unknown input index. The
  verdict mirrors the server branch of the Sql.Pgsql MapError contract:
  connection-class states (08) retire the session, everything else is a
  usable abort with the SQLSTATE preserved. Cancellation is never
  converted: callers re-raise EFiberCancelled untouched. }
function ChunkServerFailure(E: EPgsqlServerError;
  AChunkStart: Int): ESqlError;
var
  State: string;
  Disp: TSqlSessionDisposition;
begin
  State := E.SqlState;
  if (Length(State) >= 2) and (Byte(State[0]) = 48) and
    (Byte(State[1]) = 56) then
    Disp := sdRetire
  else
    Disp := sdUsable;
  Result := ESqlError.Create(E.Message, PgsqlExecDriver, 'batch-exec',
    State, 0, Disp);
  Result.AckedEntries := AChunkStart;
  Result.EntryIndex := -1;
end;

{ Stamp the known acknowledged prefix and the unknown input index onto
  a batch-facing error, then re-raise it untouched. Non-batch errors
  (transport, protocol, cancellation) propagate raw: Sql.Pgsql MapError
  owns their verdicts, exactly as on the single-chunk path. }
procedure StampChunkFailure(E: ESqlError; AChunkStart: Int);
begin
  E.AckedEntries := AChunkStart;
  E.EntryIndex := -1;
end;

function PgsqlDefaultBatchPolicy: TPgsqlBatchPolicy;
begin
  Result.MaxEntriesPerChunk := PgsqlBatchMaxEntriesPerChunk;
  Result.MaxPayloadBytesPerChunk := PgsqlBatchMaxPayloadBytesPerChunk;
end;

function PgsqlEstimateBatchEntryBytes(
  const AEntry: TSqlBoundCommand): Int64;
var
  I: Int;
  V: TSqlValue;
  S: Int64;
begin
  { 64 bytes fixed per-entry overhead plus, per bind, the 4-byte array
    element length prefix and the estimated payload. }
  Result := 64;
  I := 0;
  while I < Length(AEntry.Binds) do
  begin
    V := AEntry.Binds[I];
    Result := Result + 4;
    if not V.Exists or V.IsNull then
    begin
      I := I + 1;
      Continue;
    end;
    case V.SqlKind of
      skBoolean:
        S := 1;
      skInt64, skUInt64, skFloat64, skInstant:
        S := 8;
      skUuid, skDuration:
        S := 16;
      skDate:
        S := 4;
      skTime, skDateTime:
        S := 8;
      skDecimal:
        S := 32;
      skText, skJson, skXml, skBinary:
        begin
          S := V.PayloadSize();
          if S < 0 then
            S := 32;
        end;
    else
      S := 32;
    end;
    Result := Result + S;
    I := I + 1;
  end;
end;

{ Whole-batch uniform-queue guard: one statement, one pattern. The core
  sends only PrepareBatch queues, so distinct SQL here is a programming
  error routed to the scalar path, never to a mixed rewrite. }
function CheckUniform(const AEntries: array of TSqlBoundCommand;
  out ADecline: string): Boolean;
var
  I: Int;
begin
  Result := False;
  ADecline := 'MIXED_STATEMENTS';
  I := 1;
  while I < Length(AEntries) do
  begin
    if (AEntries[I].Sql <> AEntries[0].Sql) or
      (AEntries[I].Pattern <> AEntries[0].Pattern) then
      Exit;
    I := I + 1;
  end;
  ADecline := '';
  Result := True;
end;

{ Oversize pre-scan: one value larger than a whole chunk budget can never
  fit any chunk. Decline the batch before submission so the caller uses
  the streaming scalar path instead of buffering an oversized array. }
function CheckOversize(const AEntries: array of TSqlBoundCommand;
  const APolicy: TPgsqlBatchPolicy; out ADecline: string): Boolean;
var
  I, J: Int;
  S: Int64;
begin
  Result := False;
  ADecline := 'OVERSIZE_VALUE';
  I := 0;
  while I < Length(AEntries) do
  begin
    J := 0;
    while J < Length(AEntries[I].Binds) do
    begin
      S := AEntries[I].Binds[J].PayloadSize();
      if (S >= 0) and (S > APolicy.MaxPayloadBytesPerChunk) then
        Exit;
      J := J + 1;
    end;
    I := I + 1;
  end;
  ADecline := '';
  Result := True;
end;

{ Key column values across the whole batch for the U4/U6 duplicate proof.
  Runs before chunking so duplicates can never split across chunk
  boundaries. Returns False with a stable decline when the shape carries
  no provable key position. }
function WholeBatchKeys(const AShape: TPgsqlBatchShape;
  const AEntries: array of TSqlBoundCommand;
  out AValues: TPgsqlBatchValueList; out ADecline: string): Boolean;
var
  I, KeyBind: Int;
begin
  Result := False;
  SetLength(AValues, 0);
  ADecline := 'KEY_LOOKUP';
  SetLength(AValues, Length(AEntries));
  I := 0;
  while I < Length(AEntries) do
  begin
    if Length(AEntries[I].Binds) <> Length(AEntries[0].Binds) then
    begin
      ADecline := 'MIXED_BINDS';
      SetLength(AValues, 0);
      Exit;
    end;
    if AShape.KeyIsNative then
      KeyBind := AShape.KeyMarkerOrdinal - 1
    else
      KeyBind := AShape.KeyMarkerOrdinal;
    if (KeyBind < 0) or (KeyBind >= Length(AEntries[I].Binds)) then
    begin
      ADecline := 'BIND_LOOKUP';
      SetLength(AValues, 0);
      Exit;
    end;
    AValues[I] := AEntries[I].Binds[KeyBind];
    I := I + 1;
  end;
  ADecline := '';
  Result := True;
end;

procedure SliceEntries(const AEntries: array of TSqlBoundCommand;
  AStart, ACount: Int; out ASlice: TSqlBoundCommandArray);
var
  I: Int;
begin
  SetLength(ASlice, ACount);
  I := 0;
  while I < ACount do
  begin
    ASlice[I] := AEntries[AStart + I];
    I := I + 1;
  end;
end;

procedure AppendResults(var ADst: TSqlCommandResultArray;
  const ASrc: TSqlCommandResultArray);
var
  I: Int;
begin
  I := 0;
  while I < Length(ASrc) do
  begin
    SqlAppendCommandResult(ADst, ASrc[I]);
    I := I + 1;
  end;
end;

function PgsqlExecBatch(ASession: TPgsqlSession;
  AShapes: TPgsqlShapeCache;
  const AEntries: array of TSqlBoundCommand;
  const APolicy: TPgsqlBatchPolicy; ADeadlineMs: Int64;
  out AResults: TSqlCommandResultArray;
  out AOutcome: TPgsqlBatchOutcome): Boolean;
var
  Shape: TPgsqlBatchShape;
  Cat: TPgsqlTableCatalog;
  N, ChunkStart, ChunkLen: Int;
  Acc: Int64;
  E: Int64;
  Gen: Int64;
  InsPlan: TPgsqlInsertPlan;
  UpdPlan: TPgsqlUpdatePlan;
  DelPlan: TPgsqlDeletePlan;
  Slice: TSqlBoundCommandArray;
  ChunkRes: TSqlCommandResultArray;
  KeyValues: TPgsqlBatchValueList;
  KeyBytes: TStringArray;
  KeyDecline: string;
  KeyCol: Int;
  MaxEntries: Int;
  MaxBytes: Int64;
  FirstDecline: string;
begin
  Result := False;
  AResults := nil;
  AOutcome.Accepted := False;
  AOutcome.Chunks := 0;
  AOutcome.Entries := Length(AEntries);
  AOutcome.Decline := 'NO_ENTRIES';
  if Length(AEntries) = 0 then
    Exit;
  if AShapes = nil then
  begin
    AOutcome.Decline := 'NO_SHAPE_CACHE';
    Exit;
  end;
  if ASession = nil then
  begin
    AOutcome.Decline := 'NO_SESSION';
    Exit;
  end;
  MaxEntries := APolicy.MaxEntriesPerChunk;
  if MaxEntries < 1 then
    MaxEntries := 1;
  MaxBytes := APolicy.MaxPayloadBytesPerChunk;
  if MaxBytes < 1024 then
    MaxBytes := 1024;
  if not CheckUniform(AEntries, AOutcome.Decline) then
    Exit;
  if not CheckOversize(AEntries, APolicy, AOutcome.Decline) then
    Exit;
  Shape := AShapes.Get(AEntries[0].Sql, ppColon,
    PgsqlDefaultLexicalSettings());
  if not Shape.Ok then
  begin
    AOutcome.Decline := Shape.Decline;
    Exit;
  end;
  N := Length(AEntries);
  { Whole-batch duplicate/null proof for UPDATE/DELETE before chunking:
    duplicates can never split across chunk boundaries. The ordered
    scalar fallback preserves the later value. }
  if (Shape.Kind = bsUpdate) or (Shape.Kind = bsDelete) then
  begin
    if not WholeBatchKeys(Shape, AEntries, KeyValues, AOutcome.Decline) then
      Exit;
  end;
  try
    Cat := PgsqlFetchTableCatalog(ASession, Shape.Schema, Shape.Table,
      Shape.HasSchema, ADeadlineMs);
  except
    on Ex: EFiberCancelled do
      raise;
    on Ex: Exception do
    begin
      { Probe I/O failure: the scalar fallback surfaces the real error
        per entry instead of masking it behind a rewrite decline. }
      AOutcome.Decline := 'CATALOG_PROBE';
      Exit;
    end;
  end;
  if not Cat.Found then
  begin
    AOutcome.Decline := 'NO_CATALOG_TABLE';
    Exit;
  end;
  if (Shape.Kind = bsUpdate) or (Shape.Kind = bsDelete) then
  begin
    { Prove the key over the whole batch now; per-chunk planners repeat
      the cheap check on their slice. }
    SetLength(KeyBytes, 0);
    KeyDecline := '';
    KeyCol := PgsqlCatalogColumnIndex(Cat, Shape.KeyColumn);
    if KeyCol < 0 then
    begin
      AOutcome.Decline := 'MISSING_COLUMN';
      Exit;
    end;
    if not PgsqlCheckBatchKeys(Cat.Columns[KeyCol].Oid, KeyValues,
      KeyBytes, KeyDecline) then
    begin
      AOutcome.Decline := KeyDecline;
      Exit;
    end;
  end;
  Gen := ASession.Generation();
  FirstDecline := '';
  SetLength(AResults, 0);
  try
    ChunkStart := 0;
    while ChunkStart < N do
    begin
      if ASession.Generation() <> Gen then
        raise ExecFail(
          'PostgreSQL batch chunk crossed a session generation change');
      ChunkLen := 0;
      Acc := 0;
      while (ChunkStart + ChunkLen < N) and
        (ChunkLen < MaxEntries) do
      begin
        E := PgsqlEstimateBatchEntryBytes(AEntries[ChunkStart +
          ChunkLen]);
        if (ChunkLen > 0) and (Acc + E > MaxBytes) then
          Break;
        Acc := Acc + E;
        ChunkLen := ChunkLen + 1;
      end;
      SliceEntries(AEntries, ChunkStart, ChunkLen, Slice);
      ChunkRes := nil;
      case Shape.Kind of
        bsInsert:
          begin
            if not PgsqlPlanBatchInsert(Shape, Cat, Slice, InsPlan) then
            begin
              if AOutcome.Chunks > 0 then
                raise ExecFail(
                  'PostgreSQL batch INSERT chunk declined after ' +
                  IntToStr(AOutcome.Chunks) + ' chunks (' +
                  InsPlan.Decline + ')');
              FirstDecline := InsPlan.Decline;
              Break;
            end;
            try
              ChunkRes := PgsqlRunBatchInsert(ASession, InsPlan,
                ChunkLen, ADeadlineMs);
            except
              on Ex: EFiberCancelled do
                raise;
              on Ex: ESqlError do
              begin
                StampChunkFailure(Ex, ChunkStart);
                raise;
              end;
              on Ex: EPgsqlServerError do
                raise ChunkServerFailure(Ex, ChunkStart);
            end;
          end;
        bsUpdate:
          begin
            if not PgsqlPlanBatchUpdate(Shape, Cat, Slice, UpdPlan) then
            begin
              if AOutcome.Chunks > 0 then
                raise ExecFail(
                  'PostgreSQL batch UPDATE chunk declined after ' +
                  IntToStr(AOutcome.Chunks) + ' chunks (' +
                  UpdPlan.Decline + ')');
              FirstDecline := UpdPlan.Decline;
              Break;
            end;
            try
              ChunkRes := PgsqlRunBatchUpdate(ASession, UpdPlan,
                ChunkLen, ADeadlineMs);
            except
              on Ex: EFiberCancelled do
                raise;
              on Ex: ESqlError do
              begin
                StampChunkFailure(Ex, ChunkStart);
                raise;
              end;
              on Ex: EPgsqlServerError do
                raise ChunkServerFailure(Ex, ChunkStart);
            end;
          end;
        bsDelete:
          begin
            if not PgsqlPlanBatchDelete(Shape, Cat, Slice, DelPlan) then
            begin
              if AOutcome.Chunks > 0 then
                raise ExecFail(
                  'PostgreSQL batch DELETE chunk declined after ' +
                  IntToStr(AOutcome.Chunks) + ' chunks (' +
                  DelPlan.Decline + ')');
              FirstDecline := DelPlan.Decline;
              Break;
            end;
            try
              ChunkRes := PgsqlRunBatchDelete(ASession, DelPlan,
                ChunkLen, ADeadlineMs);
            except
              on Ex: EFiberCancelled do
                raise;
              on Ex: ESqlError do
              begin
                StampChunkFailure(Ex, ChunkStart);
                raise;
              end;
              on Ex: EPgsqlServerError do
                raise ChunkServerFailure(Ex, ChunkStart);
            end;
          end;
      else
        begin
          { Unreachable: unsupported shapes exit before the probe. Kept
            so a future kind can never run a half-planned chunk. }
          FirstDecline := Shape.Decline;
          Break;
        end;
      end;
      try
        if ChunkRes = nil then
          raise ExecFail(
            'PostgreSQL batch chunk returned no results for ' +
            IntToStr(ChunkLen) + ' entries');
        if Length(ChunkRes) <> ChunkLen then
          raise ExecFail(
            'PostgreSQL batch chunk returned ' +
            IntToStr(Length(ChunkRes)) + ' results for ' +
            IntToStr(ChunkLen) + ' entries');
        AppendResults(AResults, ChunkRes);
      finally
      end;
      AOutcome.Chunks := AOutcome.Chunks + 1;
      ChunkStart := ChunkStart + ChunkLen;
    end;
    if FirstDecline <> '' then
    begin
      { Nothing batch-shaped was sent: hand the empty accumulator back
        and let the caller run the scalar fallback. }
      AOutcome.Decline := FirstDecline;
      AResults := nil;
      Result := False;
      Exit;
    end;
  except
    on Ex: Exception do
    begin
      AResults := nil;
      raise;
    end;
  end;
  AOutcome.Accepted := True;
  AOutcome.Decline := '';
  Result := True;
end;

end.
