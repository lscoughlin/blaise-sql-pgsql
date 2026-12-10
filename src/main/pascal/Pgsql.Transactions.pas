{ PostgreSQL wire driver — transaction control.

  Owns the transaction-control vocabulary and its execution over an
  already-authenticated physical session (startup and connection owns the
  socket; extended-query owns the extended-query pump; session owns the live
  session object):

  - Vocabulary: BEGIN with mapped isolation/read-only/deferrable options,
    COMMIT, ROLLBACK, SAVEPOINT / ROLLBACK TO SAVEPOINT / RELEASE SAVEPOINT
    with lossless quoted names, and the out-of-transaction session reset.
  - Eligibility: every caller-issued command set passes PgsqlCheckUserSql
    first — The placeholder classifier rejects caller transaction and savepoint
    control on every SQL path before submission (including the PostgreSQL
    aliases END and ABORT), multiple commands are rejected, and forms
    whose transaction boundary for the requested writes cannot be
    established never reach the wire.
  - Execution: TPgsqlTxPump runs one simple-protocol (Query message)
    control statement over any IPgsqlTransport and classifies the backend
    reply — CommandComplete tags, server status I/T/E from ReadyForQuery,
    notices, settings and the retained SQLSTATE failure — with no
    automatic replay. Control statements return no rows: any DataRow
    reply fails the pump, so a caller-issued SELECT can never smuggle
    reads through the control path.
  - Verdicts: a COMMIT that answers with a server error aborted (never
    committed); a COMMIT whose acknowledgement is lost to EOF or timeout
    is unknown (never reported committed). PgsqlCommitVerdictForError
    maps a caught exception to exactly that distinction.
  - Tracking: TPgsqlTxTracker mirrors the session I/T/E state and the
    active savepoint stack so the test suite can serialize the small
    session integration deterministically.

  Admitted forms: single non-transaction-control statements (the gate
  allows SET, LISTEN and ordinary DML/SELECT through to the control
  pump, but any row-bearing reply fails — Pgsql.Session owns general queries).
  Rejected: transaction/savepoint control in any spelling,
  multi-command strings, empty or comment-only input.

  Sequence gaps: nextval/identity sequences advance outside the database
  transaction — an identity-backed insert followed by rollback leaves no
  row, and a later insert receives a new (higher) sequence value. The
  live suite proves the gap. Effects external to the database transaction
  (advisory locks, LISTEN/NOTIFY subscriptions, temporary objects beyond
  DISCARD ALL, dblink-style side channels) are not undone by rollback;
  tests must not depend on them.

  The prepare-cache generation (extended-query) belongs to the session reset:
  after PgsqlResetSession the caller must also Reset its TPgsqlPrepareCache —
  DISCARD ALL deallocates every server-side plan, so cached statement names are
  stale.

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Transactions;

interface

uses
  SysUtils, StrUtils,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Wire,
  Pgsql.Proto.Results, Pgsql.Proto.Transport, Pgsql.Proto.Startup,
  Pgsql.Placeholders, Pgsql.Transport, Pgsql.Startup;

const
  { Longest PostgreSQL identifier in bytes (NAMEDATALEN - 1). Longer
    savepoint names are rejected, never truncated: truncation would let
    two distinct names collide into one quoted form. }
  PgsqlMaxIdentBytes = 63;
  { Cap on retained NoticeResponse entries per control execution (the
    total is still counted). Mirrors the G8 notice cap. }
  PgsqlTxMaxNotices = 16;
  { Cap on retained ParameterStatus entries per control execution. }
  PgsqlTxMaxSettings = 32;
  { Session reset statement: releases plans, temp state and session
    settings. Valid only outside any transaction (PgsqlRequireIdle). }
  PgsqlSessionResetSql = 'DISCARD ALL';

type
  { Transaction-control failure: bad options, bad savepoint names,
    rejected caller SQL, out-of-state verbs, unexpected backend shapes.
    Post-send server failures surface as EPgsqlServerError (typed
    diagnostic with SQLSTATE) instead, so the coordinator catches one
    class for every server refusal. }
  EPgsqlTxError = class(EPgsqlError);

  { Isolation levels the driver maps onto BEGIN. }
  TPgsqlIsolation = (
    piReadCommitted,
    piRepeatableRead,
    piSerializable
  );

  { BEGIN options. Deferrable is valid only with serializable read-only
    (the server rule); anything else is rejected client-side before any
    byte is sent. }
  TPgsqlTxOptions = record
    Isolation: TPgsqlIsolation;
    ReadOnly: Boolean;
    Deferrable: Boolean;
  end;

  { One captured ParameterStatus (server setting report) observed during
    a control execution. }
  TPgsqlTxSetting = record
    Name: string;
    Value: string;
  end;

  { Owned outcome of one simple-protocol control execution. Rows holds
    every DataRow received — control statements must produce none, and
    the control verbs reject any outcome that carries them. }
  TPgsqlTxOutcome = record
    Columns: TPgsqlRowColumns;
    HasColumns: Boolean;
    Rows: array of TPgsqlRowCells;
    Tag: TPgsqlCommandResult;
    HasTag: Boolean;
    Notices: array of TPgsqlNotice;
    NoticeTotal: Int;
    Settings: array of TPgsqlTxSetting;
    ReadyStatus: TPgsqlReadyStatus;
    EmptyQuery: Boolean;
  end;

  { What a COMMIT attempt proved. Committed only when the server
    answered COMMIT and ReadyForQuery; aborted when the server refused;
    unknown when the acknowledgement was lost (EOF/timeout) — never
    reported committed. }
  TPgsqlCommitVerdict = (
    cvCommitted,
    cvAborted,
    cvUnknown
  );

  { One control execution's backend classifier. Feed backend bytes (any
    split); Step consumes one frame when complete and returns False when
    more bytes are needed. RunToReady loops until ReadyForQuery, then
    Check raises the retained server failure, if any — exactly once, as
    EPgsqlServerError with the SQLSTATE. After Done, further Feed/Step
    calls raise (a new execution needs a new pump). }
  TPgsqlTxPump = class
  private
    FReader: TPgsqlReader;
    FDone: Boolean;
    FFailed: Boolean;
    FFailure: TPgsqlNotice;
    FDraining: Boolean;
    FDrained: Int;
    FGotCommand: Boolean;
    FResult: TPgsqlTxOutcome;
    procedure TakeFrame(out AMsg: TPgsqlOwnedMessage);
    procedure OnFrame(AMsg: TPgsqlOwnedMessage);
    procedure OnCommandComplete(const APayload: string);
    procedure OnRowDescription(const APayload: string);
    procedure OnDataRow(const APayload: string);
    procedure OnEmptyQuery;
    procedure OnError(const APayload: string);
    procedure OnNotice(const APayload: string);
    procedure OnParameterStatus(const APayload: string);
    procedure OnReady(const APayload: string);
    procedure AddNotice(const ANotice: TPgsqlNotice);
    procedure AddSetting(const AName, AValue: string);
    procedure CheckRowAllowed(const AWhat: string);
  public
    constructor Create;
    destructor Destroy; override;
    procedure Feed(const AChunk: string);
    { Consume one frame; False when the next frame is still partial.
      Raises EPgsqlTxError / EPgsqlFrameError on violations. }
    function Step: Boolean;
    { Loops Step until Done, then Check. Raises EPgsqlFrameError when
      the fed bytes end mid-frame. }
    procedure RunToReady;
    { Raise the retained server failure (EPgsqlServerError with
      SQLSTATE). No-op when the execution succeeded. Sticky. }
    procedure Check;
    property Done: Boolean read FDone;
    property HasFailure: Boolean read FFailed;
    property Failure: TPgsqlNotice read FFailure;
    { Frames discarded after the error while draining to ReadyForQuery. }
    property Drained: Int read FDrained;
    property Outcome: TPgsqlTxOutcome read FResult;
  end;

  { Session-side transaction state for the coordinator: mirrors the
    server I/T/E status and the active savepoint stack. Sync advances
    the flags from each observed ReadyForQuery; the Check* guards reject
    out-of-state verbs before submission; the savepoint verbs maintain
    the stack (rollback-to keeps the named savepoint and drops later
    ones; release drops the named savepoint and later ones). }
  TPgsqlTxTracker = class
  private
    FInTx: Boolean;
    FFailed: Boolean;
    FSavepoints: array of string;
    function IndexOf(const AName: string): Int;
  public
    constructor Create;
    destructor Destroy; override;
    { Advance flags from an observed ReadyForQuery status. Landing idle
      also clears the savepoint stack (commit/rollback ended the
      transaction). }
    procedure Sync(AStatus: TPgsqlReadyStatus);
    { Forget everything (reconnect or DISCARD ALL — new backend
      generation for prepared plans, fresh transaction state). }
    procedure Reset;
    function InTransaction: Boolean;
    function Failed: Boolean;
    function SavepointDepth: Int;
    function HasSavepoint(const AName: string): Boolean;
    { Raise unless a BEGIN may be issued now. }
    procedure CheckBegin;
    { Raise unless a COMMIT/ROLLBACK may be issued now. }
    procedure CheckControl(const AWhat: string);
    { Raise unless a savepoint may be established or released now
      (in-transaction and not failed). }
    procedure CheckRecoverable(const AWhat: string);
    { Record a savepoint established by the server. Rejects duplicates
      (the driver keeps the boundary explicit) and bad names. }
    procedure PushSavepoint(const AName: string);
    { Record a server-side release. The named savepoint must be active. }
    procedure ReleaseSavepoint(const AName: string);
    { Record a server-side rollback-to. Allowed while failed (this is
      the recovery path); the named savepoint survives, later ones go.
      The named savepoint must be active. }
    procedure RollbackToSavepoint(const AName: string);
  end;

{ Default BEGIN options: read committed, read write, not deferrable. }
function PgsqlDefaultTxOptions: TPgsqlTxOptions;

{ Canonical BEGIN for the options. Raises EPgsqlTxError when Deferrable
  is combined with anything but serializable read-only. }
function PgsqlBeginSql(const AOptions: TPgsqlTxOptions): string;

{ Plain control statements. }
function PgsqlCommitSql: string;
function PgsqlRollbackSql: string;

{ Savepoint statements with losslessly quoted names. Each validates the
  name first (empty, NUL and over-limit names raise EPgsqlTxError). }
function PgsqlSavepointSql(const AName: string): string;
function PgsqlRollbackToSql(const AName: string): string;
function PgsqlReleaseSql(const AName: string): string;

{ Quote one identifier losslessly (double every embedded quote).
  Raises EPgsqlTxError on empty, NUL-bearing or over-limit names. }
function PgsqlQuoteIdent(const AName: string): string;

{ Reject empty, NUL-bearing or over-limit savepoint names. }
procedure PgsqlValidateSavepointName(const AName: string);

{ Reject duplicate names in one active set (exact match). }
procedure PgsqlCheckSavepointCollisions(const ANames: array of string);

{ Gate every caller-issued command set before submission: rejects
  caller transaction/savepoint control (any spelling, incl. END/ABORT)
  and anything but exactly one command. Raises EPgsqlTxError naming
  counts only — never SQL text. }
procedure PgsqlCheckUserSql(const ASql: string;
  APattern: TPgsqlPlaceholderPattern;
  const ALex: TPgsqlLexicalSettings);

{ Map a ReadyForQuery status byte onto the session status. Raises
  EPgsqlTxError on any other byte. }
function PgsqlMapReadyStatus(AStatus: Byte): TPgsqlReadyStatus;

{ Raise EPgsqlTxError unless the session is idle (for DISCARD ALL). }
procedure PgsqlRequireIdle(AStatus: TPgsqlReadyStatus; const AWhat: string);

{ Raise EPgsqlTxError when a control outcome carries rows. }
procedure PgsqlRequireNoRows(const AOutcome: TPgsqlTxOutcome;
  const AWhat: string);

{ Run one simple-protocol control statement to ReadyForQuery over
  ATransport and return its outcome. Raises EPgsqlServerError (SQLSTATE)
  on server refusal, EPgsqlTransportError/EPgsqlTimeout on loss — the
  transport errors propagate untouched, so FiberCancel still surfaces
  as EFiberCancelled. }
function PgsqlExecControl(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  const ASql: string; ADeadlineMs: Int64): TPgsqlTxOutcome;

{ Map a caught COMMIT exception onto its verdict: a server refusal
  aborted the transaction; anything else (loss, timeout, framing) is
  unknown. Never committed — the success path returns the outcome, it
  never raises. }
function PgsqlCommitVerdictForError(E: Exception): TPgsqlCommitVerdict;

{ Control verbs: send the statement, require a rowless reply with the
  expected tag, and Sync the tracker from the observed status.
  PgsqlCommitTx raises on failure (use PgsqlCommitVerdictForError on the
  caught exception); the rest raise EPgsqlTxError/EPgsqlServerError/
  transport errors. PgsqlResetSession requires idle, issues DISCARD ALL
  and Resets the tracker — the caller must also Reset its G8 prepare
  cache (every server-side plan is gone). }
procedure PgsqlBeginTx(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; const AOptions: TPgsqlTxOptions;
  ADeadlineMs: Int64);
procedure PgsqlCommitTx(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; ADeadlineMs: Int64);
procedure PgsqlRollbackTx(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; ADeadlineMs: Int64);
procedure PgsqlSavepointTx(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; const AName: string; ADeadlineMs: Int64);
procedure PgsqlRollbackToTx(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; const AName: string; ADeadlineMs: Int64);
procedure PgsqlReleaseTx(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; const AName: string; ADeadlineMs: Int64);
procedure PgsqlResetSession(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; ADeadlineMs: Int64);

implementation

function PgsqlDefaultTxOptions: TPgsqlTxOptions;
begin
  Result.Isolation := piReadCommitted;
  Result.ReadOnly := False;
  Result.Deferrable := False;
end;

function PgsqlIsolationName(AIsolation: TPgsqlIsolation): string;
begin
  if AIsolation = piRepeatableRead then
    Result := 'REPEATABLE READ'
  else if AIsolation = piSerializable then
    Result := 'SERIALIZABLE'
  else
    Result := 'READ COMMITTED';
end;

function PgsqlBeginSql(const AOptions: TPgsqlTxOptions): string;
begin
  if AOptions.Deferrable and
    ((AOptions.Isolation <> piSerializable) or (not AOptions.ReadOnly)) then
    raise EPgsqlTxError.Create(
      'G10: DEFERRABLE requires SERIALIZABLE READ ONLY');
  Result := 'BEGIN ISOLATION LEVEL ' + PgsqlIsolationName(AOptions.Isolation);
  if AOptions.ReadOnly then
    Result := Result + ' READ ONLY'
  else
    Result := Result + ' READ WRITE';
  if AOptions.Deferrable then
    Result := Result + ' DEFERRABLE';
end;

function PgsqlCommitSql: string;
begin
  Result := 'COMMIT';
end;

function PgsqlRollbackSql: string;
begin
  Result := 'ROLLBACK';
end;

procedure PgsqlValidateSavepointName(const AName: string);
var
  I: Int;
begin
  if Length(AName) = 0 then
    raise EPgsqlTxError.Create('G10: empty savepoint name');
  if Length(AName) > PgsqlMaxIdentBytes then
    raise EPgsqlTxError.Create('G10: savepoint name too long (' +
      IntToStr(Length(AName)) + ' bytes, max ' +
      IntToStr(PgsqlMaxIdentBytes) + ')');
  I := 0;
  while I < Length(AName) do
  begin
    if Byte(AName[I]) = 0 then
      raise EPgsqlTxError.Create('G10: savepoint name holds NUL');
    I := I + 1;
  end;
end;

function PgsqlQuoteIdent(const AName: string): string;
var
  SB: TStringBuilder;
  I: Int;
begin
  PgsqlValidateSavepointName(AName);
  SB := TStringBuilder.Create();
  try
    SB.AppendByte(34);
    I := 0;
    while I < Length(AName) do
    begin
      if Byte(AName[I]) = 34 then
        SB.AppendByte(34);
      SB.AppendByte(Byte(AName[I]));
      I := I + 1;
    end;
    SB.AppendByte(34);
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

procedure PgsqlCheckSavepointCollisions(const ANames: array of string);
var
  I, J: Int;
begin
  I := 0;
  while I < Length(ANames) do
  begin
    J := I + 1;
    while J < Length(ANames) do
    begin
      if ANames[I] = ANames[J] then
        raise EPgsqlTxError.Create(
          'G10: duplicate savepoint name in active set');
      J := J + 1;
    end;
    I := I + 1;
  end;
end;

function PgsqlSavepointSql(const AName: string): string;
begin
  Result := 'SAVEPOINT ' + PgsqlQuoteIdent(AName);
end;

function PgsqlRollbackToSql(const AName: string): string;
begin
  Result := 'ROLLBACK TO SAVEPOINT ' + PgsqlQuoteIdent(AName);
end;

function PgsqlReleaseSql(const AName: string): string;
begin
  Result := 'RELEASE SAVEPOINT ' + PgsqlQuoteIdent(AName);
end;

procedure PgsqlCheckUserSql(const ASql: string;
  APattern: TPgsqlPlaceholderPattern;
  const ALex: TPgsqlLexicalSettings);
var
  T: TPgsqlTranslation;
  N: Int;
begin
  T := PgsqlTokenize(ASql, APattern, ALex);
  if PgsqlIsTransactionControl(T) then
    raise EPgsqlTxError.Create(
      'G10: caller-issued transaction control rejected');
  N := PgsqlCommandCount(T);
  if N <> 1 then
    raise EPgsqlTxError.Create(
      'G10: exactly one command required, found ' + IntToStr(N));
end;

function PgsqlMapReadyStatus(AStatus: Byte): TPgsqlReadyStatus;
begin
  if AStatus = PgsqlReadyIdle then
    Result := rsIdle
  else if AStatus = PgsqlReadyInTx then
    Result := rsInTransaction
  else if AStatus = PgsqlReadyFailed then
    Result := rsFailedTransaction
  else
    raise EPgsqlTxError.Create('G10: bad ReadyForQuery status');
end;

procedure PgsqlRequireIdle(AStatus: TPgsqlReadyStatus; const AWhat: string);
begin
  if AStatus <> rsIdle then
    raise EPgsqlTxError.Create('G10: ' + AWhat + ' requires idle session');
end;

procedure PgsqlRequireNoRows(const AOutcome: TPgsqlTxOutcome;
  const AWhat: string);
begin
  if AOutcome.HasColumns or (Length(AOutcome.Rows) > 0) then
    raise EPgsqlTxError.Create(
      'G10: ' + AWhat + ' returned rows over the control path');
end;

{ TPgsqlTxPump }

constructor TPgsqlTxPump.Create;
begin
  inherited Create();
  FReader := TPgsqlReader.Create();
  FDone := False;
  FFailed := False;
  FDraining := False;
  FDrained := 0;
  FGotCommand := False;
  SetLength(FResult.Columns, 0);
  FResult.HasColumns := False;
  SetLength(FResult.Rows, 0);
  FResult.Tag.Tag := '';
  FResult.Tag.Rows := -1;
  FResult.HasTag := False;
  SetLength(FResult.Notices, 0);
  FResult.NoticeTotal := 0;
  SetLength(FResult.Settings, 0);
  FResult.ReadyStatus := rsIdle;
  FResult.EmptyQuery := False;
  FFailure.Severity := '';
  FFailure.SqlState := '';
  FFailure.Message := '';
  FFailure.Detail := '';
  FFailure.Hint := '';
end;

destructor TPgsqlTxPump.Destroy;
begin
  FReader.Free();
  inherited Destroy();
end;

procedure TPgsqlTxPump.Feed(const AChunk: string);
begin
  if FDone then
    raise EPgsqlTxError.Create('G10: pump already complete');
  FReader.Feed(AChunk);
end;

procedure TPgsqlTxPump.TakeFrame(out AMsg: TPgsqlOwnedMessage);
begin
  if not PgsqlTakeBackendFrame(FReader, AMsg) then
  begin
    AMsg := nil;
    raise EPgsqlFrameError.Create('G10: backend bytes end mid-frame');
  end;
end;

function TPgsqlTxPump.Step: Boolean;
var
  Msg: TPgsqlOwnedMessage;
begin
  if FDone then
    raise EPgsqlTxError.Create('G10: pump already complete');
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

procedure TPgsqlTxPump.RunToReady;
begin
  while not FDone do
    if not Step() then
      raise EPgsqlFrameError.Create('G10: backend bytes end mid-frame');
  Check();
end;

procedure TPgsqlTxPump.Check;
begin
  if not FFailed then
    Exit;
  raise EPgsqlServerError.CreateFromNotice(FFailure);
end;

procedure TPgsqlTxPump.AddNotice(const ANotice: TPgsqlNotice);
begin
  FResult.NoticeTotal := FResult.NoticeTotal + 1;
  if Length(FResult.Notices) < PgsqlTxMaxNotices then
  begin
    SetLength(FResult.Notices, Length(FResult.Notices) + 1);
    FResult.Notices[High(FResult.Notices)] := ANotice;
  end;
end;

procedure TPgsqlTxPump.AddSetting(const AName, AValue: string);
begin
  if Length(FResult.Settings) >= PgsqlTxMaxSettings then
    raise EPgsqlTxError.Create('G10: too many ParameterStatus frames');
  SetLength(FResult.Settings, Length(FResult.Settings) + 1);
  FResult.Settings[High(FResult.Settings)].Name := AName;
  FResult.Settings[High(FResult.Settings)].Value := AValue;
end;

procedure TPgsqlTxPump.CheckRowAllowed(const AWhat: string);
begin
  { Row-bearing replies exist (SELECT-shaped) but never for the control
    statements this pump runs; the G9 session owns general queries. }
  if FDraining then
    Exit;
  if not FResult.HasColumns then
    raise EPgsqlTxError.Create('G10: ' + AWhat + ' before RowDescription');
end;

procedure TPgsqlTxPump.OnCommandComplete(const APayload: string);
var
  Parsed: TPgsqlCommandResult;
  Got: Int;
begin
  if FDraining then
  begin
    FDrained := FDrained + 1;
    Exit;
  end;
  if FGotCommand then
    raise EPgsqlTxError.Create('G10: second CommandComplete');
  Parsed := PgsqlParseCommandTag(APayload);
  Got := Length(FResult.Rows);
  if FResult.HasColumns then
  begin
    { Row-bearing reply: the tag count must agree with the received
      rows (the Execute-unlimited rule, simple-protocol edition). }
    if (Parsed.Rows < 0) or (Parsed.Rows <> Int64(Got)) then
      raise EPgsqlTxError.Create('G10: command tag count mismatch');
  end
  else
  begin
    { Control reply: no columns, hence no rows (OnDataRow refuses rows
      without a description outside the failure drain). }
    if Got <> 0 then
      raise EPgsqlTxError.Create('G10: rows without RowDescription');
  end;
  FResult.Tag := Parsed;
  FResult.HasTag := True;
  FGotCommand := True;
end;

procedure TPgsqlTxPump.OnRowDescription(const APayload: string);
begin
  if FDraining then
  begin
    FDrained := FDrained + 1;
    Exit;
  end;
  if FResult.HasColumns then
    raise EPgsqlTxError.Create('G10: second RowDescription');
  if FGotCommand then
    raise EPgsqlTxError.Create('G10: RowDescription after CommandComplete');
  FResult.Columns := PgsqlDecodeRowDescription(APayload);
  FResult.HasColumns := True;
end;

procedure TPgsqlTxPump.OnDataRow(const APayload: string);
var
  Cells: TPgsqlRowCells;
begin
  if FDraining then
  begin
    FDrained := FDrained + 1;
    Exit;
  end;
  CheckRowAllowed('DataRow');
  if FGotCommand then
    raise EPgsqlTxError.Create('G10: DataRow after CommandComplete');
  Cells := PgsqlDecodeDataRow(APayload, Length(FResult.Columns));
  SetLength(FResult.Rows, Length(FResult.Rows) + 1);
  FResult.Rows[High(FResult.Rows)] := Cells;
end;

procedure TPgsqlTxPump.OnEmptyQuery;
begin
  if FDraining then
  begin
    FDrained := FDrained + 1;
    Exit;
  end;
  if FGotCommand or FResult.HasColumns or
    (Length(FResult.Rows) > 0) then
    raise EPgsqlTxError.Create('G10: EmptyQueryResponse with results');
  FResult.EmptyQuery := True;
  FGotCommand := True;
end;

procedure TPgsqlTxPump.OnError(const APayload: string);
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

procedure TPgsqlTxPump.OnNotice(const APayload: string);
begin
  if FDraining then
  begin
    FDrained := FDrained + 1;
    Exit;
  end;
  AddNotice(PgsqlDecodeNotice(APayload));
end;

procedure TPgsqlTxPump.OnParameterStatus(const APayload: string);
var
  R: TPgsqlReader;
  Nm, Vl: string;
begin
  if FDraining then
  begin
    FDrained := FDrained + 1;
    Exit;
  end;
  R := TPgsqlReader.Create();
  try
    R.Feed(APayload);
    if not R.TryReadCString(Nm) then
      raise EPgsqlTxError.Create('G10: truncated ParameterStatus');
    if not R.TryReadCString(Vl) then
      raise EPgsqlTxError.Create('G10: truncated ParameterStatus');
  finally
    R.Free();
  end;
  AddSetting(Nm, Vl);
end;

procedure TPgsqlTxPump.OnReady(const APayload: string);
var
  St: Byte;
begin
  St := PgsqlDecodeReadyStatus(APayload);
  FResult.ReadyStatus := PgsqlMapReadyStatus(St);
  if (not FFailed) and (not FGotCommand) then
    raise EPgsqlTxError.Create('G10: ReadyForQuery without completion');
  FDone := True;
end;

procedure TPgsqlTxPump.OnFrame(AMsg: TPgsqlOwnedMessage);
begin
  if AMsg.Tag = PgsqlTagCommandComplete then
    OnCommandComplete(AMsg.Payload)
  else if AMsg.Tag = PgsqlTagRowDescription then
    OnRowDescription(AMsg.Payload)
  else if AMsg.Tag = PgsqlTagDataRow then
    OnDataRow(AMsg.Payload)
  else if AMsg.Tag = PgsqlTagEmptyQuery then
    OnEmptyQuery()
  else if AMsg.Tag = PgsqlTagErrorResponse then
    OnError(AMsg.Payload)
  else if AMsg.Tag = PgsqlTagNoticeResponse then
    OnNotice(AMsg.Payload)
  else if AMsg.Tag = PgsqlTagParameterStatus then
    OnParameterStatus(AMsg.Payload)
  else if AMsg.Tag = PgsqlTagNotification then
    { Asynchronous notification: legal at any time, carries no result
      state — counted as drained only on the failure path is wrong, so
      plainly ignore it here (the session reports it elsewhere). }
    { No-op. }
  else if AMsg.Tag = PgsqlTagReadyForQuery then
    OnReady(AMsg.Payload)
  else
    raise EPgsqlTxError.Create('G10: unexpected message ' +
      PgsqlBackendTagName(AMsg.Tag));
end;

{ TPgsqlTxTracker }

constructor TPgsqlTxTracker.Create;
begin
  inherited Create();
  FInTx := False;
  FFailed := False;
  SetLength(FSavepoints, 0);
end;

destructor TPgsqlTxTracker.Destroy;
begin
  inherited Destroy();
end;

procedure TPgsqlTxTracker.Sync(AStatus: TPgsqlReadyStatus);
begin
  if AStatus = rsIdle then
  begin
    FInTx := False;
    FFailed := False;
    SetLength(FSavepoints, 0);
  end
  else if AStatus = rsInTransaction then
  begin
    FInTx := True;
    FFailed := False;
  end
  else
  begin
    FInTx := True;
    FFailed := True;
  end;
end;

procedure TPgsqlTxTracker.Reset;
begin
  FInTx := False;
  FFailed := False;
  SetLength(FSavepoints, 0);
end;

function TPgsqlTxTracker.InTransaction: Boolean;
begin
  Result := FInTx;
end;

function TPgsqlTxTracker.Failed: Boolean;
begin
  Result := FFailed;
end;

function TPgsqlTxTracker.SavepointDepth: Int;
begin
  Result := Length(FSavepoints);
end;

function TPgsqlTxTracker.IndexOf(const AName: string): Int;
var
  I: Int;
begin
  Result := -1;
  I := 0;
  while I < Length(FSavepoints) do
  begin
    if FSavepoints[I] = AName then
      Result := I;
    I := I + 1;
  end;
end;

function TPgsqlTxTracker.HasSavepoint(const AName: string): Boolean;
begin
  Result := IndexOf(AName) >= 0;
end;

procedure TPgsqlTxTracker.CheckBegin;
begin
  if FInTx then
    raise EPgsqlTxError.Create('G10: BEGIN while already in transaction');
end;

procedure TPgsqlTxTracker.CheckControl(const AWhat: string);
begin
  if not FInTx then
    raise EPgsqlTxError.Create('G10: ' + AWhat + ' outside transaction');
end;

procedure TPgsqlTxTracker.CheckRecoverable(const AWhat: string);
begin
  CheckControl(AWhat);
  if FFailed then
    raise EPgsqlTxError.Create(
      'G10: ' + AWhat + ' while transaction is failed');
end;

procedure TPgsqlTxTracker.PushSavepoint(const AName: string);
begin
  CheckRecoverable('SAVEPOINT');
  PgsqlValidateSavepointName(AName);
  if HasSavepoint(AName) then
    raise EPgsqlTxError.Create('G10: duplicate savepoint name in active set');
  SetLength(FSavepoints, Length(FSavepoints) + 1);
  FSavepoints[High(FSavepoints)] := AName;
end;

procedure TPgsqlTxTracker.ReleaseSavepoint(const AName: string);
var
  Idx: Int;
begin
  CheckRecoverable('RELEASE');
  Idx := IndexOf(AName);
  if Idx < 0 then
    raise EPgsqlTxError.Create('G10: unknown savepoint');
  { RELEASE destroys the named savepoint and every savepoint established
    after it. }
  SetLength(FSavepoints, Idx);
end;

procedure TPgsqlTxTracker.RollbackToSavepoint(const AName: string);
var
  Idx: Int;
begin
  { Allowed while failed: this is the recovery path. }
  CheckControl('ROLLBACK TO SAVEPOINT');
  Idx := IndexOf(AName);
  if Idx < 0 then
    raise EPgsqlTxError.Create('G10: unknown savepoint');
  { ROLLBACK TO destroys savepoints established after the named one;
    the named savepoint survives. }
  SetLength(FSavepoints, Idx + 1);
end;

{ Execution }

{ Drive one pump to ReadyForQuery over ATransport with the G7
  header-first discipline: each backend frame is read with exactly the
  bytes it announces (never a bulk read past the reply), so consecutive
  control executions share the transport without losing bytes between
  pumps. Raises EPgsqlTransportError on EOF, EPgsqlTimeout on deadline —
  both propagate untouched, so FiberCancel still surfaces as
  EFiberCancelled. }
procedure DrivePump(ATransport: IPgsqlTransport; APump: TPgsqlTxPump;
  ADeadlineMs: Int64);
var
  Reader: TPgsqlReader;
  Frame: TPgsqlOwnedMessage;
begin
  Reader := TPgsqlReader.Create();
  try
    while not APump.Done do
    begin
      Frame := PgsqlRecvBackendFrame(ATransport, Reader, ADeadlineMs,
        'tx-control');
      try
        APump.Feed(Frame.Encode());
      finally
        Frame.Free();
      end;
      while (not APump.Done) and APump.Step() do
      begin
        { Drain every complete frame before the next read. }
      end;
    end;
    APump.Check();
  finally
    Reader.Free();
  end;
end;

function PgsqlExecControl(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  const ASql: string; ADeadlineMs: Int64): TPgsqlTxOutcome;
var
  Pump: TPgsqlTxPump;
begin
  if ATransport = nil then
    raise EPgsqlTxError.Create('G10: control execution needs a transport');
  if AClock = nil then
    raise EPgsqlTxError.Create('G10: control execution needs a clock');
  if not ATransport.WriteAll(PgsqlBuildSimpleQuery(ASql), ADeadlineMs) then
    raise EPgsqlTransportError.Create('G10: control write failed');
  Pump := TPgsqlTxPump.Create();
  try
    DrivePump(ATransport, Pump, ADeadlineMs);
    Result := Pump.Outcome;
  finally
    Pump.Free();
  end;
end;

function PgsqlCommitVerdictForError(E: Exception): TPgsqlCommitVerdict;
begin
  if (E <> nil) and (E.ClassName = 'EPgsqlServerError') then
    Result := cvAborted
  else
    Result := cvUnknown;
end;

procedure CheckExpectedTag(const AOutcome: TPgsqlTxOutcome; const AWant: string);
begin
  if (not AOutcome.HasTag) or (AOutcome.Tag.Tag <> AWant) then
    raise EPgsqlTxError.Create('G10: unexpected command tag');
end;

procedure RunControl(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; const ASql, AWhat, AWantTag: string;
  ADeadlineMs: Int64);
var
  Pump: TPgsqlTxPump;
  Outcome: TPgsqlTxOutcome;
begin
  if ATracker = nil then
    raise EPgsqlTxError.Create('G10: ' + AWhat + ' needs a tracker');
  if ATransport = nil then
    raise EPgsqlTxError.Create('G10: ' + AWhat + ' needs a transport');
  if AClock = nil then
    raise EPgsqlTxError.Create('G10: ' + AWhat + ' needs a clock');
  if not ATransport.WriteAll(PgsqlBuildSimpleQuery(ASql), ADeadlineMs) then
    raise EPgsqlTransportError.Create('G10: control write failed');
  Pump := TPgsqlTxPump.Create();
  try
    try
      DrivePump(ATransport, Pump, ADeadlineMs);
    except
      on E: EPgsqlServerError do
      begin
        { The server answered and the drain reached ReadyForQuery, so
          the outcome status is observed (never guessed): sync it
          before the typed refusal reaches the caller. Any other error
          (EOF, timeout, framing) leaves the tracker untouched — the
          session state is unknown, not idle. }
        ATracker.Sync(Pump.Outcome.ReadyStatus);
        raise;
      end;
    end;
    Outcome := Pump.Outcome;
  finally
    Pump.Free();
  end;
  PgsqlRequireNoRows(Outcome, AWhat);
  CheckExpectedTag(Outcome, AWantTag);
  ATracker.Sync(Outcome.ReadyStatus);
end;

procedure PgsqlBeginTx(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; const AOptions: TPgsqlTxOptions;
  ADeadlineMs: Int64);
begin
  if ATracker = nil then
    raise EPgsqlTxError.Create('G10: BEGIN needs a tracker');
  ATracker.CheckBegin();
  RunControl(ATransport, AClock, ATracker, PgsqlBeginSql(AOptions),
    'BEGIN', 'BEGIN', ADeadlineMs);
end;

procedure PgsqlCommitTx(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; ADeadlineMs: Int64);
begin
  if ATracker = nil then
    raise EPgsqlTxError.Create('G10: COMMIT needs a tracker');
  ATracker.CheckControl('COMMIT');
  RunControl(ATransport, AClock, ATracker, PgsqlCommitSql(),
    'COMMIT', 'COMMIT', ADeadlineMs);
end;

procedure PgsqlRollbackTx(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; ADeadlineMs: Int64);
begin
  if ATracker = nil then
    raise EPgsqlTxError.Create('G10: ROLLBACK needs a tracker');
  ATracker.CheckControl('ROLLBACK');
  RunControl(ATransport, AClock, ATracker, PgsqlRollbackSql(),
    'ROLLBACK', 'ROLLBACK', ADeadlineMs);
end;

procedure PgsqlSavepointTx(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; const AName: string; ADeadlineMs: Int64);
begin
  if ATracker = nil then
    raise EPgsqlTxError.Create('G10: SAVEPOINT needs a tracker');
  ATracker.CheckRecoverable('SAVEPOINT');
  PgsqlValidateSavepointName(AName);
  if ATracker.HasSavepoint(AName) then
    raise EPgsqlTxError.Create('G10: duplicate savepoint name in active set');
  RunControl(ATransport, AClock, ATracker, PgsqlSavepointSql(AName),
    'SAVEPOINT', 'SAVEPOINT', ADeadlineMs);
  ATracker.PushSavepoint(AName);
end;

procedure PgsqlRollbackToTx(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; const AName: string; ADeadlineMs: Int64);
begin
  if ATracker = nil then
    raise EPgsqlTxError.Create('G10: ROLLBACK TO needs a tracker');
  ATracker.CheckControl('ROLLBACK TO SAVEPOINT');
  PgsqlValidateSavepointName(AName);
  if not ATracker.HasSavepoint(AName) then
    raise EPgsqlTxError.Create('G10: unknown savepoint');
  RunControl(ATransport, AClock, ATracker, PgsqlRollbackToSql(AName),
    'ROLLBACK TO SAVEPOINT', 'ROLLBACK', ADeadlineMs);
  ATracker.RollbackToSavepoint(AName);
end;

procedure PgsqlReleaseTx(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; const AName: string; ADeadlineMs: Int64);
begin
  if ATracker = nil then
    raise EPgsqlTxError.Create('G10: RELEASE needs a tracker');
  ATracker.CheckRecoverable('RELEASE');
  PgsqlValidateSavepointName(AName);
  if not ATracker.HasSavepoint(AName) then
    raise EPgsqlTxError.Create('G10: unknown savepoint');
  RunControl(ATransport, AClock, ATracker, PgsqlReleaseSql(AName),
    'RELEASE', 'RELEASE', ADeadlineMs);
  ATracker.ReleaseSavepoint(AName);
end;

procedure PgsqlResetSession(ATransport: IPgsqlTransport; AClock: IPgsqlClock;
  ATracker: TPgsqlTxTracker; ADeadlineMs: Int64);
begin
  if ATracker = nil then
    raise EPgsqlTxError.Create('G10: reset needs a tracker');
  if ATracker.InTransaction() then
    raise EPgsqlTxError.Create('G10: reset requires idle session');
  RunControl(ATransport, AClock, ATracker, PgsqlSessionResetSql,
    'DISCARD ALL', 'DISCARD ALL', ADeadlineMs);
  ATracker.Reset();
end;

end.
