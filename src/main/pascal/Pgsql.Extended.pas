{ PostgreSQL wire driver — extended-query pump.

  Owns one Parse/Describe-statement/Bind/Describe-portal/Execute/Sync round
  trip over an already-authenticated physical session (Pgsql.Connection owns
  the socket; Pgsql.Session owns the live session object):

  - Frontend: PgsqlBuildExtendedBatch emits the six-frame batch. On a
    prepare-cache miss it carries Parse + Describe(statement); on a hit it
    carries only Bind + Describe(portal) + Execute + Sync, so one repeated
    statement prepares once per live session. The portal is always unnamed
    (''): a single active reader per execution (Pgsql.Session enforces
    one-reader). Execute always carries MaxRows = 0 (unlimited); Pgsql.Session
    consumes incrementally on top of this pump. Parameter bytes arrive
    pre-encoded from the caller (scalar and rich codecs supply format-1 bytes
    later); the batch checks format-code agreement (counts match, codes 0/1)
    but never interprets value bytes.
  - Backend: TPgsqlExtendedPump classifies ParseComplete, ParameterDescription,
    RowDescription/NoData, BindComplete, DataRow, CommandComplete,
    notices/errors and ReadyForQuery. DataRow before any RowDescription fails
    (Pgsql.Session's RowDescription-before-Next at pump level); a second result
    shape fails; unknown command tags stay distinct from zero counts (Rows = -1
    vs 0, see PgsqlParseCommandTag). A CommandComplete row count that disagrees
    with received DataRows fails for result-bearing executions — Execute is
    unlimited, so they must agree (DML carries counts without columns and is
    exempt).
  - Shape rule detail (verified against live PG18): the statement
    describe reports default (text) column formats while the portal
    describe reports the Bind-requested formats, so Format is exempt
    from the statement/portal shape comparison — but the portal formats
    must equal the requested result format, and anything else that
    changes (name, OID, typelen, typmod) is a second result shape. The
    published columns are always the portal's: DataRow cells arrive in
    the bound formats.
  - Failure: the first ErrorResponse is retained with its SQLSTATE and
    the pump drains backend bytes to Sync/ReadyForQuery (the Sync was
    already sent as part of the batch). There is NO automatic replay:
    the failure surfaces once via Check, and the caller resubmits. The
    pump itself never emits frontend bytes after a failure.
  - Cache: TPgsqlPrepareCache is a bounded FIFO map keyed by
    SQL + parameter-oid signature + result format + relevant session
    settings. Reset/OnReconnect clears it (new backend generation);
    PgsqlIsStalePlanState names the SQLSTATEs that invalidate a single
    entry (stale plan 26000, schema class 42); the session drops the
    entry by name and resubmits (a plain re-Parse, not a replay of the
    failed execution's effects — the effects never ran).

  Cancellation and deadlines belong to the owner: closing a socket does NOT
  wake a parked fiber reader — the session must FiberCancel the parked reader
  or bound every stall with a deadline (see Pgsql.Transport). Pgsql.Session
  wires that ownership; this pump only classifies bytes already read.

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Extended;

interface

uses
  SysUtils, StrUtils, Pgsql.Proto.IO, Pgsql.Proto.Messages,
  Pgsql.Proto.Wire, Pgsql.Proto.Results;

const
  { Default bound for the physical-session prepare cache. FIFO eviction
    past this size; see TPgsqlPrepareCache.Create. }
  PgsqlExtendedCacheDefaultMax = 64;
  { Cap on retained NoticeResponse entries per execution (total still
    counted). }
  PgsqlExtendedMaxNotices = 16;
  { Prefix for server-side prepared statement names minted by the cache. }
  PgsqlExtendedStmtPrefix = 'g8s';

type
  { Extended-pump failure: order violations, shape mismatches, post-send
    server errors (SQLSTATE carried in the message), early Ready. }
  EPgsqlExtendedError = class(EPgsqlError);

  { One bound parameter: pre-encoded value bytes plus the wire format
    those bytes are in (0 text, 1 binary). G5 codecs produce the bytes;
    the pump checks format-code agreement only. }
  TPgsqlExtendedParam = record
    Format: Int;
    Value: TPgsqlFieldValue;
  end;

{ Parameter constructors. }
function PgsqlTextParam(const AData: string): TPgsqlExtendedParam;
function PgsqlBinaryParam(const AData: string): TPgsqlExtendedParam;
function PgsqlNullParam: TPgsqlExtendedParam;

{ Emit one extended-query batch: [Parse + Describe(S)] + Bind +
  Describe(P) + Execute + Sync, using the unnamed portal. AIncludeParse
  selects the prepare path (cache miss); a hit omits Parse and
  Describe(S). Raises EPgsqlExtendedError on empty SQL or name,
  OID/param count mismatch, bad format codes, or negative MaxRows. }
function PgsqlBuildExtendedBatch(const AStmtName, ASql: string;
  const AParamOids: array of Int; const AParams: array of TPgsqlExtendedParam;
  AResultBinary: Boolean; AMaxRows: Int;
  AIncludeParse: Boolean): string;

{ True for SQLSTATEs that invalidate one cached plan: 26000 (invalid
  SQL statement name — the stale-plan signal) and class 42 (syntax /
  undefined object — the schema-error signal). Connection-class states
  (08) and the rest leave the single entry alone: 08 means reconnect,
  which resets the whole cache. }
function PgsqlIsStalePlanState(const ASqlState: string): Boolean;

{ Deterministic cache key over SQL, parameter-OID signature, result
  format and the caller-supplied relevant-settings string. Length-
  prefixed fields, so no separator can collide. }
function PgsqlExtendedCacheKey(const ASql: string;
  const AParamOids: array of Int; AResultBinary: Boolean;
  const ASettings: string): string;

type
  { Bounded FIFO prepare cache for one physical session. Lookup hits
    return the live statement name; Store mints 'g8s<N>' and evicts the
    oldest entry past the bound. Reset clears every entry (reconnect or
    session reset — new backend generation). Generation counts Resets
    for session diagnostics. }
  TPgsqlPrepareCache = class
  private
    FKeys: array of string;
    FNames: array of string;
    FNextId: Int;
    FMaxEntries: Int;
    FGeneration: Int64;
    function IndexOf(const AKey: string): Int;
  public
    constructor Create(AMaxEntries: Int);
    destructor Destroy; override;
    { True + statement name when the exact key is cached. }
    function Lookup(const AKey: string; out AStmtName: string): Boolean;
    { Store a key; mints and returns the statement name. Re-storing an
      live key returns its existing name. }
    function Store(const AKey: string): string;
    { Drop one entry by statement name (stale-plan path). No-op when
      the name is not cached. }
    procedure DropByName(const AStmtName: string);
    { Clear every entry and bump Generation. }
    procedure Reset;
    function Count: Int;
    property Generation: Int64 read FGeneration;
  end;

type
  { Owned result of one pumped execution. Rows holds every DataRow
    received (G8 buffers; G9 streams on top of the same pump and owns
    the one-reader rule and abandonment bounds). Notices holds up to
    PgsqlExtendedMaxNotices entries; NoticeTotal counts all of them. }
  TPgsqlExtendedResult = record
    Columns: TPgsqlRowColumns;
    HasColumns: Boolean;
    Rows: array of TPgsqlRowCells;
    Tag: TPgsqlCommandResult;
    HasTag: Boolean;
    Notices: array of TPgsqlNotice;
    NoticeTotal: Int;
    ReadyStatus: Byte;
    EmptyQuery: Boolean;
  end;

  { One execution's backend classifier. Create with AWantPrepare True on
    the prepare path (expects ParseComplete/ParameterDescription plus
    the statement describe) or False on a cache hit (first shape frame
    is the portal describe); AResultBinary names the requested Bind
    result format, which every published column must carry. Feed backend
    bytes (any split); Step consumes one frame when complete and returns
    False when more bytes are needed. RunToReady loops until
    ReadyForQuery, then Check raises the retained server failure, if
    any — exactly once, with no replay. After Done, further Feed/Step
    calls raise (a new execution needs a new pump). }
  TPgsqlExtendedPump = class
  private
    FReader: TPgsqlReader;
    FWantPrepare: Boolean;
    FParamCount: Int;
    FResultBinary: Boolean;
    FDone: Boolean;
    FFailed: Boolean;
    FFailure: TPgsqlNotice;
    FDraining: Boolean;
    FDrained: Int;
    { Total DataRow frames classified, including rows the G9 cursor
      already published and discarded from FResult.Rows. The
      CommandComplete agreement check uses this, not the buffered
      length, so streaming scans stay exact. }
    FGotRows: Int64;
    FGotParse: Boolean;
    FGotParamDesc: Boolean;
    FParamOids: array of Int;
    FGotStmtDesc: Boolean;
    FGotBind: Boolean;
    FGotPortalDesc: Boolean;
    FGotCommand: Boolean;
    FResult: TPgsqlExtendedResult;
    procedure TakeFrame(out AMsg: TPgsqlOwnedMessage);
    procedure OnFrame(AMsg: TPgsqlOwnedMessage);
    procedure OnParseComplete;
    procedure OnParameterDescription(const APayload: string);
    procedure OnRowDescription(const APayload: string);
    procedure OnNoData;
    procedure OnBindComplete;
    procedure OnDataRow(const APayload: string);
    procedure OnCommandComplete(const APayload: string);
    procedure OnError(const APayload: string);
    procedure OnNotice(const APayload: string);
    procedure OnReady(const APayload: string);
    procedure AddNotice(const ANotice: TPgsqlNotice);
    procedure CheckDataAllowed(const AWhat: string);
    function SameShape(const ACols: TPgsqlRowColumns): Boolean;
    procedure CheckPortalFormats(const ACols: TPgsqlRowColumns);
  public
    constructor Create(AWantPrepare: Boolean; AParamCount: Int;
      AResultBinary: Boolean);
    destructor Destroy; override;
    procedure Feed(const AChunk: string);
    { Consume one frame; False when the next frame is still partial.
      Raises EPgsqlExtendedError / EPgsqlFrameError on violations. }
    function Step: Boolean;
    { Feed-free completion over already-fed bytes: loops Step until
      Done; raises EPgsqlFrameError when bytes run out mid-frame. }
    procedure RunToReady;
    { Raise the retained server failure (SQLSTATE in message). No-op
      when the execution succeeded. Call at most... call any number of
      times: the failure is sticky and re-raised identically. }
    procedure Check;
    { Drop the first ACount buffered rows (clamped). The G9 cursor calls
      this after publishing each row, so a streaming scan holds at most
      its read-ahead bound instead of the whole result. Columns,
      notices, tag and status are untouched. }
    procedure DiscardRows(ACount: Int);
    { True once the result shape is final: the portal describe (or
      portal NoData) replaced any provisional statement describe, or
      the execution is Done. Publishing columns before this point would
      expose the statement describe's default formats instead of the
      bound ones. }
    function ShapeFinal: Boolean;
    property Done: Boolean read FDone;
    property HasFailure: Boolean read FFailed;
    property Failure: TPgsqlNotice read FFailure;
    { Frames discarded after the error while draining to ReadyForQuery. }
    property Drained: Int read FDrained;
    property Outcome: TPgsqlExtendedResult read FResult;
  end;

implementation

function PgsqlTextParam(const AData: string): TPgsqlExtendedParam;
begin
  Result.Format := 0;
  Result.Value := PgsqlBytesValue(AData);
end;

function PgsqlBinaryParam(const AData: string): TPgsqlExtendedParam;
begin
  Result.Format := 1;
  Result.Value := PgsqlBytesValue(AData);
end;

function PgsqlNullParam: TPgsqlExtendedParam;
begin
  Result.Format := 0;
  Result.Value := PgsqlNullValue();
end;

function PgsqlBuildExtendedBatch(const AStmtName, ASql: string;
  const AParamOids: array of Int; const AParams: array of TPgsqlExtendedParam;
  AResultBinary: Boolean; AMaxRows: Int;
  AIncludeParse: Boolean): string;
var
  SB: TStringBuilder;
  ParamFormats: array of Int;
  Values: array of TPgsqlFieldValue;
  ResultFormats: array of Int;
  I: Int;
begin
  if Length(AStmtName) = 0 then
    raise EPgsqlExtendedError.Create('G8: empty statement name');
  if Length(ASql) = 0 then
    raise EPgsqlExtendedError.Create('G8: empty SQL');
  if Length(AParamOids) <> Length(AParams) then
    raise EPgsqlExtendedError.Create('G8: OID/param count mismatch');
  if AMaxRows < 0 then
    raise EPgsqlExtendedError.Create('G8: negative max rows');
  SetLength(ParamFormats, Length(AParams));
  SetLength(Values, Length(AParams));
  I := 0;
  while I < Length(AParams) do
  begin
    if (AParams[I].Format <> 0) and (AParams[I].Format <> 1) then
      raise EPgsqlExtendedError.Create('G8: param format must be 0 or 1');
    ParamFormats[I] := AParams[I].Format;
    Values[I] := AParams[I].Value;
    I := I + 1;
  end;
  { One result-format code applies to every column (count unknown until
    Describe answers; the pump validates actuals against RowDescription). }
  SetLength(ResultFormats, 1);
  if AResultBinary then
    ResultFormats[0] := 1
  else
    ResultFormats[0] := 0;
  SB := TStringBuilder.Create();
  try
    if AIncludeParse then
    begin
      SB.Append(PgsqlBuildParse(AStmtName, ASql, AParamOids));
      SB.Append(PgsqlBuildDescribe(PgsqlDescribeStatement, AStmtName));
    end;
    SB.Append(PgsqlBuildBind('', AStmtName, ParamFormats, Values,
      ResultFormats));
    SB.Append(PgsqlBuildDescribe(PgsqlDescribePortal, ''));
    SB.Append(PgsqlBuildExecute('', AMaxRows));
    SB.Append(PgsqlBuildSync());
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

function PgsqlIsStalePlanState(const ASqlState: string): Boolean;
begin
  if Length(ASqlState) = 5 then
  begin
    { 26000 invalid_sql_statement_name: the entry names a plan the
      backend no longer knows. }
      if ASqlState = '26000' then
      begin
        Result := True;
        Exit;
      end;
    { Class 42 syntax/access: undefined table, column or routine — the
      schema the entry was prepared against changed. }
    if (Byte(ASqlState[0]) = 52) and (Byte(ASqlState[1]) = 50) then
    begin
      Result := True;
      Exit;
    end;
  end;
  Result := False;
end;

function PgsqlExtendedCacheKey(const ASql: string;
  const AParamOids: array of Int; AResultBinary: Boolean;
  const ASettings: string): string;
var
  SB: TStringBuilder;
  I: Int;
  Part: string;
begin
  SB := TStringBuilder.Create();
  try
    Part := ASql;
    SB.Append(IntToStr(Length(Part)));
    SB.Append(':');
    SB.Append(Part);
    SB.Append('|');
    SB.Append(IntToStr(Length(AParamOids)));
    SB.Append(':');
    I := 0;
    while I < Length(AParamOids) do
    begin
      if I > 0 then
        SB.Append(',');
      SB.Append(IntToStr(AParamOids[I]));
      I := I + 1;
    end;
    SB.Append('|');
    if AResultBinary then
      SB.Append('1')
    else
      SB.Append('0');
    SB.Append('|');
    SB.Append(IntToStr(Length(ASettings)));
    SB.Append(':');
    SB.Append(ASettings);
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

{ TPgsqlPrepareCache }

constructor TPgsqlPrepareCache.Create(AMaxEntries: Int);
begin
  inherited Create();
  if AMaxEntries < 1 then
    raise EPgsqlExtendedError.Create('G8: cache bound must be >= 1');
  FMaxEntries := AMaxEntries;
  FNextId := 1;
  FGeneration := 0;
  SetLength(FKeys, 0);
  SetLength(FNames, 0);
end;

destructor TPgsqlPrepareCache.Destroy;
begin
  SetLength(FKeys, 0);
  SetLength(FNames, 0);
  inherited Destroy();
end;

function TPgsqlPrepareCache.IndexOf(const AKey: string): Int;
var
  I: Int;
begin
  I := 0;
  while I < Length(FKeys) do
  begin
    if FKeys[I] = AKey then
    begin
      Result := I;
      Exit;
    end;
    I := I + 1;
  end;
  Result := -1;
end;

function TPgsqlPrepareCache.Lookup(const AKey: string;
  out AStmtName: string): Boolean;
var
  Idx: Int;
begin
  Idx := IndexOf(AKey);
  if Idx < 0 then
  begin
    AStmtName := '';
    Result := False;
    Exit;
  end;
  AStmtName := FNames[Idx];
  Result := True;
end;

function TPgsqlPrepareCache.Store(const AKey: string): string;
var
  Idx, I: Int;
begin
  Idx := IndexOf(AKey);
  if Idx >= 0 then
  begin
    Result := FNames[Idx];
    Exit;
  end;
  if Length(FKeys) >= FMaxEntries then
  begin
    { FIFO eviction: drop the oldest entry. }
    I := 0;
    while I + 1 < Length(FKeys) do
    begin
      FKeys[I] := FKeys[I + 1];
      FNames[I] := FNames[I + 1];
      I := I + 1;
    end;
    SetLength(FKeys, Length(FKeys) - 1);
    SetLength(FNames, Length(FNames) - 1);
  end;
  Result := PgsqlExtendedStmtPrefix + IntToStr(FNextId);
  FNextId := FNextId + 1;
  SetLength(FKeys, Length(FKeys) + 1);
  SetLength(FNames, Length(FNames) + 1);
  FKeys[High(FKeys)] := AKey;
  FNames[High(FNames)] := Result;
end;

procedure TPgsqlPrepareCache.DropByName(const AStmtName: string);
var
  I, J: Int;
begin
  I := 0;
  while I < Length(FNames) do
  begin
    if FNames[I] = AStmtName then
    begin
      J := I;
      while J + 1 < Length(FNames) do
      begin
        FKeys[J] := FKeys[J + 1];
        FNames[J] := FNames[J + 1];
        J := J + 1;
      end;
      SetLength(FKeys, Length(FKeys) - 1);
      SetLength(FNames, Length(FNames) - 1);
      Exit;
    end;
    I := I + 1;
  end;
end;

procedure TPgsqlPrepareCache.Reset;
begin
  SetLength(FKeys, 0);
  SetLength(FNames, 0);
  FGeneration := FGeneration + 1;
end;

function TPgsqlPrepareCache.Count: Int;
begin
  Result := Length(FKeys);
end;

{ TPgsqlExtendedPump }

constructor TPgsqlExtendedPump.Create(AWantPrepare: Boolean;
  AParamCount: Int; AResultBinary: Boolean);
begin
  inherited Create();
  if AParamCount < 0 then
    raise EPgsqlExtendedError.Create('G8: negative param count');
  FReader := TPgsqlReader.Create();
  FWantPrepare := AWantPrepare;
  FParamCount := AParamCount;
  FResultBinary := AResultBinary;
  FDone := False;
  FFailed := False;
  FDraining := False;
  FDrained := 0;
  FGotRows := 0;
  FGotParse := False;
  FGotParamDesc := False;
  SetLength(FParamOids, 0);
  FGotStmtDesc := False;
  FGotBind := False;
  FGotPortalDesc := False;
  FGotCommand := False;
  FResult.HasColumns := False;
  SetLength(FResult.Rows, 0);
  FResult.HasTag := False;
  SetLength(FResult.Notices, 0);
  FResult.NoticeTotal := 0;
  FResult.ReadyStatus := 0;
  FResult.EmptyQuery := False;
  FFailure.Severity := '';
  FFailure.SqlState := '';
  FFailure.Message := '';
  FFailure.Detail := '';
  FFailure.Hint := '';
end;

destructor TPgsqlExtendedPump.Destroy;
begin
  FReader.Free();
  inherited Destroy();
end;

procedure TPgsqlExtendedPump.Feed(const AChunk: string);
begin
  if FDone then
    raise EPgsqlExtendedError.Create('G8: pump already complete');
  FReader.Feed(AChunk);
end;

procedure TPgsqlExtendedPump.TakeFrame(out AMsg: TPgsqlOwnedMessage);
begin
  if not PgsqlTakeBackendFrame(FReader, AMsg) then
  begin
    AMsg := nil;
    raise EPgsqlFrameError.Create('G8: backend bytes end mid-frame');
  end;
end;

function TPgsqlExtendedPump.Step: Boolean;
var
  Msg: TPgsqlOwnedMessage;
begin
  if FDone then
    raise EPgsqlExtendedError.Create('G8: pump already complete');
  { PgsqlTakeBackendFrame rewinds the reader on deterministic frame
    errors, so failed bytes stay available for diagnosis. }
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

procedure TPgsqlExtendedPump.RunToReady;
begin
  while not FDone do
    Step();
  Check();
end;

procedure TPgsqlExtendedPump.Check;
begin
  if not FFailed then
    Exit;
  raise EPgsqlExtendedError.Create('G8: server error ' + FFailure.SqlState +
    ': ' + FFailure.Message);
end;

function TPgsqlExtendedPump.ShapeFinal: Boolean;
begin
  Result := FGotPortalDesc or FDone;
end;

procedure TPgsqlExtendedPump.DiscardRows(ACount: Int);
var
  Keep, I: Int;
begin
  if ACount < 1 then
    Exit;
  if ACount >= Length(FResult.Rows) then
  begin
    SetLength(FResult.Rows, 0);
    Exit;
  end;
  Keep := Length(FResult.Rows) - ACount;
  I := 0;
  while I < Keep do
  begin
    FResult.Rows[I] := FResult.Rows[I + ACount];
    I := I + 1;
  end;
  SetLength(FResult.Rows, Keep);
end;

procedure TPgsqlExtendedPump.AddNotice(const ANotice: TPgsqlNotice);
begin
  FResult.NoticeTotal := FResult.NoticeTotal + 1;
  if Length(FResult.Notices) < PgsqlExtendedMaxNotices then
  begin
    SetLength(FResult.Notices, Length(FResult.Notices) + 1);
    FResult.Notices[High(FResult.Notices)] := ANotice;
  end;
end;

procedure TPgsqlExtendedPump.CheckDataAllowed(const AWhat: string);
begin
  if FDraining then
    Exit;
  if not FResult.HasColumns then
    raise EPgsqlExtendedError.Create('G8: ' + AWhat +
      ' before RowDescription');
  if FGotCommand then
    raise EPgsqlExtendedError.Create('G8: ' + AWhat +
      ' after CommandComplete');
end;

function TPgsqlExtendedPump.SameShape(
  const ACols: TPgsqlRowColumns): Boolean;
var
  I: Int;
begin
  if Length(ACols) <> Length(FResult.Columns) then
  begin
    Result := False;
    Exit;
  end;
  I := 0;
  while I < Length(ACols) do
  begin
    if (ACols[I].Name <> FResult.Columns[I].Name) or
      (ACols[I].TypeOid <> FResult.Columns[I].TypeOid) or
      (ACols[I].TypeLen <> FResult.Columns[I].TypeLen) or
      (ACols[I].TypeMod <> FResult.Columns[I].TypeMod) then
    begin
      Result := False;
      Exit;
    end;
    I := I + 1;
  end;
  Result := True;
end;

procedure TPgsqlExtendedPump.CheckPortalFormats(
  const ACols: TPgsqlRowColumns);
var
  I, Want: Int;
begin
  { Format is exempt from the statement/portal shape comparison (the
    statement describe reports default text formats while the portal
    describe reports the Bind-requested ones — verified against live
    PG18), but the portal columns must carry the requested format. }
  if FResultBinary then
    Want := 1
  else
    Want := 0;
  I := 0;
  while I < Length(ACols) do
  begin
    if ACols[I].Format <> Want then
      raise EPgsqlExtendedError.Create(
        'G8: result format mismatch: column ' + ACols[I].Name +
        ' is not the requested format');
    I := I + 1;
  end;
end;

procedure TPgsqlExtendedPump.OnFrame(AMsg: TPgsqlOwnedMessage);
begin
  { Drain mode: after the retained ErrorResponse, consume everything
    to Sync/ReadyForQuery (notices still recorded), then finish. }
  if FDraining then
  begin
    if (AMsg.Tag = PgsqlTagReadyForQuery) then
      OnReady(AMsg.Payload)
    else
    begin
      if AMsg.Tag = PgsqlTagNoticeResponse then
        AddNotice(PgsqlDecodeNotice(AMsg.Payload));
      FDrained := FDrained + 1;
    end;
    Exit;
  end;
  case AMsg.Tag of
    PgsqlTagParseComplete:
      OnParseComplete();
    PgsqlTagParameterDescription:
      OnParameterDescription(AMsg.Payload);
    PgsqlTagRowDescription:
      OnRowDescription(AMsg.Payload);
    PgsqlTagNoData:
      OnNoData();
    PgsqlTagBindComplete:
      OnBindComplete();
    PgsqlTagDataRow:
      OnDataRow(AMsg.Payload);
    PgsqlTagCommandComplete:
      OnCommandComplete(AMsg.Payload);
    PgsqlTagErrorResponse:
      OnError(AMsg.Payload);
    PgsqlTagNoticeResponse:
      OnNotice(AMsg.Payload);
    PgsqlTagReadyForQuery:
      OnReady(AMsg.Payload);
  else
    raise EPgsqlExtendedError.Create('G8: unexpected backend frame tag=' +
      IntToStr(Int32(AMsg.Tag)));
  end;
end;

procedure TPgsqlExtendedPump.OnParseComplete;
begin
  if not FWantPrepare then
    raise EPgsqlExtendedError.Create('G8: unexpected ParseComplete');
  if FGotParse then
    raise EPgsqlExtendedError.Create('G8: duplicate ParseComplete');
  if FGotBind then
    raise EPgsqlExtendedError.Create('G8: ParseComplete after BindComplete');
  FGotParse := True;
end;

procedure TPgsqlExtendedPump.OnParameterDescription(const APayload: string);
var
  R: TPgsqlReader;
  Count, I, Oid: Int;
begin
  if not FWantPrepare then
    raise EPgsqlExtendedError.Create(
      'G8: unexpected ParameterDescription');
  if FGotParamDesc then
    raise EPgsqlExtendedError.Create(
      'G8: duplicate ParameterDescription');
  if not FGotParse then
    raise EPgsqlExtendedError.Create(
      'G8: ParameterDescription before ParseComplete');
  R := TPgsqlReader.Create();
  try
    R.Feed(APayload);
    if not R.TryReadInt16BE(Count) then
      raise EPgsqlFrameError.Create(
        'G8: ParameterDescription truncated');
    if (Count < 0) or (Count > 32767) then
      raise EPgsqlFrameError.Create(
        'G8: ParameterDescription bad count');
    if Count <> FParamCount then
      raise EPgsqlExtendedError.Create(
        'G8: parameter count mismatch: server says ' + IntToStr(Count) +
        ', bound ' + IntToStr(FParamCount));
    SetLength(FParamOids, Count);
    I := 0;
    while I < Count do
    begin
      if not R.TryReadInt32BE(Oid) then
        raise EPgsqlFrameError.Create(
          'G8: ParameterDescription truncated: oid');
      FParamOids[I] := Oid;
      I := I + 1;
    end;
  finally
    R.Free();
  end;
  FGotParamDesc := True;
end;

procedure TPgsqlExtendedPump.OnRowDescription(const APayload: string);
var
  Cols: TPgsqlRowColumns;
begin
  Cols := PgsqlDecodeRowDescription(APayload);
  if not FGotStmtDesc then
  begin
    { First shape frame: the statement describe on the prepare path
      (provisional — default formats), the portal describe on a cache
      hit (authoritative — bound formats). }
    FResult.Columns := Cols;
    FResult.HasColumns := True;
    FGotStmtDesc := True;
    if FGotBind then
    begin
      CheckPortalFormats(Cols);
      FGotPortalDesc := True;
    end;
    Exit;
  end;
  { Second shape frame is the portal describe: same shape as the
    statement (formats exempt) carrying the requested result formats.
    It replaces the provisional columns — DataRow cells arrive bound. }
  if FGotPortalDesc then
    raise EPgsqlExtendedError.Create('G8: second result shape');
  if not SameShape(Cols) then
    raise EPgsqlExtendedError.Create('G8: second result shape');
  CheckPortalFormats(Cols);
  FResult.Columns := Cols;
  FGotPortalDesc := True;
end;

procedure TPgsqlExtendedPump.OnNoData;
begin
  if not FGotStmtDesc then
  begin
    FGotStmtDesc := True;
    if FGotBind then
      FGotPortalDesc := True;
    Exit;
  end;
  if FResult.HasColumns then
    raise EPgsqlExtendedError.Create(
      'G8: NoData after RowDescription');
  if FGotPortalDesc then
    raise EPgsqlExtendedError.Create('G8: duplicate NoData');
  FGotPortalDesc := True;
end;

procedure TPgsqlExtendedPump.OnBindComplete;
begin
  if FGotBind then
    raise EPgsqlExtendedError.Create('G8: duplicate BindComplete');
  if FGotCommand then
    raise EPgsqlExtendedError.Create(
      'G8: BindComplete after CommandComplete');
  if FWantPrepare and not FGotParse then
    raise EPgsqlExtendedError.Create(
      'G8: BindComplete before ParseComplete');
  FGotBind := True;
end;

procedure TPgsqlExtendedPump.OnDataRow(const APayload: string);
var
  Cells: TPgsqlRowCells;
begin
  CheckDataAllowed('DataRow');
  Cells := PgsqlDecodeDataRow(APayload, Length(FResult.Columns));
  SetLength(FResult.Rows, Length(FResult.Rows) + 1);
  FResult.Rows[High(FResult.Rows)] := Cells;
  FGotRows := FGotRows + 1;
end;

procedure TPgsqlExtendedPump.OnCommandComplete(const APayload: string);
var
  Tag: TPgsqlCommandResult;
begin
  if FDraining then
    Exit;
  if FGotCommand then
    raise EPgsqlExtendedError.Create(
      'G8: duplicate CommandComplete');
  Tag := PgsqlParseCommandTag(APayload);
  { Execute ran unlimited, so for a result-bearing execution (a
    RowDescription defined the shape) a counted tag must agree with the
    rows actually received; unknown tags keep Rows = -1 and stay
    distinct from zero counts (SELECT 0). DML carries counts without
    columns or rows and is exempt. The check uses the classified total,
    not the buffered length, so a streaming consumer that discards
    published rows still verifies exactly. }
  if FResult.HasColumns and (Tag.Rows >= 0) and
    (Tag.Rows <> FGotRows) then
    raise EPgsqlExtendedError.Create('G8: command row count mismatch: tag ' +
      Tag.Tag + ' says ' + IntToStr(Tag.Rows) + ', got ' +
      IntToStr(FGotRows));
  FResult.Tag := Tag;
  FResult.HasTag := True;
  FGotCommand := True;
end;

procedure TPgsqlExtendedPump.OnError(const APayload: string);
begin
  if FFailed then
    raise EPgsqlExtendedError.Create('G8: second ErrorResponse');
  FFailure := PgsqlDecodeNotice(APayload);
  FFailed := True;
  { Drain to Sync/ReadyForQuery: the Sync was already sent with the
    batch, so ReadyForQuery will close the execution. No replay. }
  FDraining := True;
end;

procedure TPgsqlExtendedPump.OnNotice(const APayload: string);
begin
  AddNotice(PgsqlDecodeNotice(APayload));
end;

procedure TPgsqlExtendedPump.OnReady(const APayload: string);
begin
  if FGotCommand or FFailed then
  begin
    FResult.ReadyStatus := PgsqlDecodeReadyStatus(APayload);
    FDone := True;
    FDraining := False;
    Exit;
  end;
  raise EPgsqlExtendedError.Create('G8: early ReadyForQuery');
end;

end.
