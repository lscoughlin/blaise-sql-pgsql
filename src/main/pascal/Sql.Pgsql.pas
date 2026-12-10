{ PostgreSQL wire driver — public Sql.* integration.

  This unit joins the protocol session (Pgsql.Session/Pgsql.Cursor) to the
  implemented blaise-sql core contracts (Sql.Driver, with row sets supplied by
  the direct execution route):

  - TPgsqlDriverConnector (TSqlConnector): owns connection parameters;
    Open dials a physical session immediately (failures propagate typed).
  - TPgsqlDriverSession (TSqlDriverSession): BindCommand lexes the SQL in the
    session pattern with Pgsql.Placeholders (the same tokenizer exercised by
    the placeholder tests), maps bindings onto ordered TSqlValues with core
    SqlOrderBinds semantics, and encodes them to OID-tagged binary bytes with
    the scalar and rich codecs. Exec runs one execution to ReadyForQuery and
    reports the affected count; OpenCursor streams a driver cursor.
    CheckTransactional rejects caller-issued transaction control and
    multi-command batches before anything is submitted.
  - TPgsqlDriverCursor (TSqlDriverCursor): Columns before the first
    fetch, Fetch/Value streaming, Finish raising any retained server
    failure.
  - TPgNativeCommands: driver capability for raw positional SQL on the
    same session. PgNativeCommands has a checkout overload
    (TSqlConnection opened from this connector) and a transaction
    overload (TSqlTransaction). Unchanged SQL, positional $n values on
    that same session, typed NULLs, zero transaction-control
    submissions (caller SQL with transaction control is rejected; the
    handle's own BeginTx/CommitTx/RollbackTx issue the verbs directly).
    A retained handle goes stale when its owner closes or discards.

  Cancellation and deadlines follow the Transport contract: every stall carries
  the operation deadline (TSqlOperation, milliseconds), and a parked reader is
  released owner-side with RequestCancel (FiberCancel), never by closing the
  fd. Exec/Query mismatch is defined: Exec over a row-bearing statement raises
  (use Query); Query over NoData returns a valid empty set. Unknown result OIDs
  decode to skUnknown with their raw bytes preserved; converting one raises.
  JSON/XML travel through the document codecs. Binary arrays travel through the
  array codec and retain their element types.

  Design context: docs/design.adoc in this repository. }

unit Sql.Pgsql;

interface

uses
  SysUtils, Async.Fibers, DateUtils, Generics.Collections,
  Json.Reader, Json.Types, Numerics.Decimal, Streams, Uuid,
  Xml.Reader, Xml.Types,
  Sql.Client, Sql.Core, Sql.Driver, Sql.Leases, Sql.Rows, Sql.Types,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Oids,
  Pgsql.Proto.Results, Pgsql.Proto.Startup, Pgsql.Proto.Transport,
  Pgsql.Proto.Wire, Pgsql.Auth, Pgsql.Codecs.Scalar, Pgsql.Codecs.Rich,
  Pgsql.Connection, Pgsql.Connector, Pgsql.Copy, Pgsql.Cursor,
  Pgsql.Extended, Pgsql.Placeholders, Pgsql.Session, Pgsql.Startup,
  Pgsql.Transport, Pgsql.Transactions,
  Pgsql.Batch.Shape, Pgsql.Batch.Keys, Pgsql.Batch.Insert,
  Pgsql.Batch.Update, Pgsql.Batch.Delete, Pgsql.Batch.Execute,
  Sql.Pgsql.Config;

const
  PgsqlDriverName = 'blaise-sql-pgsql';
  { time OID (absent from the G1 OID table, which never bound time). }
  PgsqlOidTime = 1083;
  { bpchar OID for precision mapping. }
  PgsqlOidBpChar = 1042;
  { Microseconds between the PostgreSQL epoch (2000-01-01) and the Unix
    epoch: 10957 days (30 years with 7 leap days) * 86400 seconds. }
  PgsqlUnixEpochMicros = 946684800000000;

type
  { Driver failure Discrete from protocol failures: binding mistakes
    (session stays usable) vs state failures (session retires). }
  EPgsqlDriverError = class(EPgsqlError);

  { Streaming COPY FROM STDIN handle on one checked-out session (card
    G12). Every call checks the lease guard first: a handle retained
    past its checkout's close or discard raises ESqlStateError without
    touching the session, so it can never disturb a later borrower.
    WriteChunk streams bounded CopyData frames, Finish settles with
    CopyDone (reporting the 'COPY n' count), AbortCopy settles with
    CopyFail (raising the server error). The writer holds the session
    op throughout, so a concurrent execution on the same session is
    rejected as busy; generation, transaction-status and cancellation
    behavior ride the shared session path. COPY TO and other COPY modes
    are separate API work. }
  TPgCopyIn = class(TObject)
  private
    FGuard: TSqlLeaseGuard;
    FWriter: TPgsqlCopyWriter;
    procedure CheckLive(const AOp: string);
  public
    constructor Create(AGuard: TSqlLeaseGuard; AWriter: TPgsqlCopyWriter);
    destructor Destroy; override;
    { Stream one chunk (empty chunks are skipped). Raises ESqlStateError
      when finished (the session is untouched and healthy). }
    procedure WriteChunk(const AData: string); overload;
    procedure WriteChunk(const AData: string; const AOp: TSqlOperation);
      overload;
    { Settle with CopyDone and report the affected count. Idempotent:
      a second call returns the stored tag. }
    function Finish: TSqlCommandResult; overload;
    function Finish(const AOp: TSqlOperation): TSqlCommandResult;
      overload;
    { Settle with CopyFail and raise the server error. Quiet when the
      execution already finished. }
    procedure AbortCopy(const AReason: string); overload;
    procedure AbortCopy(const AReason: string; const AOp: TSqlOperation);
      overload;
    function IsFinished: Boolean;
  end;

  { One preserved unknown-type value: OID, wire format and bounded raw
    bytes. Converting one raises ESqlConversionError. }
  TPgsqlUnknownPayload = class
  public
    Oid: Int;
    Format: Int;
    Data: string;
    constructor Create(AOid, AFormat: Int; const AData: string);
  end;

  { Driver connector: opens one authenticated physical session per
    Open call (direct-connection route; pooling in P1 multiplexes). }
  TPgsqlDriverConnector = class(TSqlConnector)
  private
    FParams: TPgsqlConnectionParams;
    FClock: IPgsqlClock;
  public
    constructor Create(const AParams: TPgsqlConnectionParams;
      AClock: IPgsqlClock);
    function Open(const AOp: TSqlOperation): TSqlDriverSession;
      override;
    property Params: TPgsqlConnectionParams read FParams;
  end;

  TPgConnection = class;

  { Single-pass row set over one driver cursor. Columns are available
    before the first fetch; each fetched row is snapshotted into an
    owned TSqlImmutableRow. Rows are caller-owned like the R2 row sets:
    the enumerator never frees them, so a retained row stays readable
    after the set closes and the session is reused; free rows you do
    not retain. Early Close abandons unread output without raising;
    destruction is best-effort and never raises. }
  TPgRowSet = class;

  TPgRowEnumerator = class(TSqlRowEnumerator)
  private
    FSet: TPgRowSet;
    FCurrent: TSqlRow;
    FDone: Boolean;
  public
    constructor Create(ASet: TPgRowSet);
    destructor Destroy; override;
    function MoveNext: Boolean; override;
    function GetCurrent: TSqlRow; override;
  end;

  TPgRowSet = class(TSqlRowSet)
  private
    FConn: TPgConnection;
    FCursor: TSqlDriverCursor;
    FColumns: TSqlColumnArray;
    FOp: TSqlOperation;
    FEnumIssued: Boolean;
    FTerminal: Boolean;
    procedure FinishClean;
    procedure CloseQuietly;
    procedure DropCursor;
  public
    constructor Create(AConn: TPgConnection;
      ACursor: TSqlDriverCursor; const AColumns: TSqlColumnArray;
      const AOp: TSqlOperation);
    destructor Destroy; override;
    function GetColumns: TSqlColumnArray; override;
    procedure DoClose; override;
    function GetEnumerator: TSqlRowEnumerator; override;
    function ColumnCount: Int; override;
    function Column(AIndex: Int): TSqlColumn; override;
  end;

  { Driver-owned checkout: one TPgConnection per opened session with a
    working Capability path (the core direct connection's Capability
    arrives with card T1). }
  TPgConnection = class(TSqlConnection)
  private
    FSession: TPgsqlDriverSession;
    FPort: TSqlSessionPort;
    FGuard: TSqlLeaseGuard;
    FOwner: TSqlOwner;
    FPattern: TSqlNamedVariablePattern;
    FClosed: Boolean;
    FActiveCursor: Boolean;
    procedure RequireOpen(const AOp: string);
    procedure CursorOpened(const AOp: string);
    procedure CursorReleased;
  public
    constructor Create(ASession: TPgsqlDriverSession;
      APattern: TSqlNamedVariablePattern);
    destructor Destroy; override;
    { Only the full form is overridden here (compiler limitation:
      additional cross-unit members of an overload group match no
      vtable slot). The shorter forms are concrete in Sql.Client
      and delegate to this one, so every vtable slot resolves;
      see lsc/plan/sql-fix/fixes.adoc FX3. }
    function CreateCommandSet(const ASavepointName: string;
      const AOp: TSqlOperation): TSqlCommandSet; override;
    function Prepare(const ASql: string): TSqlStatement; override;
    function PrepareBatch(const ASql: string): TBatchStatement;
      override;
    function Exec(const ASql: string; const AParams: array of TSqlParam;
      const AOp: TSqlOperation): TSqlCommandResult; override;
    function Query(const ASql: string; const AParams: array of TSqlParam;
      const AOp: TSqlOperation): TSqlRowSet; override;
    function GetNamedVariablePattern: TSqlNamedVariablePattern; override;
    procedure SetNamedVariablePattern(
      APattern: TSqlNamedVariablePattern); override;
    function BeginTransaction(const AOptions: TSqlTxOptions;
      const AOp: TSqlOperation): TSqlTransaction; override;
    function Capability(
      AFactory: TSqlCapabilityFactory): TSqlCapability; override;
    procedure Close; override;
    function ExecSnapshot(const ASnap: TSqlStatementSnapshot;
      const AOp: TSqlOperation): TSqlCommandResult;
    function OpenSnapshot(const ASnap: TSqlStatementSnapshot;
      const AOp: TSqlOperation): TSqlRowSet;
    function DriverSession: TPgsqlDriverSession;
  end;

{ Open a driver-owned checkout on a connector. The returned connection
  supports the full TSqlCommands surface plus the working native
  capability path. }
  { Driver cursor: Columns before the first fetch, Fetch/Value
    streaming with per-cell decode, Finish raising any retained server
    failure. Fetching past a finished cursor returns False; reading a
    value without a current row raises. }
  TPgsqlDriverCursor = class(TSqlDriverCursor)
  private
    FCursor: TPgsqlCursor;
    FFinished: Boolean;
    procedure CheckLive(const AOp: string);
  public
    constructor Create(ACursor: TPgsqlCursor);
    destructor Destroy; override;
    function ColumnCount: Int; override;
    function Column(AIndex: Int): TSqlColumn; override;
    function Fetch(const AOp: TSqlOperation): Boolean; override;
    function Value(AIndex: Int): TSqlValue; override;
    procedure Finish(const AOp: TSqlOperation); override;
  end;

  { Driver session: one TPgsqlSession plus the codec/binding map.
    The batch shape cache (U2) is N-independent: values never enter its
    key, so rebound batches reuse the same shape entry. The UNNEST
    rewrites (U3/U4/U6) execute through TryExecBatch, orchestrated by
    Pgsql.Batch.Execute (U5 chunking/size/deadline policy); any decline
    returns False and the core runs its ordered scalar fallback. The
    last batch outcome (accepted path or stable decline) stays readable
    for fixture path recording. Transaction verbs (card Z2 over the
    G10 pump) run simple-protocol control statements over the live
    session with a server-side tracker mirror: a refused COMMIT aborts,
    a lost COMMIT acknowledgement is unknown (ESqlUnknownOutcomeError,
    never committed), and a cancel after COMMIT was sent records
    CommitLostToCancel while EFiberCancelled propagates. }
  TPgsqlDriverSession = class(TSqlDriverSession)
  private
    FSession: TPgsqlSession;
    FDiscarded: Boolean;
    FShapeCache: TPgsqlShapeCache;
    FLastBatch: TPgsqlBatchOutcome;
    { Server-side transaction mirror (card G10): synced from every
      observed ReadyForQuery before a control verb runs, so the
      driver-side guards agree with the session the cursor path left
      behind. }
    FTracker: TPgsqlTxTracker;
    { Sticky once COMMIT is transmitted and its acknowledgement is
      lost to fibre cancellation: the commit may have taken effect
      even though EFiberCancelled propagates. The core reads this in
      its cancelled-commit paths to report unknown, never rolled
      back. A session in this state is retired, never reused. }
    FCommitLostToCancel: Boolean;
    function RunExec(const ASql: string;
      const AParamOids: array of Int;
      const AParams: array of TPgsqlExtendedParam; ADeadlineMs: Int64;
      out ATag: TPgsqlCommandResult): Boolean;

    { Mirror the session's last observed server status into the
      tracker. }
    procedure SyncTracker;
    { Run one simple-protocol control statement over the live session
      to ReadyForQuery. Server refusals are synced (never guessed) and
      propagate as EPgsqlServerError; transport loss, timeouts and
      framing violations invalidate the session; EFiberCancelled
      propagates with the session already retired. ASent is True once
      the control bytes left, so the caller can tell a pre-send expiry
      (nothing transmitted, session usable) from a lost
      acknowledgement. }
    procedure RunControl(const ASql, AWhat, AWantTag: string;
      ADeadlineMs: Int64; out ASent: Boolean);
    function MapControlError(E: Exception; ASent: Boolean;
      const AWhat: string): Exception;
    function MapCommitError(E: Exception; ASent: Boolean): Exception;
  public
    constructor Create(ASession: TPgsqlSession);
    destructor Destroy; override;
    function BindCommand(const ASql: string;
      APattern: TSqlNamedVariablePattern;
      const ABindings: array of TSqlBinding): TSqlBoundCommand;
      override;
    function Exec(const ACmd: TSqlBoundCommand;
      const AOp: TSqlOperation): TSqlCommandResult; override;
    function OpenCursor(const ACmd: TSqlBoundCommand;
      const AOp: TSqlOperation): TSqlDriverCursor; override;
    function TryExecBatch(const AEntries: array of TSqlBoundCommand;
      const AOp: TSqlOperation;
      out AResults: TSqlCommandResultArray): Boolean; override;
    procedure CheckTransactional(const ACmd: TSqlBoundCommand;
      const AOp: TSqlOperation); override;
    procedure BeginTx(const AOptions: TSqlTxOptions;
      const AOp: TSqlOperation); override;
    procedure CreateSavepoint(const AName: string;
      const AOp: TSqlOperation); override;
    procedure RollbackToSavepoint(const AName: string;
      const AOp: TSqlOperation); override;
    procedure ReleaseSavepoint(const AName: string;
      const AOp: TSqlOperation); override;
    procedure Commit(const AOp: TSqlOperation); override;
    procedure Rollback(const AOp: TSqlOperation); override;
    procedure ResetForReuse(const AOp: TSqlOperation); override;
    procedure Discard; override;
    function CommitLostToCancel: Boolean; override;
    function IsDiscarded: Boolean;
    function SessionGeneration: Int64;
    { Last batch outcome for fixture path recording: accepted driver
      path (with chunk count) or the stable decline reason. }
    function LastBatch: TPgsqlBatchOutcome;
    property InnerSession: TPgsqlSession read FSession;
  end;

  { Ordered native bind list: Oids parallel Params. }
  TPgsqlNativeBind = record
    Oids: array of Int;
    Params: array of TPgsqlExtendedParam;
  end;

  { Driver capability for raw positional SQL on one session. Every call
    checks the lease guard first: a handle retained past its owner's
    close or discard raises ESqlStateError and touches nothing. }
  TPgNativeCommands = class(TSqlCapability)
  private
    FSession: TPgsqlDriverSession;
    FTxActive: Boolean;
    procedure CheckSession(const AOp: string);
    function DeadlineMs(const AOp: TSqlOperation): Int64;
    function Tokenize(const ASql: string): TPgsqlTranslation;
    function RunNative(const ASql: string;
      const AArgs: array of TSqlValue; const AOp: TSqlOperation;
      out ATag: TPgsqlCommandResult): TPgsqlCursor;
  public
    constructor Create(AGuard: TSqlLeaseGuard;
      ASession: TPgsqlDriverSession);
    { Execute unchanged SQL with positional values (AArgs[0] binds $1).
      Raises ESqlBindingError on transaction control, multi-command
      input or bind-count mismatch. Rejects column-bearing statements
      (use QueryNative); reports the affected count. }
    function ExecNative(const ASql: string;
      const AArgs: array of TSqlValue): TSqlCommandResult; overload;
    function ExecNative(const ASql: string;
      const AArgs: array of TSqlValue;
      const AOp: TSqlOperation): TSqlCommandResult; overload;
    { Stream unchanged SQL with positional values. The returned cursor
      is single-use: Fetch/Value, then Finish. Empty (NoData) input
      yields a valid empty cursor. }
    function QueryNative(const ASql: string;
      const AArgs: array of TSqlValue): TSqlDriverCursor; overload;
    function QueryNative(const ASql: string;
      const AArgs: array of TSqlValue;
      const AOp: TSqlOperation): TSqlDriverCursor; overload;
    { Explicit native transaction on this session. Only one may be
      active; CommitTx/RollbackTx without BeginTx raise. }
    procedure BeginTx; overload;
    procedure BeginTx(const AOp: TSqlOperation); overload;
    procedure CommitTx; overload;
    procedure CommitTx(const AOp: TSqlOperation); overload;
    procedure RollbackTx; overload;
    procedure RollbackTx(const AOp: TSqlOperation); overload;
    function TxActive: Boolean;
    { Start a streaming COPY FROM STDIN on this session. The returned
      handle is single-use: WriteChunk chunks, then Finish or AbortCopy.
      The COPY runs inside the native transaction when one is active.
      Raises ESqlBindingError before touching the wire when the
      statement is not a parameter-free single COPY ... FROM STDIN. }
    function BeginCopyIn(const ASql: string): TPgCopyIn; overload;
    function BeginCopyIn(const ASql: string;
      const AOp: TSqlOperation): TPgCopyIn; overload;
  end;

  { Capability factory minting TPgNativeCommands on the checkout's
    generation. }
  TPgNativeCommandsFactory = class(TSqlCapabilityFactory)
  private
    FSession: TPgsqlDriverSession;
  public
    constructor Create(ASession: TPgsqlDriverSession);
    function CreateCapability(AGuard: TSqlLeaseGuard): TSqlCapability;
      override;
  end;

{ Map a core pattern onto the placeholder tokenizer. }
function PgsqlMapPattern(APattern: TSqlNamedVariablePattern):
  TPgsqlPlaceholderPattern;

{ Encode one bound value to its wire OID plus format-1 (binary) bytes.
  NULL carries the kind's OID (0 for skUnknown). Raises
  ESqlBindingError on missing/unsupported values; the session is
  unaffected. }
procedure PgsqlEncodeBind(const AValue: TSqlValue; out AOid: Int;
  out AParam: TPgsqlExtendedParam);

{ Decode one cell with its column metadata. NULL becomes the kind's
  SqlNull (skUnknown when unmapped). Unknown OIDs preserve raw bytes
  as skUnknown. Raises ESqlConversionError on unrepresentable reads. }
function PgsqlDecodeCell(const AMeta: TPgsqlColumnMeta;
  const ACell: TPgsqlCell): TSqlValue;

{ Map a result OID onto its logical kind (skUnknown when unmapped). }
function PgsqlKindForOid(AOid: Int): TSqlKind;

{ Null-OID for a kind (0 when the kind has no wire type). }
function PgsqlNullOidFor(AKind: TSqlKind): Int;

{ Build the ordered native parameter list for unchanged SQL carrying
  $n markers: AArgs[0] binds $1, and so on. Repeated markers share one
  entry. Raises ESqlBindingError on gaps, missing or extra args. }
function PgsqlNativeParams(const ATranslation: TPgsqlTranslation;
  const AArgs: array of TSqlValue): TPgsqlNativeBind;

{ Open a driver-owned checkout on a connector. The returned connection
  supports the full TSqlCommands surface plus the working native
  capability path. }
function PgConnect(AConnector: TPgsqlDriverConnector;
  const AOp: TSqlOperation): TPgConnection;

{ Acquire the native handle for a checkout: AConn must be open from a
  TPgsqlDriverConnector. Stale once the connection closes or discards. }
function PgNativeCommands(AConn: TSqlConnection): TPgNativeCommands;
  overload;

{ Acquire the native handle for a transaction. Stale once the
  transaction closes. (Live core transactions arrive with card T1.) }
function PgNativeCommands(ATx: TSqlTransaction): TPgNativeCommands;
  overload;

implementation

const
  { Largest absolute microsecond count convertible to Int64 nanos. }
  PgsqlMaxMicrosForNanos = 9223372036854775;

function FailBind(const AOp, AMsg: string): ESqlBindingError;
begin
  Result := ESqlBindingError.Create(AMsg, PgsqlDriverName, AOp, '', 0,
    sdUsable);
end;

function FailState(const AOp, AMsg: string;
  ADisp: TSqlSessionDisposition): ESqlStateError;
begin
  Result := ESqlStateError.Create(AMsg, PgsqlDriverName, AOp, '', 0,
    ADisp);
end;

function FailConv(const AOp, AMsg: string): ESqlConversionError;
begin
  Result := ESqlConversionError.Create(AMsg, PgsqlDriverName, AOp, '', 0,
    sdUsable);
end;

function FailUnsupported(const AOp, AMsg: string): ESqlUnsupportedError;
begin
  Result := ESqlUnsupportedError.Create(AMsg, PgsqlDriverName, AOp, '', 0,
    sdUsable);
end;

{ Map a protocol/session failure onto the core error contract. Server
  diagnostics keep their SQLSTATE; connection-class states retire the
  session, everything else is usable. Transport loss, timeouts and
  protocol violations retire (bytes may be in flight). Binding and
  conversion mistakes are caller errors on a healthy session. }
function MapError(E: Exception; const AOp: string): Exception;
var
  S: EPgsqlServerError;
  State: string;
begin
  if E is ESqlError then
  begin
    Result := E;
    Exit;
  end;
  if E is EFiberCancelled then
  begin
    Result := E;
    Exit;
  end;
  if E is EPgsqlServerError then
  begin
    S := EPgsqlServerError(E);
    State := S.SqlState;
    if (Length(State) >= 2) and (Byte(State[0]) = 48) and
      (Byte(State[1]) = 56) then
      Result := ESqlError.Create(S.Message, PgsqlDriverName, AOp, State,
        0, sdRetire)
    else
      Result := ESqlError.Create(S.Message, PgsqlDriverName, AOp, State,
        0, sdUsable);
    Exit;
  end;
  if E is EPgsqlTimeout then
  begin
    Result := ESqlTimeoutError.Create(
      'PostgreSQL operation timed out (outcome unknown): ' + E.Message,
      PgsqlDriverName, AOp, '', 0, sdRetire);
    Exit;
  end;
  if (E is EPgsqlCodecError) or (E is EPgsqlRangeError) then
  begin
    Result := FailConv(AOp, 'PostgreSQL codec: ' + E.Message);
    Exit;
  end;
  if (E is EPgsqlPlaceholderError) then
  begin
    Result := FailBind(AOp, E.Message);
    Exit;
  end;
  if (E is EPgsqlTransportError) or (E is EPgsqlExtendedError) or
    (E is EPgsqlSessionError) or (E is EPgsqlConnectionError) or
    (E is EPgsqlCursorError) or (E is EPgsqlStartupError) or
    (E is EPgsqlCopyError) then
  begin
    Result := FailState(AOp, E.Message, sdRetire);
    Exit;
  end;
  Result := ESqlError.Create(E.Message, PgsqlDriverName, AOp, '', 0,
    sdRetire);
end;

function OpDeadlineMs(const AOp: TSqlOperation): Int64;
begin
  if not AOp.HasDeadline then
  begin
    Result := PgsqlNoDeadline;
    Exit;
  end;
  Result := AOp.DeadlineNs div 1000000;
end;

{ Wire byte for a session transaction status. The G10 pump reports the
  status as an enum; the G9 session records the raw ReadyForQuery byte. }
function PgsqlReadyStatusByte(AStatus: TPgsqlReadyStatus): Byte;
begin
  if AStatus = rsInTransaction then
    Result := PgsqlReadyInTx
  else if AStatus = rsFailedTransaction then
    Result := PgsqlReadyFailed
  else
    Result := PgsqlReadyIdle;
end;

{ Pre-send deadline expiry: nothing reached the wire, so the session
  stays usable. Used by the control verbs when the send never started. }
function ControlTimeoutUsable(const AWhat: string): ESqlTimeoutError;
begin
  Result := ESqlTimeoutError.Create(
    'PostgreSQL ' + AWhat + ': deadline expired before sending',
    PgsqlDriverName, AWhat, '', 0, sdUsable);
end;

function PgsqlMapPattern(APattern: TSqlNamedVariablePattern):
  TPgsqlPlaceholderPattern;
begin
  case APattern of
    ColonPrefix:
      Result := ppColon;
    AtPrefix:
      Result := ppAt;
    Mustash:
      Result := ppMustash;
  else
    raise FailBind('pattern', 'PostgreSQL: unknown bind pattern');
  end;
end;

function PgsqlKindForOid(AOid: Int): TSqlKind;
begin
  case AOid of
    PgsqlOidBool:
      Result := skBoolean;
    PgsqlOidInt2, PgsqlOidInt4, PgsqlOidInt8, PgsqlOidOidType:
      Result := skInt64;
    PgsqlOidFloat4, PgsqlOidFloat8:
      Result := skFloat64;
    PgsqlOidText, PgsqlOidVarchar, PgsqlOidNameType:
      Result := skText;
    PgsqlOidBytea:
      Result := skBinary;
    PgsqlOidUuid:
      Result := skUuid;
    PgsqlOidNumeric:
      Result := skDecimal;
    PgsqlOidDate:
      Result := skDate;
    PgsqlOidTime:
      Result := skTime;
    PgsqlOidTimestamp:
      Result := skDateTime;
    PgsqlOidTimestamptz:
      Result := skInstant;
    PgsqlOidInterval:
      Result := skDuration;
    PgsqlOidJson, PgsqlOidJsonb:
      Result := skJson;
    PgsqlOidXml:
      Result := skXml;
  else
    Result := skUnknown;
  end;
end;

function PgsqlNullOidFor(AKind: TSqlKind): Int;
begin
  case AKind of
    skBoolean:
      Result := PgsqlOidBool;
    skInt64:
      Result := PgsqlOidInt8;
    skUInt64:
      Result := PgsqlOidInt8;
    skFloat64:
      Result := PgsqlOidFloat8;
    skText:
      Result := PgsqlOidText;
    skBinary:
      Result := PgsqlOidBytea;
    skUuid:
      Result := PgsqlOidUuid;
    skDecimal:
      Result := PgsqlOidNumeric;
    skDate:
      Result := PgsqlOidDate;
    skTime:
      Result := PgsqlOidTime;
    skDateTime:
      Result := PgsqlOidTimestamp;
    skInstant:
      Result := PgsqlOidTimestamptz;
    skDuration:
      Result := PgsqlOidInterval;
    skJson:
      Result := PgsqlOidJson;
    skXml:
      Result := PgsqlOidXml;
  else
    Result := 0;
  end;
end;

function StringToBytes(const S: string): array of Byte;
var
  I: Int;
begin
  SetLength(Result, Length(S));
  I := 0;
  while I < Length(S) do
  begin
    Result[I] := Byte(S[I]);
    I := I + 1;
  end;
end;

function PgEpochDays(Y, M, D: Int): Int64;
begin
  Result := PgsqlDaysFromCivil(Y, M, D);
end;

function ReadBinaryBytes(const AValue: TSqlValue): string;
var
  S: IInputStream;
  Buf: string;
  Want, Got, Off: Int64;
begin
  if not AValue.ReadStream(S) then
    raise FailBind('bind', 'PostgreSQL: cannot read binary value');
  Want := AValue.PayloadSize();
  if Want < 0 then
    Want := 0;
  SetLength(Buf, Want);
  Off := 0;
  while Off < Want do
  begin
    Got := S.Read(@Buf[Off], Want - Off);
    if Got <= 0 then
      Break;
    Off := Off + Got;
  end;
  SetLength(Buf, Off);
  Result := Buf;
end;

procedure PgsqlEncodeBind(const AValue: TSqlValue; out AOid: Int;
  out AParam: TPgsqlExtendedParam);
var
  B: Boolean;
  I: Int64;
  U: UInt64;
  F: Float64;
  S: string;
  Uu: TUuid;
  Dec: TDecimal;
  Dt: TDate;
  Tm: TTime;
  Dtm: TDateTime;
  Ins: TInstant;
  Dur: TDuration;
  Days, MicrosOfDay: Int64;
  Micros: Int64;
  Rem: Int;
  Iv: TPgsqlInterval;
begin
  if not AValue.Exists then
    raise FailBind('bind', 'PostgreSQL: missing bind value');
  if AValue.IsNull then
  begin
    AOid := PgsqlNullOidFor(AValue.SqlKind);
    AParam := PgsqlNullParam();
    Exit;
  end;
  case AValue.SqlKind of
    skBoolean:
      begin
        if not AValue.ReadBoolean(B) then
          raise FailBind('bind', 'PostgreSQL: bad boolean bind');
        AOid := PgsqlOidBool;
        AParam := PgsqlBinaryParam(PgsqlEncodeBool(B));
      end;
    skInt64:
      begin
        if not AValue.ReadInt64(I) then
          raise FailBind('bind', 'PostgreSQL: bad int bind');
        AOid := PgsqlOidInt8;
        AParam := PgsqlBinaryParam(PgsqlEncodeInt8(I));
      end;
    skUInt64:
      begin
        if not AValue.ReadUInt64(U) then
          raise FailBind('bind', 'PostgreSQL: bad uint bind');
        if U > $7FFFFFFFFFFFFFFF then
        begin
          AOid := PgsqlOidNumeric;
          AParam := PgsqlBinaryParam(
            PgsqlEncodeNumeric(PgsqlUInt64ToDecimal(U)));
        end
        else
        begin
          AOid := PgsqlOidInt8;
          AParam := PgsqlBinaryParam(PgsqlEncodeInt8(Int64(U)));
        end;
      end;
    skFloat64:
      begin
        if not AValue.ReadFloat64(F) then
          raise FailBind('bind', 'PostgreSQL: bad float bind');
        AOid := PgsqlOidFloat8;
        AParam := PgsqlBinaryParam(PgsqlEncodeFloat8(F));
      end;
    skText:
      begin
        if not AValue.ReadString(S) then
          raise FailBind('bind', 'PostgreSQL: bad text bind');
        AOid := PgsqlOidText;
        AParam := PgsqlBinaryParam(PgsqlEncodeText(S));
      end;
    skBinary:
      begin
        AOid := PgsqlOidBytea;
        AParam := PgsqlBinaryParam(
          PgsqlEncodeBytea(ReadBinaryBytes(AValue)));
      end;
    skUuid:
      begin
        if not AValue.ReadUuid(Uu) then
          raise FailBind('bind', 'PostgreSQL: bad uuid bind');
        AOid := PgsqlOidUuid;
        AParam := PgsqlBinaryParam(Uu.ToBytes());
      end;
    skDecimal:
      begin
        if not AValue.ReadDecimal(Dec) then
          raise FailBind('bind', 'PostgreSQL: bad decimal bind');
        AOid := PgsqlOidNumeric;
        AParam := PgsqlBinaryParam(
          PgsqlEncodeNumeric(Dec.ToPlainString()));
      end;
    skDate:
      begin
        if not AValue.ReadDate(Dt) then
          raise FailBind('bind', 'PostgreSQL: bad date bind');
        AOid := PgsqlOidDate;
        AParam := PgsqlBinaryParam(
          PgsqlEncodeDate(Dt.Year, Dt.Month, Dt.Day));
      end;
    skTime:
      begin
        if not AValue.ReadTime(Tm) then
          raise FailBind('bind', 'PostgreSQL: bad time bind');
        if (Tm.Nanosecond mod 1000) <> 0 then
          raise FailBind('bind',
            'PostgreSQL: sub-microsecond time bind unsupported');
        AOid := PgsqlOidTime;
        AParam := PgsqlBinaryParam(PgsqlEncodeTime(Tm.Hour, Tm.Minute,
          Tm.Second, Int64(Tm.Nanosecond) div 1000));
      end;
    skDateTime:
      begin
        if not AValue.ReadDateTime(Dtm) then
          raise FailBind('bind', 'PostgreSQL: bad timestamp bind');
        Days := PgEpochDays(Dtm.Date.Year, Dtm.Date.Month, Dtm.Date.Day);
        MicrosOfDay := (Int64(Dtm.Time.Hour) * 60 +
          Int64(Dtm.Time.Minute)) * 60 + Int64(Dtm.Time.Second);
        MicrosOfDay := MicrosOfDay * 1000000 +
          Int64(Dtm.Time.Nanosecond) div 1000;
        Rem := Dtm.Time.Nanosecond mod 1000;
        AOid := PgsqlOidTimestamp;
        AParam := PgsqlBinaryParam(PgsqlEncodeTimestamp(Days,
          MicrosOfDay, Rem));
      end;
    skInstant:
      begin
        if not AValue.ReadInstant(Ins) then
          raise FailBind('bind', 'PostgreSQL: bad instant bind');
        if (Ins.Nanoseconds mod 1000) <> 0 then
          raise FailBind('bind',
            'PostgreSQL: sub-microsecond instant bind unsupported');
        Micros := Ins.Nanoseconds div 1000;
        AOid := PgsqlOidTimestamptz;
        AParam := PgsqlBinaryParam(PgsqlEncodeTimestamptz(
          Micros - PgsqlUnixEpochMicros, 0));
      end;
    skDuration:
      begin
        if not AValue.ReadDuration(Dur) then
          raise FailBind('bind', 'PostgreSQL: bad duration bind');
        if (Dur.Nanoseconds mod 1000) <> 0 then
          raise FailBind('bind',
            'PostgreSQL: sub-microsecond duration bind unsupported');
        Iv.Months := 0;
        Iv.Days := 0;
        Iv.Micros := Dur.Nanoseconds div 1000;
        AOid := PgsqlOidInterval;
        AParam := PgsqlBinaryParam(PgsqlEncodeInterval(Iv));
      end;
    skJson:
      begin
        if not AValue.ReadString(S) then
          raise FailBind('bind', 'PostgreSQL: bad json bind');
        AOid := PgsqlOidJson;
        AParam := PgsqlBinaryParam(PgsqlEncodeJson(S));
      end;
    skXml:
      begin
        if not AValue.ReadString(S) then
          raise FailBind('bind', 'PostgreSQL: bad xml bind');
        AOid := PgsqlOidXml;
        AParam := PgsqlBinaryParam(PgsqlEncodeXml(S));
      end;
    skArray:
      raise FailUnsupported('bind',
        'PostgreSQL: array binds belong to a later card');
  else
    raise FailBind('bind',
      'PostgreSQL: value has no usable wire type');
  end;
end;

{ Decode a binary oid (uint32, big-endian) as a non-negative Int64.
  OIDs wrap past MaxInt32, so a signed int32 read is adjusted. }
function PgsqlDecodeOidValue(const AData: string): Int64;
var
  R: TPgsqlReader;
  V: Int;
begin
  if Length(AData) <> 4 then
    raise EPgsqlCodecError.Create(
      'PostgreSQL oid: bad length, want 4');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    if not R.TryReadInt32BE(V) then
      raise EPgsqlCodecError.Create('PostgreSQL oid: truncated');
  finally
    R.Free();
  end;
  if V < 0 then
    Result := Int64(V) + Int64(4294967296)
  else
    Result := Int64(V);
end;

function PgsqlDecodeCell(const AMeta: TPgsqlColumnMeta;
  const ACell: TPgsqlCell): TSqlValue;
var
  Kind: TSqlKind;
  B: Boolean;
  I: Int64;
  F: Float64;
  S, Raw: string;
  Uu: TUuid;
  Dec: TDecimal;
  Y, Mo, D, H, Mi, Se, Mc: Int;
  Days, McDay, UnixMicros: Int64;
  PosInf: Boolean;
  Ins: TInstant;
  Iv: TPgsqlInterval;
  Dur: TDuration;
  Jd: TJSONData;
  Jo: TJSONObject;
  Xd: TXMLDocument;
begin
  Kind := PgsqlKindForOid(AMeta.TypeOid);
  if ACell.IsNull then
  begin
    Result := SqlNull(Kind);
    Exit;
  end;
  if AMeta.Format <> 1 then
    raise FailConv('decode', 'PostgreSQL: column ' + AMeta.Name +
      ' arrived in text format (binary was requested)');
  try
    case AMeta.TypeOid of
      PgsqlOidBool:
        begin
          B := PgsqlDecodeBool(ACell.Data);
          Result := SqlBool(B);
        end;
      PgsqlOidInt2:
        begin
          I := PgsqlDecodeInt2(ACell.Data);
          Result := SqlInt64(I);
        end;
      PgsqlOidInt4:
        begin
          I := PgsqlDecodeInt4(ACell.Data);
          Result := SqlInt64(I);
        end;
      PgsqlOidInt8:
        begin
          I := PgsqlDecodeInt8(ACell.Data);
          Result := SqlInt64(I);
        end;
      PgsqlOidFloat4:
        begin
          F := PgsqlDecodeFloat4(ACell.Data);
          Result := SqlFloat64(F);
        end;
      PgsqlOidFloat8:
        begin
          F := PgsqlDecodeFloat8(ACell.Data);
          Result := SqlFloat64(F);
        end;
      PgsqlOidText, PgsqlOidVarchar:
        begin
          S := PgsqlDecodeText(ACell.Data);
          if not PgsqlIsValidUtf8(S) then
            raise EPgsqlCodecError.Create(
              'PostgreSQL text: invalid UTF-8 from server');
          Result := SqlText(S);
        end;
      PgsqlOidNameType:
        begin
          S := PgsqlDecodeText(ACell.Data);
          if not PgsqlIsValidUtf8(S) then
            raise EPgsqlCodecError.Create(
              'PostgreSQL name: invalid UTF-8 from server');
          Result := SqlText(S);
        end;
      PgsqlOidOidType:
        begin
          I := PgsqlDecodeOidValue(ACell.Data);
          Result := SqlInt64(I);
        end;
      PgsqlOidBytea:
        begin
          Raw := PgsqlDecodeBytea(ACell.Data);
          Result := SqlBytes(StringToBytes(Raw));
        end;
      PgsqlOidUuid:
        begin
          S := PgsqlDecodeUuidText(ACell.Data);
          if not TUuid.TryParse(S, Uu) then
            raise EPgsqlCodecError.Create(
              'PostgreSQL uuid: malformed value from server');
          Result := SqlUuid(Uu);
        end;
      PgsqlOidNumeric:
        begin
          S := PgsqlDecodeNumeric(ACell.Data);
          try
            Dec := DecFromStr(S);
          except
            on E: Exception do
              raise EPgsqlCodecError.Create(
                'PostgreSQL numeric: unparsable value from server');
          end;
          Result := SqlDecimal(Dec);
        end;
      PgsqlOidDate:
        begin
          if PgsqlDecodeDateIsInfinity(ACell.Data, PosInf) then
            raise EPgsqlCodecError.Create(
              'PostgreSQL date: infinity has no TDate value');
          PgsqlDecodeDate(ACell.Data, Y, Mo, D);
          Result := SqlDate(MakeDate(Y, Mo, D));
        end;
      PgsqlOidTime:
        begin
          PgsqlDecodeTime(ACell.Data, H, Mi, Se, Mc);
          Result := SqlTime(MakeTimeNano(H, Mi, Se, Mc * 1000));
        end;
      PgsqlOidTimestamp:
        begin
          if PgsqlDecodeTimestampIsInfinity(ACell.Data, PosInf) then
            raise EPgsqlCodecError.Create(
              'PostgreSQL timestamp: infinity has no TDateTime value');
          PgsqlDecodeTimestamp(ACell.Data, Days, McDay);
          PgsqlCivilFromDays(Days, Y, Mo, D);
          H := McDay div 3600000000;
          Mi := (McDay div 60000000) mod 60;
          Se := (McDay div 1000000) mod 60;
          Mc := McDay mod 1000000;
          Result := SqlDateTime(MakeDateTime(MakeDate(Y, Mo, D),
            MakeTimeNano(H, Mi, Se, Mc * 1000)));
        end;
      PgsqlOidTimestamptz:
        begin
          UnixMicros := PgsqlDecodeTimestamptz(ACell.Data).Micros +
            PgsqlUnixEpochMicros;
          if (UnixMicros > PgsqlMaxMicrosForNanos) or
            (UnixMicros < -PgsqlMaxMicrosForNanos) then
            raise EPgsqlCodecError.Create(
              'PostgreSQL timestamptz: out of TInstant range');
          Ins.Nanoseconds := UnixMicros * 1000;
          Result := SqlInstant(Ins);
        end;
      PgsqlOidInterval:
        begin
          Iv := PgsqlDecodeInterval(ACell.Data);
          if (Iv.Months <> 0) or (Iv.Days <> 0) then
            raise EPgsqlCodecError.Create(
              'PostgreSQL interval: calendar part has no TDuration value');
          if (Iv.Micros > PgsqlMaxMicrosForNanos) or
            (Iv.Micros < -PgsqlMaxMicrosForNanos) then
            raise EPgsqlCodecError.Create(
              'PostgreSQL interval: out of TDuration range');
          Dur.Nanoseconds := Iv.Micros * 1000;
          Result := SqlDuration(Dur);
        end;
      PgsqlOidJson:
        begin
          S := PgsqlDecodeJson(ACell.Data);
          Jd := nil;
          try
            Jd := GetJSON(S);
            if not (Jd is TJSONObject) then
              raise EPgsqlCodecError.Create(
                'PostgreSQL json: not an object');
            Jo := Jd as TJSONObject;
            Jd := nil;
            Result := SqlJson(Jo);
          finally
            if Jd <> nil then
              Jd.Free();
          end;
        end;
      PgsqlOidJsonb:
        begin
          S := PgsqlDecodeJsonb(ACell.Data);
          Jd := nil;
          try
            Jd := GetJSON(S);
            if not (Jd is TJSONObject) then
              raise EPgsqlCodecError.Create(
                'PostgreSQL jsonb: not an object');
            Jo := Jd as TJSONObject;
            Jd := nil;
            Result := SqlJson(Jo);
          finally
            if Jd <> nil then
              Jd.Free();
          end;
        end;
      PgsqlOidXml:
        begin
          S := PgsqlDecodeXml(ACell.Data);
          try
            Xd := GetXML(S);
          except
            on E: Exception do
              raise EPgsqlCodecError.Create(
                'PostgreSQL xml: unparsable value from server');
          end;
          Result := SqlXml(Xd);
        end;
    else
      Result := SqlOpaqueValue(skUnknown,
        TPgsqlUnknownPayload.Create(AMeta.TypeOid, AMeta.Format,
          ACell.Data));
    end;
  except
    on E: ESqlError do
      raise;
    on E: EFiberCancelled do
      raise;
    on E: Exception do
      raise FailConv('decode', 'PostgreSQL: ' + E.Message);
  end;
end;

function PgsqlNativeParams(const ATranslation: TPgsqlTranslation;
  const AArgs: array of TSqlValue): TPgsqlNativeBind;
var
  MaxRef, I, Need: Int;
begin
  SetLength(Result.Oids, 0);
  SetLength(Result.Params, 0);
  MaxRef := 0;
  I := 0;
  while I < Length(ATranslation.Tokens) do
  begin
    if ATranslation.Tokens[I].Kind = tkNativeMarker then
    begin
      if ATranslation.Tokens[I].Ordinal > MaxRef then
        MaxRef := ATranslation.Tokens[I].Ordinal;
    end;
    I := I + 1;
  end;
  if MaxRef < 1 then
  begin
    if Length(AArgs) > 0 then
      raise FailBind('native',
        'PostgreSQL: statement takes no parameters');
    Exit;
  end;
  if Length(AArgs) <> MaxRef then
    raise FailBind('native',
      'PostgreSQL: statement needs ' + IntToStr(MaxRef) +
      ' positional values, got ' + IntToStr(Length(AArgs)));
  SetLength(Result.Oids, MaxRef);
  SetLength(Result.Params, MaxRef);
  Need := 0;
  while Need < MaxRef do
  begin
    PgsqlEncodeBind(AArgs[Need], Result.Oids[Need],
      Result.Params[Need]);
    Need := Need + 1;
  end;
end;

{ TPgsqlUnknownPayload }

constructor TPgsqlUnknownPayload.Create(AOid, AFormat: Int;
  const AData: string);
begin
  inherited Create();
  Oid := AOid;
  Format := AFormat;
  Data := AData;
end;

{ TPgsqlDriverConnector }

constructor TPgsqlDriverConnector.Create(
  const AParams: TPgsqlConnectionParams; AClock: IPgsqlClock);
begin
  inherited Create();
  FParams := AParams;
  FClock := AClock;
end;

function TPgsqlDriverConnector.Open(
  const AOp: TSqlOperation): TSqlDriverSession;
var
  S: TPgsqlSession;
  DS: TPgsqlDriverSession;
begin
  S := TPgsqlSession.Create(FParams, FClock);
  try
    S.Connect();
  except
    on E: Exception do
    begin
      S.Free();
      raise MapError(E, 'open');
    end;
  end;
  DS := TPgsqlDriverSession.Create(S);
  Result := DS;
end;

{ TPgsqlDriverSession }

constructor TPgsqlDriverSession.Create(ASession: TPgsqlSession);
begin
  inherited Create();
  if ASession = nil then
    raise FailState('session', 'PostgreSQL driver needs a session',
      sdRetire);
  FSession := ASession;
  FDiscarded := False;
  FShapeCache := TPgsqlShapeCache.Create(PgsqlDefaultShapeCacheSize);
  FLastBatch.Accepted := False;
  FLastBatch.Chunks := 0;
  FLastBatch.Entries := 0;
  FLastBatch.Decline := 'NO_BATCH_YET';
  FTracker := TPgsqlTxTracker.Create();
  FCommitLostToCancel := False;
end;

destructor TPgsqlDriverSession.Destroy;
begin
  try
    Self.Discard();
  except
    on E: Exception do
      ;
  end;
  FTracker.Free();
  FShapeCache.Free();
  FSession.Free();
  inherited Destroy();
end;

function TPgsqlDriverSession.BindCommand(const ASql: string;
  APattern: TSqlNamedVariablePattern;
  const ABindings: array of TSqlBinding): TSqlBoundCommand;
var
  Tr: TPgsqlTranslation;
  PP: TPgsqlPlaceholderPattern;
  N, I, J, K: Int;
  Found: Boolean;
begin
  if FDiscarded then
    raise FailState('bind', 'PostgreSQL driver session is discarded',
      sdRetire);
  PP := PgsqlMapPattern(APattern);
  try
    Tr := PgsqlTokenize(ASql, PP, PgsqlDefaultLexicalSettings());
  except
    on E: Exception do
      raise MapError(E, 'bind');
  end;
  if (Length(Tr.Names) > 0) and (Tr.NativeCount > 0) then
    raise FailBind('bind',
      'PostgreSQL: shared and native bind markers cannot mix');
  SetLength(Result.Binds, 0);
  Result.Sql := Tr.Rendered;
  Result.Pattern := APattern;
  if Tr.NativeCount > 0 then
  begin
    { Pure positional: positions must cover 1..count contiguously. }
    N := 0;
    I := 0;
    while I < Length(Tr.Tokens) do
    begin
      if Tr.Tokens[I].Kind = tkNativeMarker then
      begin
        if Tr.Tokens[I].Ordinal < 1 then
          raise FailBind('bind',
            'PostgreSQL: native position must start at 1');
        if Tr.Tokens[I].Ordinal > N then
          N := Tr.Tokens[I].Ordinal;
      end;
      I := I + 1;
    end;
    SetLength(Result.Binds, N);
    I := 0;
    while I < N do
    begin
      Found := False;
      J := High(ABindings);
      while J >= 0 do
      begin
        if ABindings[J].IsPositional and
          (ABindings[J].Position = I + 1) then
        begin
          Result.Binds[I] := ABindings[J].Value;
          Found := True;
          Break;
        end;
        J := J - 1;
      end;
      if not Found then
        raise FailBind('bind',
          'PostgreSQL: no value for $' + IntToStr(I + 1));
      I := I + 1;
    end;
    { Named bindings and out-of-range positions are unknown here. }
    J := 0;
    while J < Length(ABindings) do
    begin
      if (not ABindings[J].IsPositional) or
        (ABindings[J].Position < 1) or (ABindings[J].Position > N) then
        raise FailBind('bind',
          'PostgreSQL: binding does not match a $n slot');
      J := J + 1;
    end;
    Exit;
  end;
  { Named path: latest entry wins when a name and a position resolve to
    the same slot (core SqlOrderBinds semantics over G4 marker order). }
  N := Length(Tr.Names);
  SetLength(Result.Binds, N);
  I := 0;
  while I < N do
  begin
    Found := False;
    J := High(ABindings);
    while J >= 0 do
    begin
      if ((not ABindings[J].IsPositional) and
        (ABindings[J].Name = Tr.Names[I])) or
        (ABindings[J].IsPositional and
        (ABindings[J].Position = I)) then
      begin
        Result.Binds[I] := ABindings[J].Value;
        Found := True;
        Break;
      end;
      J := J - 1;
    end;
    if not Found then
      raise FailBind('bind',
        'PostgreSQL: no value for :' + Tr.Names[I]);
    I := I + 1;
  end;
  { Unknown names and out-of-range positions are rejected. }
  J := 0;
  while J < Length(ABindings) do
  begin
    if ABindings[J].IsPositional then
    begin
      if (ABindings[J].Position < 0) or
        (ABindings[J].Position >= N) then
        raise FailBind('bind', 'PostgreSQL: position ' +
          IntToStr(ABindings[J].Position) + ' out of range');
    end
    else
    begin
      K := 0;
      Found := False;
      while K < N do
      begin
        if Tr.Names[K] = ABindings[J].Name then
        begin
          Found := True;
          Break;
        end;
        K := K + 1;
      end;
      if not Found then
        raise FailBind('bind', 'PostgreSQL: unknown marker :' +
          ABindings[J].Name);
    end;
    J := J + 1;
  end;
end;

procedure TPgsqlDriverSession.CheckTransactional(
  const ACmd: TSqlBoundCommand; const AOp: TSqlOperation);
var
  Tr: TPgsqlTranslation;
begin
  if FDiscarded then
    raise FailState('check', 'PostgreSQL driver session is discarded',
      sdRetire);
  try
    Tr := PgsqlTokenize(ACmd.Sql, PgsqlMapPattern(ACmd.Pattern),
      PgsqlDefaultLexicalSettings());
  except
    on E: Exception do
      raise MapError(E, 'check');
  end;
  if PgsqlIsTransactionControl(Tr) then
    raise FailBind('check',
      'PostgreSQL: transaction control runs outside user SQL');
  if PgsqlCommandCount(Tr) > 1 then
    raise FailBind('check',
      'PostgreSQL: one statement per execution');
  if PgsqlCommandCount(Tr) < 1 then
    raise FailBind('check', 'PostgreSQL: empty statement');
end;

function TPgsqlDriverSession.RunExec(const ASql: string;
  const AParamOids: array of Int;
  const AParams: array of TPgsqlExtendedParam; ADeadlineMs: Int64;
  out ATag: TPgsqlCommandResult): Boolean;
var
  Cur: TPgsqlCursor;
begin
  Result := False;
  ATag.Tag := '';
  ATag.Rows := -1;
  Cur := TPgsqlCursor.Create(FSession, ASql, AParamOids, AParams, True,
    ADeadlineMs);
  try
    if Cur.HasColumns() then
    begin
      Cur.Abort();
      raise FailBind('exec',
        'PostgreSQL: statement returns rows (use Query)');
    end;
    Cur.Finish();
    ATag := Cur.Tag();
    Result := True;
  finally
    Cur.Free();
  end;
end;

function TPgsqlDriverSession.Exec(const ACmd: TSqlBoundCommand;
  const AOp: TSqlOperation): TSqlCommandResult;
var
  Oids: array of Int;
  Pars: array of TPgsqlExtendedParam;
  I: Int;
  Tag: TPgsqlCommandResult;
  Deadline: Int64;
begin
  Result.HasRowsAffected := False;
  Result.RowsAffected := 0;
  if FDiscarded then
    raise FailState('exec', 'PostgreSQL driver session is discarded',
      sdRetire);
  SetLength(Oids, Length(ACmd.Binds));
  SetLength(Pars, Length(ACmd.Binds));
  try
    I := 0;
    while I < Length(ACmd.Binds) do
    begin
      PgsqlEncodeBind(ACmd.Binds[I], Oids[I], Pars[I]);
      I := I + 1;
    end;
    Deadline := OpDeadlineMs(AOp);
    if not RunExec(ACmd.Sql, Oids, Pars, Deadline, Tag) then
      raise FailState('exec', 'PostgreSQL: execution lost', sdRetire);
  except
    on E: Exception do
      raise MapError(E, 'exec');
  end;
  if Tag.Rows >= 0 then
  begin
    Result.HasRowsAffected := True;
    Result.RowsAffected := Tag.Rows;
  end;
end;

function TPgsqlDriverSession.OpenCursor(const ACmd: TSqlBoundCommand;
  const AOp: TSqlOperation): TSqlDriverCursor;
var
  Oids: array of Int;
  Pars: array of TPgsqlExtendedParam;
  I: Int;
  Deadline: Int64;
  Cur: TPgsqlCursor;
begin
  if FDiscarded then
    raise FailState('query', 'PostgreSQL driver session is discarded',
      sdRetire);
  SetLength(Oids, Length(ACmd.Binds));
  SetLength(Pars, Length(ACmd.Binds));
  try
    I := 0;
    while I < Length(ACmd.Binds) do
    begin
      PgsqlEncodeBind(ACmd.Binds[I], Oids[I], Pars[I]);
      I := I + 1;
    end;
    Deadline := OpDeadlineMs(AOp);
    Cur := TPgsqlCursor.Create(FSession, ACmd.Sql, Oids, Pars, True,
      Deadline);
  except
    on E: Exception do
      raise MapError(E, 'query');
  end;
  Result := TPgsqlDriverCursor.Create(Cur);
end;

{ Optional batch hook (rewrite contract, cards U3/U4/U6, orchestrated
  by card U5: Pgsql.Batch.Execute). The core dispatches only nonempty
  PrepareBatch queues here. Entries arrive already bound with $n-rendered
  SQL (translation is positional by then), so the shape is described
  from the rendered statement: native marker ordinals index the binds
  array directly. Chunking/size/deadline policy, ordered per-entry
  results and the accepted/decline outcome live in Pgsql.ExecBatch; any
  decline returns False before anything batch-shaped is sent and the
  core runs its ordered scalar fallback; post-send failures raise with
  no fallback or replay. }
function TPgsqlDriverSession.TryExecBatch(
  const AEntries: array of TSqlBoundCommand;
  const AOp: TSqlOperation;
  out AResults: TSqlCommandResultArray): Boolean;
var
  Deadline: Int64;
  Policy: TPgsqlBatchPolicy;
  Outcome: TPgsqlBatchOutcome;
begin
  Result := False;
  AResults := nil;
  if FDiscarded then
    raise FailState('batch', 'PostgreSQL driver session is discarded',
      sdRetire);
  Deadline := OpDeadlineMs(AOp);
  Policy := PgsqlDefaultBatchPolicy();
  try
    Result := PgsqlExecBatch(FSession, FShapeCache, AEntries, Policy,
      Deadline, AResults, Outcome);
  except
    on E: Exception do
      raise MapError(E, 'batch');
  end;
  FLastBatch := Outcome;
end;

procedure TPgsqlDriverSession.SyncTracker;
begin
  FTracker.Sync(FSession.ReadyStatus());
end;

{ One simple-protocol control statement over the live session. The
  caller owns the guards; this owns the op lock, the send, the
  ReadyForQuery drive and the status sync. ASent is True once the
  control bytes left, so the caller can tell a pre-send expiry
  (nothing transmitted, session usable) from a lost acknowledgement.
  Phase-zero failures (no op, nothing sent) arrive already mapped.
  Pump violations invalidate the session: the byte position is lost. }
procedure TPgsqlDriverSession.RunControl(const ASql, AWhat,
  AWantTag: string; ADeadlineMs: Int64; out ASent: Boolean);
var
  Pump: TPgsqlTxPump;
  Reader: TPgsqlReader;
  Msg: TPgsqlOwnedMessage;
  Started: Boolean;
begin
  ASent := False;
  if FDiscarded then
    raise FailState(AWhat, 'PostgreSQL driver session is discarded',
      sdRetire);
  Pump := TPgsqlTxPump.Create();
  Reader := TPgsqlReader.Create();
  Started := False;
  try
    try
      try
        FSession.BeginExecution();
      except
        on E: Exception do
          raise MapError(E, AWhat);
      end;
      Started := True;
      FSession.SendBatch(PgsqlBuildSimpleQuery(ASql), ADeadlineMs);
      ASent := True;
      while not Pump.Done do
      begin
        Msg := FSession.RecvFrame(Reader, ADeadlineMs, 'tx-control');
        try
          Pump.Feed(Msg.Encode());
        finally
          Msg.Free();
        end;
        while (not Pump.Done) and Pump.Step() do
        begin
        end;
      end;
      FSession.NoteReadyStatus(
        PgsqlReadyStatusByte(Pump.Outcome.ReadyStatus));
      FTracker.Sync(Pump.Outcome.ReadyStatus);
      { Server refusals surface here, after the sync: an ErrorResponse
        carries no CommandComplete tag, so the tag and row checks below
        only constrain the success path. }
      Pump.Check();
      PgsqlRequireNoRows(Pump.Outcome, AWhat);
      if (not Pump.Outcome.HasTag) or
        (Pump.Outcome.Tag.Tag <> AWantTag) then
        raise EPgsqlTxError.Create('PostgreSQL ' + AWhat +
          ': unexpected command tag');
    except
      on E: EPgsqlTxError do
      begin
        FSession.Invalidate();
        raise;
      end;
      on E: EPgsqlFrameError do
      begin
        FSession.Invalidate();
        raise;
      end;
      on E: EPgsqlExtendedError do
      begin
        FSession.Invalidate();
        raise;
      end;
    end;
  finally
    if Started then
    begin
      try
        FSession.EndExecution();
      except
        on E: Exception do
          ;
      end;
    end;
    Pump.Free();
    Reader.Free();
  end;
end;

{ Map a control-verb failure with a known outcome: pre-send expiry is
  usable (nothing transmitted); everything else rides the shared
  contract (server refusals stay usable unless connection-class, loss
  and framing retire). EFiberCancelled never reaches here. }
function TPgsqlDriverSession.MapControlError(E: Exception;
  ASent: Boolean; const AWhat: string): Exception;
begin
  if E is ESqlError then
  begin
    Result := E;
    Exit;
  end;
  if (E is EPgsqlTimeout) and (not ASent) and FSession.IsOpen() then
  begin
    Result := ControlTimeoutUsable(AWhat);
    Exit;
  end;
  Result := MapError(E, AWhat);
end;

{ Map a COMMIT failure onto its verdict (card G10): a server refusal
  aborted the transaction; a lost acknowledgement is unknown and never
  reported committed. Pre-send expiry is usable (nothing transmitted).
  EFiberCancelled never reaches here: the caller records the lost
  acknowledgement and re-raises the cancel untouched. }
function TPgsqlDriverSession.MapCommitError(E: Exception;
  ASent: Boolean): Exception;
begin
  if E is ESqlError then
  begin
    Result := E;
    Exit;
  end;
  if E is EPgsqlServerError then
  begin
    Result := MapError(E, 'commit');
    Exit;
  end;
  if (E is EPgsqlTimeout) and (not ASent) and FSession.IsOpen() then
  begin
    Result := ControlTimeoutUsable('commit');
    Exit;
  end;
  Result := ESqlUnknownOutcomeError.Create(
    'PostgreSQL commit acknowledgement lost (outcome unknown): ' +
    E.Message, PgsqlDriverName, 'commit', '', 0, sdUnknown);
end;

{ Convert a client-side transaction guard failure into a usable state
  error: the session is healthy, nothing was transmitted. }
function TxGuardUsable(const AWhat, AMsg: string): ESqlStateError;
begin
  Result := ESqlStateError.Create('PostgreSQL: ' + AMsg,
    PgsqlDriverName, AWhat, '', 0, sdUsable);
end;

function PgsqlIsolationFor(
  AIsolation: TSqlIsolation): TPgsqlIsolation;
begin
  if AIsolation = siRepeatableRead then
    Result := piRepeatableRead
  else if AIsolation = siSerializable then
    Result := piSerializable
  else
    Result := piReadCommitted;
end;

procedure TPgsqlDriverSession.BeginTx(const AOptions: TSqlTxOptions;
  const AOp: TSqlOperation);
var
  Opt: TPgsqlTxOptions;
  Sent: Boolean;
  Deadline: Int64;
begin
  if FDiscarded then
    raise FailState('begin-tx', 'PostgreSQL driver session is discarded',
      sdRetire);
  SyncTracker();
  try
    FTracker.CheckBegin();
  except
    on E: EPgsqlTxError do
      raise TxGuardUsable('begin-tx', E.Message);
  end;
  if AOptions.Isolation = siDriverDefault then
    Opt := PgsqlDefaultTxOptions()
  else
  begin
    Opt.Isolation := PgsqlIsolationFor(AOptions.Isolation);
    Opt.ReadOnly := AOptions.ReadOnly;
    Opt.Deferrable := False;
  end;
  Deadline := OpDeadlineMs(AOp);
  try
    RunControl(PgsqlBeginSql(Opt), 'begin-tx', 'BEGIN', Deadline, Sent);
  except
    on E: EFiberCancelled do
      raise;
    on E: Exception do
      raise MapControlError(E, Sent, 'begin-tx');
  end;
end;

procedure TPgsqlDriverSession.CreateSavepoint(const AName: string;
  const AOp: TSqlOperation);
var
  Sent: Boolean;
  Deadline: Int64;
begin
  if FDiscarded then
    raise FailState('savepoint', 'PostgreSQL driver session is discarded',
      sdRetire);
  SyncTracker();
  try
    FTracker.CheckRecoverable('SAVEPOINT');
    PgsqlValidateSavepointName(AName);
    if FTracker.HasSavepoint(AName) then
      raise EPgsqlTxError.Create(
        'G10: duplicate savepoint name in active set');
  except
    on E: EPgsqlTxError do
      raise TxGuardUsable('savepoint', E.Message);
  end;
  Deadline := OpDeadlineMs(AOp);
  try
    RunControl(PgsqlSavepointSql(AName), 'savepoint', 'SAVEPOINT',
      Deadline, Sent);
  except
    on E: EFiberCancelled do
      raise;
    on E: Exception do
      raise MapControlError(E, Sent, 'savepoint');
  end;
  FTracker.PushSavepoint(AName);
end;

procedure TPgsqlDriverSession.RollbackToSavepoint(const AName: string;
  const AOp: TSqlOperation);
var
  Sent: Boolean;
  Deadline: Int64;
begin
  if FDiscarded then
    raise FailState('savepoint', 'PostgreSQL driver session is discarded',
      sdRetire);
  SyncTracker();
  try
    FTracker.CheckControl('ROLLBACK TO SAVEPOINT');
    PgsqlValidateSavepointName(AName);
    if not FTracker.HasSavepoint(AName) then
      raise EPgsqlTxError.Create('G10: unknown savepoint');
  except
    on E: EPgsqlTxError do
      raise TxGuardUsable('savepoint', E.Message);
  end;
  Deadline := OpDeadlineMs(AOp);
  try
    RunControl(PgsqlRollbackToSql(AName), 'savepoint', 'ROLLBACK',
      Deadline, Sent);
  except
    on E: EFiberCancelled do
      raise;
    on E: Exception do
      raise MapControlError(E, Sent, 'savepoint');
  end;
  FTracker.RollbackToSavepoint(AName);
end;

procedure TPgsqlDriverSession.ReleaseSavepoint(const AName: string;
  const AOp: TSqlOperation);
var
  Sent: Boolean;
  Deadline: Int64;
begin
  if FDiscarded then
    raise FailState('savepoint', 'PostgreSQL driver session is discarded',
      sdRetire);
  SyncTracker();
  try
    FTracker.CheckRecoverable('RELEASE');
    PgsqlValidateSavepointName(AName);
    if not FTracker.HasSavepoint(AName) then
      raise EPgsqlTxError.Create('G10: unknown savepoint');
  except
    on E: EPgsqlTxError do
      raise TxGuardUsable('savepoint', E.Message);
  end;
  Deadline := OpDeadlineMs(AOp);
  try
    RunControl(PgsqlReleaseSql(AName), 'savepoint', 'RELEASE',
      Deadline, Sent);
  except
    on E: EFiberCancelled do
      raise;
    on E: Exception do
      raise MapControlError(E, Sent, 'savepoint');
  end;
  FTracker.ReleaseSavepoint(AName);
end;

{ COMMIT verdicts follow the G10 rule: a server refusal aborted the
  transaction (usable ESqlError, SQLSTATE preserved), a lost
  acknowledgement is unknown (the write may have taken effect), and
  cancellation propagates untouched. RunControl already mapped transport
  and protocol loss to ESqlStateError: those become the unknown verdict
  here, keeping the retire disposition. }
procedure TPgsqlDriverSession.Commit(const AOp: TSqlOperation);
var
  Sent: Boolean;
  Deadline: Int64;
begin
  if FDiscarded then
    raise FailState('commit', 'PostgreSQL driver session is discarded',
      sdRetire);
  SyncTracker();
  try
    FTracker.CheckControl('COMMIT');
  except
    on E: EPgsqlTxError do
      raise TxGuardUsable('commit', E.Message);
  end;
  Deadline := OpDeadlineMs(AOp);
  try
    RunControl(PgsqlCommitSql(), 'commit', 'COMMIT', Deadline, Sent);
  except
    on E: EFiberCancelled do
    begin
      { COMMIT was transmitted and the acknowledgement never arrived:
        the outcome is unknown even though the cancel propagates.
        The core reads CommitLostToCancel to report unknown. }
      FCommitLostToCancel := True;
      raise;
    end;
    on E: Exception do
      raise MapCommitError(E, Sent);
  end;
end;

procedure TPgsqlDriverSession.Rollback(const AOp: TSqlOperation);
var
  Sent: Boolean;
  Deadline: Int64;
begin
  if FDiscarded then
    raise FailState('rollback', 'PostgreSQL driver session is discarded',
      sdRetire);
  SyncTracker();
  try
    FTracker.CheckControl('ROLLBACK');
  except
    on E: EPgsqlTxError do
      raise TxGuardUsable('rollback', E.Message);
  end;
  Deadline := OpDeadlineMs(AOp);
  try
    RunControl(PgsqlRollbackSql(), 'rollback', 'ROLLBACK', Deadline,
      Sent);
  except
    on E: EFiberCancelled do
      raise;
    on E: Exception do
      raise MapControlError(E, Sent, 'rollback');
  end;
end;

procedure TPgsqlDriverSession.ResetForReuse(const AOp: TSqlOperation);
var
  Sent: Boolean;
  Deadline: Int64;
begin
  if FDiscarded then
    raise FailState('reset', 'PostgreSQL driver session is discarded',
      sdRetire);
  if FCommitLostToCancel then
    raise FailState('reset',
      'PostgreSQL: commit outcome unknown, session retired',
      sdRetire);
  if FSession.ExecutionActive() then
    raise FailState('reset',
      'PostgreSQL: execution still active at reset', sdRetire);
  if not FSession.IsOpen() then
    raise FailState('reset', 'PostgreSQL session is not open',
      sdRetire);
  SyncTracker();
  if FTracker.Failed() then
    raise FailState('reset',
      'PostgreSQL: transaction aborted (roll back first)',
      sdRetire);
  if FTracker.InTransaction() then
    raise FailState('reset',
      'PostgreSQL: explicit transaction still open', sdRetire);
  Deadline := OpDeadlineMs(AOp);
  try
    RunControl(PgsqlSessionResetSql, 'reset', 'DISCARD ALL', Deadline,
      Sent);
  except
    on E: EFiberCancelled do
      raise;
    on E: Exception do
      raise MapControlError(E, Sent, 'reset');
  end;
  { DISCARD ALL deallocated every server-side plan: the prepare cache
    holds dead statement names until it is reset. Same backend, so the
    generation is unchanged. }
  FSession.ResetPrepareCache();
  FTracker.Reset();
end;

function TPgsqlDriverSession.CommitLostToCancel: Boolean;
begin
  Result := FCommitLostToCancel;
end;

procedure TPgsqlDriverSession.Discard;
begin
  if FDiscarded then
    Exit;
  FDiscarded := True;
  try
    FSession.Disconnect();
  except
    on E: Exception do
      ;
  end;
end;

function TPgsqlDriverSession.IsDiscarded: Boolean;
begin
  Result := FDiscarded;
end;

function TPgsqlDriverSession.SessionGeneration: Int64;
begin
  Result := FSession.Generation();
end;

function TPgsqlDriverSession.LastBatch: TPgsqlBatchOutcome;
begin
  Result := FLastBatch;
end;

{ One column descriptor: logical kind from the OID, native type name,
  precision/scale from the typmod where the type defines them. }
function ColumnDesc(const AMeta: TPgsqlColumnMeta;
  AIndex: Int): TSqlColumn;
var
  P, S: Int;
begin
  Result.Name := AMeta.Name;
  Result.Ordinal := AIndex;
  Result.SqlKind := PgsqlKindForOid(AMeta.TypeOid);
  Result.NativeType := PgsqlOidName(AMeta.TypeOid);
  P := -1;
  S := 0;
  if AMeta.TypeOid = PgsqlOidNumeric then
  begin
    if AMeta.TypeMod >= 4 then
    begin
      P := (AMeta.TypeMod - 4) div 65536;
      S := (AMeta.TypeMod - 4) mod 65536;
    end;
  end
  else if (AMeta.TypeOid = PgsqlOidVarchar) or
    (AMeta.TypeOid = PgsqlOidBpChar) then
  begin
    if AMeta.TypeMod >= 4 then
      P := AMeta.TypeMod - 4;
  end
  else if (AMeta.TypeOid = PgsqlOidTime) or
    (AMeta.TypeOid = PgsqlOidTimestamp) or
    (AMeta.TypeOid = PgsqlOidTimestamptz) then
  begin
    if AMeta.TypeMod >= 0 then
      S := AMeta.TypeMod;
  end;
  Result.Precision := P;
  Result.Scale := S;
  Result.Nullable := True;
end;

{ TPgsqlDriverCursor }

constructor TPgsqlDriverCursor.Create(ACursor: TPgsqlCursor);
begin
  inherited Create();
  if ACursor = nil then
    raise FailState('cursor', 'PostgreSQL driver needs a cursor',
      sdRetire);
  FCursor := ACursor;
  FFinished := False;
end;

destructor TPgsqlDriverCursor.Destroy;
begin
  if FCursor <> nil then
  begin
    try
      FCursor.Abort();
    except
      on E: Exception do
        ;
    end;
    FCursor.Free();
    FCursor := nil;
  end;
  inherited Destroy();
end;

procedure TPgsqlDriverCursor.CheckLive(const AOp: string);
begin
  if FFinished or (FCursor = nil) then
    raise FailState('cursor',
      'PostgreSQL driver cursor is finished in ' + AOp, sdUsable);
end;

function TPgsqlDriverCursor.ColumnCount: Int;
begin
  if FCursor = nil then
    raise FailState('cursor', 'PostgreSQL driver cursor is gone',
      sdUsable);
  Result := FCursor.ColumnCount();
end;

function TPgsqlDriverCursor.Column(AIndex: Int): TSqlColumn;
var
  Cols: TPgsqlRowColumns;
begin
  if FCursor = nil then
    raise FailState('cursor', 'PostgreSQL driver cursor is gone',
      sdUsable);
  Cols := FCursor.Columns();
  if (AIndex < 0) or (AIndex >= Length(Cols)) then
    raise FailState('cursor', 'PostgreSQL column ' + IntToStr(AIndex) +
      ' out of range', sdUsable);
  Result := ColumnDesc(Cols[AIndex], AIndex);
end;

function TPgsqlDriverCursor.Fetch(const AOp: TSqlOperation): Boolean;
begin
  if FFinished then
  begin
    Result := False;
    Exit;
  end;
  CheckLive('fetch');
  try
    Result := FCursor.Fetch();
  except
    on E: Exception do
      raise MapError(E, 'fetch');
  end;
  if not Result then
    FFinished := True;
end;

function TPgsqlDriverCursor.Value(AIndex: Int): TSqlValue;
var
  Cell: TPgsqlCell;
  Cols: TPgsqlRowColumns;
begin
  CheckLive('value');
  Cols := FCursor.Columns();
  if (AIndex < 0) or (AIndex >= Length(Cols)) then
    raise FailState('cursor', 'PostgreSQL column ' + IntToStr(AIndex) +
      ' out of range', sdUsable);
  try
    Cell := FCursor.Value(AIndex);
    Result := PgsqlDecodeCell(Cols[AIndex], Cell);
  except
    on E: Exception do
      raise MapError(E, 'value');
  end;
end;

procedure TPgsqlDriverCursor.Finish(const AOp: TSqlOperation);
begin
  if FFinished then
    Exit;
  FFinished := True;
  if FCursor = nil then
    Exit;
  try
    FCursor.Finish();
  except
    on E: Exception do
      raise MapError(E, 'finish');
  end;
end;

{ One-shot snapshot: duplicate names and Missing values are rejected
  before any driver call (mirrors the core one-shot rule). }
function PgParamsSnapshot(const ASql: string;
  APattern: TSqlNamedVariablePattern;
  const AParams: array of TSqlParam): TSqlStatementSnapshot;
var
  I: Int;
begin
  SqlCheckNoDuplicateParams(AParams);
  SetLength(Result.Bindings, Length(AParams));
  Result.Sql := ASql;
  Result.Pattern := APattern;
  I := 0;
  while I < Length(AParams) do
  begin
    if AParams[I].Name = '' then
      raise FailBind('bind',
        'PostgreSQL: one-shot call needs a non-empty parameter name');
    if not AParams[I].Value.Exists then
      raise FailBind('bind', 'PostgreSQL: cannot bind Missing: ' +
        AParams[I].Name);
    Result.Bindings[I] := SqlNamedBinding(AParams[I].Name,
      AParams[I].Value);
    I := I + 1;
  end;
end;

{ TPgRowEnumerator }

constructor TPgRowEnumerator.Create(ASet: TPgRowSet);
begin
  inherited Create();
  if ASet = nil then
    raise FailState('enumerate',
      'PostgreSQL: enumerator needs a row set', sdUsable);
  FSet := ASet;
  FCurrent := nil;
  FDone := False;
end;

destructor TPgRowEnumerator.Destroy;
begin
  { Caller-owned rows: the enumerator never frees FCurrent, so a
    retained row outlives the enumeration. }
  inherited Destroy();
end;

function TPgRowEnumerator.MoveNext: Boolean;
var
  Values: array of TSqlValue;
  Cols: TSqlColumnArray;
  I: Int;
begin
  if FDone then
  begin
    Result := False;
    Exit;
  end;
  if (FSet = nil) or FSet.FTerminal then
  begin
    FDone := True;
    Result := False;
    Exit;
  end;
  if not FSet.FCursor.Fetch(FSet.FOp) then
  begin
    FDone := True;
    FSet.FinishClean();
    Result := False;
    Exit;
  end;
  Cols := FSet.GetColumns();
  SetLength(Values, Length(Cols));
  I := 0;
  while I < Length(Values) do
  begin
    Values[I] := FSet.FCursor.Value(I);
    I := I + 1;
  end;
  FCurrent := NewSqlRow(Cols, Values);
  Result := True;
end;

function TPgRowEnumerator.GetCurrent: TSqlRow;
begin
  if (FCurrent = nil) or FDone then
    raise FailState('enumerate',
      'PostgreSQL: enumerator is not positioned on a row', sdUsable);
  Result := FCurrent;
end;

{ TPgRowSet }

constructor TPgRowSet.Create(AConn: TPgConnection;
  ACursor: TSqlDriverCursor; const AColumns: TSqlColumnArray;
  const AOp: TSqlOperation);
var
  I: Int;
begin
  inherited Create();
  if (AConn = nil) or (ACursor = nil) then
    raise FailState('rowset', 'PostgreSQL: row set needs a cursor',
      sdUsable);
  FConn := AConn;
  FCursor := ACursor;
  SetLength(FColumns, Length(AColumns));
  I := 0;
  while I < Length(FColumns) do
  begin
    FColumns[I] := AColumns[I];
    I := I + 1;
  end;
  FOp := AOp;
  FEnumIssued := False;
  FTerminal := False;
end;

destructor TPgRowSet.Destroy;
begin
  try
    CloseQuietly();
  except
    on E: Exception do
      ;
  end;
  inherited Destroy();
end;

function TPgRowSet.GetColumns: TSqlColumnArray;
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

procedure TPgRowSet.DropCursor;
begin
  if FCursor <> nil then
  begin
    try
      FCursor.Finish(FOp);
    except
      on E: Exception do
        ;
    end;
    try
      FCursor.Free();
    except
      on E: Exception do
        ;
    end;
    FCursor := nil;
  end;
end;

procedure TPgRowSet.FinishClean;
begin
  if FTerminal then
    Exit;
  DropCursor();
  try
    FConn.CursorReleased();
  except
    on E: Exception do
      ;
  end;
  FTerminal := True;
end;

procedure TPgRowSet.CloseQuietly;
begin
  if FTerminal then
    Exit;
  FTerminal := True;
  DropCursor();
  try
    FConn.CursorReleased();
  except
    on E: Exception do
      ;
  end;
end;

procedure TPgRowSet.DoClose;
begin
  CloseQuietly();
end;

function TPgRowSet.GetEnumerator: TSqlRowEnumerator;
begin
  if FEnumIssued then
    raise FailState('enumerate',
      'PostgreSQL: row set is single-pass', sdUsable);
  if FTerminal then
    raise FailState('enumerate',
      'PostgreSQL: row set is closed', sdUsable);
  FEnumIssued := True;
  Result := TPgRowEnumerator.Create(Self);
end;

function TPgRowSet.ColumnCount: Int;
begin
  Result := Length(FColumns);
end;

function TPgRowSet.Column(AIndex: Int): TSqlColumn;
begin
  if (AIndex < 0) or (AIndex >= Length(FColumns)) then
    raise FailState('rowset', 'PostgreSQL column ' +
      IntToStr(AIndex) + ' out of range', sdUsable);
  Result := FColumns[AIndex];
end;

{ TPgConnection }

constructor TPgConnection.Create(ASession: TPgsqlDriverSession;
  APattern: TSqlNamedVariablePattern);
begin
  inherited Create();
  if ASession = nil then
    raise FailState('connect', 'PostgreSQL: connection needs a session',
      sdRetire);
  FSession := ASession;
  FPort := TSqlSessionPort.Create(ASession);
  FOwner := TSqlOwner.Create(NextOwnerId());
  FGuard := TSqlLeaseGuard.Create(ASession.SessionGeneration(),
    FOwner.Id);
  FPattern := APattern;
  FClosed := False;
  FActiveCursor := False;
end;

destructor TPgConnection.Destroy;
begin
  try
    Self.Close();
  except
    on E: Exception do
      ;
  end;
  FGuard.Free();
  FOwner.Free();
  FPort.Free();
  inherited Destroy();
end;

procedure TPgConnection.RequireOpen(const AOp: string);
begin
  if FClosed then
    raise FailState(AOp, 'PostgreSQL: connection is closed', sdRetire);
  FGuard.Check();
end;

procedure TPgConnection.CursorOpened(const AOp: string);
begin
  RequireOpen(AOp);
  if FActiveCursor then
    raise FailState(AOp,
      'PostgreSQL: one active cursor per connection', sdUsable);
  FActiveCursor := True;
end;

procedure TPgConnection.CursorReleased;
begin
  FActiveCursor := False;
end;

function TPgConnection.CreateCommandSet(const ASavepointName: string;
  const AOp: TSqlOperation): TSqlCommandSet;
begin
  raise FailUnsupported('command-set',
    'PostgreSQL: command sets arrive with card C1');
end;

function TPgConnection.Prepare(const ASql: string): TSqlStatement;
begin
  { Prepared statements need a TSqlStatement subclass, but the compiler
    cannot redeclare an overload group (Query/Exec) from another unit:
    only one member per group matches. One-shot Exec/Query and the
    native handle cover G9; prepared statements wait on that compiler
    support (or a same-unit core hook). }
  RequireOpen('prepare');
  raise FailUnsupported('prepare',
    'PostgreSQL: prepared statements need cross-unit overload-group ' +
    'inheritance (compiler limitation)');
end;

function TPgConnection.PrepareBatch(const ASql: string): TBatchStatement;
begin
  RequireOpen('prepare');
  raise FailUnsupported('prepare-batch',
    'PostgreSQL: batches arrive with a later card');
end;

function TPgConnection.Exec(const ASql: string;
  const AParams: array of TSqlParam;
  const AOp: TSqlOperation): TSqlCommandResult;
begin
  Result := ExecSnapshot(PgParamsSnapshot(ASql, FPattern, AParams), AOp);
end;

function TPgConnection.Query(const ASql: string;
  const AParams: array of TSqlParam;
  const AOp: TSqlOperation): TSqlRowSet;
begin
  Result := OpenSnapshot(PgParamsSnapshot(ASql, FPattern, AParams), AOp);
end;

function TPgConnection.GetNamedVariablePattern: TSqlNamedVariablePattern;
begin
  Result := FPattern;
end;

procedure TPgConnection.SetNamedVariablePattern(
  APattern: TSqlNamedVariablePattern);
begin
  RequireOpen('pattern');
  FPattern := APattern;
end;

function TPgConnection.BeginTransaction(const AOptions: TSqlTxOptions;
  const AOp: TSqlOperation): TSqlTransaction;
begin
  RequireOpen('begin-tx');
  raise FailUnsupported('begin-tx',
    'PostgreSQL: transactions arrive with card G10');
end;

function TPgConnection.Capability(
  AFactory: TSqlCapabilityFactory): TSqlCapability;
begin
  RequireOpen('capability');
  if AFactory = nil then
    raise FailBind('capability', 'PostgreSQL: nil capability factory');
  Result := AFactory.CreateCapability(FGuard);
end;

procedure TPgConnection.Close;
begin
  if FClosed then
    Exit;
  FClosed := True;
  try
    FGuard.Revoke();
  except
    on E: Exception do
      ;
  end;
  try
    FSession.Discard();
  except
    on E: Exception do
      ;
  end;
end;

function TPgConnection.ExecSnapshot(
  const ASnap: TSqlStatementSnapshot;
  const AOp: TSqlOperation): TSqlCommandResult;
begin
  RequireOpen('exec');
  if FActiveCursor then
    raise FailState('exec',
      'PostgreSQL: cursor still open at exec', sdUsable);
  try
    Result := FPort.ExecCommand(FOwner, FGuard, ASnap, AOp);
  except
    on E: Exception do
      raise MapError(E, 'exec');
  end;
end;

function TPgConnection.OpenSnapshot(
  const ASnap: TSqlStatementSnapshot;
  const AOp: TSqlOperation): TSqlRowSet;
var
  Cur: TSqlDriverCursor;
  Cols: TSqlColumnArray;
  I: Int;
begin
  CursorOpened('query');
  Cur := nil;
  try
    try
      Cur := FPort.OpenCursor(FOwner, FGuard, ASnap, AOp);
    except
      on E: Exception do
        raise MapError(E, 'query');
    end;
    try
      SetLength(Cols, Cur.ColumnCount());
      I := 0;
      while I < Length(Cols) do
      begin
        Cols[I] := Cur.Column(I);
        I := I + 1;
      end;
      Result := TPgRowSet.Create(Self, Cur, Cols, AOp);
      Cur := nil;
    except
      on E: Exception do
      begin
        if Cur <> nil then
        begin
          try
            Cur.Finish(AOp);
          except
            on F: Exception do
              ;
          end;
          Cur.Free();
          Cur := nil;
        end;
        raise;
      end;
    end;
  except
    on E: Exception do
    begin
      CursorReleased();
      raise;
    end;
  end;
end;

function TPgConnection.DriverSession: TPgsqlDriverSession;
begin
  Result := FSession;
end;

function PgConnect(AConnector: TPgsqlDriverConnector;
  const AOp: TSqlOperation): TPgConnection;
var
  S: TSqlDriverSession;
  DS: TPgsqlDriverSession;
begin
  if AConnector = nil then
    raise FailState('connect', 'PostgreSQL: nil connector', sdRetire);
  S := AConnector.Open(AOp);
  DS := S as TPgsqlDriverSession;
  Result := TPgConnection.Create(DS, ColonPrefix);
end;

{ TPgCopyIn }

constructor TPgCopyIn.Create(AGuard: TSqlLeaseGuard;
  AWriter: TPgsqlCopyWriter);
begin
  inherited Create();
  if AGuard = nil then
    raise FailState('copy', 'PostgreSQL: COPY needs a checkout guard',
      sdRetire);
  if AWriter = nil then
    raise FailState('copy', 'PostgreSQL: COPY needs a writer',
      sdRetire);
  FGuard := AGuard;
  FWriter := AWriter;
end;

destructor TPgCopyIn.Destroy;
begin
  if FWriter <> nil then
  begin
    try
      FWriter.Free();
    except
      on E: Exception do
        ;
    end;
    FWriter := nil;
  end;
  inherited Destroy();
end;

procedure TPgCopyIn.CheckLive(const AOp: string);
begin
  if FGuard = nil then
    raise FailState(AOp, 'PostgreSQL: COPY has no checkout guard',
      sdRetire);
  { Revoked by the checkout's close or discard: the retained handle
    fails here, before any byte reaches the session, so a later
    borrower on the same physical session is untouched. }
  FGuard.Check();
  if FWriter = nil then
    raise FailState(AOp, 'PostgreSQL: COPY writer is gone', sdRetire);
end;

procedure TPgCopyIn.WriteChunk(const AData: string);
begin
  WriteChunk(AData, SqlNoDeadline());
end;

procedure TPgCopyIn.WriteChunk(const AData: string;
  const AOp: TSqlOperation);
begin
  CheckLive('copy-write');
  if FWriter.IsFinished() then
    raise FailState('copy-write',
      'PostgreSQL: COPY already finished', sdUsable);
  try
    FWriter.WriteChunk(AData, OpDeadlineMs(AOp));
  except
    on E: Exception do
      raise MapError(E, 'copy-write');
  end;
end;

function TPgCopyIn.Finish: TSqlCommandResult;
begin
  Result := Finish(SqlNoDeadline());
end;

function TPgCopyIn.Finish(const AOp: TSqlOperation): TSqlCommandResult;
var
  Tag: TPgsqlCommandResult;
begin
  Result.HasRowsAffected := False;
  Result.RowsAffected := 0;
  CheckLive('copy-finish');
  try
    FWriter.Finish(OpDeadlineMs(AOp));
    Tag := FWriter.Tag();
  except
    on E: Exception do
      raise MapError(E, 'copy-finish');
  end;
  if Tag.Rows >= 0 then
  begin
    Result.HasRowsAffected := True;
    Result.RowsAffected := Tag.Rows;
  end;
end;

procedure TPgCopyIn.AbortCopy(const AReason: string);
begin
  AbortCopy(AReason, SqlNoDeadline());
end;

procedure TPgCopyIn.AbortCopy(const AReason: string;
  const AOp: TSqlOperation);
begin
  CheckLive('copy-abort');
  try
    FWriter.AbortCopy(AReason, OpDeadlineMs(AOp));
  except
    on E: Exception do
      raise MapError(E, 'copy-abort');
  end;
end;

function TPgCopyIn.IsFinished: Boolean;
begin
  if FWriter = nil then
    Result := True
  else
    Result := FWriter.IsFinished();
end;

{ TPgNativeCommandsFactory }

constructor TPgNativeCommandsFactory.Create(
  ASession: TPgsqlDriverSession);
begin
  inherited Create();
  FSession := ASession;
end;

function TPgNativeCommandsFactory.CreateCapability(
  AGuard: TSqlLeaseGuard): TSqlCapability;
begin
  if AGuard = nil then
    raise FailBind('capability', 'PostgreSQL: nil lease guard');
  Result := TPgNativeCommands.Create(AGuard, FSession);
end;

{ TPgNativeCommands }

constructor TPgNativeCommands.Create(AGuard: TSqlLeaseGuard;
  ASession: TPgsqlDriverSession);
begin
  inherited Create(AGuard);
  FSession := ASession;
  FTxActive := False;
end;

procedure TPgNativeCommands.CheckSession(const AOp: string);
begin
  RequireLive();
  if (FSession = nil) or FSession.IsDiscarded() then
    raise FailState(AOp,
      'PostgreSQL: native session is gone', sdRetire);
end;

function TPgNativeCommands.DeadlineMs(
  const AOp: TSqlOperation): Int64;
begin
  Result := OpDeadlineMs(AOp);
end;

function TPgNativeCommands.Tokenize(const ASql: string): TPgsqlTranslation;
begin
  { Native SQL is unchanged: tokenize only to find $n markers and to
    classify transaction control. The ppColon pattern recognizes $n in
    binding positions under every spelling. }
  try
    Result := PgsqlTokenize(ASql, ppColon,
      PgsqlDefaultLexicalSettings());
  except
    on E: Exception do
      raise MapError(E, 'native');
  end;
  if PgsqlIsTransactionControl(Result) then
    raise FailBind('native',
      'PostgreSQL: transaction control runs outside user SQL');
  if PgsqlCommandCount(Result) > 1 then
    raise FailBind('native', 'PostgreSQL: one statement per execution');
  if PgsqlCommandCount(Result) < 1 then
    raise FailBind('native', 'PostgreSQL: empty statement');
end;

function TPgNativeCommands.RunNative(const ASql: string;
  const AArgs: array of TSqlValue; const AOp: TSqlOperation;
  out ATag: TPgsqlCommandResult): TPgsqlCursor;
var
  Tr: TPgsqlTranslation;
  Bound: TPgsqlNativeBind;
begin
  CheckSession('native');
  ATag.Tag := '';
  ATag.Rows := -1;
  Tr := Tokenize(ASql);
  if (Length(Tr.Names) > 0) or (Tr.NativeCount = 0) then
  begin
    if Length(AArgs) > 0 then
      raise FailBind('native',
        'PostgreSQL: native SQL takes $n values only');
    if Length(Tr.Names) > 0 then
      raise FailBind('native',
        'PostgreSQL: native SQL is unchanged (no translation)');
  end;
  Bound := PgsqlNativeParams(Tr, AArgs);
  try
    Result := TPgsqlCursor.Create(FSession.InnerSession, Tr.Rendered,
      Bound.Oids, Bound.Params, True, DeadlineMs(AOp));
  except
    on E: Exception do
      raise MapError(E, 'native');
  end;
end;

function TPgNativeCommands.ExecNative(const ASql: string;
  const AArgs: array of TSqlValue): TSqlCommandResult;
begin
  Result := ExecNative(ASql, AArgs, SqlNoDeadline());
end;

function TPgNativeCommands.ExecNative(const ASql: string;
  const AArgs: array of TSqlValue;
  const AOp: TSqlOperation): TSqlCommandResult;
var
  Tag: TPgsqlCommandResult;
  Cur: TPgsqlCursor;
begin
  Result.HasRowsAffected := False;
  Result.RowsAffected := 0;
  Cur := RunNative(ASql, AArgs, AOp, Tag);
  try
    if Cur.HasColumns() then
    begin
      Cur.Abort();
      raise FailBind('native',
        'PostgreSQL: statement returns rows (use QueryNative)');
    end;
    Cur.Finish();
    Tag := Cur.Tag();
  finally
    Cur.Free();
  end;
  if Tag.Rows >= 0 then
  begin
    Result.HasRowsAffected := True;
    Result.RowsAffected := Tag.Rows;
  end;
end;

function TPgNativeCommands.QueryNative(const ASql: string;
  const AArgs: array of TSqlValue): TSqlDriverCursor;
begin
  Result := QueryNative(ASql, AArgs, SqlNoDeadline());
end;

function TPgNativeCommands.QueryNative(const ASql: string;
  const AArgs: array of TSqlValue;
  const AOp: TSqlOperation): TSqlDriverCursor;
var
  Tag: TPgsqlCommandResult;
  Cur: TPgsqlCursor;
begin
  Cur := RunNative(ASql, AArgs, AOp, Tag);
  Result := TPgsqlDriverCursor.Create(Cur);
end;

procedure TPgNativeCommands.BeginTx;
begin
  BeginTx(SqlNoDeadline());
end;

procedure TPgNativeCommands.BeginTx(const AOp: TSqlOperation);
var
  Tag: TPgsqlCommandResult;
  Cur: TPgsqlCursor;
begin
  CheckSession('native-tx');
  if FTxActive then
    raise FailState('native-tx',
      'PostgreSQL: native transaction already active', sdUsable);
  if FSession.InnerSession.ReadyStatus() <> rsIdle then
    raise FailState('native-tx',
      'PostgreSQL: session is not idle', sdRetire);
  Cur := TPgsqlCursor.Create(FSession.InnerSession, 'BEGIN', [], [],
    True, DeadlineMs(AOp));
  try
    Cur.Finish();
    Tag := Cur.Tag();
  finally
    Cur.Free();
  end;
  if FSession.InnerSession.ReadyStatus() <> rsInTransaction then
    raise FailState('native-tx', 'PostgreSQL: BEGIN did not open',
      sdRetire);
  FTxActive := True;
end;

procedure TPgNativeCommands.CommitTx;
begin
  CommitTx(SqlNoDeadline());
end;

procedure TPgNativeCommands.CommitTx(const AOp: TSqlOperation);
var
  Cur: TPgsqlCursor;
begin
  CheckSession('native-tx');
  if not FTxActive then
    raise FailState('native-tx',
      'PostgreSQL: no native transaction to commit', sdUsable);
  Cur := TPgsqlCursor.Create(FSession.InnerSession, 'COMMIT', [], [],
    True, DeadlineMs(AOp));
  try
    try
      Cur.Finish();
    except
      on E: Exception do
        raise MapError(E, 'native-tx');
    end;
  finally
    Cur.Free();
  end;
  FTxActive := False;
end;

procedure TPgNativeCommands.RollbackTx;
begin
  RollbackTx(SqlNoDeadline());
end;

procedure TPgNativeCommands.RollbackTx(const AOp: TSqlOperation);
var
  Cur: TPgsqlCursor;
begin
  CheckSession('native-tx');
  if not FTxActive then
    raise FailState('native-tx',
      'PostgreSQL: no native transaction to roll back', sdUsable);
  Cur := TPgsqlCursor.Create(FSession.InnerSession, 'ROLLBACK', [], [],
    True, DeadlineMs(AOp));
  try
    try
      Cur.Finish();
    except
      on E: Exception do
        raise MapError(E, 'native-tx');
    end;
  finally
    Cur.Free();
  end;
  FTxActive := False;
end;

function TPgNativeCommands.TxActive: Boolean;
begin
  Result := FTxActive;
end;

function TPgNativeCommands.BeginCopyIn(const ASql: string): TPgCopyIn;
begin
  Result := BeginCopyIn(ASql, SqlNoDeadline());
end;

function TPgNativeCommands.BeginCopyIn(const ASql: string;
  const AOp: TSqlOperation): TPgCopyIn;
var
  Writer: TPgsqlCopyWriter;
begin
  CheckSession('copy');
  { Gate the statement before the session op is claimed: a rejection
    leaves no bytes on the wire and the session usable. Every gate
    failure (transaction control, shape, markers) is a caller binding
    mistake on a healthy session. }
  try
    PgsqlCheckCopySql(ASql);
  except
    on E: EPgsqlError do
      raise FailBind('copy', 'PostgreSQL: ' + E.Message);
  end;
  Writer := nil;
  try
    Writer := TPgsqlCopyWriter.Create(FSession.InnerSession, ASql,
      DeadlineMs(AOp));
  except
    on E: Exception do
      raise MapError(E, 'copy');
  end;
  Result := nil;
  try
    Result := TPgCopyIn.Create(FGuard, Writer);
  except
    on E: Exception do
    begin
      { The handle never took ownership: quiet-abort the writer so the
        server is not left waiting for CopyData. }
      Writer.Free();
      raise;
    end;
  end;
end;

function PgNativeCommands(AConn: TSqlConnection): TPgNativeCommands;
  overload;
var
  Conn: TPgConnection;
  Fac: TPgNativeCommandsFactory;
begin
  if AConn = nil then
    raise FailState('native', 'PostgreSQL: nil connection', sdRetire);
  if not (AConn is TPgConnection) then
    raise FailState('native',
      'PostgreSQL: native access needs PgConnect (core direct ' +
      'Capability arrives with card T1)', sdUsable);
  Conn := AConn as TPgConnection;
  Fac := TPgNativeCommandsFactory.Create(Conn.DriverSession());
  try
    Result := Conn.Capability(Fac) as TPgNativeCommands;
  finally
    Fac.Free();
  end;
end;

function PgNativeCommands(ATx: TSqlTransaction): TPgNativeCommands;
  overload;
var
  Fac: TPgNativeCommandsFactory;
  Cap: TSqlCapability;
begin
  if ATx = nil then
    raise FailState('native', 'PostgreSQL: nil transaction', sdRetire);
  { No live core transactions exist before card T1: the factory mints
    the handle with no driver session so acquisition (guard binding and
    staleness) is provable today; first use names card T1. }
  Fac := TPgNativeCommandsFactory.Create(nil);
  try
    Cap := ATx.Capability(Fac);
  finally
    Fac.Free();
  end;
  Result := Cap as TPgNativeCommands;
end;

end.
