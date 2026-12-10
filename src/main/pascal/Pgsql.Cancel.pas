{ PostgreSQL wire driver — query cancellation.

  Cancels one blocked backend operation through a separate connection, keyed
  off the precise backend PID/secret the startup and connection handshake
  captured (BackendKeyData):

  - PgsqlSendCancel writes the protocol-3.0 CancelRequest over
    ATransport (a NEW connection to the same host/port — never the
    victim session) and closes it. The server sends nothing back on the
    cancel connection, so its socket close is transport completion only:
    no read is ever issued, and the cleanup (one write plus Close)
    performs no parking operation — it is safe inside a finally under a
    FiberCancel, i.e. bounded NonCancellable cleanup.
  - PgsqlRequestCancel dials that separate connection, sends the
    request and tears it down. Zero PIDs are refused before dialling:
    PID 0 means the cancel identity was never captured, and a cancel
    for "anybody" must never reach the wire.
  - TPgsqlCancelGate serializes reuse after a cancel. The original
    request must reach completion (ReadyForQuery observed) AND the
    outstanding cancel handling must complete (cancel socket closed)
    before the session is lent out again; anything else — connection
    loss, unknown commit after a lost acknowledgement, a second cancel
    for the same operation — retires the session instead. A retired
    session is never silently reused: the pool must open a replacement.
  - PgsqlIsFiberCancel names the EFiberCancelled-vs-timeout distinction
    at the catch site: a cancelled park must propagate as cancellation,
    never as a timeout verdict, and timeout handling must never swallow
    a fiber cancellation. (Closing the fd alone does not wake a parked
    reader — transport — so the owner cancels the fiber or bounds the stall;
    this unit never closes the victim fd itself.)

  Delayed acknowledgements are ordered by the gate, not by timing: the
  scripted suite delays the cancel completion and the original
  ReadyForQuery independently and asserts the verdict stays Retire until
  both have landed. The live suite cancels a lock-blocked query and
  asserts the victim surfaces SQLSTATE 57014, reaches ReadyForQuery,
  and is reusable only after both completions — with exactly one
  CancelRequest on the wire and none leaking into a later operation. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Cancel;

interface

uses
  SysUtils,
  Pgsql.Proto.IO, Pgsql.Proto.Wire, Pgsql.Proto.Messages,
  Pgsql.Proto.Transport, Pgsql.Proto.Startup, Pgsql.Transport;

type
  { Cancellation failure: unknown cancel identity, a write that never
    reached the peer, protocol misuse of the gate. Transport loss on the
    separate cancel connection surfaces as EPgsqlTransportError (typed)
    instead — the victim session is unaffected either way. }
  EPgsqlCancelError = class(EPgsqlError);

  { Reuse verdict for a session that saw a cancel. Reusable only when
    the original request completed AND outstanding cancel handling
    completed with no taint; anything else retires the session. }
  TPgsqlReuseVerdict = (
    rvReusable,
    rvRetire
  );

  { Reuse gate for one session generation. One operation is outstanding
    at a time (G9 enforces one reader); the gate records the operation
    start, the cancel request, the cancel-connection completion and the
    original-request completion independently, in the order they land:

    - NoteOperationStarted when the operation goes out (a second start
      while one is in flight raises; a start after completion opens the
      next operation).
    - NoteCancelRequested when the CancelRequest goes out (exactly once
      per operation; a second request raises, as does a request with no
      operation in flight).
    - NoteCancelComplete when the cancel connection is closed.
    - NoteOriginalComplete when the original request reaches
      ReadyForQuery: AHealthy is True only when completion was observed
      with the protocol intact (a 57014 cancellation still counts as
      healthy — the statement died, the session survived). Pass False
      on connection loss, lost acknowledgement or unknown commit.
    - NoteTainted retires the session with a reason (unknown commit
      after a lost COMMIT acknowledgement, framing violations, ...).

    Verdict is Retire while an operation is in flight, while a
    requested cancel is outstanding, or when anything tainted the
    session — Reusable otherwise (a fresh gate with no operation is
    trivially reusable). Reset starts a new generation (reconnect or
    replacement session). }
  TPgsqlCancelGate = class
  private
    FOpStarted: Boolean;
    FCancelRequested: Boolean;
    FCancelComplete: Boolean;
    FOriginalComplete: Boolean;
    FTainted: Boolean;
    FTaintReason: string;
  public
    constructor Create;
    destructor Destroy; override;
    procedure NoteOperationStarted;
    procedure NoteCancelRequested;
    procedure NoteCancelComplete;
    procedure NoteOriginalComplete(AHealthy: Boolean);
    procedure NoteTainted(const AReason: string);
    function Verdict: TPgsqlReuseVerdict;
    procedure Reset;
    function OperationStarted: Boolean;
    function CancelRequested: Boolean;
    function CancelComplete: Boolean;
    function OriginalComplete: Boolean;
    function Tainted: Boolean;
    function TaintReason: string;
  end;

{ CancelRequest wire bytes for the precise backend identity. Raises
  EPgsqlCancelError when APid is 0 (identity never captured). The secret
  passes through verbatim. }
function PgsqlCancelBytes(APid, ASecret: Int): string;

{ Write the CancelRequest over ATransport (an already-connected
  separate connection) and close it. No read is ever issued: the peer
  sends nothing back, so the close is transport completion only.
  Raises EPgsqlCancelError on a bad identity or a failed write.
  Transport errors from the write propagate typed. }
procedure PgsqlSendCancel(ATransport: IPgsqlTransport; APid, ASecret: Int;
  ADeadlineMs: Int64);

{ Dial a separate connection to the same host/port, send the
  CancelRequest for the victim identity and tear the connection down.
  Raises EPgsqlCancelError on a bad identity; transport errors
  propagate typed (the victim session is unaffected either way). }
procedure PgsqlRequestCancel(const AHost: string; APort: Int;
  APid, ASecret: Int; AClock: IPgsqlClock; ATimeoutMs: Int64);

{ True when E is a fiber cancellation (EFiberCancelled by class name —
  the codebase compares exception classes by name, never with 'is').
  Use at catch sites to keep cancellation distinct from timeouts. }
function PgsqlIsFiberCancel(E: Exception): Boolean;

implementation

constructor TPgsqlCancelGate.Create;
begin
  inherited Create();
  FOpStarted := False;
  FCancelRequested := False;
  FCancelComplete := False;
  FOriginalComplete := False;
  FTainted := False;
  FTaintReason := '';
end;

destructor TPgsqlCancelGate.Destroy;
begin
  inherited Destroy();
end;

procedure TPgsqlCancelGate.NoteOperationStarted;
begin
  if FOpStarted and (not FOriginalComplete) then
    raise EPgsqlCancelError.Create(
      'G11: operation already in flight');
  FOpStarted := True;
  FCancelRequested := False;
  FCancelComplete := False;
  FOriginalComplete := False;
end;

procedure TPgsqlCancelGate.NoteCancelRequested;
begin
  if not FOpStarted then
    raise EPgsqlCancelError.Create(
      'G11: cancel with no operation in flight');
  if FCancelRequested then
    raise EPgsqlCancelError.Create(
      'G11: second cancel for the same operation');
  FCancelRequested := True;
end;

procedure TPgsqlCancelGate.NoteCancelComplete;
begin
  if not FCancelRequested then
    raise EPgsqlCancelError.Create(
      'G11: cancel completed without a cancel request');
  if FCancelComplete then
    raise EPgsqlCancelError.Create('G11: cancel completed twice');
  FCancelComplete := True;
end;

procedure TPgsqlCancelGate.NoteOriginalComplete(AHealthy: Boolean);
begin
  if not FOpStarted then
    raise EPgsqlCancelError.Create(
      'G11: original completion with no operation in flight');
  if FOriginalComplete then
    raise EPgsqlCancelError.Create(
      'G11: original request completed twice');
  FOriginalComplete := True;
  if not AHealthy then
  begin
    FTainted := True;
    FTaintReason := 'original completion unhealthy';
  end;
end;

procedure TPgsqlCancelGate.NoteTainted(const AReason: string);
begin
  FTainted := True;
  FTaintReason := AReason;
end;

function TPgsqlCancelGate.Verdict: TPgsqlReuseVerdict;
begin
  if FTainted then
  begin
    Result := rvRetire;
    Exit;
  end;
  if FOpStarted and (not FOriginalComplete) then
  begin
    { The original request has not reached ReadyForQuery: reuse would
      hand a borrower a session with an operation still in flight. }
    Result := rvRetire;
    Exit;
  end;
  if FCancelRequested and (not FCancelComplete) then
  begin
    { Cancel handling is still outstanding: a late cancel must never
      reach the next borrower as their operation. }
    Result := rvRetire;
    Exit;
  end;
  Result := rvReusable;
end;

procedure TPgsqlCancelGate.Reset;
begin
  FOpStarted := False;
  FCancelRequested := False;
  FCancelComplete := False;
  FOriginalComplete := False;
  FTainted := False;
  FTaintReason := '';
end;

function TPgsqlCancelGate.OperationStarted: Boolean;
begin
  Result := FOpStarted;
end;

function TPgsqlCancelGate.CancelRequested: Boolean;
begin
  Result := FCancelRequested;
end;

function TPgsqlCancelGate.CancelComplete: Boolean;
begin
  Result := FCancelComplete;
end;

function TPgsqlCancelGate.OriginalComplete: Boolean;
begin
  Result := FOriginalComplete;
end;

function TPgsqlCancelGate.Tainted: Boolean;
begin
  Result := FTainted;
end;

function TPgsqlCancelGate.TaintReason: string;
begin
  Result := FTaintReason;
end;

function PgsqlCancelBytes(APid, ASecret: Int): string;
begin
  if APid = 0 then
    raise EPgsqlCancelError.Create(
      'G11: cancel needs a captured backend PID');
  Result := PgsqlBuildCancelRequest(APid, ASecret);
end;

procedure PgsqlSendCancel(ATransport: IPgsqlTransport; APid, ASecret: Int;
  ADeadlineMs: Int64);
var
  Req: string;
begin
  if ATransport = nil then
    raise EPgsqlCancelError.Create('G11: cancel needs a transport');
  Req := PgsqlCancelBytes(APid, ASecret);
  try
    if not ATransport.WriteAll(Req, ADeadlineMs) then
      raise EPgsqlCancelError.Create('G11: cancel write failed');
  finally
    { Bounded NonCancellable cleanup: Close performs no read, no park
      and no wait, so it is safe in a finally under FiberCancel. The
      peer sends nothing on this connection — the close IS the
      completion. }
    ATransport.Close();
  end;
end;

procedure PgsqlRequestCancel(const AHost: string; APort: Int;
  APid, ASecret: Int; AClock: IPgsqlClock; ATimeoutMs: Int64);
var
  Tcp: TPgsqlTcpTransport;
  Deadline: Int64;
begin
  if AHost = '' then
    raise EPgsqlCancelError.Create('G11: cancel needs a host');
  if (APort < 1) or (APort > 65535) then
    raise EPgsqlCancelError.Create('G11: cancel port out of range');
  if AClock = nil then
    raise EPgsqlCancelError.Create('G11: cancel needs a clock');
  { Validate the identity before touching the network. }
  PgsqlCancelBytes(APid, ASecret);
  Tcp := PgsqlDialTcp(AHost, APort, ATimeoutMs, AClock);
  try
    if ATimeoutMs < 0 then
      Deadline := PgsqlNoDeadline
    else
      Deadline := AClock.NowMs() + ATimeoutMs;
    PgsqlSendCancel(Tcp, APid, ASecret, Deadline);
  finally
    Tcp.Free();
  end;
end;

function PgsqlIsFiberCancel(E: Exception): Boolean;
begin
  Result := (E <> nil) and (E.ClassName = 'EFiberCancelled');
end;

end.
