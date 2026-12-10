{ PostgreSQL wire driver — physical session.

  TPgsqlSession owns one backend session end to end on top of the
  Pgsql.Connection: dial/startup/auth (Pgsql.Connection), the bounded prepare
  cache (owned by Pgsql.Extended), the op lock (one active reader), the
  generation counter and owner-side cancellation.

  Transport contract: closing an fd does NOT wake a parked fiber
  reader — the reactor drops the closed fd without an event. So this
  unit never closes the transport to stop a stall. Every stall is
  either bounded up front by the caller's absolute deadline, or the
  parked reader is released by its owner through RequestCancel, which
  FiberCancels the exact parked task (observed as EFiberCancelled).
  Any transport error, timeout or cancellation invalidates the session
  (Disconnect + cache reset + generation bump): bytes may be in flight,
  so race-free reuse can no longer be proved and the session retires
  instead of being lent out again.

  A clean server failure is different: the extended-query pump drains the error
  to Sync/ReadyForQuery, so the session stays usable and only the last
  ReadyForQuery status is recorded (rsFailedTransaction until transaction
  handling drives rollback-to from it).

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Session;

interface

uses
  SysUtils, Async.Fibers,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Results,
  Pgsql.Proto.Transport, Pgsql.Proto.Wire, Pgsql.Proto.Startup,
  Pgsql.Connection, Pgsql.Extended, Pgsql.Startup,
  Pgsql.Transport;

const
  { Cap on bytes read-and-discarded while abandoning an unfinished
    execution. Past it the session invalidates instead of draining. }
  PgsqlSessionAbandonByteCap = 4194304;
  { Owner name holding the connection op for one execution. }
  PgsqlSessionOpName = 'session-exec';

type
  { Session failure: not open, busy, broken transport, bad status. }
  EPgsqlSessionError = class(EPgsqlError);

  { One owned physical session. Create with the connection parameters
    and an optional clock (nil takes the monotonic system clock).
    Connect dials and handshakes; a second Connect raises. Every
    execution runs under BeginExecution/EndExecution so at most one
    reader is parked on the transport. }
  TPgsqlSession = class
  private
    FConn: TPgsqlConnection;
    FCache: TPgsqlPrepareCache;
    FClock: IPgsqlClock;
    FGeneration: Int64;
    FStatus: TPgsqlReadyStatus;
    FReadTask: TFiberTask;
    procedure CheckOpen(const AOp: string);
  public
    constructor Create(const AParams: TPgsqlConnectionParams;
      AClock: IPgsqlClock);
    destructor Destroy; override;
    { Dial, negotiate TLS, run startup. New backend generation: the
      prepare cache resets. Raises when already open. }
    procedure Connect;
    { Run the startup pump over a caller-supplied transport (no dial,
      no TLS upgrade) — the scripted-peer seam unit tests use instead
      of a socket. New backend generation like Connect. }
    procedure ConnectOver(ATransport: IPgsqlTransport);
    { Tear down; idempotent, safe when never connected. Does not reset
      the generation (only a new backend or an invalidation bumps it). }
    procedure Disconnect;
    function IsOpen: Boolean;
    { Invalidate after a transport error, timeout, cancellation or
      protocol violation: Disconnect, reset the cache, bump the
      generation. The session must be reconnected before reuse. }
    procedure Invalidate;
    { Drop every cached server plan name without touching the
      connection. Call after DISCARD ALL (which deallocates every
      server-side plan): cached statement names would otherwise
      re-bind to different statements. Generation is unchanged — the
      backend is the same. Raises when not open. }
    procedure ResetPrepareCache;
    { Claim the reader/writer for one execution. Raises
      EPgsqlConnectionError when another execution holds it. }
    procedure BeginExecution;
    { Release the execution lock. Raises when not held. }
    procedure EndExecution;
    function ExecutionActive: Boolean;
    { Send one frontend batch. Transport failure invalidates. }
    procedure SendBatch(const AData: string; ADeadlineMs: Int64);
    { Read exactly one backend frame, registering the parked fiber task
      so RequestCancel can release it. Transport failure, timeout and
      cancellation invalidate the session. }
    function RecvFrame(AReader: TPgsqlReader; ADeadlineMs: Int64;
      const AState: string): TPgsqlOwnedMessage;
    { FiberCancel the parked reader, if any. Never raises; inert with
      no parked reader. The parked read then unwinds with
      EFiberCancelled and the session is already invalidated. }
    procedure RequestCancel;
    { Record the last ReadyForQuery status ('I', 'T' or 'E'). Any other
      byte invalidates the session and raises. }
    procedure NoteReadyStatus(AStatus: Byte);
    { Prepare-cache helpers for the cursor execution path. }
    function PrepareLookup(const AKey: string;
      out AStmtName: string): Boolean;
    function PrepareStore(const AKey: string): string;
    procedure PrepareDrop(const AStmtName: string);
    function PrepareCount: Int;
    function Generation: Int64;
    function ReadyStatus: TPgsqlReadyStatus;
    { Backend cancel identity captured at startup (G11 keys its
      CancelRequest off this PID/secret pair). Zero PID means the
      identity was never captured. }
    function BackendPid: Int;
    function BackendSecret: Int;
    function NowMs: Int64;
  end;

implementation

constructor TPgsqlSession.Create(const AParams: TPgsqlConnectionParams;
  AClock: IPgsqlClock);
begin
  inherited Create();
  FConn := TPgsqlConnection.Create(AParams, AClock);
  FCache := TPgsqlPrepareCache.Create(PgsqlExtendedCacheDefaultMax);
  if AClock = nil then
    FClock := TPgsqlSystemClock.Create()
  else
    FClock := AClock;
  FGeneration := 0;
  FStatus := rsIdle;
  FReadTask := nil;
end;

destructor TPgsqlSession.Destroy;
begin
  try
    Self.Disconnect();
  except
    on E: Exception do
      ;
  end;
  FCache.Free();
  FConn.Free();
  inherited Destroy();
end;

procedure TPgsqlSession.CheckOpen(const AOp: string);
begin
  if not FConn.IsOpen() then
    raise EPgsqlSessionError.Create(
      'PostgreSQL session not open in ' + AOp);
end;

procedure TPgsqlSession.Connect;
begin
  FConn.Connect();
  FCache.Reset();
  FGeneration := FGeneration + 1;
  FStatus := FConn.ReadyStatus();
end;

procedure TPgsqlSession.ConnectOver(ATransport: IPgsqlTransport);
begin
  FConn.ConnectOver(ATransport);
  FCache.Reset();
  FGeneration := FGeneration + 1;
  FStatus := FConn.ReadyStatus();
end;

procedure TPgsqlSession.Disconnect;
begin
  FConn.Disconnect();
  FReadTask := nil;
  FStatus := rsIdle;
end;

function TPgsqlSession.IsOpen: Boolean;
begin
  Result := FConn.IsOpen();
end;

procedure TPgsqlSession.ResetPrepareCache;
begin
  CheckOpen('reset-prepare-cache');
  FCache.Reset();
end;

procedure TPgsqlSession.Invalidate;
begin
  try
    FConn.Disconnect();
  except
    on E: Exception do
      ;
  end;
  FCache.Reset();
  FGeneration := FGeneration + 1;
  FReadTask := nil;
  FStatus := rsIdle;
end;

procedure TPgsqlSession.BeginExecution;
begin
  CheckOpen('begin-execution');
  FConn.BeginOp(PgsqlSessionOpName);
end;

procedure TPgsqlSession.EndExecution;
begin
  FConn.EndOp(PgsqlSessionOpName);
end;

function TPgsqlSession.ExecutionActive: Boolean;
begin
  Result := (FConn.OpOwner() = PgsqlSessionOpName);
end;

procedure TPgsqlSession.SendBatch(const AData: string; ADeadlineMs: Int64);
var
  T: IPgsqlTransport;
begin
  CheckOpen('send-batch');
  { Fail fast on an already-expired deadline without touching the wire:
    nothing was sent, so the session stays usable. }
  if (ADeadlineMs <> PgsqlNoDeadline) and
    PgsqlExpired(ADeadlineMs, FClock.NowMs()) then
    raise EPgsqlTimeout.Create('PostgreSQL send: deadline expired');
  T := FConn.Transport();
  if T = nil then
  begin
    Self.Invalidate();
    raise EPgsqlSessionError.Create(
      'PostgreSQL session lost its transport in send-batch');
  end;
  try
    if not T.WriteAll(AData, ADeadlineMs) then
    begin
      Self.Invalidate();
      raise EPgsqlTransportError.Create(
        'PostgreSQL session: backend closed during send');
    end;
  except
    on E: EFiberCancelled do
    begin
      Self.Invalidate();
      raise;
    end;
    on E: Exception do
    begin
      Self.Invalidate();
      raise;
    end;
  end;
end;

function TPgsqlSession.RecvFrame(AReader: TPgsqlReader; ADeadlineMs: Int64;
  const AState: string): TPgsqlOwnedMessage;
var
  T: IPgsqlTransport;
begin
  Result := nil;
  CheckOpen('recv-frame');
  if AReader = nil then
    raise EPgsqlSessionError.Create(
      'PostgreSQL session: no frame reader in ' + AState);
  { Fail fast on an already-expired deadline without touching the wire:
    nothing was read, so the session stays usable. A deadline that
    expires mid-read invalidates instead (bytes may be in flight). }
  if (ADeadlineMs <> PgsqlNoDeadline) and
    PgsqlExpired(ADeadlineMs, FClock.NowMs()) then
    raise EPgsqlTimeout.Create('PostgreSQL recv: deadline expired');
  T := FConn.Transport();
  if T = nil then
  begin
    Self.Invalidate();
    raise EPgsqlSessionError.Create(
      'PostgreSQL session lost its transport in ' + AState);
  end;
  { Register the parked task BEFORE the blocking read so a concurrent
    RequestCancel releases exactly this stall. The reactor drops a
    closed fd without an event, so closing alone would never wake us. }
  FReadTask := CurrentFiberTask();
  try
    try
      Result := PgsqlRecvBackendFrame(T, AReader, ADeadlineMs, AState);
    except
      on E: EFiberCancelled do
      begin
        Self.Invalidate();
        raise;
      end;
      on E: Exception do
      begin
        Self.Invalidate();
        raise;
      end;
    end;
  finally
    FReadTask := nil;
  end;
end;

procedure TPgsqlSession.RequestCancel;
var
  Parked: TFiberTask;
begin
  Parked := FReadTask;
  if Parked = nil then
    Exit;
  try
    FiberCancel(Parked);
  except
    on E: Exception do
      ;
  end;
end;

procedure TPgsqlSession.NoteReadyStatus(AStatus: Byte);
begin
  { 'I' idle, 'T' in transaction, 'E' failed transaction. }
  if AStatus = 73 then
  begin
    FStatus := rsIdle;
    Exit;
  end;
  if AStatus = 84 then
  begin
    FStatus := rsInTransaction;
    Exit;
  end;
  if AStatus = 69 then
  begin
    FStatus := rsFailedTransaction;
    Exit;
  end;
  Self.Invalidate();
  raise EPgsqlSessionError.Create(
    'PostgreSQL session: bad ready status byte=' +
    IntToStr(Int32(AStatus)));
end;

function TPgsqlSession.PrepareLookup(const AKey: string;
  out AStmtName: string): Boolean;
begin
  Result := FCache.Lookup(AKey, AStmtName);
end;

function TPgsqlSession.PrepareStore(const AKey: string): string;
begin
  Result := FCache.Store(AKey);
end;

procedure TPgsqlSession.PrepareDrop(const AStmtName: string);
begin
  FCache.DropByName(AStmtName);
end;

function TPgsqlSession.PrepareCount: Int;
begin
  Result := FCache.Count();
end;

function TPgsqlSession.Generation: Int64;
begin
  Result := FGeneration;
end;

function TPgsqlSession.ReadyStatus: TPgsqlReadyStatus;
begin
  Result := FStatus;
end;

function TPgsqlSession.BackendPid: Int;
begin
  Result := FConn.BackendPid();
end;

function TPgsqlSession.BackendSecret: Int;
begin
  Result := FConn.BackendSecret();
end;

function TPgsqlSession.NowMs: Int64;
begin
  Result := FClock.NowMs();
end;

end.
