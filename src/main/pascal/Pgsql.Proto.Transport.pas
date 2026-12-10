{  PostgreSQL wire driver — duplex transport port. Pgsql.Transport implements
  plaintext/TLS negotiation, DNS/connect deadlines and timed cancellation on
  top of this contract. This unit freezes the caller-aware
  exact-read/exact-write shape, the monotonic-clock deadline model and the
  scripted test-double contract the transport implementation satisfies.

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Proto.Transport;

interface

uses
  SysUtils, Pgsql.Proto.IO;

const
  { No deadline: wait as the underlying socket layer allows. }
  PgsqlNoDeadline = -1;

  { Milliseconds helpers for deadline arithmetic. }
  PgsqlMsPerSec = 1000;

type
  { Injectable monotonic clock in milliseconds. Production code supplies a
    monotonic source; tests supply a fake. Never wall-clock time. }
  IPgsqlClock = interface
    function NowMs: Int64;
  end;

  { Duplex byte transport with caller-owned deadlines. ReadFull returns
    exactly ACount bytes or fewer only on EOF/error before any byte arrived
    semantics are the implementor's — G2 defines: short only at EOF. WriteAll
    returns True only when every byte was accepted. Close is idempotent;
    after Close every call fails fast. The transport owns its fd/socket;
    TLS (G2) wraps the same connected socket, never a second one. }
  IPgsqlTransport = interface
    function ReadFull(ACount: Int; ADeadlineMs: Int64): string;
    function WriteAll(const AData: string; ADeadlineMs: Int64): Boolean;
    procedure Close;
    function IsClosed: Boolean;
  end;

  { Production clocks live in G2 (Pgsql.Transport), built on the fiber
    runtime's monotonic source. Unit tests use a fake clock from the fixture
    harness so frame tests never touch the wall clock. }

{ True when ADeadlineMs is set and ANowMs has reached it. Separated for
  barrier-driven tests with a fake clock. }
function PgsqlExpired(ADeadlineMs, ANowMs: Int64): Boolean;

{ Deadline ANowMs + ATimeoutMs, or PgsqlNoDeadline when ATimeoutMs < 0. }
function PgsqlDeadlineFromTimeout(ANowMs, ATimeoutMs: Int64): Int64;

implementation

{ No system clock in G0: PgsqlExpired/PgsqlDeadlineFromTimeout are pure. }

function PgsqlExpired(ADeadlineMs, ANowMs: Int64): Boolean;
begin
  if ADeadlineMs = PgsqlNoDeadline then
    Result := False
  else
    Result := ANowMs >= ADeadlineMs;
end;

function PgsqlDeadlineFromTimeout(ANowMs, ATimeoutMs: Int64): Int64;
begin
  if ATimeoutMs < 0 then
    Result := PgsqlNoDeadline
  else
    Result := ANowMs + ATimeoutMs;
end;

end.
