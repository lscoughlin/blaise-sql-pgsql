{ PostgreSQL wire driver — startup/auth state.
  Pgsql.Startup and Pgsql.Connection own the TCP/TLS handshake,
  authentication exchange and ParameterStatus tracking; Pgsql.Auth owns SCRAM.
  This unit freezes the states, modes and parameter shape they negotiate
  over so fixtures and tests can name them without a live connection. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Proto.Startup;

interface

uses
  SysUtils, Pgsql.Proto.IO;

const
  { Frontend protocol 3.0: 3 << 16 | 0. }
  PgsqlProtocol30 = 196608;
  { SSLRequest magic: 1234 << 16 | 5679. }
  PgsqlSslRequestCode = 80877103;
  { CancelRequest magic: 1234 << 16 | 5678. }
  PgsqlCancelRequestCode = 80877102;
  { Default PostgreSQL TCP port. }
  PgsqlDefaultPort = 5432;

type
  { TLS mode requested for the session (G2 verifies; G7 negotiates).
    smVerifyFull checks CA chain AND hostname (SNI = host). smLocalTest is
    the explicit test-only escape hatch for fixture CAs; it is never the
    default and must be refused outside tests. }
  TPgsqlSslMode = (
    smDisable,
    smAllow,
    smPrefer,
    smRequire,
    smVerifyCA,
    smVerifyFull,
    smLocalTest
  );

  { Authentication outcome demanded or observed for the session. amSCRAMSHA256
    is the only password mechanism the driver implements (G3); anything else
    fails explicitly — a trust-only startup fixture is never sufficient. }
  TPgsqlAuthMethod = (
    amUnknown,
    amOk,
    amCleartextPassword,
    amMD5Password,
    amSCRAMSHA256,
    amUnsupported
  );

  { Where a connection stands in the startup handshake. Partial startups and
    EOF mid-handshake (G7) preserve this value for lifecycle diagnostics. }
  TPgsqlStartupState = (
    ssInit,
    ssSslRequestSent,
    ssTlsHandshake,
    ssStartupSent,
    ssAuthenticating,
    ssReady,
    ssFailed
  );

  { Backend transaction status from ReadyForQuery: idle, in-transaction, or
    failed-transaction (G10 drives rollback-to off rsFailedTransaction). }
  TPgsqlReadyStatus = (
    rsIdle,
    rsInTransaction,
    rsFailedTransaction
  );

  { Everything needed to open one session. Password is held in memory only
    and never written to traces or logs (G3 enforces at the call sites). }
  TPgsqlConnectionParams = record
    Host: string;
    Port: Int;
    Database: string;
    User: string;
    Password: string;
    SslMode: TPgsqlSslMode;
    { Per-attempt connect deadline, ms; PgsqlNoDeadline waits on the OS. }
    ConnectTimeoutMs: Int64;
    { Channel-binding policy for SCRAM PLUS variants (G3): when True and the
      TLS layer cannot supply verified binding data, authentication fails
      instead of silently downgrading. }
    RequireChannelBinding: Boolean;
  end;

  { Snapshot of one connection's startup progress for diagnostics and the
    cancel path (G11 keys the cancel request off BackendPid/Secret). }
  TPgsqlStartupProgress = record
    State: TPgsqlStartupState;
    AuthMethod: TPgsqlAuthMethod;
    ReadyStatus: TPgsqlReadyStatus;
    BackendPid: Int;
    BackendSecret: Int;
  end;

{ Default parameters: localhost, default port, smPrefer, no binding demand. }
function PgsqlDefaultParams(const AUser, ADatabase: string): TPgsqlConnectionParams;

{ True for terminal states (ssReady, ssFailed): no further handshake input
  is accepted. }
function PgsqlStartupDone(AState: TPgsqlStartupState): Boolean;

implementation

function PgsqlDefaultParams(const AUser, ADatabase: string): TPgsqlConnectionParams;
begin
  Result.Host := 'localhost';
  Result.Port := PgsqlDefaultPort;
  Result.Database := ADatabase;
  Result.User := AUser;
  Result.Password := '';
  Result.SslMode := smPrefer;
  Result.ConnectTimeoutMs := -1;
  Result.RequireChannelBinding := False;
end;

function PgsqlStartupDone(AState: TPgsqlStartupState): Boolean;
begin
  Result := (AState = ssReady) or (AState = ssFailed);
end;

end.
