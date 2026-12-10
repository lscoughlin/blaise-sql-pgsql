{ PostgreSQL wire driver — startup handshake pump.

  Drives the frontend/backend 3.0 opening over any IPgsqlTransport:
  StartupMessage (protocol 3.0, client_encoding verified UTF8), the
  authentication exchange (trust OK or SCRAM-SHA-256 via Pgsql.Auth; cleartext,
  MD5 and unknown mechanisms fail explicitly), ParameterStatus capture,
  BackendKeyData and the ReadyForQuery idle/transaction/failed state.

  The pump never touches sockets: transport dials and negotiates TLS, this unit
  speaks frames. A per-call reader owns the inbound bytes; EOF mid-
  handshake raises EPgsqlTransportError with the preserved startup state,
  and server ErrorResponse raises EPgsqlServerError carrying the typed
  diagnostic (SQLSTATE, severity, fields). Unexpected backend tags raise
  EPgsqlStartupError. Notices are collected, never dropped. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Startup;

interface

uses
  SysUtils, StrUtils,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Transport,
  Pgsql.Proto.Startup, Pgsql.Proto.Wire, Pgsql.Proto.Results, Pgsql.Auth,
  Pgsql.Transport;

type
  { Startup failure: unexpected backend tag, unsupported auth path,
    wrong client encoding, protocol violation. }
  EPgsqlStartupError = class(EPgsqlError);

  { Typed server diagnostic from ErrorResponse: SQLSTATE in SqlState with
    severity, message, detail and hint retained verbatim. }
  EPgsqlServerError = class(EPgsqlStartupError)
  private
    FSqlState: string;
    FSeverity: string;
    FMessage: string;
    FDetail: string;
    FHint: string;
  public
    constructor CreateFromNotice(const ANotice: TPgsqlNotice);
    property SqlState: string read FSqlState;
    property Severity: string read FSeverity;
    property DiagMessage: string read FMessage;
    property Detail: string read FDetail;
    property Hint: string read FHint;
  end;

  { One captured ParameterStatus (server setting report). }
  TPgsqlParameter = record
    Name: string;
    Value: string;
  end;

  { SASL mechanism names offered by the server. }
  TPgsqlMechanismList = array of string;

  { Outcome of one startup handshake: final progress, server parameters,
    and every NoticeResponse observed along the way. }
  TPgsqlStartupResult = record
    Progress: TPgsqlStartupProgress;
    Parameters: array of TPgsqlParameter;
    Notices: array of TPgsqlNotice;
  end;

{ Human name for a startup state (diagnostics and EOF errors). }
function PgsqlStartupStateName(AState: TPgsqlStartupState): string;

{ Value of the named server parameter, '' when absent. }
function PgsqlStartupParam(const AResult: TPgsqlStartupResult;
  const AName: string): string;

{ Read one whole backend frame over ATransport: the 5-byte tag+length
  header first, then exactly the announced body. A conversational peer
  sends whole frames but never more than the turn needs, so a large
  up-front read would stall past the peer's next message. EOF raises
  EPgsqlTransportError naming AState; impossible lengths raise
  EPgsqlFrameError. Exported for the G8 extended-query pump, which
  faces the same conversational peer. }
function PgsqlRecvBackendFrame(ATransport: IPgsqlTransport;
  AReader: TPgsqlReader; ADeadlineMs: Int64;
  const AState: string): TPgsqlOwnedMessage;

{ Run the handshake on ATransport (already connected, TLS already
  negotiated). Sends StartupMessage, answers the auth exchange with
  AParams credentials, then collects parameters, backend key and the
  first ReadyForQuery. Raises EPgsqlTransportError on EOF/timeout (state
  named in the message), EPgsqlServerError on ErrorResponse,
  EPgsqlAuthError on unsupported auth, EPgsqlStartupError on protocol
  violations. Requires client_encoding UTF8 when the server reports it. }
function PgsqlRunStartup(ATransport: IPgsqlTransport;
  const AParams: TPgsqlConnectionParams; AClock: IPgsqlClock): TPgsqlStartupResult;

implementation

function PgsqlStartupStateName(AState: TPgsqlStartupState): string;
begin
  case AState of
    ssInit:
      Result := 'init';
    ssSslRequestSent:
      Result := 'ssl-request-sent';
    ssTlsHandshake:
      Result := 'tls-handshake';
    ssStartupSent:
      Result := 'startup-sent';
    ssAuthenticating:
      Result := 'authenticating';
    ssReady:
      Result := 'ready';
    ssFailed:
      Result := 'failed';
  else
    Result := 'unknown';
  end;
end;

function PgsqlStartupParam(const AResult: TPgsqlStartupResult;
  const AName: string): string;
var
  I: Int;
begin
  I := 0;
  while I < Length(AResult.Parameters) do
  begin
    if AResult.Parameters[I].Name = AName then
    begin
      Result := AResult.Parameters[I].Value;
      Exit;
    end;
    I := I + 1;
  end;
  Result := '';
end;

{ TPgsqlServerError }

constructor EPgsqlServerError.CreateFromNotice(const ANotice: TPgsqlNotice);
begin
  inherited Create(ANotice.Severity + ' ' + ANotice.SqlState + ': ' +
    ANotice.Message);
  FSqlState := ANotice.SqlState;
  FSeverity := ANotice.Severity;
  FMessage := ANotice.Message;
  FDetail := ANotice.Detail;
  FHint := ANotice.Hint;
end;

{ Frame intake over the startup handshake: the shared header-first
  reader with a stateful EOF label. }

function RecvFrame(ATransport: IPgsqlTransport; AReader: TPgsqlReader;
  ADeadlineMs: Int64; AState: TPgsqlStartupState): TPgsqlOwnedMessage;
begin
  Result := PgsqlRecvBackendFrame(ATransport, AReader, ADeadlineMs,
    PgsqlStartupStateName(AState));
end;

function PgsqlRecvBackendFrame(ATransport: IPgsqlTransport;
  AReader: TPgsqlReader; ADeadlineMs: Int64;
  const AState: string): TPgsqlOwnedMessage;
var
  Chunk: string;
  M: TPgsqlOwnedMessage;
  Start, Need: Int;
  Tag: Byte;
  Len: Int;
begin
  Result := nil;
  if ATransport = nil then
    raise EPgsqlStartupError.Create('PostgreSQL framing: no transport');
  if AReader = nil then
    raise EPgsqlStartupError.Create('PostgreSQL framing: no reader');
  { Header: one tag byte plus the Int32 length word. }
  while AReader.Buffered() < 5 do
  begin
    Need := 5 - AReader.Buffered();
    Chunk := ATransport.ReadFull(Need, ADeadlineMs);
    if Length(Chunk) = 0 then
      raise EPgsqlTransportError.Create('PostgreSQL framing: EOF in ' +
        AState);
    AReader.Feed(Chunk);
  end;
  Start := AReader.Position;
  if not AReader.TryReadByte(Tag) then
    raise EPgsqlStartupError.Create('PostgreSQL framing: header unreadable');
  if not AReader.TryReadInt32BE(Len) then
    raise EPgsqlStartupError.Create('PostgreSQL framing: header unreadable');
  AReader.RewindTo(Start);
  if (Len < 4) or (Len - 4 > PgsqlMaxFrameBody) then
    raise EPgsqlFrameError.Create('PostgreSQL framing: bad frame length');
  { Body: exactly the announced frame, never more. }
  while AReader.Buffered() < 1 + Len do
  begin
    Need := 1 + Len - AReader.Buffered();
    Chunk := ATransport.ReadFull(Need, ADeadlineMs);
    if Length(Chunk) = 0 then
      raise EPgsqlTransportError.Create('PostgreSQL framing: EOF in ' +
        AState);
    AReader.Feed(Chunk);
  end;
  if not PgsqlTakeBackendFrame(AReader, M) then
    raise EPgsqlStartupError.Create('PostgreSQL framing: incomplete ' +
      AState + ' frame');
  Result := M;
end;

procedure SendAll(ATransport: IPgsqlTransport; const AData: string;
  ADeadlineMs: Int64; AState: TPgsqlStartupState);
begin
  if not ATransport.WriteAll(AData, ADeadlineMs) then
    raise EPgsqlTransportError.Create(
      'PostgreSQL startup: write failed in state ' +
      PgsqlStartupStateName(AState));
end;

procedure AppendParam(var AResult: TPgsqlStartupResult; const AName,
  AValue: string);
var
  N: Int;
begin
  N := Length(AResult.Parameters);
  SetLength(AResult.Parameters, N + 1);
  AResult.Parameters[N].Name := AName;
  AResult.Parameters[N].Value := AValue;
end;

procedure AppendNotice(var AResult: TPgsqlStartupResult;
  const ANotice: TPgsqlNotice);
var
  N: Int;
begin
  N := Length(AResult.Notices);
  SetLength(AResult.Notices, N + 1);
  AResult.Notices[N] := ANotice;
end;

procedure CheckEncoding(const AResult: TPgsqlStartupResult);
var
  Enc: string;
begin
  Enc := PgsqlStartupParam(AResult, 'client_encoding');
  if (Enc <> '') and (Enc <> 'UTF8') then
    raise EPgsqlStartupError.Create(
      'PostgreSQL startup: client_encoding is ' + Enc + ', want UTF8');
end;

function ReadAuthBody(const APayload: string; out ACode: Int;
  out ARest: string): Boolean;
var
  R: TPgsqlReader;
begin
  R := TPgsqlReader.Create();
  try
    R.Feed(APayload);
    if not R.TryReadInt32BE(ACode) then
    begin
      Result := False;
      Exit;
    end;
    ARest := PgsqlSlice(APayload, 4, Length(APayload) - 4);
    Result := True;
  finally
    R.Free();
  end;
end;

function ReadMechanisms(const ARest: string): TPgsqlMechanismList;
var
  R: TPgsqlReader;
  S: string;
  N: Int;
  List: TPgsqlMechanismList;
begin
  SetLength(List, 0);
  R := TPgsqlReader.Create();
  try
    R.Feed(ARest);
    while not R.AtEnd() do
    begin
      if not R.TryReadCString(S) then
        raise EPgsqlAuthError.Create(
          'PostgreSQL startup: malformed SASL mechanism list');
      if S = '' then
        Continue;
      N := Length(List);
      SetLength(List, N + 1);
      List[N] := S;
    end;
  finally
    R.Free();
  end;
  Result := List;
end;

function OffersScram(const AMechanisms: TPgsqlMechanismList): Boolean;
var
  I: Int;
begin
  I := 0;
  while I < Length(AMechanisms) do
  begin
    if AMechanisms[I] = PgsqlScramMechanism then
    begin
      Result := True;
      Exit;
    end;
    I := I + 1;
  end;
  Result := False;
end;

function PgsqlDeadlineFor(AClock: IPgsqlClock;
  ATimeoutMs: Int64): Int64;
begin
  if ATimeoutMs < 0 then
    Result := PgsqlNoDeadline
  else
    Result := AClock.NowMs() + ATimeoutMs;
end;

function PgsqlRunStartup(ATransport: IPgsqlTransport;
  const AParams: TPgsqlConnectionParams; AClock: IPgsqlClock): TPgsqlStartupResult;
var
  Reader: TPgsqlReader;
  Deadline: Int64;
  Progress: TPgsqlStartupProgress;
  Frame: TPgsqlOwnedMessage;
  Code: Int;
  Rest: string;
  Mechanisms: TPgsqlMechanismList;
  Scram: TPgsqlScramClient;
  Sub: TPgsqlOwnedMessage;
  Final: string;
  R: TPgsqlReader;
  Nm, Vl: string;
  Ready: Byte;
  Done: Boolean;
begin
  if ATransport = nil then
    raise EPgsqlStartupError.Create('PostgreSQL startup: no transport');
  if AClock = nil then
    raise EPgsqlStartupError.Create('PostgreSQL startup: no clock');
  if AParams.User = '' then
    raise EPgsqlStartupError.Create('PostgreSQL startup: empty user');
  if AParams.Database = '' then
    raise EPgsqlStartupError.Create('PostgreSQL startup: empty database');
  Result.Progress.State := ssInit;
  Result.Progress.AuthMethod := amUnknown;
  Result.Progress.ReadyStatus := rsIdle;
  Result.Progress.BackendPid := 0;
  Result.Progress.BackendSecret := 0;
  SetLength(Result.Parameters, 0);
  SetLength(Result.Notices, 0);
  Progress := Result.Progress;
  Deadline := PgsqlDeadlineFor(AClock, AParams.ConnectTimeoutMs);
  Reader := TPgsqlReader.Create();
  try
    Progress.State := ssStartupSent;
    SendAll(ATransport, PgsqlBuildStartupMessage(AParams.User,
      AParams.Database), Deadline, Progress.State);
    Progress.State := ssAuthenticating;
    Done := False;
    while not Done do
    begin
      Frame := RecvFrame(ATransport, Reader, Deadline, Progress.State);
      try
        if Frame.Tag = PgsqlTagAuthentication then
        begin
          if not ReadAuthBody(Frame.Payload, Code, Rest) then
            raise EPgsqlStartupError.Create(
              'PostgreSQL startup: truncated auth frame');
          if Code = PgsqlAuthCodeOk then
            Progress.AuthMethod := amOk
          else if Code = PgsqlAuthCodeSasl then
          begin
            Mechanisms := ReadMechanisms(Rest);
            if not OffersScram(Mechanisms) then
              raise EPgsqlAuthError.Create(
                'PostgreSQL startup: SCRAM-SHA-256 not offered');
            Progress.AuthMethod := amSCRAMSHA256;
            Scram := TPgsqlScramClient.Create(AParams.Password, '');
            try
              SendAll(ATransport, PgsqlBuildSaslInitialResponse(
                PgsqlScramMechanism, Scram.ClientFirstMessage(), True),
                Deadline, Progress.State);
              Sub := RecvFrame(ATransport, Reader, Deadline,
                Progress.State);
              try
                if Sub.Tag = PgsqlTagErrorResponse then
                  raise EPgsqlServerError.CreateFromNotice(
                    PgsqlDecodeNotice(Sub.Payload));
                if Sub.Tag <> PgsqlTagAuthentication then
                  raise EPgsqlStartupError.Create(
                    'PostgreSQL startup: SASL continue expected');
                if not ReadAuthBody(Sub.Payload, Code, Rest) then
                  raise EPgsqlStartupError.Create(
                    'PostgreSQL startup: truncated SASL continue');
                if Code <> PgsqlAuthCodeSaslContinue then
                  raise EPgsqlStartupError.Create(
                    'PostgreSQL startup: SASL continue expected');
                Final := Scram.HandleServerFirst(Rest);
              finally
                Sub.Free();
              end;
              SendAll(ATransport, PgsqlBuildSaslResponse(Final),
                Deadline, Progress.State);
              Sub := RecvFrame(ATransport, Reader, Deadline,
                Progress.State);
              try
                if Sub.Tag = PgsqlTagErrorResponse then
                  raise EPgsqlServerError.CreateFromNotice(
                    PgsqlDecodeNotice(Sub.Payload));
                if Sub.Tag <> PgsqlTagAuthentication then
                  raise EPgsqlStartupError.Create(
                    'PostgreSQL startup: SASL final expected');
                if not ReadAuthBody(Sub.Payload, Code, Rest) then
                  raise EPgsqlStartupError.Create(
                    'PostgreSQL startup: truncated SASL final');
                if Code <> PgsqlAuthCodeSaslFinal then
                  raise EPgsqlStartupError.Create(
                    'PostgreSQL startup: SASL final expected');
                Scram.HandleServerFinal(Rest);
              finally
                Sub.Free();
              end;
            finally
              Scram.Free();
            end;
          end
          else if Code = PgsqlAuthCodeCleartext then
            raise EPgsqlAuthError.Create(
              'PostgreSQL startup: cleartext password refused')
          else if Code = PgsqlAuthCodeMD5 then
            raise EPgsqlAuthError.Create(
              'PostgreSQL startup: MD5 refused, server must use SCRAM')
          else
            raise EPgsqlAuthError.Create(
              'PostgreSQL startup: unsupported auth code ' + IntToStr(Code));
        end
        else if Frame.Tag = PgsqlTagParameterStatus then
        begin
          R := TPgsqlReader.Create();
          try
            R.Feed(Frame.Payload);
            if not R.TryReadCString(Nm) then
              raise EPgsqlStartupError.Create(
                'PostgreSQL startup: truncated ParameterStatus');
            if not R.TryReadCString(Vl) then
              raise EPgsqlStartupError.Create(
                'PostgreSQL startup: truncated ParameterStatus');
          finally
            R.Free();
          end;
          AppendParam(Result, Nm, Vl);
        end
        else if Frame.Tag = PgsqlTagBackendKeyData then
        begin
          R := TPgsqlReader.Create();
          try
            R.Feed(Frame.Payload);
            if not R.TryReadInt32BE(Progress.BackendPid) then
              raise EPgsqlStartupError.Create(
                'PostgreSQL startup: truncated BackendKeyData');
            if not R.TryReadInt32BE(Progress.BackendSecret) then
              raise EPgsqlStartupError.Create(
                'PostgreSQL startup: truncated BackendKeyData');
          finally
            R.Free();
          end;
        end
        else if Frame.Tag = PgsqlTagNoticeResponse then
          AppendNotice(Result, PgsqlDecodeNotice(Frame.Payload))
        else if Frame.Tag = PgsqlTagErrorResponse then
          raise EPgsqlServerError.CreateFromNotice(
            PgsqlDecodeNotice(Frame.Payload))
        else if Frame.Tag = PgsqlTagReadyForQuery then
        begin
          Ready := PgsqlDecodeReadyStatus(Frame.Payload);
          if Ready = PgsqlReadyIdle then
            Progress.ReadyStatus := rsIdle
          else if Ready = PgsqlReadyInTx then
            Progress.ReadyStatus := rsInTransaction
          else
            Progress.ReadyStatus := rsFailedTransaction;
          CheckEncoding(Result);
          Progress.State := ssReady;
          Done := True;
        end
        else if Frame.Tag = PgsqlTagNegotiateProtocol then
        begin
          { Server CPRC fallback notice: recorded as a notice-less event;
            current G7 keeps negotiating (no downgrade without G8). }
        end
        else
          raise EPgsqlStartupError.Create(
            'PostgreSQL startup: unexpected message ' +
            PgsqlBackendTagName(Frame.Tag));
      finally
        Frame.Free();
      end;
    end;
  finally
    Reader.Free();
  end;
  Result.Progress := Progress;
end;

end.