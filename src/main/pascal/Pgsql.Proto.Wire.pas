{ PostgreSQL wire driver — typed frames and incremental field streaming.

  Owns the frontend/backend frame vocabulary on top of the low-level protocol
  primitives (Pgsql.Proto.IO big-endian reader/writer, Pgsql.Proto.Messages
  frame takes): golden builders for SSLRequest, StartupMessage,
  Parse/Bind/Describe/Execute, DataRow and ReadyForQuery; a backend/frontend
  tag registry with deterministic errors on unsupported tags; and incremental
  field-body reads/writes so a single large Bind/DataRow field can exceed
  the frame buffer without ever being fully buffered.

  Bounds are checked BEFORE allocation everywhere: every length word is
  validated against PgsqlMaxFrameBody, -1 means NULL only where the protocol
  defines it (Bind/DataRow field lengths, SASL initial-response length),
  and over-long fields raise EPgsqlFrameError instead of allocating. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Proto.Wire;

interface

uses
  SysUtils, StrUtils, Pgsql.Proto.IO, Pgsql.Proto.Messages,
  Pgsql.Proto.Startup;

const
  { Largest single field body this driver will buffer (16 MB, same cap as a
    frame body). Length words above this raise before any allocation. }
  PgsqlMaxFieldBytes = 16 * 1024 * 1024;

  { Frontend tags (client -> server). }
  PgsqlTagBind = 66;              { 'B' }
  PgsqlTagClose = 67;             { 'C' }
  PgsqlTagDescribe = 68;          { 'D' }
  PgsqlTagExecute = 69;           { 'E' }
  PgsqlTagFunctionCall = 70;      { 'F' }
  PgsqlTagFlush = 72;             { 'H' }
  PgsqlTagParse = 80;             { 'P' }
  PgsqlTagQuery = 81;             { 'Q' }
  PgsqlTagSync = 83;              { 'S' }
  PgsqlTagTerminate = 88;         { 'X' }
  PgsqlTagCopyData = 100;         { 'd' }
  PgsqlTagCopyDone = 99;          { 'c' }
  PgsqlTagCopyFail = 102;         { 'f' }
  PgsqlTagPasswordMessage = 112;  { 'p' }

  { Backend tags (server -> client). }
  PgsqlTagParseComplete = 49;        { '1' }
  PgsqlTagBindComplete = 50;         { '2' }
  PgsqlTagCloseComplete = 51;        { '3' }
  PgsqlTagNotification = 65;         { 'A' }
  PgsqlTagCommandComplete = 67;      { 'C' }
  PgsqlTagDataRow = 68;              { 'D' }
  PgsqlTagErrorResponse = 69;        { 'E' }
  PgsqlTagCopyInResponse = 71;       { 'G' }
  PgsqlTagCopyOutResponse = 72;      { 'H' }
  PgsqlTagEmptyQuery = 73;           { 'I' }
  PgsqlTagBackendKeyData = 75;       { 'K' }
  PgsqlTagNoticeResponse = 78;       { 'N' }
  PgsqlTagAuthentication = 82;       { 'R' }
  PgsqlTagParameterStatus = 83;      { 'S' }
  PgsqlTagRowDescription = 84;       { 'T' }
  PgsqlTagNegotiateProtocol = 86;    { 'V' }
  PgsqlTagCopyBothResponse = 87;     { 'W' }
  PgsqlTagReadyForQuery = 90;        { 'Z' }
  PgsqlTagCopyDoneBack = 99;         { 'c' }
  PgsqlTagCopyDataBack = 100;        { 'd' }
  PgsqlTagNoData = 110;              { 'n' }
  PgsqlTagParameterDescription = 116;{ 't' }
  PgsqlTagNegotiateProtocolV = 118;  { 'v' }

  { ReadyForQuery transaction status bytes. }
  PgsqlReadyIdle = 73;  { 'I' }
  PgsqlReadyInTx = 84;  { 'T' }
  PgsqlReadyFailed = 69;{ 'E' }

  { Describe/Close target kinds: statement or portal. }
  PgsqlDescribeStatement = 83;  { 'S' }
  PgsqlDescribePortal = 80;      { 'P' }

  { Authentication request codes (body of backend 'R' frames). }
  PgsqlAuthCodeOk = 0;
  PgsqlAuthCodeCleartext = 3;
  PgsqlAuthCodeMD5 = 5;
  PgsqlAuthCodeSasl = 10;
  PgsqlAuthCodeSaslContinue = 11;
  PgsqlAuthCodeSaslFinal = 12;

type
  { One Bind/DataRow field value. IsNull selects the -1 marker; Data holds
    the raw bytes of a present value (possibly zero-length: present-but-
    empty is NOT null). }
  TPgsqlFieldValue = record
    IsNull: Boolean;
    Data: string;
  end;

{ Field-value helpers. }
function PgsqlNullValue: TPgsqlFieldValue;
function PgsqlBytesValue(const AData: string): TPgsqlFieldValue;

{ True when ATag is a known backend (server -> client) frame tag. }
function PgsqlIsBackendTag(ATag: Byte): Boolean;

{ True when ATag is a known frontend (client -> server) frame tag. }
function PgsqlIsFrontendTag(ATag: Byte): Boolean;

{ Human name for a backend tag, '' when unknown (never raises). }
function PgsqlBackendTagName(ATag: Byte): string;

{ --- Untagged packets (no tag byte; Int32 total length first). --- }

{ SSLRequest: length 8 + magic 80877103. }
function PgsqlBuildSslRequest: string;

{ CancelRequest: length 16 + magic 80877102 + pid + secret. }
function PgsqlBuildCancelRequest(APid, ASecret: Int): string;

{ StartupMessage for protocol 3.0 with user/database (+ terminating NUL). }
function PgsqlBuildStartupMessage(const AUser, ADatabase: string): string;

{ StartupMessage with an explicit key/value list (even length: k,v,k,v...).
  Raises EPgsqlFrameError on odd length. }
function PgsqlBuildStartupMessageEx(const APairs: array of string): string;

{ --- Frontend typed frames (tag + Int32 length + body). --- }

function PgsqlBuildSimpleQuery(const AQuery: string): string;
function PgsqlBuildParse(const AName, AQuery: string;
  const AOids: array of Int): string;
function PgsqlBuildBind(const APortal, AStmt: string;
  const AParamFormats: array of Int; const AParams: array of TPgsqlFieldValue;
  const AResultFormats: array of Int): string;
function PgsqlBuildDescribe(AKind: Byte; const AName: string): string;
function PgsqlBuildExecute(const APortal: string; AMaxRows: Int): string;
function PgsqlBuildSync: string;
function PgsqlBuildFlush: string;
function PgsqlBuildTerminate: string;
function PgsqlBuildPasswordMessage(const APassword: string): string;
function PgsqlBuildSaslInitialResponse(const AMechanism: string;
  const AInitialResponse: string; AHasInitial: Boolean): string;
function PgsqlBuildSaslResponse(const AData: string): string;
function PgsqlBuildDataRow(const ACells: array of TPgsqlFieldValue): string;
function PgsqlBuildCopyData(const AData: string): string;
function PgsqlBuildCopyDone: string;
function PgsqlBuildCopyFail(const AReason: string): string;

{ --- Backend typed frames (scripted peers + golden tests). --- }

function PgsqlBuildAuthenticationOk: string;
function PgsqlBuildParameterStatus(const AName, AValue: string): string;
function PgsqlBuildBackendKeyData(APid, ASecret: Int): string;
function PgsqlBuildReadyForQuery(AStatus: Byte): string;

{ Decode a ReadyForQuery body (exactly one status byte). Raises
  EPgsqlFrameError on truncation or unknown status. }
function PgsqlDecodeReadyStatus(const APayload: string): Byte;

{ Take one backend frame, validating the tag. Same partial-frame contract
  as PgsqlTakeTaggedFrame; raises EPgsqlFrameError (reader rewound) on an
  unsupported tag so stray bytes stay available for diagnosis. }
function PgsqlTakeBackendFrame(AReader: TPgsqlReader;
  out AMsg: TPgsqlOwnedMessage): Boolean;

{ Take one frontend frame, validating the tag (server-side tests). }
function PgsqlTakeFrontendFrame(AReader: TPgsqlReader;
  out AMsg: TPgsqlOwnedMessage): Boolean;

type
  { Incremental writer for one large Bind/DataRow field body: the caller
    streams chunks of any size and Finish() emits the length-prefixed field
    bytes. The accumulated body is capped at PgsqlMaxFieldBytes — overflow
    raises EPgsqlFrameError before further allocation. }
  TPgsqlChunkedField = class
  private
    FBuilder: TStringBuilder;
    FTotal: Int;
    FFinished: Boolean;
  public
    constructor Create;
    destructor Destroy; override;
    procedure AddChunk(const AData: string);
    { Int32 byte length + accumulated bytes. Single-use per field. }
    function Finish: string;
    property TotalBytes: Int read FTotal;
  end;

{ Length-prefixed encoding of one field value (-1 when null). }
function PgsqlEncodeFieldValue(const AValue: TPgsqlFieldValue): string;

{ Int32 -1 marker: the NULL field encoding. }
function PgsqlEncodeNullField: string;

type
  { Incremental DataRow body reader. The caller feeds arbitrarily split or
    coalesced bytes; cell headers surface one at a time via TryNextCell and
    each present body streams out through TryTakeFieldChunk, so a single
    large field never needs to sit whole in memory. -1 surfaces as a null
    cell; 0 as present-but-empty. }
  TPgsqlDataRowCursor = class
  private
    FReader: TPgsqlReader;
    FExpected: Int;
    FSeen: Int;
    FCountRead: Boolean;
    FFieldRemaining: Int;
    FFieldOpen: Boolean;
    function FieldExhausted: Boolean;
  public
    constructor Create(AExpectedCols: Int);
    destructor Destroy; override;
    procedure Feed(const AChunk: string);
    { True when the next cell header is complete: AIsNull selects the -1
      marker, ALen is the body length (-1 when null). False when more bytes
      are needed — or while a previous field body is still undrained. }
    function TryNextCell(out AIsNull: Boolean; out ALen: Int): Boolean;
    { Take up to AMax bytes of the open field body. Returns False when no
      field is open, the field is drained, or nothing is buffered yet. }
    function TryTakeFieldChunk(AMax: Int; out AChunk: string): Boolean;
    { Bytes of the open field not yet taken. }
    function FieldRemaining: Int;
    { True once every expected cell header arrived and its body drained. }
    function RowComplete: Boolean;
    function CellsSeen: Int;
    { Unconsumed bytes beyond this row (next frame's head when feeds were
      coalesced). }
    function DrainBuffered: string;
  end;

implementation

function PgsqlNullValue: TPgsqlFieldValue;
begin
  Result.IsNull := True;
  Result.Data := '';
end;

function PgsqlBytesValue(const AData: string): TPgsqlFieldValue;
begin
  Result.IsNull := False;
  Result.Data := AData;
end;

function PgsqlIsBackendTag(ATag: Byte): Boolean;
begin
  case ATag of
    PgsqlTagParseComplete, PgsqlTagBindComplete, PgsqlTagCloseComplete,
    PgsqlTagNotification, PgsqlTagCommandComplete, PgsqlTagDataRow,
    PgsqlTagErrorResponse, PgsqlTagCopyInResponse, PgsqlTagCopyOutResponse,
    PgsqlTagEmptyQuery, PgsqlTagBackendKeyData, PgsqlTagNoticeResponse,
    PgsqlTagAuthentication, PgsqlTagParameterStatus, PgsqlTagRowDescription,
    PgsqlTagNegotiateProtocol, PgsqlTagCopyBothResponse,
    PgsqlTagReadyForQuery, PgsqlTagCopyDoneBack, PgsqlTagCopyDataBack,
    PgsqlTagNoData, PgsqlTagParameterDescription,
    PgsqlTagNegotiateProtocolV:
      Result := True;
  else
    Result := False;
  end;
end;

function PgsqlIsFrontendTag(ATag: Byte): Boolean;
begin
  case ATag of
    PgsqlTagBind, PgsqlTagClose, PgsqlTagDescribe, PgsqlTagExecute,
    PgsqlTagFunctionCall, PgsqlTagFlush, PgsqlTagParse, PgsqlTagQuery,
    PgsqlTagSync, PgsqlTagTerminate, PgsqlTagCopyData, PgsqlTagCopyDone,
    PgsqlTagCopyFail, PgsqlTagPasswordMessage:
      Result := True;
  else
    Result := False;
  end;
end;

function PgsqlBackendTagName(ATag: Byte): string;
begin
  case ATag of
    PgsqlTagParseComplete: Result := 'ParseComplete';
    PgsqlTagBindComplete: Result := 'BindComplete';
    PgsqlTagCloseComplete: Result := 'CloseComplete';
    PgsqlTagNotification: Result := 'NotificationResponse';
    PgsqlTagCommandComplete: Result := 'CommandComplete';
    PgsqlTagDataRow: Result := 'DataRow';
    PgsqlTagErrorResponse: Result := 'ErrorResponse';
    PgsqlTagCopyInResponse: Result := 'CopyInResponse';
    PgsqlTagCopyOutResponse: Result := 'CopyOutResponse';
    PgsqlTagEmptyQuery: Result := 'EmptyQueryResponse';
    PgsqlTagBackendKeyData: Result := 'BackendKeyData';
    PgsqlTagNoticeResponse: Result := 'NoticeResponse';
    PgsqlTagAuthentication: Result := 'Authentication';
    PgsqlTagParameterStatus: Result := 'ParameterStatus';
    PgsqlTagRowDescription: Result := 'RowDescription';
    PgsqlTagNegotiateProtocol: Result := 'NegotiateProtocolVersion';
    PgsqlTagCopyBothResponse: Result := 'CopyBothResponse';
    PgsqlTagReadyForQuery: Result := 'ReadyForQuery';
    PgsqlTagCopyDoneBack: Result := 'CopyDone';
    PgsqlTagCopyDataBack: Result := 'CopyData';
    PgsqlTagNoData: Result := 'NoData';
    PgsqlTagParameterDescription: Result := 'ParameterDescription';
    PgsqlTagNegotiateProtocolV: Result := 'NegotiateProtocolVersion(v)';
  else
    Result := '';
  end;
end;

function PgsqlBuildSslRequest: string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(8);
    W.WriteInt32BE(PgsqlSslRequestCode);
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlBuildCancelRequest(APid, ASecret: Int): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(16);
    W.WriteInt32BE(PgsqlCancelRequestCode);
    W.WriteInt32BE(APid);
    W.WriteInt32BE(ASecret);
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlBuildStartupMessageEx(const APairs: array of string): string;
var
  W: TPgsqlWriter;
  Body: string;
  I: Int;
begin
  if Length(APairs) div 2 * 2 <> Length(APairs) then
    raise EPgsqlFrameError.Create('StartupMessage needs key/value pairs');
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(PgsqlProtocol30);
    I := 0;
    while I < Length(APairs) do
    begin
      W.WriteCString(APairs[I]);
      W.WriteCString(APairs[I + 1]);
      I := I + 2;
    end;
    W.WriteByte(0);
    Body := W.ToBytes();
  finally
    W.Free();
  end;
  Result := PgsqlEncodeUntaggedFrame(Body);
end;

function PgsqlBuildStartupMessage(const AUser, ADatabase: string): string;
begin
  Result := PgsqlBuildStartupMessageEx(['user', AUser,
    'database', ADatabase]);
end;

function PgsqlBuildSimpleQuery(const AQuery: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteCString(AQuery);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagQuery, W.ToBytes());
  finally
    W.Free();
  end;
end;

function PgsqlBuildParse(const AName, AQuery: string;
  const AOids: array of Int): string;
var
  W: TPgsqlWriter;
  I: Int;
begin
  if Length(AOids) > 32767 then
    raise EPgsqlFrameError.Create('Parse: too many parameter OIDs');
  W := TPgsqlWriter.Create();
  try
    W.WriteCString(AName);
    W.WriteCString(AQuery);
    W.WriteInt16BE(Length(AOids));
    I := 0;
    while I < Length(AOids) do
    begin
      if AOids[I] < 0 then
        raise EPgsqlFrameError.Create('Parse: negative parameter OID');
      W.WriteInt32BE(AOids[I]);
      I := I + 1;
    end;
    Result := PgsqlEncodeTaggedFrame(PgsqlTagParse, W.ToBytes());
  finally
    W.Free();
  end;
end;

procedure CheckFormatCode(AFmt: Int);
begin
  if (AFmt <> 0) and (AFmt <> 1) then
    raise EPgsqlFrameError.Create('Bind: format code must be 0 or 1');
end;

function PgsqlBuildBind(const APortal, AStmt: string;
  const AParamFormats: array of Int; const AParams: array of TPgsqlFieldValue;
  const AResultFormats: array of Int): string;
var
  W: TPgsqlWriter;
  I: Int;
begin
  if (Length(AParamFormats) > 32767) or (Length(AParams) > 32767) or
    (Length(AResultFormats) > 32767) then
    raise EPgsqlFrameError.Create('Bind: too many formats or parameters');
  W := TPgsqlWriter.Create();
  try
    W.WriteCString(APortal);
    W.WriteCString(AStmt);
    W.WriteInt16BE(Length(AParamFormats));
    I := 0;
    while I < Length(AParamFormats) do
    begin
      CheckFormatCode(AParamFormats[I]);
      W.WriteInt16BE(AParamFormats[I]);
      I := I + 1;
    end;
    W.WriteInt16BE(Length(AParams));
    I := 0;
    while I < Length(AParams) do
    begin
      if AParams[I].IsNull then
        W.WriteInt32BE(-1)
      else
      begin
        if Length(AParams[I].Data) > PgsqlMaxFieldBytes then
          raise EPgsqlFrameError.Create('Bind: parameter exceeds field cap');
        W.WriteCounted(AParams[I].Data);
      end;
      I := I + 1;
    end;
    W.WriteInt16BE(Length(AResultFormats));
    I := 0;
    while I < Length(AResultFormats) do
    begin
      CheckFormatCode(AResultFormats[I]);
      W.WriteInt16BE(AResultFormats[I]);
      I := I + 1;
    end;
    Result := PgsqlEncodeTaggedFrame(PgsqlTagBind, W.ToBytes());
  finally
    W.Free();
  end;
end;

function PgsqlBuildDescribe(AKind: Byte; const AName: string): string;
var
  W: TPgsqlWriter;
begin
  if (AKind <> PgsqlDescribeStatement) and (AKind <> PgsqlDescribePortal) then
    raise EPgsqlFrameError.Create(
      'Describe: kind must be S (statement) or P (portal)');
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(AKind);
    W.WriteCString(AName);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagDescribe, W.ToBytes());
  finally
    W.Free();
  end;
end;

function PgsqlBuildExecute(const APortal: string; AMaxRows: Int): string;
var
  W: TPgsqlWriter;
begin
  if AMaxRows < 0 then
    raise EPgsqlFrameError.Create('Execute: negative max rows');
  W := TPgsqlWriter.Create();
  try
    W.WriteCString(APortal);
    W.WriteInt32BE(AMaxRows);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagExecute, W.ToBytes());
  finally
    W.Free();
  end;
end;

function PgsqlBuildSync: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagSync, '');
end;

function PgsqlBuildFlush: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagFlush, '');
end;

function PgsqlBuildTerminate: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagTerminate, '');
end;

function PgsqlBuildPasswordMessage(const APassword: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteCString(APassword);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagPasswordMessage, W.ToBytes());
  finally
    W.Free();
  end;
end;

function PgsqlBuildSaslInitialResponse(const AMechanism: string;
  const AInitialResponse: string; AHasInitial: Boolean): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteCString(AMechanism);
    if AHasInitial then
      W.WriteCounted(AInitialResponse)
    else
      W.WriteInt32BE(-1);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagPasswordMessage, W.ToBytes());
  finally
    W.Free();
  end;
end;

function PgsqlBuildSaslResponse(const AData: string): string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagPasswordMessage, AData);
end;

function PgsqlEncodeNullField: string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(-1);
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlEncodeFieldValue(const AValue: TPgsqlFieldValue): string;
var
  W: TPgsqlWriter;
begin
  if AValue.IsNull then
  begin
    Result := PgsqlEncodeNullField();
    Exit;
  end;
  if Length(AValue.Data) > PgsqlMaxFieldBytes then
    raise EPgsqlFrameError.Create('Field value exceeds field cap');
  W := TPgsqlWriter.Create();
  try
    W.WriteCounted(AValue.Data);
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlBuildDataRow(const ACells: array of TPgsqlFieldValue): string;
var
  W: TPgsqlWriter;
  I: Int;
begin
  if Length(ACells) > 32767 then
    raise EPgsqlFrameError.Create('DataRow: too many columns');
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(Length(ACells));
    I := 0;
    while I < Length(ACells) do
    begin
      W.WriteBytes(PgsqlEncodeFieldValue(ACells[I]));
      I := I + 1;
    end;
    Result := PgsqlEncodeTaggedFrame(PgsqlTagDataRow, W.ToBytes());
  finally
    W.Free();
  end;
end;

function PgsqlBuildCopyData(const AData: string): string;
begin
  if Length(AData) > PgsqlMaxFieldBytes then
    raise EPgsqlFrameError.Create('CopyData: payload exceeds field cap');
  Result := PgsqlEncodeTaggedFrame(PgsqlTagCopyData, AData);
end;

function PgsqlBuildCopyDone: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagCopyDone, '');
end;

function PgsqlBuildCopyFail(const AReason: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteCString(AReason);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagCopyFail, W.ToBytes());
  finally
    W.Free();
  end;
end;

function PgsqlBuildAuthenticationOk: string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(PgsqlAuthCodeOk);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagAuthentication, W.ToBytes());
  finally
    W.Free();
  end;
end;

function PgsqlBuildParameterStatus(const AName, AValue: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteCString(AName);
    W.WriteCString(AValue);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagParameterStatus, W.ToBytes());
  finally
    W.Free();
  end;
end;

function PgsqlBuildBackendKeyData(APid, ASecret: Int): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(APid);
    W.WriteInt32BE(ASecret);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagBackendKeyData, W.ToBytes());
  finally
    W.Free();
  end;
end;

function PgsqlBuildReadyForQuery(AStatus: Byte): string;
begin
  if (AStatus <> PgsqlReadyIdle) and (AStatus <> PgsqlReadyInTx) and
    (AStatus <> PgsqlReadyFailed) then
    raise EPgsqlFrameError.Create('ReadyForQuery: unknown status byte');
  Result := PgsqlEncodeTaggedFrame(PgsqlTagReadyForQuery,
    Chr(AStatus));
end;

function PgsqlDecodeReadyStatus(const APayload: string): Byte;
var
  B: Byte;
begin
  if Length(APayload) <> 1 then
    raise EPgsqlFrameError.Create('ReadyForQuery: body must be one byte');
  B := Byte(APayload[0]);
  if (B <> PgsqlReadyIdle) and (B <> PgsqlReadyInTx) and
    (B <> PgsqlReadyFailed) then
    raise EPgsqlFrameError.Create('ReadyForQuery: unknown status byte');
  Result := B;
end;

function PgsqlTakeCheckedFrame(AReader: TPgsqlReader; ABackend: Boolean;
  out AMsg: TPgsqlOwnedMessage): Boolean;
var
  Start: Int;
  Known: Boolean;
  Name: string;
begin
  AMsg := nil;
  Start := AReader.Position;
  if not PgsqlTakeTaggedFrame(AReader, AMsg) then
  begin
    Result := False;
    Exit;
  end;
  if ABackend then
    Known := PgsqlIsBackendTag(AMsg.Tag)
  else
    Known := PgsqlIsFrontendTag(AMsg.Tag);
  if not Known then
  begin
    Name := IntToStr(AMsg.Tag);
    AMsg.Free();
    AMsg := nil;
    AReader.RewindTo(Start);
    if ABackend then
      raise EPgsqlFrameError.Create('Unsupported backend tag: ' + Name)
    else
      raise EPgsqlFrameError.Create('Unsupported frontend tag: ' + Name);
  end;
  Result := True;
end;

function PgsqlTakeBackendFrame(AReader: TPgsqlReader;
  out AMsg: TPgsqlOwnedMessage): Boolean;
begin
  Result := PgsqlTakeCheckedFrame(AReader, True, AMsg);
end;

function PgsqlTakeFrontendFrame(AReader: TPgsqlReader;
  out AMsg: TPgsqlOwnedMessage): Boolean;
begin
  Result := PgsqlTakeCheckedFrame(AReader, False, AMsg);
end;

{ TPgsqlChunkedField }

constructor TPgsqlChunkedField.Create;
begin
  inherited Create();
  FBuilder := TStringBuilder.Create();
  FTotal := 0;
  FFinished := False;
end;

destructor TPgsqlChunkedField.Destroy;
begin
  FBuilder.Free();
  inherited Destroy();
end;

procedure TPgsqlChunkedField.AddChunk(const AData: string);
begin
  if FFinished then
    raise EPgsqlFrameError.Create('Chunked field already finished');
  if FTotal + Length(AData) > PgsqlMaxFieldBytes then
    raise EPgsqlFrameError.Create('Chunked field exceeds field cap');
  FBuilder.Append(AData);
  FTotal := FTotal + Length(AData);
end;

function TPgsqlChunkedField.Finish: string;
var
  W: TPgsqlWriter;
begin
  if FFinished then
    raise EPgsqlFrameError.Create('Chunked field already finished');
  FFinished := True;
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(FTotal);
    W.WriteBytes(FBuilder.ToString());
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

{ TPgsqlDataRowCursor }

constructor TPgsqlDataRowCursor.Create(AExpectedCols: Int);
begin
  inherited Create();
  if (AExpectedCols < 0) or (AExpectedCols > 32767) then
    raise EPgsqlFrameError.Create('DataRow cursor: bad column count');
  FReader := TPgsqlReader.Create();
  FExpected := AExpectedCols;
  FSeen := 0;
  FCountRead := AExpectedCols = 0;
  FFieldRemaining := 0;
  FFieldOpen := False;
end;

destructor TPgsqlDataRowCursor.Destroy;
begin
  FReader.Free();
  inherited Destroy();
end;

procedure TPgsqlDataRowCursor.Feed(const AChunk: string);
begin
  FReader.Feed(AChunk);
end;

function TPgsqlDataRowCursor.FieldExhausted: Boolean;
begin
  Result := (not FFieldOpen) or (FFieldRemaining = 0);
end;

function TPgsqlDataRowCursor.TryNextCell(out AIsNull: Boolean;
  out ALen: Int): Boolean;
var
  Count, Len: Int;
begin
  AIsNull := False;
  ALen := 0;
  if not FieldExhausted() then
  begin
    Result := False;
    Exit;
  end;
  if not FCountRead then
  begin
    if not FReader.TryReadInt16BE(Count) then
    begin
      Result := False;
      Exit;
    end;
    if Count <> FExpected then
      raise EPgsqlFrameError.Create('DataRow count mismatch: got ' +
        IntToStr(Count) + ' want ' + IntToStr(FExpected));
    FCountRead := True;
    if FExpected = 0 then
    begin
      Result := False;
      Exit;
    end;
  end;
  if FSeen >= FExpected then
  begin
    Result := False;
    Exit;
  end;
  if not FReader.TryReadInt32BE(Len) then
  begin
    Result := False;
    Exit;
  end;
  if Len = -1 then
  begin
    AIsNull := True;
    ALen := -1;
    FSeen := FSeen + 1;
    Result := True;
    Exit;
  end;
  if (Len < -1) or (Len > PgsqlMaxFieldBytes) then
    raise EPgsqlFrameError.Create('DataRow bad cell length: ' +
      IntToStr(Len));
  AIsNull := False;
  ALen := Len;
  FSeen := FSeen + 1;
  if Len = 0 then
  begin
    { Present-but-empty: no body to stream, so no open field — the row
      can complete without a TakeChunk round-trip. }
    FFieldRemaining := 0;
    FFieldOpen := False;
  end
  else
  begin
    FFieldRemaining := Len;
    FFieldOpen := True;
  end;
  Result := True;
end;

function TPgsqlDataRowCursor.TryTakeFieldChunk(AMax: Int;
  out AChunk: string): Boolean;
var
  Take: Int;
begin
  AChunk := '';
  if (not FFieldOpen) or (FFieldRemaining = 0) or (AMax <= 0) then
  begin
    Result := False;
    Exit;
  end;
  Take := AMax;
  if Take > FFieldRemaining then
    Take := FFieldRemaining;
  if not FReader.TryReadBytes(Take, AChunk) then
  begin
    AChunk := '';
    Result := False;
    Exit;
  end;
  FFieldRemaining := FFieldRemaining - Length(AChunk);
  if FFieldRemaining = 0 then
    FFieldOpen := False;
  Result := True;
end;

function TPgsqlDataRowCursor.FieldRemaining: Int;
begin
  if not FFieldOpen then
    Result := 0
  else
    Result := FFieldRemaining;
end;

function TPgsqlDataRowCursor.RowComplete: Boolean;
begin
  Result := FCountRead and (FSeen >= FExpected) and (not FFieldOpen);
end;

function TPgsqlDataRowCursor.CellsSeen: Int;
begin
  Result := FSeen;
end;

function TPgsqlDataRowCursor.DrainBuffered: string;
var
  N: Int;
begin
  N := FReader.Buffered();
  if N <= 0 then
  begin
    Result := '';
    Exit;
  end;
  if not FReader.TryReadBytes(N, Result) then
    Result := '';
end;

end.
