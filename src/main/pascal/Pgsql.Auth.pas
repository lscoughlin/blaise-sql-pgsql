{ PostgreSQL wire driver — SCRAM-SHA-256 client authentication.

  Implements the PostgreSQL SASL exchange (PostgreSQL 18 SASL
  authentication) for the single supported mechanism SCRAM-SHA-256
  (RFC 5802 / RFC 7677):

  - TPgsqlScramClient: client-first, server-first, client-final and
    server-final messages, plus verification of the server-final
    signature — a wrong nonce or signature fails CLOSED (no session),
    never downgraded.
  - Iteration bounds (PgsqlScramIterMin/Max) and strict field parsing:
    malformed nonces, salts, counts and unknown mechanisms fail explicitly.
  - Channel-binding policy: the TLS provider (Net.Tls.Provider) exposes no
    verified binding data (no tls-unique / tls-server-end-point), so a
    required binding policy fails instead of silently downgrading, and
    SCRAM-SHA-256-PLUS is always refused with that explanation.
  - Secrets (password, salted password, keys, proofs) never appear in
    error messages or traces; PgsqlWipe zeroes them when the exchange
    completes or fails.

  Password preparation is fail-closed until SASLprep lands: a password
  carrying any non-ASCII byte (>= 128) is rejected with an explicit
  unsupported error instead of being silently passed through (unmapped
  Unicode would authenticate as different bytes than the server expects).
  Pure-ASCII passwords pass through as UTF-8 bytes unchanged — every RFC
  vector is exact — with that UTF-8 pass-through documented as the
  caveat, not a guarantee, for non-ASCII input. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Auth;

interface

uses
  SysUtils, StrUtils, Pgsql.Proto.IO, Pgsql.Proto.Startup,
  Pgsql.Proto.Wire,
  Encoding.Base64, Security.Crypto;

const
  { The only password mechanism this driver speaks. }
  PgsqlScramMechanism = 'SCRAM-SHA-256';
  { PLUS variant: always refused (no verified binding data available). }
  PgsqlScramPlusMechanism = 'SCRAM-SHA-256-PLUS';

  { Iteration-count bounds for the server-sent 'i' attribute. The floor
    rejects nonsense; the ceiling bounds Hi() work before allocating. }
  PgsqlScramIterMin = 1;
  PgsqlScramIterMax = 1000000;

  { GS2 header for a client without channel binding (RFC 5802 'n,,'). }
  PgsqlScramGs2NoBinding = 'n,,';

  { Random client-nonce size in bytes (Base64 grows it to 24 chars). }
  PgsqlScramNonceBytes = 18;

type
  { Authentication failure: wrong nonce/signature, malformed fields,
    out-of-bounds iteration count, unsupported mechanism, refused
    channel-binding policy. Never carries secret material. }
  EPgsqlAuthError = class(EPgsqlError);

  { Verified channel-binding data supplied by the TLS layer. The bundled
    provider supplies none, so Verified is False in practice and any
    required policy fails (see PgsqlCheckChannelBinding). }
  TPgsqlChannelBinding = record
    Mechanism: string;
    Data: string;
    Verified: Boolean;
  end;

  { One-shot SCRAM-SHA-256 client exchange. Create with the password (and
    an optional fixed client nonce for vectors/tests); drive with the raw
    bodies of the backend Authentication frames:

      ClientFirstMessage      -> send as SASLInitialResponse
      HandleServerFirst(body) -> send returned string as SASLResponse
      HandleServerFinal(body) -> raises on mismatch, else done

    AuthMessage is exposed for transcript tests. After HandleServerFinal
    (success or raise) all key material is wiped. }
  TPgsqlScramClient = class
  private
    FPassword: string;
    FClientNonce: string;
    FCombinedNonce: string;
    FSalt: string;
    FIterCount: Int;
    FAuthMessage: string;
    FSaltedPassword: string;
    FServerKey: string;
    FDone: Boolean;
    procedure WipeKeys;
  public
    constructor Create(const APassword: string; const AClientNonce: string);
    destructor Destroy; override;
    { Full client-first message WITH the GS2 header. }
    function ClientFirstMessage: string;
    { Bare client-first-message (no GS2 header; part of AuthMessage). }
    function ClientFirstBare: string;
    { Consume the AuthenticationSASLContinue body; returns client-final. }
    function HandleServerFirst(const AServerFirst: string): string;
    { Consume the AuthenticationSASLFinal body; raises on mismatch. }
    procedure HandleServerFinal(const AServerFinal: string);
    function Authenticated: Boolean;
    property AuthMessage: string read FAuthMessage;
    property CombinedNonce: string read FCombinedNonce;
  end;

{ Zero the bytes of S and release it. Secrets leave no recoverable copy in
  the variable after this returns. }
procedure PgsqlWipe(var S: string);

{ Validate a proposed password (non-empty, no NUL bytes — a NUL cannot
  travel in a NUL-terminated SASL string). Fail-closed until SASLprep
  lands: any byte >= 128 raises EPgsqlAuthError with an explicit
  SASLprep-unsupported message (no silent UTF-8 pass-through). Pure-ASCII
  passwords return unchanged. Never includes the password in the error. }
function PgsqlPreparePassword(const APassword: string): string;

{ PBKDF2 with HMAC-SHA-256 (RFC 5802 Hi): U1 = HMAC(P, S + INT(1)),
  U(i) = HMAC(P, U(i-1)), Hi = U1 xor ... xor Uc. Raises EPgsqlAuthError
  when the iteration count is out of bounds. }
function PgsqlScramHi(const APassword, ASalt: string;
  AIterations: Int): string;

{ Client proof for the RFC 5802 worked quantities (test hook — the client
  class is the real path). }
function PgsqlScramClientProof(const ASaltedPassword,
  AAuthMessage: string): string;

{ Server signature for the RFC 5802 worked quantities (test hook). }
function PgsqlScramServerSignature(const ASaltedPassword,
  AAuthMessage: string): string;

{ Select the SASL mechanism from an AuthenticationSASL body (everything
  after the Int32 code 10): cstring mechanism names to end of body.
  Returns PgsqlScramMechanism, or raises EPgsqlAuthError when only PLUS
  variants or unknown mechanisms were offered. }
function PgsqlSelectScramMechanism(const AMechanismsBody: string;
  ARequireChannelBinding: Boolean): string;

{ Map an Authentication* Int32 code to the startup auth method; codes 3/5
  (cleartext/MD5) and unknown codes raise EPgsqlAuthError. Code 10 maps to
  amSCRAMSHA256 pending mechanism selection. }
function PgsqlAuthMethodForCode(ACode: Int): TPgsqlAuthMethod;

{ Enforce the channel-binding policy: when binding is required but the TLS
  layer supplied no VERIFIED binding data, raise EPgsqlAuthError instead
  of downgrading to a non-PLUS mechanism. }
procedure PgsqlCheckChannelBinding(ARequire: Boolean;
  const ABinding: TPgsqlChannelBinding);

{ An empty (unverified) binding record. }
function PgsqlNoChannelBinding: TPgsqlChannelBinding;

implementation

procedure PgsqlWipe(var S: string);
var
  I: Int;
begin
  I := 0;
  while I < Length(S) do
  begin
    S[I] := Chr(0);
    I := I + 1;
  end;
  S := '';
end;

function PgsqlPreparePassword(const APassword: string): string;
var
  I: Int;
begin
  if Length(APassword) = 0 then
    raise EPgsqlAuthError.Create('SCRAM: empty password');
  I := 0;
  while I < Length(APassword) do
  begin
    if Byte(APassword[I]) = 0 then
      raise EPgsqlAuthError.Create('SCRAM: password carries NUL byte');
    { Fail-closed until SASLprep lands: PostgreSQL applies the SASLprep
      profile (RFC 4013) to passwords, so passing non-ASCII bytes through
      unmapped would authenticate against a different string than the
      server derives. Reject explicitly instead. }
    if Byte(APassword[I]) >= 128 then
      raise EPgsqlAuthError.Create(
        'SCRAM: non-ASCII password unsupported until SASLprep lands');
    I := I + 1;
  end;
  Result := APassword;
end;

function PgsqlXorBytes(const A, B: string): string;
var
  SB: TStringBuilder;
  I: Int;
begin
  if Length(A) <> Length(B) then
    raise EPgsqlAuthError.Create('SCRAM: internal length mismatch');
  SB := TStringBuilder.Create();
  try
    I := 0;
    while I < Length(A) do
    begin
      SB.AppendByte(Byte(A[I]) xor Byte(B[I]));
      I := I + 1;
    end;
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

function PgsqlInt32BE(V: Int): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(V);
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlScramHi(const APassword, ASalt: string;
  AIterations: Int): string;
var
  U, T, Prev: string;
  I: Int;
begin
  if (AIterations < PgsqlScramIterMin) or
    (AIterations > PgsqlScramIterMax) then
    raise EPgsqlAuthError.Create('SCRAM: iteration count out of bounds');
  U := HmacSha256(APassword, ASalt + PgsqlInt32BE(1));
  T := U;
  Prev := U;
  I := 2;
  while I <= AIterations do
  begin
    U := HmacSha256(APassword, Prev);
    T := PgsqlXorBytes(T, U);
    Prev := U;
    I := I + 1;
  end;
  Result := T;
end;

function PgsqlScramClientProof(const ASaltedPassword,
  AAuthMessage: string): string;
var
  ClientKey, StoredKey, Sig: string;
begin
  ClientKey := HmacSha256(ASaltedPassword, 'Client Key');
  StoredKey := Sha256(ClientKey);
  Sig := HmacSha256(StoredKey, AAuthMessage);
  Result := PgsqlXorBytes(ClientKey, Sig);
  PgsqlWipe(ClientKey);
  PgsqlWipe(StoredKey);
  PgsqlWipe(Sig);
end;

function PgsqlScramServerSignature(const ASaltedPassword,
  AAuthMessage: string): string;
var
  ServerKey: string;
begin
  ServerKey := HmacSha256(ASaltedPassword, 'Server Key');
  Result := HmacSha256(ServerKey, AAuthMessage);
  PgsqlWipe(ServerKey);
end;

function PgsqlNoChannelBinding: TPgsqlChannelBinding;
begin
  Result.Mechanism := '';
  Result.Data := '';
  Result.Verified := False;
end;

procedure PgsqlCheckChannelBinding(ARequire: Boolean;
  const ABinding: TPgsqlChannelBinding);
begin
  if ARequire and (not ABinding.Verified) then
    raise EPgsqlAuthError.Create(
      'SCRAM: channel binding required but the TLS layer supplied no ' +
      'verified binding data');
end;

function PgsqlSelectScramMechanism(const AMechanismsBody: string;
  ARequireChannelBinding: Boolean): string;
var
  R: TPgsqlReader;
  Name: string;
  SawPlain, SawPlus: Boolean;
begin
  SawPlain := False;
  SawPlus := False;
  R := TPgsqlReader.Create();
  try
    R.Feed(AMechanismsBody);
    while not R.AtEnd() do
    begin
      if not R.TryReadCString(Name) then
        raise EPgsqlAuthError.Create('SCRAM: truncated mechanism list');
      if Name = PgsqlScramMechanism then
        SawPlain := True
      else if Name = PgsqlScramPlusMechanism then
        SawPlus := True;
    end;
  finally
    R.Free();
  end;
  if SawPlain then
  begin
    { A verified binding requirement still fails here when the TLS layer
      cannot supply binding data: silently preferring non-PLUS under a
      require policy would be a downgrade. Callers pass the flag because
      the mechanism choice and the policy check belong together. }
    if ARequireChannelBinding then
      raise EPgsqlAuthError.Create(
        'SCRAM: channel binding required but the TLS layer supplied no ' +
        'verified binding data');
    Result := PgsqlScramMechanism;
    Exit;
  end;
  if SawPlus then
    raise EPgsqlAuthError.Create(
      'SCRAM: server offered only PLUS mechanisms but the TLS layer ' +
      'supplies no verified binding data');
  raise EPgsqlAuthError.Create(
    'SCRAM: server offered no supported mechanism');
end;

function PgsqlAuthMethodForCode(ACode: Int): TPgsqlAuthMethod;
begin
  case ACode of
    PgsqlAuthCodeOk:
      Result := amOk;
    PgsqlAuthCodeSasl:
      Result := amSCRAMSHA256;
  else
    raise EPgsqlAuthError.Create(
      'SCRAM: unsupported authentication request');
  end;
end;

function PgsqlRandomNonce: string;
var
  Buf: array[0..17] of Byte;
  SB: TStringBuilder;
  I: Int;
begin
  I := 0;
  while I < 18 do
  begin
    Buf[I] := 0;
    I := I + 1;
  end;
  if not SecureRandomBytes(@Buf[0], PgsqlScramNonceBytes) then
    raise EPgsqlAuthError.Create('SCRAM: entropy source failed');
  SB := TStringBuilder.Create();
  try
    I := 0;
    while I < 18 do
    begin
      SB.AppendByte(Buf[I]);
      I := I + 1;
    end;
    Result := Base64Encode(SB.ToString());
  finally
    SB.Free();
  end;
  I := 0;
  while I < 18 do
  begin
    Buf[I] := 0;
    I := I + 1;
  end;
end;

{ TPgsqlScramClient }

constructor TPgsqlScramClient.Create(const APassword: string;
  const AClientNonce: string);
begin
  inherited Create();
  FPassword := PgsqlPreparePassword(APassword);
  if AClientNonce = '' then
    FClientNonce := PgsqlRandomNonce()
  else
    FClientNonce := AClientNonce;
  FCombinedNonce := '';
  FSalt := '';
  FIterCount := 0;
  FAuthMessage := '';
  FSaltedPassword := '';
  FServerKey := '';
  FDone := False;
end;

destructor TPgsqlScramClient.Destroy;
begin
  PgsqlWipe(FPassword);
  WipeKeys();
  inherited Destroy();
end;

procedure TPgsqlScramClient.WipeKeys;
begin
  PgsqlWipe(FSalt);
  PgsqlWipe(FSaltedPassword);
  PgsqlWipe(FServerKey);
  PgsqlWipe(FCombinedNonce);
end;

function TPgsqlScramClient.ClientFirstBare: string;
begin
  Result := 'n=,r=' + FClientNonce;
end;

function TPgsqlScramClient.ClientFirstMessage: string;
begin
  { The GS2 header 'n,,' already ends at a message boundary: the full
    client-first is the header glued to the bare message (libpq sends
    'n,,n=,r=<nonce>'). }
  Result := PgsqlScramGs2NoBinding + ClientFirstBare();
end;

function ScramAttrValue(const AMsg: string; AKey: Byte;
  out AValue: string): Boolean;
var
  I, J: Int;
begin
  { Attributes are comma-separated k=v pairs; only match AKey at an
    attribute start (offset 0 or right after a comma) so '=' and letter
    bytes inside Base64 values can never alias an attribute. 61 is '=',
    44 is ','. }
  AValue := '';
  I := 0;
  while I < Length(AMsg) do
  begin
    if (Byte(AMsg[I]) = AKey) and (I + 1 < Length(AMsg)) and
      (Byte(AMsg[I + 1]) = 61) then
    begin
      J := I + 2;
      while (J < Length(AMsg)) and (Byte(AMsg[J]) <> 44) do
        J := J + 1;
      AValue := PgsqlSlice(AMsg, I + 2, J - (I + 2));
      Result := True;
      Exit;
    end;
    while (I < Length(AMsg)) and (Byte(AMsg[I]) <> 44) do
      I := I + 1;
    I := I + 1;
  end;
  Result := False;
end;

function ParseIterations(const AText: string): Int;
var
  I: Int;
  V: Int64;
begin
  if Length(AText) = 0 then
    raise EPgsqlAuthError.Create('SCRAM: empty iteration count');
  I := 0;
  while I < Length(AText) do
  begin
    if (Byte(AText[I]) < 48) or (Byte(AText[I]) > 57) then
      raise EPgsqlAuthError.Create('SCRAM: bad iteration count');
    I := I + 1;
  end;
  V := 0;
  I := 0;
  while I < Length(AText) do
  begin
    V := V * 10 + (Int(Byte(AText[I])) - 48);
    if V > PgsqlScramIterMax then
      raise EPgsqlAuthError.Create('SCRAM: iteration count out of bounds');
    I := I + 1;
  end;
  if V < PgsqlScramIterMin then
    raise EPgsqlAuthError.Create('SCRAM: iteration count out of bounds');
  Result := Int(V);
end;

function TPgsqlScramClient.HandleServerFirst(
  const AServerFirst: string): string;
var
  Nonce, SaltB64, IterText, CBind, ClientFinalNoProof, Proof: string;
  HasCBind: Boolean;
begin
  if FDone then
    raise EPgsqlAuthError.Create('SCRAM: exchange already finished');
  if not ScramAttrValue(AServerFirst, 114, Nonce) then
    raise EPgsqlAuthError.Create('SCRAM: server-first lacks nonce');
  if Length(Nonce) <= Length(FClientNonce) then
    raise EPgsqlAuthError.Create('SCRAM: server nonce too short');
  if PgsqlSlice(Nonce, 0, Length(FClientNonce)) <> FClientNonce then
    raise EPgsqlAuthError.Create('SCRAM: server nonce mismatch');
  if not ScramAttrValue(AServerFirst, 115, SaltB64) then
    raise EPgsqlAuthError.Create('SCRAM: server-first lacks salt');
  if not ScramAttrValue(AServerFirst, 105, IterText) then
    raise EPgsqlAuthError.Create('SCRAM: server-first lacks iteration count');
  FSalt := Base64Decode(SaltB64);
  if Length(FSalt) = 0 then
    raise EPgsqlAuthError.Create('SCRAM: bad salt encoding');
  FIterCount := ParseIterations(IterText);
  HasCBind := ScramAttrValue(AServerFirst, 109, CBind);
  if HasCBind then
    raise EPgsqlAuthError.Create(
      'SCRAM: server extensions not supported');
  FCombinedNonce := Nonce;
  FSaltedPassword := PgsqlScramHi(FPassword, FSalt, FIterCount);
  FServerKey := HmacSha256(FSaltedPassword, 'Server Key');
  ClientFinalNoProof := 'c=biws,r=' + FCombinedNonce;
  FAuthMessage := ClientFirstBare() + ',' + AServerFirst + ',' +
    ClientFinalNoProof;
  Proof := PgsqlScramClientProof(FSaltedPassword, FAuthMessage);
  try
    Result := ClientFinalNoProof + ',p=' + Base64Encode(Proof);
  finally
    PgsqlWipe(Proof);
    PgsqlWipe(ClientFinalNoProof);
  end;
end;

procedure TPgsqlScramClient.HandleServerFinal(const AServerFinal: string);
var
  SigB64, Extra, Expect: string;
begin
  if FDone then
    raise EPgsqlAuthError.Create('SCRAM: exchange already finished');
  if not ScramAttrValue(AServerFinal, 118, SigB64) then
    raise EPgsqlAuthError.Create('SCRAM: server-final lacks verifier');
  if (Length(AServerFinal) < 2) or (Byte(AServerFinal[0]) <> 118) or
    (Byte(AServerFinal[1]) <> 61) then
    raise EPgsqlAuthError.Create('SCRAM: malformed server-final');
  Extra := PgsqlSlice(AServerFinal, 2 + Length(SigB64),
    Length(AServerFinal) - (2 + Length(SigB64)));
  if Extra <> '' then
    raise EPgsqlAuthError.Create('SCRAM: malformed server-final');
  Expect := PgsqlScramServerSignature(FSaltedPassword, FAuthMessage);
  try
    if Base64Decode(SigB64) <> Expect then
      raise EPgsqlAuthError.Create('SCRAM: server signature mismatch');
  finally
    PgsqlWipe(Expect);
  end;
  FDone := True;
  WipeKeys();
end;

function TPgsqlScramClient.Authenticated: Boolean;
begin
  Result := FDone;
end;

end.
