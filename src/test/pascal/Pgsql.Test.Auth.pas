{ PostgreSQL wire driver — G3 SCRAM-SHA-256 tests (Pgsql.Auth).

  RFC 7677 section 3 transcript vectors (independent oracle: the published
  standard, cross-checked against an independent Python implementation);
  client exchange with libpq-style empty username; wrong nonces and
  signatures; malformed fields; iteration bounds; mechanism policy and
  channel-binding refusal; and a no-secrets-in-errors check. }

unit Pgsql.Test.Auth;

interface

uses
  SysUtils, StrUtils,
  blaise.testing,
  Pgsql.Proto.IO,
  Pgsql.Proto.Startup,
  Pgsql.Auth,
  Pgsql.Proto.Wire,
  Encoding.Base64, Security.Crypto;

type
  TAuthTests = class(TTestCase)
  published
    procedure TestRfc7677Hi;
    procedure TestRfc7677ProofAndSignature;
    procedure TestClientFirstMessage;
    procedure TestClassTranscript;
    procedure TestWrongServerSignature;
    procedure TestNonceMismatch;
    procedure TestMalformedServerFirst;
    procedure TestIterationBounds;
    procedure TestMechanismSelection;
    procedure TestAuthMethodCodes;
    procedure TestChannelBindingPolicy;
    procedure TestPasswordNeverLeaks;
    procedure TestNonAsciiPasswordRejected;
    procedure TestRandomNonce;
    procedure TestWipe;
    procedure TestSaslInitialResponseFrame;
  end;

implementation

const
  { RFC 7677 section 3 (username 'user', password 'pencil'). }
  RfcClientFirst = 'n,,n=user,r=rOprNGfwEbeRWgbNEkqO';
  RfcServerFirst = 'r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,' +
    's=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096';
  RfcAuthMessage = 'n=user,r=rOprNGfwEbeRWgbNEkqO,' + RfcServerFirst +
    ',c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0';
  RfcClientFinal = 'c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)' +
    'hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=';
  RfcServerFinal = 'v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=';

  { libpq-style empty-username exchange (password 'pencil', fixed nonces;
    proof/signature independently computed with a reference PBKDF2). }
  FixedClientNonce = 'fyko+d2lbbFgON9rv9qkxdawL';
  FixedServerFirst = 'r=fyko+d2lbbFgON9rv9qkxdawL3rfcNHYJY1ZVvWVs7j,' +
    's=QSXCR+Q6sek8bf92,i=4096';
  FixedClientFinal = 'c=biws,r=fyko+d2lbbFgON9rv9qkxdawL3rfcNHYJY1ZVvWVs7j,' +
    'p=yCMlTUgX3FwuSQg3LXQHj8ikGZ5HnlSWEJKLmw/6Zm8=';
  FixedServerFinal = 'v=lesh8p10+cfmwlmeEp7Yz1Xeg6b2ywD2ypYuxYjvTvQ=';

function StrContains(const Hay, Needle: string): Boolean;
var
  I, J: Int;
  Found: Boolean;
begin
  if Length(Needle) = 0 then
  begin
    Result := True;
    Exit;
  end;
  I := 0;
  while I + Length(Needle) <= Length(Hay) do
  begin
    Found := True;
    J := 0;
    while J < Length(Needle) do
    begin
      if Byte(Hay[I + J]) <> Byte(Needle[J]) then
      begin
        Found := False;
        Break;
      end;
      J := J + 1;
    end;
    if Found then
    begin
      Result := True;
      Exit;
    end;
    I := I + 1;
  end;
  Result := False;
end;

procedure TAuthTests.TestRfc7677Hi;
var
  Salted: string;
begin
  { Hi has no published vector in RFC 7677; this expectation is the
    agreement of three independent computations: this driver, a direct
    RFC-pseudocode reimplementation in Python, and hashlib.pbkdf2_hmac.
    The RFC client-proof/server-signature vectors below then validate the
    whole chain end to end. }
  Salted := PgsqlScramHi('pencil', Base64Decode('W22ZaJ0SNY7soEsUEjb6gQ=='),
    4096);
  try
    AssertEquals('rfc salted password',
      'xKSVEDI6tPlSysH6mUQZOeeOp01r6B3fcJbodRPcYV0=',
      Base64Encode(Salted));
  finally
    PgsqlWipe(Salted);
  end;
end;

procedure TAuthTests.TestRfc7677ProofAndSignature;
var
  Salted, Proof, Sig: string;
begin
  Salted := PgsqlScramHi('pencil', Base64Decode('W22ZaJ0SNY7soEsUEjb6gQ=='),
    4096);
  try
    Proof := PgsqlScramClientProof(Salted, RfcAuthMessage);
    try
      AssertEquals('rfc client proof',
        'dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=',
        Base64Encode(Proof));
    finally
      PgsqlWipe(Proof);
    end;
    Sig := PgsqlScramServerSignature(Salted, RfcAuthMessage);
    try
      AssertEquals('rfc server signature',
        '6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=',
        Base64Encode(Sig));
    finally
      PgsqlWipe(Sig);
    end;
  finally
    PgsqlWipe(Salted);
  end;
end;

procedure TAuthTests.TestClientFirstMessage;
var
  C: TPgsqlScramClient;
begin
  C := TPgsqlScramClient.Create('pencil', FixedClientNonce);
  try
    AssertEquals('gs2 header', 'n,,n=,r=' + FixedClientNonce,
      C.ClientFirstMessage());
    AssertEquals('bare', 'n=,r=' + FixedClientNonce, C.ClientFirstBare());
    AssertEquals('not done', False, C.Authenticated());
  finally
    C.Free();
  end;
end;

procedure TAuthTests.TestClassTranscript;
var
  C: TPgsqlScramClient;
  Final: string;
begin
  C := TPgsqlScramClient.Create('pencil', FixedClientNonce);
  try
    AssertEquals('client first', 'n,,n=,r=' + FixedClientNonce,
      C.ClientFirstMessage());
    Final := C.HandleServerFirst(FixedServerFirst);
    AssertEquals('client final', FixedClientFinal, Final);
    AssertEquals('auth message spans both',
      'n=,r=' + FixedClientNonce + ',' + FixedServerFirst +
      ',c=biws,r=fyko+d2lbbFgON9rv9qkxdawL3rfcNHYJY1ZVvWVs7j',
      C.AuthMessage);
    AssertEquals('not done yet', False, C.Authenticated());
    C.HandleServerFinal(FixedServerFinal);
    AssertEquals('done', True, C.Authenticated());
  finally
    C.Free();
  end;
end;

procedure TAuthTests.TestWrongServerSignature;
var
  C: TPgsqlScramClient;
begin
  C := TPgsqlScramClient.Create('pencil', FixedClientNonce);
  try
    C.HandleServerFirst(FixedServerFirst);
    AssertRaises('tampered verifier', 'EPgsqlAuthError',
      procedure
      begin
        { Tamper a payload bit ('v' -> 'w' in the last group): flipping
          only the low pad bits of the final quantum (e.g. 'Q' -> 'R')
          decodes to identical bytes and still verifies, so the tamper
          must touch a payload bit. }
        C.HandleServerFinal('v=lesh8p10+cfmwlmeEp7Yz1Xeg6b2ywD2ypYuxYjvTwQ=');
      end);
    AssertEquals('still not done', False, C.Authenticated());
    AssertRaises('truncated final', 'EPgsqlAuthError',
      procedure
      begin
        C.HandleServerFinal('v=lesh8');
      end);
    AssertRaises('trailing garbage', 'EPgsqlAuthError',
      procedure
      begin
        C.HandleServerFinal(FixedServerFinal + ',x=y');
      end);
  finally
    C.Free();
  end;
end;

procedure TAuthTests.TestNonceMismatch;
var
  C: TPgsqlScramClient;
begin
  C := TPgsqlScramClient.Create('pencil', FixedClientNonce);
  try
    AssertRaises('foreign nonce', 'EPgsqlAuthError',
      procedure
      begin
        C.HandleServerFirst('r=completely-different,s=QSXCR+Q6sek8bf92,' +
          'i=4096');
      end);
  finally
    C.Free();
  end;
  C := TPgsqlScramClient.Create('pencil', FixedClientNonce);
  try
    AssertRaises('prefix only', 'EPgsqlAuthError',
      procedure
      begin
        C.HandleServerFirst('r=' + FixedClientNonce +
          ',s=QSXCR+Q6sek8bf92,i=4096');
      end);
  finally
    C.Free();
  end;
end;

procedure TAuthTests.TestMalformedServerFirst;
var
  C: TPgsqlScramClient;
begin
  C := TPgsqlScramClient.Create('pencil', FixedClientNonce);
  try
    AssertRaises('no nonce', 'EPgsqlAuthError',
      procedure
      begin
        C.HandleServerFirst('s=QSXCR+Q6sek8bf92,i=4096');
      end);
    AssertRaises('no salt', 'EPgsqlAuthError',
      procedure
      begin
        C.HandleServerFirst('r=' + FixedClientNonce + 'x,i=4096');
      end);
    AssertRaises('no iterations', 'EPgsqlAuthError',
      procedure
      begin
        C.HandleServerFirst('r=' + FixedClientNonce +
          'x,s=QSXCR+Q6sek8bf92');
      end);
    AssertRaises('bad salt', 'EPgsqlAuthError',
      procedure
      begin
        C.HandleServerFirst('r=' + FixedClientNonce +
          'x,s=!!!,i=4096');
      end);
    AssertRaises('server extension', 'EPgsqlAuthError',
      procedure
      begin
        C.HandleServerFirst(FixedServerFirst + ',m=must-understand');
      end);
  finally
    C.Free();
  end;
end;

procedure TAuthTests.TestIterationBounds;
var
  C: TPgsqlScramClient;
begin
  C := TPgsqlScramClient.Create('pencil', FixedClientNonce);
  try
    AssertRaises('zero iterations', 'EPgsqlAuthError',
      procedure
      begin
        C.HandleServerFirst('r=' + FixedClientNonce +
          'x,s=QSXCR+Q6sek8bf92,i=0');
      end);
    AssertRaises('huge iterations', 'EPgsqlAuthError',
      procedure
      begin
        C.HandleServerFirst('r=' + FixedClientNonce +
          'x,s=QSXCR+Q6sek8bf92,i=1000001');
      end);
    AssertRaises('non-numeric iterations', 'EPgsqlAuthError',
      procedure
      begin
        C.HandleServerFirst('r=' + FixedClientNonce +
          'x,s=QSXCR+Q6sek8bf92,i=lots');
      end);
  finally
    C.Free();
  end;
  AssertRaises('hi zero', 'EPgsqlAuthError',
    procedure
    var
      S: string;
    begin
      S := PgsqlScramHi('pencil', 'salt', 0);
      PgsqlWipe(S);
    end);
end;

procedure TAuthTests.TestMechanismSelection;
begin
  AssertEquals('plain selected', PgsqlScramMechanism,
    PgsqlSelectScramMechanism(PgsqlScramMechanism + #0, False));
  AssertEquals('order free', PgsqlScramMechanism,
    PgsqlSelectScramMechanism('PLAIN' + #0 + PgsqlScramMechanism + #0,
      False));
  AssertRaises('plus only', 'EPgsqlAuthError',
    procedure
    var
      S: string;
    begin
      S := PgsqlSelectScramMechanism(PgsqlScramPlusMechanism + #0, False);
    end);
  AssertRaises('unknown only', 'EPgsqlAuthError',
    procedure
    var
      S: string;
    begin
      S := PgsqlSelectScramMechanism('SCRAM-SHA-1' + #0, False);
    end);
  AssertRaises('truncated list', 'EPgsqlAuthError',
    procedure
    var
      S: string;
    begin
      S := PgsqlSelectScramMechanism(PgsqlScramMechanism, False);
    end);
  AssertRaises('binding required refuses downgrade', 'EPgsqlAuthError',
    procedure
    var
      S: string;
    begin
      S := PgsqlSelectScramMechanism(PgsqlScramMechanism + #0, True);
    end);
end;

procedure TAuthTests.TestAuthMethodCodes;
begin
  AssertEquals('ok', Ord(amOk), Ord(PgsqlAuthMethodForCode(0)));
  AssertEquals('sasl', Ord(amSCRAMSHA256), Ord(PgsqlAuthMethodForCode(10)));
  AssertRaises('cleartext refused', 'EPgsqlAuthError',
    procedure
    begin
      PgsqlAuthMethodForCode(3);
    end);
  AssertRaises('md5 refused', 'EPgsqlAuthError',
    procedure
    begin
      PgsqlAuthMethodForCode(5);
    end);
  AssertRaises('unknown code refused', 'EPgsqlAuthError',
    procedure
    begin
      PgsqlAuthMethodForCode(99);
    end);
end;

procedure TAuthTests.TestChannelBindingPolicy;
var
  B: TPgsqlChannelBinding;
begin
  B := PgsqlNoChannelBinding();
  AssertEquals('no binding unverified', False, B.Verified);
  AssertRaises('required binding fails', 'EPgsqlAuthError',
    procedure
    begin
      PgsqlCheckChannelBinding(True, B);
    end);
  B.Verified := True;
  B.Mechanism := 'tls-unique';
  B.Data := 'bytes';
  PgsqlCheckChannelBinding(True, B);
  PgsqlCheckChannelBinding(False, PgsqlNoChannelBinding());
end;

procedure TAuthTests.TestPasswordNeverLeaks;
var
  C: TPgsqlScramClient;
  Leaked, Raised: Boolean;
begin
  C := TPgsqlScramClient.Create('s3cr3t-pw-XYZ', FixedClientNonce);
  try
    C.HandleServerFirst(FixedServerFirst);
    Leaked := False;
    Raised := False;
    try
      C.HandleServerFinal('vAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=');
    except
      on E: EPgsqlAuthError do
      begin
        Raised := True;
        Leaked := StrContains(E.Message, 's3cr3t-pw-XYZ');
      end;
    end;
    AssertEquals('mismatch raised', True, Raised);
    AssertEquals('secret absent from error', False, Leaked);
  finally
    C.Free();
  end;
  AssertRaises('empty password rejected', 'EPgsqlAuthError',
    procedure
    var
      S: string;
    begin
      S := PgsqlPreparePassword('');
    end);
end;

procedure TAuthTests.TestNonAsciiPasswordRejected;
var
  S, P: string;
  Raised, Leaked, MentionsPrep: Boolean;
begin
  { Pure-ASCII passwords still pass through unchanged (UTF-8 caveat). }
  S := PgsqlPreparePassword('pencil');
  AssertEquals('ascii passthrough', 'pencil', S);
  { A single non-ASCII byte fails closed with an explicit SASLprep error
    that never echoes the password. }
  P := 'p' + Chr(195) + Chr(164) + 'ssword';
  Raised := False;
  Leaked := False;
  MentionsPrep := False;
  try
    S := PgsqlPreparePassword(P);
  except
    on E: EPgsqlAuthError do
    begin
      Raised := True;
      Leaked := StrContains(E.Message, P);
      MentionsPrep := StrContains(E.Message, 'SASLprep');
    end;
  end;
  AssertEquals('non-ascii rejected', True, Raised);
  AssertEquals('secret absent from error', False, Leaked);
  AssertEquals('names SASLprep', True, MentionsPrep);
  { Boundary: byte 127 passes, byte 128 fails. }
  S := PgsqlPreparePassword('a' + Chr(127));
  AssertEquals('del passthrough', 'a' + Chr(127), S);
  AssertRaises('byte 128 rejected', 'EPgsqlAuthError',
    procedure
    var
      T: string;
    begin
      T := PgsqlPreparePassword('a' + Chr(128));
    end);
  { The client constructor enforces the same gate (no bypass path). }
  AssertRaises('client rejects non-ascii', 'EPgsqlAuthError',
    procedure
    var
      C: TPgsqlScramClient;
    begin
      C := TPgsqlScramClient.Create('p' + Chr(195) + Chr(164) + 'ssword', '');
    end);
end;

procedure TAuthTests.TestRandomNonce;
var
  A, B: TPgsqlScramClient;
begin
  A := TPgsqlScramClient.Create('pencil', '');
  B := TPgsqlScramClient.Create('pencil', '');
  try
    AssertEquals('nonce differs', False,
      A.ClientFirstMessage() = B.ClientFirstMessage());
    AssertEquals('prefix', True,
      StrContains(A.ClientFirstMessage(), 'n,,n=,r='));
    { 18 random bytes -> 24 Base64 chars; 'n,,n=,r=' is 8 chars. }
    AssertEquals('full length', 32, Length(A.ClientFirstMessage()));
  finally
    A.Free();
    B.Free();
  end;
end;

procedure TAuthTests.TestWipe;
var
  S: string;
begin
  S := 's3cr3t';
  PgsqlWipe(S);
  AssertEquals('wiped', '', S);
end;

procedure TAuthTests.TestSaslInitialResponseFrame;
var
  R: TPgsqlReader;
  Frame, Mech: string;
  Tag: Byte;
  HasInit: Int;
  Init: string;
begin
  Frame := PgsqlBuildSaslInitialResponse(PgsqlScramMechanism,
    'n,,n=,r=abc', True);
  R := TPgsqlReader.Create();
  try
    R.Feed(Frame);
    if not R.TryReadByte(Tag) then Fail('tag');
    AssertEquals('p tag', 112, Int32(Tag));
    if not R.TryReadInt32BE(HasInit) then Fail('len word');
    if not R.TryReadCString(Mech) then Fail('mechanism');
    AssertEquals('mechanism', PgsqlScramMechanism, Mech);
    if not R.TryReadInt32BE(HasInit) then Fail('init len');
    AssertEquals('init length', 11, HasInit);
    if not R.TryReadBytes(11, Init) then Fail('init');
    AssertEquals('client first', 'n,,n=,r=abc', Init);
    AssertEquals('drained', True, R.AtEnd());
  finally
    R.Free();
  end;
  Frame := PgsqlBuildSaslInitialResponse(PgsqlScramMechanism, '', False);
  R := TPgsqlReader.Create();
  try
    R.Feed(Frame);
    if not R.TryReadByte(Tag) then Fail('tag2');
    AssertEquals('p tag', 112, Int32(Tag));
    if not R.TryReadInt32BE(HasInit) then Fail('len word2');
    if not R.TryReadCString(Mech) then Fail('mech2');
    AssertEquals('mechanism2', PgsqlScramMechanism, Mech);
    if not R.TryReadInt32BE(HasInit) then Fail('len2');
    AssertEquals('no initial is -1', -1, HasInit);
    AssertEquals('drained2', True, R.AtEnd());
  finally
    R.Free();
  end;
end;

initialization
  RegisterTest(TAuthTests);

end.
