{ PostgreSQL wire driver — G5 scalar codec tests (Pgsql.Codecs.Scalar).

  Known binary payloads (negative integers, empty vs NULL, UTF-8,
  UUID goldens), invalid lengths, out-of-range conversions and an
  unsupported type. Bound values are compared against SQL literals and
  server-generated values are decoded independently (hand-derived
  goldens, plus a COPY-binary live check in the operator runbook). }

unit Pgsql.Test.CodecsScalar;

interface

uses
  SysUtils, StrUtils,
  blaise.testing,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Oids,
  Pgsql.Proto.Results, Pgsql.Proto.Wire,
  Pgsql.Codecs.Scalar;

type
  TScalarCodecTests = class(TTestCase)
  published
    procedure TestBoolGolden;
    procedure TestBoolBadValue;
    procedure TestInt2Golden;
    procedure TestInt2Range;
    procedure TestInt4Golden;
    procedure TestInt4Range;
    procedure TestInt8Golden;
    procedure TestUInt64Range;
    procedure TestUInt64ToDecimal;
    procedure TestFloat4Golden;
    procedure TestFloat8Golden;
    procedure TestTextUtf8;
    procedure TestUtf8Validity;
    procedure TestByteaBinary;
    procedure TestUuidGolden;
    procedure TestUuidBad;
    procedure TestUnknownPreserved;
    procedure TestRegistry;
    procedure TestBindAgreement;
    procedure TestExpectedBinaryLength;
    procedure TestStreamingRoundTrip;
    procedure TestStreamingTruncated;
    procedure TestLiteralAgreement;
  end;

implementation

{ Small independent golden builders (raw bytes, no codec under test). }

function B1(A: Byte): string;
var
  SB: TStringBuilder;
begin
  SB := TStringBuilder.Create();
  try
    SB.AppendByte(A);
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

function B2(A, B: Byte): string;
var
  SB: TStringBuilder;
begin
  SB := TStringBuilder.Create();
  try
    SB.AppendByte(A);
    SB.AppendByte(B);
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

function B4(A, B, C, D: Byte): string;
var
  SB: TStringBuilder;
begin
  SB := TStringBuilder.Create();
  try
    SB.AppendByte(A);
    SB.AppendByte(B);
    SB.AppendByte(C);
    SB.AppendByte(D);
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

function B8(A, B, C, D, E, F, G, H: Byte): string;
var
  SB: TStringBuilder;
begin
  SB := TStringBuilder.Create();
  try
    SB.AppendByte(A);
    SB.AppendByte(B);
    SB.AppendByte(C);
    SB.AppendByte(D);
    SB.AppendByte(E);
    SB.AppendByte(F);
    SB.AppendByte(G);
    SB.AppendByte(H);
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

procedure TScalarCodecTests.TestBoolGolden;
begin
  AssertEquals('true byte', B1(1), PgsqlEncodeBool(True));
  AssertEquals('false byte', B1(0), PgsqlEncodeBool(False));
  AssertEquals('decode true', True, PgsqlDecodeBool(B1(1)));
  AssertEquals('decode false', False, PgsqlDecodeBool(B1(0)));
end;

procedure TScalarCodecTests.TestBoolBadValue;
begin
  AssertRaises('bad value byte', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeBool(B1(2));
    end);
  AssertRaises('bad length', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeBool('');
    end);
end;

procedure TScalarCodecTests.TestInt2Golden;
begin
  AssertEquals('neg one', B2(255, 255), PgsqlEncodeInt2(-1));
  AssertEquals('max', B2(127, 255), PgsqlEncodeInt2(32767));
  AssertEquals('min', B2(128, 0), PgsqlEncodeInt2(-32768));
  AssertEquals('decode max', Int64(32767), PgsqlDecodeInt2(B2(127, 255)));
  AssertEquals('decode min', Int64(-32768), PgsqlDecodeInt2(B2(128, 0)));
  AssertEquals('decode neg one', Int64(-1), PgsqlDecodeInt2(B2(255, 255)));
end;

procedure TScalarCodecTests.TestInt2Range;
begin
  AssertRaises('over max', 'EPgsqlRangeError',
    procedure
    begin
      PgsqlEncodeInt2(32768);
    end);
  AssertRaises('under min', 'EPgsqlRangeError',
    procedure
    begin
      PgsqlEncodeInt2(-32769);
    end);
  AssertRaises('short', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeInt2(B1(5));
    end);
end;

procedure TScalarCodecTests.TestInt4Golden;
begin
  AssertEquals('one', B4(0, 0, 0, 1), PgsqlEncodeInt4(1));
  AssertEquals('neg one', B4(255, 255, 255, 255), PgsqlEncodeInt4(-1));
  AssertEquals('max', B4(127, 255, 255, 255),
    PgsqlEncodeInt4(2147483647));
  AssertEquals('min', B4(128, 0, 0, 0), PgsqlEncodeInt4(-2147483648));
  AssertEquals('decode max', Int64(2147483647),
    PgsqlDecodeInt4(B4(127, 255, 255, 255)));
  AssertEquals('decode min', Int64(-2147483648),
    PgsqlDecodeInt4(B4(128, 0, 0, 0)));
end;

procedure TScalarCodecTests.TestInt4Range;
begin
  AssertRaises('over max', 'EPgsqlRangeError',
    procedure
    begin
      PgsqlEncodeInt4(2147483648);
    end);
  AssertRaises('under min', 'EPgsqlRangeError',
    procedure
    begin
      PgsqlEncodeInt4(-2147483649);
    end);
  AssertRaises('short', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeInt4(B2(0, 1));
    end);
end;

procedure TScalarCodecTests.TestInt8Golden;
var
  MinI8: Int64;
begin
  MinI8 := -9223372036854775807 - 1;
  AssertEquals('neg one', B8(255, 255, 255, 255, 255, 255, 255, 255),
    PgsqlEncodeInt8(-1));
  AssertEquals('one', B8(0, 0, 0, 0, 0, 0, 0, 1), PgsqlEncodeInt8(1));
  AssertEquals('max', B8(127, 255, 255, 255, 255, 255, 255, 255),
    PgsqlEncodeInt8(9223372036854775807));
  AssertEquals('min', B8(128, 0, 0, 0, 0, 0, 0, 0), PgsqlEncodeInt8(MinI8));
  AssertEquals('decode max', Int64(9223372036854775807),
    PgsqlDecodeInt8(B8(127, 255, 255, 255, 255, 255, 255, 255)));
  AssertEquals('decode min', MinI8,
    PgsqlDecodeInt8(B8(128, 0, 0, 0, 0, 0, 0, 0)));
  AssertRaises('short', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeInt8(B4(0, 0, 0, 1));
    end);
end;

procedure TScalarCodecTests.TestUInt64Range;
var
  Big: UInt64;
begin
  AssertEquals('fits int8', PgsqlEncodeInt8(9223372036854775807),
    PgsqlEncodeUInt64(UInt64(9223372036854775807)));
  Big := UInt64(9223372036854775807) + UInt64(1);
  AssertRaises('beyond int8', 'EPgsqlRangeError',
    procedure
    begin
      PgsqlEncodeUInt64(Big);
    end);
end;

procedure TScalarCodecTests.TestUInt64ToDecimal;
var
  MaxU64: UInt64;
begin
  AssertEquals('zero', '0', PgsqlUInt64ToDecimal(UInt64(0)));
  AssertEquals('small', '42', PgsqlUInt64ToDecimal(UInt64(42)));
  AssertEquals('int64 max', '9223372036854775807',
    PgsqlUInt64ToDecimal(UInt64(9223372036854775807)));
  MaxU64 := UInt64(9223372036854775807) * UInt64(2) + UInt64(1);
  AssertEquals('uint64 max', '18446744073709551615',
    PgsqlUInt64ToDecimal(MaxU64));
end;

procedure TScalarCodecTests.TestFloat4Golden;
var
  F: Float32;
begin
  F := Float32(1.5);
  AssertEquals('1.5 bits', B4(63, 192, 0, 0), PgsqlEncodeFloat4(F));
  AssertEquals('round trip', B4(63, 192, 0, 0),
    PgsqlEncodeFloat4(PgsqlDecodeFloat4(B4(63, 192, 0, 0))));
  F := Float32(0.0);
  AssertEquals('pos zero', B4(0, 0, 0, 0), PgsqlEncodeFloat4(F));
  AssertEquals('neg zero kept', B4(128, 0, 0, 0),
    PgsqlEncodeFloat4(PgsqlDecodeFloat4(B4(128, 0, 0, 0))));
  AssertEquals('inf kept', B4(127, 128, 0, 0),
    PgsqlEncodeFloat4(PgsqlDecodeFloat4(B4(127, 128, 0, 0))));
  AssertRaises('short', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeFloat4(B2(63, 192));
    end);
end;

procedure TScalarCodecTests.TestFloat8Golden;
begin
  AssertEquals('1.5 bits', B8(63, 248, 0, 0, 0, 0, 0, 0),
    PgsqlEncodeFloat8(1.5));
  AssertEquals('neg 2.5 bits', B8(192, 4, 0, 0, 0, 0, 0, 0),
    PgsqlEncodeFloat8(-2.5));
  AssertEquals('round trip', B8(192, 4, 0, 0, 0, 0, 0, 0),
    PgsqlEncodeFloat8(PgsqlDecodeFloat8(B8(192, 4, 0, 0, 0, 0, 0, 0))));
  AssertRaises('short', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeFloat8(B4(63, 248, 0, 0));
    end);
end;

procedure TScalarCodecTests.TestTextUtf8;
var
  SB: TStringBuilder;
  Multi: string;
begin
  AssertEquals('ascii', 'hello', PgsqlEncodeText('hello'));
  AssertEquals('decode ascii', 'hello', PgsqlDecodeText('hello'));
  AssertEquals('empty present', '', PgsqlDecodeText(''));
  { 'h' + U+00E9 (C3 A9) + 'llo': multi-byte UTF-8 survives both ways. }
  SB := TStringBuilder.Create();
  try
    SB.Append('h');
    SB.AppendByte(195);
    SB.AppendByte(169);
    SB.Append('llo');
    Multi := SB.ToString();
  finally
    SB.Free();
  end;
  AssertEquals('multibyte round trip', Multi, PgsqlDecodeText(
    PgsqlEncodeText(Multi)));
end;

procedure TScalarCodecTests.TestUtf8Validity;
begin
  AssertEquals('ascii valid', True, PgsqlIsValidUtf8('abc'));
  AssertEquals('empty valid', True, PgsqlIsValidUtf8(''));
  AssertEquals('lone continuation', False, PgsqlIsValidUtf8(B1(128)));
  AssertEquals('lone starter', False, PgsqlIsValidUtf8(B1(194)));
  AssertEquals('truncated 2-byte', False,
    PgsqlIsValidUtf8(B1(195)));
  AssertEquals('overlong', False, PgsqlIsValidUtf8(B2(192, 175)));
  AssertEquals('surrogate', False,
    PgsqlIsValidUtf8(B2(237, 160) + B1(128)));
  AssertEquals('beyond max', False,
    PgsqlIsValidUtf8(B4(244, 144, 128, 128)));
  AssertEquals('valid 2-byte', True,
    PgsqlIsValidUtf8(B2(195, 169)));
  AssertEquals('valid 4-byte', True,
    PgsqlIsValidUtf8(B4(240, 159, 152, 128)));
  AssertRaises('bind rejects bad utf8', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeText(B1(128));
    end);
end;

procedure TScalarCodecTests.TestByteaBinary;
var
  Raw: string;
begin
  Raw := 'a' + B1(0) + 'b' + B1(255);
  AssertEquals('binary round trip', Raw, PgsqlDecodeBytea(
    PgsqlEncodeBytea(Raw)));
  AssertEquals('empty round trip', '', PgsqlDecodeBytea(PgsqlEncodeBytea('')));
end;

procedure TScalarCodecTests.TestUuidGolden;
var
  SB: TStringBuilder;
  Raw: string;
begin
  SB := TStringBuilder.Create();
  try
    SB.AppendByte(63);
    SB.AppendByte(37);
    SB.AppendByte(4);
    SB.AppendByte(224);
    SB.AppendByte(79);
    SB.AppendByte(137);
    SB.AppendByte(65);
    SB.AppendByte(211);
    SB.AppendByte(154);
    SB.AppendByte(12);
    SB.AppendByte(3);
    SB.AppendByte(5);
    SB.AppendByte(232);
    SB.AppendByte(44);
    SB.AppendByte(51);
    SB.AppendByte(1);
    Raw := SB.ToString();
  finally
    SB.Free();
  end;
  AssertEquals('encode golden', Raw, PgsqlEncodeUuidText(
    '3f2504e0-4f89-41d3-9a0c-0305e82c3301'));
  AssertEquals('uppercase accepted', Raw, PgsqlEncodeUuidText(
    '3F2504E0-4F89-41D3-9A0C-0305E82C3301'));
  AssertEquals('decode golden', '3f2504e0-4f89-41d3-9a0c-0305e82c3301',
    PgsqlDecodeUuidText(Raw));
end;

procedure TScalarCodecTests.TestUuidBad;
begin
  AssertRaises('short text', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeUuidText('xyz');
    end);
  AssertRaises('bad dashes', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeUuidText('3f2504e04f8941d39a0c0305e82c3301----');
    end);
  AssertRaises('bad hex', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeUuidText('gf2504e0-4f89-41d3-9a0c-0305e82c3301');
    end);
  AssertRaises('short bytes', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeUuidText(B4(1, 2, 3, 4));
    end);
end;

procedure TScalarCodecTests.TestUnknownPreserved;
var
  U: TPgsqlUnknownValue;
begin
  U := PgsqlPreserveUnknown(99999, 1, 'raw');
  AssertEquals('oid', 99999, U.Oid);
  AssertEquals('format', 1, U.Format);
  AssertEquals('data', 'raw', U.Data);
  AssertEquals('describe', 'unknown oid=99999 format=1 bytes=3',
    PgsqlUnknownDescribe(U));
  AssertRaises('no conversion', 'EPgsqlUnsupportedConversion',
    procedure
    begin
      PgsqlRaiseUnsupportedConversion(99999, 'int4');
    end);
  AssertRaises('bad format', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlPreserveUnknown(99999, 2, 'raw');
    end);
end;

procedure TScalarCodecTests.TestRegistry;
var
  Reg: TPgsqlCodecRegistry;
  Found: IPgsqlCodec;
begin
  Reg := TPgsqlCodecRegistry.Create();
  try
    PgsqlRegisterScalarCodecs(Reg);
    AssertEquals('ten codecs', 10, Reg.Count);
    Found := Reg.Find(PgsqlOidInt4, fmtBinary);
    AssertEquals('int4 found', True, Found <> nil);
    AssertEquals('int4 name', 'int4', Found.TypeName());
    Found := Reg.Find(PgsqlOidText, fmtText);
    AssertEquals('text format not binary', True, Found = nil);
    Found := Reg.Find(99999, fmtBinary);
    AssertEquals('unknown missing', True, Found = nil);
  finally
    Reg.Free();
  end;
end;

procedure TScalarCodecTests.TestBindAgreement;
var
  Cols: TPgsqlRowColumns;
  Formats: TPgsqlFormatCodes;
begin
  SetLength(Cols, 2);
  Cols[0].Name := 'a';
  Cols[0].TypeOid := PgsqlOidInt4;
  Cols[0].Format := 1;
  Cols[1].Name := 'b';
  Cols[1].TypeOid := 99999;
  Cols[1].Format := 0;
  Formats := PgsqlScalarBindFormats([PgsqlOidInt4, 99999]);
  AssertEquals('int4 binary', 1, Formats[0]);
  AssertEquals('unknown text', 0, Formats[1]);
  AssertNotRaises('agreement ok',
    procedure
    begin
      PgsqlCheckBindAgreement(Cols, Formats);
    end);
  AssertRaises('count mismatch', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlCheckBindAgreement(Cols, [1]);
    end);
  AssertRaises('scalar needs binary', 'EPgsqlCodecError',
    procedure
    var
      F: TPgsqlFormatCodes;
    begin
      SetLength(F, 2);
      F[0] := 0;
      F[1] := 0;
      PgsqlCheckBindAgreement(Cols, F);
    end);
end;

procedure TScalarCodecTests.TestExpectedBinaryLength;
begin
  AssertEquals('bool', 1, PgsqlExpectedBinaryLength(PgsqlOidBool));
  AssertEquals('int2', 2, PgsqlExpectedBinaryLength(PgsqlOidInt2));
  AssertEquals('int4', 4, PgsqlExpectedBinaryLength(PgsqlOidInt4));
  AssertEquals('float8', 8, PgsqlExpectedBinaryLength(PgsqlOidFloat8));
  AssertEquals('uuid', 16, PgsqlExpectedBinaryLength(PgsqlOidUuid));
  AssertEquals('text variable', -1, PgsqlExpectedBinaryLength(PgsqlOidText));
  AssertEquals('unknown', -2, PgsqlExpectedBinaryLength(99999));
end;

procedure TScalarCodecTests.TestStreamingRoundTrip;
var
  Payload, Field, Back: string;
begin
  Payload := 'a' + DupeString('ab', 99999) + 'c';
  Field := PgsqlStreamEncodeChunks(['a', DupeString('ab', 99999), 'c']);
  Back := PgsqlStreamDecodeField(Field, 8192);
  AssertEquals('length', Length(Payload), Length(Back));
  AssertEquals('bytes', Payload, Back);
  Field := PgsqlStreamEncodeChunks(['hello']);
  AssertEquals('small', 'hello', PgsqlStreamDecodeField(Field, 2));
end;

procedure TScalarCodecTests.TestStreamingTruncated;
var
  W: TPgsqlWriter;
  Short: string;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(10);
    W.WriteBytes('abc');
    Short := W.ToBytes();
  finally
    W.Free();
  end;
  AssertRaises('truncated body', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlStreamDecodeField(Short, 4);
    end);
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(-1);
    Short := W.ToBytes();
  finally
    W.Free();
  end;
  AssertRaises('null rejected', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlStreamDecodeField(Short, 4);
    end);
end;

procedure TScalarCodecTests.TestLiteralAgreement;
begin
  { Bound binary values agree with their SQL literal text forms. }
  AssertEquals('int literal', StrToInt64Def('-1', 0),
    PgsqlDecodeInt2(B2(255, 255)));
  AssertEquals('int4 literal', StrToInt64Def('42', 0),
    PgsqlDecodeInt4(PgsqlEncodeInt4(42)));
  AssertEquals('int8 literal', StrToInt64Def('-9223372036854775807', 0) - 1,
    PgsqlDecodeInt8(PgsqlEncodeInt8(
      StrToInt64Def('-9223372036854775807', 0) - 1)));
  AssertEquals('bool literal', True, PgsqlDecodeBool(B1(1)));
  AssertEquals('text literal', '42', PgsqlDecodeText(PgsqlEncodeText('42')));
end;

initialization
  RegisterTest(TScalarCodecTests);

end.
