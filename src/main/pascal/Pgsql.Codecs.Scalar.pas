{ PostgreSQL wire driver — OID-dispatched binary scalar codecs.

  Binary encode/decode for Boolean, int2/int4/int8, float4/float8, UTF-8
  text/varchar, bytea and UUID, dispatched by type OID. UInt64 values beyond
  int8 map to the exact-numeric path (rich codec) or raise an explicit range
  error — never a silent wrap. Unknown OID/format pairs are preserved as
  bounded raw payloads with unsupported-conversion behavior. Bytea and UTF-8
  text travel as length-known snapshots: large values stream through the
  protocol incremental field primitives (TPgsqlChunkedField / TPgsqlReader) and
  land in bounded payload storage. Bind counts, format codes and decoded
  lengths must agree (PgsqlCheckBindAgreement). Every decoder raises
  EPgsqlCodecError on truncation or impossible lengths — never a partial value.

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Codecs.Scalar;

interface

uses
  SysUtils, StrUtils,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Oids,
  Pgsql.Proto.Results, Pgsql.Proto.Wire;

type
  { Codec failure: truncation, impossible length, malformed payload. }
  EPgsqlCodecError = class(EPgsqlError);

  { Value outside the target wire range (int2/int4 overflow, UInt64 beyond
    int8, sub-microsecond or overflowing temporal binds in G6). The message
    names the supported alternative. }
  EPgsqlRangeError = class(EPgsqlCodecError);

  { A preserved unknown value was asked to convert to a native value. }
  EPgsqlUnsupportedConversion = class(EPgsqlCodecError);

const
  PgsqlMaxInt2 = 32767;
  PgsqlMinInt2 = -32768;
  PgsqlMaxInt4 = 2147483647;
  PgsqlMinInt4 = -2147483648;

type
  { One preserved unknown-type value: OID + format + bounded raw bytes.
    The driver never converts these — G8 passes them through and any
    conversion attempt raises EPgsqlUnsupportedConversion. }
  TPgsqlUnknownValue = record
    Oid: Int;
    Format: Int;
    Data: string;
  end;

  { One OID's binary codec registration (G0 registry shape). }
  TPgsqlScalarCodec = class(TObject, IPgsqlCodec)
  private
    FOid: Int;
    FName: string;
  public
    constructor Create(AOid: Int; const AName: string);
    function Oid: Int;
    function Format: TPgsqlFormat;
    function TypeName: string;
  end;

  TPgsqlFormatCodes = array of Int;

{ --- Boolean --- }

function PgsqlEncodeBool(AValue: Boolean): string;
function PgsqlDecodeBool(const AData: string): Boolean;

{ --- Integers (big-endian two's complement, exact lengths) --- }

function PgsqlEncodeInt2(AValue: Int64): string;
function PgsqlDecodeInt2(const AData: string): Int64;
function PgsqlEncodeInt4(AValue: Int64): string;
function PgsqlDecodeInt4(const AData: string): Int64;
function PgsqlEncodeInt8(AValue: Int64): string;
function PgsqlDecodeInt8(const AData: string): Int64;

{ UInt64 binds as int8 when it fits; beyond int8 raises EPgsqlRangeError
  naming the exact-numeric (G6 NUMERIC) alternative. Use
  PgsqlUInt64ToDecimal for the exact decimal text that path encodes. }
function PgsqlEncodeUInt64(AValue: UInt64): string;
function PgsqlUInt64ToDecimal(AValue: UInt64): string;

{ --- Floats (IEEE-754 big-endian, bit-exact round-trip) --- }

function PgsqlEncodeFloat4(AValue: Float32): string;
function PgsqlDecodeFloat4(const AData: string): Float32;
function PgsqlEncodeFloat8(AValue: Float64): string;
function PgsqlDecodeFloat8(const AData: string): Float64;

{ --- Text / bytea (raw UTF-8 / raw bytes, empty preserved) --- }

function PgsqlEncodeText(const AValue: string): string;
function PgsqlDecodeText(const AData: string): string;
function PgsqlEncodeBytea(const AData: string): string;
function PgsqlDecodeBytea(const AData: string): string;
function PgsqlIsValidUtf8(const S: string): Boolean;

{ --- UUID (16 bytes <-> canonical text) --- }

function PgsqlEncodeUuidText(const AValue: string): string;
function PgsqlDecodeUuidText(const AData: string): string;

{ --- Unknown-type preservation --- }

function PgsqlPreserveUnknown(AOid: Int; AFormat: Int;
  const AData: string): TPgsqlUnknownValue;
function PgsqlUnknownDescribe(const AValue: TPgsqlUnknownValue): string;
procedure PgsqlRaiseUnsupportedConversion(AOid: Int; const ATarget: string);

{ --- Dispatch and Bind agreement --- }

{ True for OIDs this unit binds and decodes in binary. }
function PgsqlIsScalarOid(AOid: Int): Boolean;
{ Binary (1) for supported OIDs, text (0) for unknown passthrough. }
function PgsqlScalarFormatCode(AOid: Int): Int;
function PgsqlScalarBindFormats(const AOids: array of Int): TPgsqlFormatCodes;
{ Expected binary body length for a scalar OID, -1 when variable length
  (text/varchar/bytea), -2 when unknown. }
function PgsqlExpectedBinaryLength(AOid: Int): Int;
{ RowDescription vs Bind agreement: column count matches, and every column
  the driver reads in binary has format code 1. Raises EPgsqlCodecError. }
procedure PgsqlCheckBindAgreement(const ACols: TPgsqlRowColumns;
  const AFormats: array of Int);
{ Register one binary codec per supported OID. }
procedure PgsqlRegisterScalarCodecs(AReg: TPgsqlCodecRegistry);

{ --- Snapshot streaming for large bytea/text --- }

{ Length-prefixed field encoding built incrementally from AChunks through
  TPgsqlChunkedField (cap PgsqlMaxFieldBytes). }
function PgsqlStreamEncodeChunks(const AChunks: array of string): string;
{ Decode a length-prefixed field, feeding AField in AChunkSize pieces
  through an incremental reader into bounded takes. }
function PgsqlStreamDecodeField(const AField: string; AChunkSize: Int): string;

implementation

{ Exact-length guard shared by the fixed-size decoders. }

procedure RequireLength(const AData: string; AExpected: Int; const AWhat: string);
begin
  if Length(AData) <> AExpected then
    raise EPgsqlCodecError.Create('PostgreSQL ' + AWhat +
      ': bad binary length want ' + IntToStr(AExpected) +
      ' got ' + IntToStr(Length(AData)));
end;

procedure RequireRange(AValue, ALo, AHi: Int64; const AWhat, AAlt: string);
begin
  if (AValue < ALo) or (AValue > AHi) then
    raise EPgsqlRangeError.Create('PostgreSQL ' + AWhat +
      ' out of range: ' + AAlt);
end;

{ TPgsqlScalarCodec }

constructor TPgsqlScalarCodec.Create(AOid: Int; const AName: string);
begin
  inherited Create();
  FOid := AOid;
  FName := AName;
end;

function TPgsqlScalarCodec.Oid: Int;
begin
  Result := FOid;
end;

function TPgsqlScalarCodec.Format: TPgsqlFormat;
begin
  Result := fmtBinary;
end;

function TPgsqlScalarCodec.TypeName: string;
begin
  Result := FName;
end;

{ Boolean }

function PgsqlEncodeBool(AValue: Boolean): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    if AValue then
      W.WriteByte(1)
    else
      W.WriteByte(0);
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlDecodeBool(const AData: string): Boolean;
begin
  RequireLength(AData, 1, 'bool');
  if Byte(AData[0]) = 0 then
    Result := False
  else if Byte(AData[0]) = 1 then
    Result := True
  else
    raise EPgsqlCodecError.Create('PostgreSQL bool: bad value byte');
end;

{ Integers }

function PgsqlEncodeInt2(AValue: Int64): string;
var
  W: TPgsqlWriter;
begin
  RequireRange(AValue, PgsqlMinInt2, PgsqlMaxInt2, 'int2',
    'use int4 or int8');
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(Int(AValue));
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlDecodeInt2(const AData: string): Int64;
var
  R: TPgsqlReader;
  V: Int;
begin
  RequireLength(AData, 2, 'int2');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    if not R.TryReadInt16BE(V) then
      raise EPgsqlCodecError.Create('PostgreSQL int2: truncated');
  finally
    R.Free();
  end;
  { Sign-extend the 16-bit two's complement value. }
  if V >= 32768 then
    Result := Int64(V) - 65536
  else
    Result := Int64(V);
end;

function PgsqlEncodeInt4(AValue: Int64): string;
var
  W: TPgsqlWriter;
begin
  RequireRange(AValue, PgsqlMinInt4, PgsqlMaxInt4, 'int4',
    'use int8');
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(Int(AValue));
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlDecodeInt4(const AData: string): Int64;
var
  R: TPgsqlReader;
  V: Int;
begin
  RequireLength(AData, 4, 'int4');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    if not R.TryReadInt32BE(V) then
      raise EPgsqlCodecError.Create('PostgreSQL int4: truncated');
  finally
    R.Free();
  end;
  Result := Int64(V);
end;

function PgsqlEncodeInt8(AValue: Int64): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(Int(AValue shr 32));
    W.WriteInt32BE(Int(AValue and $FFFFFFFF));
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlDecodeInt8(const AData: string): Int64;
var
  R: TPgsqlReader;
  Hi, Lo: Int;
begin
  RequireLength(AData, 8, 'int8');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    if not R.TryReadInt32BE(Hi) then
      raise EPgsqlCodecError.Create('PostgreSQL int8: truncated');
    if not R.TryReadInt32BE(Lo) then
      raise EPgsqlCodecError.Create('PostgreSQL int8: truncated');
  finally
    R.Free();
  end;
  Result := (Int64(Hi) shl 32) or (Int64(Lo) and $FFFFFFFF);
end;

function PgsqlEncodeUInt64(AValue: UInt64): string;
begin
  if AValue > $7FFFFFFFFFFFFFFF then
    raise EPgsqlRangeError.Create('PostgreSQL uint64 ' +
      PgsqlUInt64ToDecimal(AValue) +
      ' exceeds int8; encode as NUMERIC (Pgsql.Codecs.Rich)');
  Result := PgsqlEncodeInt8(Int64(AValue));
end;

function PgsqlUInt64ToDecimal(AValue: UInt64): string;
var
  SB: TStringBuilder;
  V: UInt64;
begin
  { Exact decimal text by repeated division — never a float intermediary. }
  if AValue = 0 then
  begin
    Result := '0';
    Exit;
  end;
  SB := TStringBuilder.Create();
  try
    V := AValue;
    while V > 0 do
    begin
      SB.AppendByte(Byte(48 + Int(V mod 10)));
      V := V div 10;
    end;
    Result := ReverseString(SB.ToString());
  finally
    SB.Free();
  end;
end;

{ Floats }

function Float32Bits(V: Float32): Int32;
var
  P: ^Int32;
begin
  P := Pointer(@V);
  Result := P^;
end;

function BitsToFloat32(Bits: Int32): Float32;
var
  P: ^Float32;
begin
  P := Pointer(@Bits);
  Result := P^;
end;

function Float64Bits(V: Float64): Int64;
var
  P: ^Int64;
begin
  P := Pointer(@V);
  Result := P^;
end;

function BitsToFloat64(Bits: Int64): Float64;
var
  P: ^Float64;
begin
  P := Pointer(@Bits);
  Result := P^;
end;

function PgsqlEncodeFloat4(AValue: Float32): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(Int(Float32Bits(AValue)));
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlDecodeFloat4(const AData: string): Float32;
var
  R: TPgsqlReader;
  V: Int;
  Bits: Int32;
begin
  RequireLength(AData, 4, 'float4');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    if not R.TryReadInt32BE(V) then
      raise EPgsqlCodecError.Create('PostgreSQL float4: truncated');
  finally
    R.Free();
  end;
  Bits := Int32(V);
  Result := BitsToFloat32(Bits);
end;

function PgsqlEncodeFloat8(AValue: Float64): string;
begin
  Result := PgsqlEncodeInt8(Float64Bits(AValue));
end;

function PgsqlDecodeFloat8(const AData: string): Float64;
begin
  Result := BitsToFloat64(PgsqlDecodeInt8(AData));
end;

{ Text / bytea }

function PgsqlEncodeText(const AValue: string): string;
begin
  if not PgsqlIsValidUtf8(AValue) then
    raise EPgsqlCodecError.Create('PostgreSQL text: invalid UTF-8 bind');
  Result := AValue;
end;

function PgsqlDecodeText(const AData: string): string;
begin
  { The server is the source of truth for text; UTF-8 is verified on the
    bind path. Decoding preserves the bytes (including empty). }
  Result := AData;
end;

function PgsqlEncodeBytea(const AData: string): string;
begin
  Result := AData;
end;

function PgsqlDecodeBytea(const AData: string): string;
begin
  Result := AData;
end;

function PgsqlIsValidUtf8(const S: string): Boolean;
var
  I, N, Need: Int;
  B: Byte;
begin
  { Strict UTF-8 well-formedness: no lone continuations, no truncations,
    no overlongs, no surrogates, no beyond-U+10FFFF. }
  I := 0;
  N := Length(S);
  while I < N do
  begin
    B := Byte(S[I]);
    if B < $80 then
    begin
      I := I + 1;
      Continue;
    end;
    if (B >= $C2) and (B <= $DF) then
      Need := 1
    else if (B >= $E0) and (B <= $EF) then
      Need := 2
    else if (B >= $F0) and (B <= $F4) then
      Need := 3
    else
    begin
      Result := False;
      Exit;
    end;
    if I + Need >= N then
    begin
      Result := False;
      Exit;
    end;
    while Need > 0 do
    begin
      I := I + 1;
      B := Byte(S[I]);
      if (B < $80) or (B > $BF) then
      begin
        Result := False;
        Exit;
      end;
      Need := Need - 1;
    end;
    I := I + 1;
  end;
  { Reject overlongs, surrogates and out-of-range code points by decoding
    the sequence starts a second time through the strict length rules:
    E0 must open at A0..BF, ED at 80..9F, F0 at 90..BF, F4 at 80..8F. }
  I := 0;
  while I < N do
  begin
    B := Byte(S[I]);
    if B < $80 then
    begin
      I := I + 1;
      Continue;
    end;
    if B = $E0 then
    begin
      if Byte(S[I + 1]) < $A0 then
      begin
        Result := False;
        Exit;
      end;
    end
    else if B = $ED then
    begin
      if Byte(S[I + 1]) > $9F then
      begin
        Result := False;
        Exit;
      end;
    end
    else if B = $F0 then
    begin
      if Byte(S[I + 1]) < $90 then
      begin
        Result := False;
        Exit;
      end;
    end
    else if B = $F4 then
    begin
      if Byte(S[I + 1]) > $8F then
      begin
        Result := False;
        Exit;
      end;
    end;
    if (B >= $C2) and (B <= $DF) then
      I := I + 2
    else if (B >= $E0) and (B <= $EF) then
      I := I + 3
    else
      I := I + 4;
  end;
  Result := True;
end;

{ UUID }

function HexVal(B: Byte): Int;
begin
  if (B >= 48) and (B <= 57) then
    Result := Int(B) - 48
  else if (B >= 65) and (B <= 70) then
    Result := Int(B) - 55
  else if (B >= 97) and (B <= 102) then
    Result := Int(B) - 87
  else
    Result := -1;
end;

function PgsqlEncodeUuidText(const AValue: string): string;
var
  SB: TStringBuilder;
  I, Hi, Lo: Int;
  B: Byte;
begin
  { Canonical 8-4-4-4-12 hex with dashes (case-insensitive); the 16 raw
    bytes are the binary form. }
  if Length(AValue) <> 36 then
    raise EPgsqlCodecError.Create('PostgreSQL uuid: bad text length');
  if (Byte(AValue[8]) <> 45) or (Byte(AValue[13]) <> 45) or
    (Byte(AValue[18]) <> 45) or (Byte(AValue[23]) <> 45) then
    raise EPgsqlCodecError.Create('PostgreSQL uuid: bad dash positions');
  SB := TStringBuilder.Create();
  try
    I := 0;
    while I < 36 do
    begin
      if Byte(AValue[I]) = 45 then
      begin
        I := I + 1;
        Continue;
      end;
      if I + 1 >= 36 then
        raise EPgsqlCodecError.Create('PostgreSQL uuid: truncated hex');
      Hi := HexVal(Byte(AValue[I]));
      Lo := HexVal(Byte(AValue[I + 1]));
      if (Hi < 0) or (Lo < 0) then
        raise EPgsqlCodecError.Create('PostgreSQL uuid: bad hex digit');
      B := Byte(Hi * 16 + Lo);
      SB.AppendByte(B);
      I := I + 2;
    end;
    Result := SB.ToString();
  finally
    SB.Free();
  end;
  if Length(Result) <> 16 then
    raise EPgsqlCodecError.Create('PostgreSQL uuid: bad byte count');
end;

function PgsqlDecodeUuidText(const AData: string): string;
const
  Digits = '0123456789abcdef';
var
  SB: TStringBuilder;
  I: Int;
begin
  RequireLength(AData, 16, 'uuid');
  SB := TStringBuilder.Create();
  try
    I := 0;
    while I < 16 do
    begin
      SB.AppendByte(Byte(Digits[Byte(AData[I]) shr 4]));
      SB.AppendByte(Byte(Digits[Byte(AData[I]) and 15]));
      if (I = 3) or (I = 5) or (I = 7) or (I = 9) then
        SB.Append('-');
      I := I + 1;
    end;
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

{ Unknown-type preservation }

function PgsqlPreserveUnknown(AOid: Int; AFormat: Int;
  const AData: string): TPgsqlUnknownValue;
begin
  if (AFormat <> 0) and (AFormat <> 1) then
    raise EPgsqlCodecError.Create('PostgreSQL unknown: bad format code');
  if Length(AData) > PgsqlMaxFieldBytes then
    raise EPgsqlCodecError.Create('PostgreSQL unknown: value exceeds cap');
  Result.Oid := AOid;
  Result.Format := AFormat;
  Result.Data := AData;
end;

function PgsqlUnknownDescribe(const AValue: TPgsqlUnknownValue): string;
begin
  Result := 'unknown oid=' + IntToStr(AValue.Oid) +
    ' format=' + IntToStr(AValue.Format) +
    ' bytes=' + IntToStr(Length(AValue.Data));
end;

procedure PgsqlRaiseUnsupportedConversion(AOid: Int; const ATarget: string);
begin
  raise EPgsqlUnsupportedConversion.Create('PostgreSQL oid ' +
    IntToStr(AOid) + ' has no ' + ATarget + ' conversion');
end;

{ Dispatch and Bind agreement }

function PgsqlIsScalarOid(AOid: Int): Boolean;
begin
  case AOid of
    PgsqlOidBool, PgsqlOidBytea, PgsqlOidInt8, PgsqlOidInt2, PgsqlOidInt4,
    PgsqlOidText, PgsqlOidVarchar, PgsqlOidFloat4, PgsqlOidFloat8,
    PgsqlOidUuid:
      Result := True;
  else
    Result := False;
  end;
end;

function PgsqlScalarFormatCode(AOid: Int): Int;
begin
  if PgsqlIsScalarOid(AOid) then
    Result := 1
  else
    Result := 0;
end;

function PgsqlScalarBindFormats(const AOids: array of Int): TPgsqlFormatCodes;
var
  I: Int;
begin
  SetLength(Result, Length(AOids));
  I := 0;
  while I < Length(AOids) do
  begin
    Result[I] := PgsqlScalarFormatCode(AOids[I]);
    I := I + 1;
  end;
end;

function PgsqlExpectedBinaryLength(AOid: Int): Int;
begin
  case AOid of
    PgsqlOidBool:
      Result := 1;
    PgsqlOidInt2:
      Result := 2;
    PgsqlOidInt4, PgsqlOidFloat4:
      Result := 4;
    PgsqlOidInt8, PgsqlOidFloat8:
      Result := 8;
    PgsqlOidUuid:
      Result := 16;
    PgsqlOidText, PgsqlOidVarchar, PgsqlOidBytea:
      Result := -1;
  else
    Result := -2;
  end;
end;

procedure PgsqlCheckBindAgreement(const ACols: TPgsqlRowColumns;
  const AFormats: array of Int);
var
  I: Int;
begin
  if Length(ACols) <> Length(AFormats) then
    raise EPgsqlCodecError.Create('PostgreSQL bind: column count ' +
      IntToStr(Length(ACols)) + ' vs format count ' +
      IntToStr(Length(AFormats)));
  I := 0;
  while I < Length(ACols) do
  begin
    if (AFormats[I] <> 0) and (AFormats[I] <> 1) then
      raise EPgsqlCodecError.Create('PostgreSQL bind: bad format code');
    if PgsqlIsScalarOid(ACols[I].TypeOid) and (AFormats[I] <> 1) then
      raise EPgsqlCodecError.Create('PostgreSQL bind: scalar oid ' +
        IntToStr(ACols[I].TypeOid) + ' needs binary format');
    if (ACols[I].Format <> 0) and (ACols[I].Format <> 1) then
      raise EPgsqlCodecError.Create('PostgreSQL bind: bad row format');
    I := I + 1;
  end;
end;

procedure PgsqlRegisterScalarCodecs(AReg: TPgsqlCodecRegistry);
begin
  if AReg = nil then
    raise EPgsqlCodecError.Create('PostgreSQL codecs: nil registry');
  AReg.Register(TPgsqlScalarCodec.Create(PgsqlOidBool, 'bool'));
  AReg.Register(TPgsqlScalarCodec.Create(PgsqlOidBytea, 'bytea'));
  AReg.Register(TPgsqlScalarCodec.Create(PgsqlOidInt8, 'int8'));
  AReg.Register(TPgsqlScalarCodec.Create(PgsqlOidInt2, 'int2'));
  AReg.Register(TPgsqlScalarCodec.Create(PgsqlOidInt4, 'int4'));
  AReg.Register(TPgsqlScalarCodec.Create(PgsqlOidText, 'text'));
  AReg.Register(TPgsqlScalarCodec.Create(PgsqlOidVarchar, 'varchar'));
  AReg.Register(TPgsqlScalarCodec.Create(PgsqlOidFloat4, 'float4'));
  AReg.Register(TPgsqlScalarCodec.Create(PgsqlOidFloat8, 'float8'));
  AReg.Register(TPgsqlScalarCodec.Create(PgsqlOidUuid, 'uuid'));
end;

{ Snapshot streaming }

function PgsqlStreamEncodeChunks(const AChunks: array of string): string;
var
  F: TPgsqlChunkedField;
  I: Int;
begin
  F := TPgsqlChunkedField.Create();
  try
    I := 0;
    while I < Length(AChunks) do
    begin
      F.AddChunk(AChunks[I]);
      I := I + 1;
    end;
    Result := F.Finish();
  finally
    F.Free();
  end;
end;

function PgsqlStreamDecodeField(const AField: string; AChunkSize: Int): string;
var
  R: TPgsqlReader;
  Total, Got: Int;
  Piece: string;
  SB: TStringBuilder;
  Chunk: string;
  Step, Off: Int;
begin
  if AChunkSize < 1 then
    Step := 1
  else
    Step := AChunkSize;
  { Feed the length-known snapshot in bounded pieces, then take the body
    in bounded pieces — the whole value is never required up front. }
  R := TPgsqlReader.Create();
  SB := TStringBuilder.Create();
  try
    Off := 0;
    while Off < Length(AField) do
    begin
      if Off + Step > Length(AField) then
        Chunk := Copy(AField, Off, Length(AField) - Off)
      else
        Chunk := Copy(AField, Off, Step);
      R.Feed(Chunk);
      Off := Off + Step;
    end;
    if not R.TryReadInt32BE(Total) then
      raise EPgsqlCodecError.Create('PostgreSQL stream: no length');
    if Total < 0 then
      raise EPgsqlCodecError.Create('PostgreSQL stream: unexpected NULL');
    if Total > PgsqlMaxFieldBytes then
      raise EPgsqlCodecError.Create('PostgreSQL stream: field exceeds cap');
    Got := 0;
    while Got < Total do
    begin
      if Total - Got < Step then
        Step := Total - Got;
      if not R.TryReadBytes(Step, Piece) then
        raise EPgsqlCodecError.Create('PostgreSQL stream: truncated body');
      SB.Append(Piece);
      Got := Got + Step;
    end;
    Result := SB.ToString();
  finally
    SB.Free();
    R.Free();
  end;
end;

end.

