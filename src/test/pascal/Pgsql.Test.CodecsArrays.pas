{ PostgreSQL wire driver — binary-array codec tests.
  (Pgsql.Codecs.Arrays).

  Golden bytes for the binary ArrayType header, public bind/read of
  int8[], uuid[], numeric[] and text[] (commas, quotes, Unicode and a
  literal 'NULL' element), round-trips of empty, NULL, NULL-element,
  non-1-bound and multidimensional arrays, explicit rejection of
  ragged arrays, unknown elements and truncated input. Blaise
  element 0 always corresponds to SQL subscript 1. }

unit Pgsql.Test.CodecsArrays;

interface

uses
  SysUtils, StrUtils,
  blaise.testing,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Oids,
  Pgsql.Codecs.Scalar, Pgsql.Codecs.Rich,
  Pgsql.Codecs.Arrays;

type
  TArraysCodecTests = class(TTestCase)
  published
    procedure TestInt8Golden;
    procedure TestEmptyVsNull;
    procedure TestNullElementsFlag;
    procedure TestUuidGolden;
    procedure TestNumericScaleGolden;
    procedure TestTextSpecials;
    procedure TestNonUnitLowerBound;
    procedure TestMultidimRoundTrip;
    procedure TestRaggedRejected;
    procedure TestUnknownElementRejected;
    procedure TestElementOidMismatch;
    procedure TestTruncation;
    procedure TestRegistryPin;
    procedure TestArrayTypeNames;
    procedure TestBoolFloatRoundTrip;
    procedure TestIntRangePropagates;
    procedure TestInvalidUtf8Rejected;
    procedure TestGenericRichElements;
    procedure TestBadDimsRejected;
    procedure TestDecodeEmpty;
    procedure TestBindFormatCode;
  end;

implementation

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

function B4(A, B, C, D: Byte): string;
begin
  Result := B1(A) + B1(B) + B1(C) + B1(D);
end;

function B8(A, B, C, D, E, F, G, H: Byte): string;
begin
  Result := B1(A) + B1(B) + B1(C) + B1(D) + B1(E) + B1(F) + B1(G) +
    B1(H);
end;

function NoNulls: TPgsqlBooleanArray;
begin
  SetLength(Result, 0);
end;

function NullAt1: TPgsqlBooleanArray;
begin
  SetLength(Result, 3);
  Result[0] := False;
  Result[1] := True;
  Result[2] := False;
end;

procedure TArraysCodecTests.TestInt8Golden;
var
  V: TPgsqlInt64Array;
  Bind: TPgsqlArrayBind;
  Expected: string;
  Dec: TPgsqlDecodedArray;
  Out_: TPgsqlInt64Array;
  Nulls: TPgsqlBooleanArray;
begin
  SetLength(V, 2);
  V[0] := 1;
  V[1] := -2;
  Bind := PgsqlEncodeInt8Array(V, NoNulls());
  AssertFalse('not null', Bind.IsNull);
  AssertEquals('array oid', PgsqlOidInt8Array, Bind.ArrayOid);
  AssertEquals('element oid', PgsqlOidInt8, Bind.ElementOid);
  Expected := B4(0, 0, 0, 1) + B4(0, 0, 0, 0) + B4(0, 0, 0, 20) +
    B4(0, 0, 0, 2) + B4(0, 0, 0, 1) +
    B4(0, 0, 0, 8) + B8(0, 0, 0, 0, 0, 0, 0, 1) +
    B4(0, 0, 0, 8) + B8(255, 255, 255, 255, 255, 255, 255, 254);
  AssertEquals('golden bytes', Expected, Bind.Payload);
  Dec := PgsqlDecodeArray(Bind.Payload, PgsqlOidInt8Array);
  AssertEquals('dims', 1, Length(Dec.Dims));
  AssertEquals('len', 2, Dec.Dims[0].Length);
  AssertEquals('lower', 1, Dec.Dims[0].LowerBound);
  PgsqlReadInt8Array(Dec, Out_, Nulls);
  AssertEquals('count', 2, Length(Out_));
  AssertEquals('elem 0', Int64(1), Out_[0]);
  AssertEquals('elem 1', Int64(-2), Out_[1]);
  AssertFalse('not null 0', Nulls[0]);
  AssertFalse('not null 1', Nulls[1]);
end;

procedure TArraysCodecTests.TestEmptyVsNull;
var
  Empty: TPgsqlArrayBind;
  Null: TPgsqlArrayBind;
  Dec: TPgsqlDecodedArray;
begin
  Empty := PgsqlEmptyArrayBind(PgsqlOidInt8);
  AssertFalse('empty is not null', Empty.IsNull);
  AssertEquals('empty payload',
    B4(0, 0, 0, 0) + B4(0, 0, 0, 0) + B4(0, 0, 0, 20), Empty.Payload);
  Dec := PgsqlDecodeArray(Empty.Payload, PgsqlOidInt8Array);
  AssertEquals('no dims', 0, Length(Dec.Dims));
  AssertEquals('no items', 0, Length(Dec.Items));
  Null := PgsqlNullArrayBind(PgsqlOidInt8);
  AssertTrue('null is null', Null.IsNull);
  AssertEquals('null array oid', PgsqlOidInt8Array, Null.ArrayOid);
  AssertEquals('null payload', '', Null.Payload);
end;

procedure TArraysCodecTests.TestNullElementsFlag;
var
  V: TPgsqlInt64Array;
  Bind: TPgsqlArrayBind;
  Dec: TPgsqlDecodedArray;
  Out_: TPgsqlInt64Array;
  Nulls: TPgsqlBooleanArray;
begin
  SetLength(V, 3);
  V[0] := 5;
  V[1] := 0;
  V[2] := 6;
  Bind := PgsqlEncodeInt8Array(V, NullAt1());
  AssertFalse('not null', Bind.IsNull);
  { NULL flag word is 1 when any element is NULL. }
  AssertEquals('flag bytes', B1(0) + B1(0) + B1(0) + B1(1),
    B1(Byte(Bind.Payload[4])) + B1(Byte(Bind.Payload[5])) +
    B1(Byte(Bind.Payload[6])) + B1(Byte(Bind.Payload[7])));
  Dec := PgsqlDecodeArray(Bind.Payload, PgsqlOidInt8Array);
  AssertTrue('middle null', Dec.Items[1].IsNull);
  AssertFalse('first live', Dec.Items[0].IsNull);
  PgsqlReadInt8Array(Dec, Out_, Nulls);
  AssertEquals('elem 0', Int64(5), Out_[0]);
  AssertEquals('elem 2', Int64(6), Out_[2]);
  AssertFalse('null 0', Nulls[0]);
  AssertTrue('null 1', Nulls[1]);
  AssertFalse('null 2', Nulls[2]);
end;

procedure TArraysCodecTests.TestUuidGolden;
var
  V: TPgsqlStringArray;
  Bind: TPgsqlArrayBind;
  Dec: TPgsqlDecodedArray;
  Out_: TPgsqlStringArray;
  Nulls: TPgsqlBooleanArray;
begin
  SetLength(V, 1);
  V[0] := '123e4567-e89b-12d3-a456-426614174000';
  Bind := PgsqlEncodeUuidArray(V, NoNulls());
  AssertEquals('array oid', PgsqlOidUuidArray, Bind.ArrayOid);
  Dec := PgsqlDecodeArray(Bind.Payload, PgsqlOidUuidArray);
  AssertEquals('elem len', 16, Length(Dec.Items[0].Data));
  AssertEquals('elem bytes', PgsqlEncodeUuidText(V[0]),
    Dec.Items[0].Data);
  PgsqlReadUuidArray(Dec, Out_, Nulls);
  AssertEquals('round trip', V[0], Out_[0]);
  AssertFalse('not null', Nulls[0]);
end;

procedure TArraysCodecTests.TestNumericScaleGolden;
var
  V: TPgsqlStringArray;
  Bind: TPgsqlArrayBind;
  Dec: TPgsqlDecodedArray;
  Out_: TPgsqlStringArray;
  Nulls: TPgsqlBooleanArray;
begin
  SetLength(V, 2);
  V[0] := '1.50';
  V[1] := '-2';
  Bind := PgsqlEncodeNumericArray(V, NoNulls());
  AssertEquals('array oid', PgsqlOidNumericArray, Bind.ArrayOid);
  Dec := PgsqlDecodeArray(Bind.Payload, PgsqlOidNumericArray);
  AssertEquals('scale kept', '1.50',
    PgsqlDecodeNumeric(Dec.Items[0].Data));
  PgsqlReadNumericArray(Dec, Out_, Nulls);
  AssertEquals('first', '1.50', Out_[0]);
  AssertEquals('second', '-2', Out_[1]);
  AssertFalse('not null', Nulls[0]);
end;

procedure TArraysCodecTests.TestTextSpecials;
var
  V: TPgsqlStringArray;
  N: TPgsqlBooleanArray;
  Bind: TPgsqlArrayBind;
  Dec: TPgsqlDecodedArray;
  Out_: TPgsqlStringArray;
  Nulls: TPgsqlBooleanArray;
begin
  SetLength(V, 5);
  V[0] := 'a,b';
  V[1] := 'c"d';
  V[2] := 'NULL';
  V[3] := 'x';
  V[4] := 'héllo';
  SetLength(N, 5);
  N[0] := False;
  N[1] := False;
  N[2] := False;
  N[3] := True;
  N[4] := False;
  Bind := PgsqlEncodeTextArray(V, N);
  Dec := PgsqlDecodeArray(Bind.Payload, PgsqlOidTextArray);
  { A literal 'NULL' element is 4 live bytes, not a NULL. }
  AssertFalse('NULL text is live', Dec.Items[2].IsNull);
  AssertEquals('NULL text bytes', 'NULL', Dec.Items[2].Data);
  AssertTrue('real null', Dec.Items[3].IsNull);
  PgsqlReadTextArray(Dec, Out_, Nulls);
  AssertEquals('comma', 'a,b', Out_[0]);
  AssertEquals('quote', 'c"d', Out_[1]);
  AssertEquals('null word', 'NULL', Out_[2]);
  AssertTrue('null flag', Nulls[3]);
  AssertEquals('unicode', 'héllo', Out_[4]);
end;

procedure TArraysCodecTests.TestNonUnitLowerBound;
var
  Items: TPgsqlArrayItems;
  Dims: TPgsqlArrayDims;
  Bind: TPgsqlArrayBind;
  Dec: TPgsqlDecodedArray;
begin
  SetLength(Items, 2);
  Items[0] := PgsqlNonNullItem(PgsqlEncodeInt4(10));
  Items[1] := PgsqlNonNullItem(PgsqlEncodeInt4(20));
  Dims := PgsqlSingleDim(2, 5);
  Bind := PgsqlEncodeArray(PgsqlOidInt4, Dims, Items);
  Dec := PgsqlDecodeArray(Bind.Payload, PgsqlOidInt4Array);
  AssertEquals('lower bound kept', 5, Dec.Dims[0].LowerBound);
  AssertEquals('length kept', 2, Dec.Dims[0].Length);
  { Blaise element 0 is SQL subscript 5 here. }
  AssertEquals('first', Int64(10), PgsqlDecodeInt4(Dec.Items[0].Data));
  AssertEquals('second', Int64(20),
    PgsqlDecodeInt4(Dec.Items[1].Data));
end;

procedure TArraysCodecTests.TestMultidimRoundTrip;
var
  Items: TPgsqlArrayItems;
  Dims: TPgsqlArrayDims;
  Bind: TPgsqlArrayBind;
  Dec: TPgsqlDecodedArray;
  I: Int;
begin
  SetLength(Dims, 2);
  Dims[0].Length := 2;
  Dims[0].LowerBound := 1;
  Dims[1].Length := 2;
  Dims[1].LowerBound := 1;
  SetLength(Items, 4);
  I := 0;
  while I < 4 do
  begin
    Items[I] := PgsqlNonNullItem(PgsqlEncodeInt4(Int64(I + 1)));
    I := I + 1;
  end;
  Bind := PgsqlEncodeArray(PgsqlOidInt4, Dims, Items);
  Dec := PgsqlDecodeArray(Bind.Payload, PgsqlOidInt4Array);
  AssertEquals('two dims', 2, Length(Dec.Dims));
  AssertEquals('row major third', Int64(3),
    PgsqlDecodeInt4(Dec.Items[2].Data));
end;

procedure TArraysCodecTests.TestRaggedRejected;
var
  Items: TPgsqlArrayItems;
  Dims: TPgsqlArrayDims;
begin
  SetLength(Dims, 1);
  Dims[0].Length := 2;
  Dims[0].LowerBound := 1;
  SetLength(Items, 3);
  Items[0] := PgsqlNonNullItem(PgsqlEncodeInt4(1));
  Items[1] := PgsqlNonNullItem(PgsqlEncodeInt4(2));
  Items[2] := PgsqlNonNullItem(PgsqlEncodeInt4(3));
  AssertRaises('too many items', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeArray(PgsqlOidInt4, Dims, Items);
    end);
  SetLength(Dims, 0);
  AssertRaises('items without dims', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeArray(PgsqlOidInt4, Dims, Items);
    end);
end;

procedure TArraysCodecTests.TestUnknownElementRejected;
var
  Items: TPgsqlArrayItems;
  Dims: TPgsqlArrayDims;
begin
  SetLength(Dims, 0);
  SetLength(Items, 0);
  AssertRaises('encode unknown element', 'EPgsqlUnsupportedConversion',
    procedure
    begin
      PgsqlEncodeArray(9999, Dims, Items);
    end);
  AssertRaises('decode unknown array', 'EPgsqlUnsupportedConversion',
    procedure
    begin
      PgsqlDecodeArray(B4(0, 0, 0, 0), 9999);
    end);
  AssertRaises('map unknown element', 'EPgsqlUnsupportedConversion',
    procedure
    begin
      PgsqlArrayOidForElement(9999);
    end);
  AssertRaises('null bind unknown element', 'EPgsqlUnsupportedConversion',
    procedure
    begin
      PgsqlNullArrayBind(9999);
    end);
end;

procedure TArraysCodecTests.TestElementOidMismatch;
var
  V: TPgsqlInt64Array;
  Bind: TPgsqlArrayBind;
begin
  SetLength(V, 1);
  V[0] := 7;
  Bind := PgsqlEncodeInt8Array(V, NoNulls());
  AssertRaises('wrong array oid', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeArray(Bind.Payload, PgsqlOidTextArray);
    end);
  AssertRaises('wrong reader', 'EPgsqlUnsupportedConversion',
    procedure
    var
      Dec: TPgsqlDecodedArray;
      Out_: TPgsqlStringArray;
      Nulls: TPgsqlBooleanArray;
    begin
      Dec := PgsqlDecodeArray(Bind.Payload, PgsqlOidInt8Array);
      PgsqlReadTextArray(Dec, Out_, Nulls);
    end);
end;

procedure TArraysCodecTests.TestTruncation;
var
  V: TPgsqlInt64Array;
  Full: string;
begin
  SetLength(V, 1);
  V[0] := 7;
  Full := PgsqlEncodeInt8Array(V, NoNulls()).Payload;
  AssertRaises('short header', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeArray(B1(0) + B1(0), PgsqlOidInt8Array);
    end);
  AssertRaises('cut payload', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeArray(
        B4(0, 0, 0, 1) + B4(0, 0, 0, 0) + B4(0, 0, 0, 20),
        PgsqlOidInt8Array);
    end);
  AssertRaises('trailing bytes', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeArray(Full + B1(0), PgsqlOidInt8Array);
    end);
end;

procedure TArraysCodecTests.TestRegistryPin;
var
  Reg: TPgsqlArrayRegistry;
begin
  AssertEquals('static int8', PgsqlOidInt8Array,
    PgsqlArrayOidForElement(PgsqlOidInt8));
  AssertEquals('static elem', PgsqlOidInt8,
    PgsqlElementOidForArray(PgsqlOidInt8Array));
  Reg := TPgsqlArrayRegistry.Create();
  try
    AssertEquals('gen zero', Int64(0), Reg.Generation());
    AssertEquals('static fallback', PgsqlOidInt8Array,
      Reg.LookupArray(PgsqlOidInt8));
    AssertEquals('unknown', -1, Reg.LookupArray(9999));
    Reg.Register(PgsqlOidInt8, 7777);
    AssertEquals('override', 7777, Reg.LookupArray(PgsqlOidInt8));
    AssertEquals('reverse override', PgsqlOidInt8,
      Reg.LookupElement(7777));
    Reg.Pin(42);
    AssertEquals('pinned', Int64(42), Reg.Generation());
  finally
    Reg.Free();
  end;
end;

procedure TArraysCodecTests.TestArrayTypeNames;
begin
  AssertEquals('int8', 'int8[]', PgsqlArrayTypeName(PgsqlOidInt8Array));
  AssertEquals('text', 'text[]', PgsqlArrayTypeName(PgsqlOidTextArray));
  AssertEquals('uuid', 'uuid[]', PgsqlArrayTypeName(PgsqlOidUuidArray));
  AssertEquals('numeric', 'numeric[]',
    PgsqlArrayTypeName(PgsqlOidNumericArray));
  AssertEquals('unknown', '', PgsqlArrayTypeName(9999));
end;

procedure TArraysCodecTests.TestBoolFloatRoundTrip;
var
  B: TPgsqlBooleanArray;
  F4: TPgsqlFloat32Array;
  F8: TPgsqlFloat64Array;
  BB: TPgsqlArrayBind;
  Dec: TPgsqlDecodedArray;
  OB: TPgsqlBooleanArray;
  O4: TPgsqlFloat32Array;
  O8: TPgsqlFloat64Array;
  N: TPgsqlBooleanArray;
begin
  SetLength(B, 2);
  B[0] := True;
  B[1] := False;
  BB := PgsqlEncodeBoolArray(B, NoNulls());
  Dec := PgsqlDecodeArray(BB.Payload, PgsqlOidBoolArray);
  PgsqlReadBoolArray(Dec, OB, N);
  AssertEquals('bool 0', True, OB[0]);
  AssertEquals('bool 1', False, OB[1]);
  SetLength(F4, 1);
  F4[0] := Float32(1.5);
  BB := PgsqlEncodeFloat4Array(F4, NoNulls());
  Dec := PgsqlDecodeArray(BB.Payload, PgsqlOidFloat4Array);
  PgsqlReadFloat4Array(Dec, O4, N);
  AssertEquals('float4', PgsqlEncodeFloat4(Float32(1.5)),
    PgsqlEncodeFloat4(O4[0]));
  SetLength(F8, 1);
  F8[0] := 0.1;
  BB := PgsqlEncodeFloat8Array(F8, NoNulls());
  Dec := PgsqlDecodeArray(BB.Payload, PgsqlOidFloat8Array);
  PgsqlReadFloat8Array(Dec, O8, N);
  AssertEquals('float8', 0.1, O8[0], 0.0);
end;

procedure TArraysCodecTests.TestIntRangePropagates;
var
  V: TPgsqlInt64Array;
begin
  SetLength(V, 1);
  V[0] := 70000;
  AssertRaises('int2 range', 'EPgsqlRangeError',
    procedure
    begin
      PgsqlEncodeInt2Array(V, NoNulls());
    end);
end;

procedure TArraysCodecTests.TestInvalidUtf8Rejected;
var
  V: TPgsqlStringArray;
begin
  SetLength(V, 1);
  V[0] := B1(255);
  AssertRaises('bad utf8', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeTextArray(V, NoNulls());
    end);
end;

{ One single-item array per rich element kind: the generic path reuses
  the G6 bare-value routine and the decoded bytes match exactly. }
procedure TArraysCodecTests.TestGenericRichElements;
var
  Items: TPgsqlArrayItems;
  Dims: TPgsqlArrayDims;
  Bind: TPgsqlArrayBind;
  Dec: TPgsqlDecodedArray;

  procedure RoundTripOne(AElementOid, AArrayOid: Int; const ABare: string;
    const ALabel: string);
  begin
    SetLength(Items, 1);
    Items[0] := PgsqlNonNullItem(ABare);
    Dims := PgsqlSingleDim(1, 1);
    Bind := PgsqlEncodeArray(AElementOid, Dims, Items);
    AssertEquals('array oid ' + ALabel, AArrayOid, Bind.ArrayOid);
    Dec := PgsqlDecodeArray(Bind.Payload, AArrayOid);
    AssertEquals('bytes ' + ALabel, ABare, Dec.Items[0].Data);
  end;

begin
  RoundTripOne(PgsqlOidDate, PgsqlOidDateArray,
    PgsqlEncodeDate(2024, 2, 29), 'date');
  RoundTripOne(PgsqlOidTimestamp, PgsqlOidTimestampArray,
    PgsqlEncodeTimestamp(1, 2, 0), 'timestamp');
  RoundTripOne(PgsqlOidTime, PgsqlOidTimeArray,
    PgsqlEncodeTime(23, 59, 59, 1), 'time');
  RoundTripOne(PgsqlOidJson, PgsqlOidJsonArray,
    PgsqlEncodeJson('{"a":1}'), 'json');
  RoundTripOne(PgsqlOidJsonb, PgsqlOidJsonbArray,
    PgsqlEncodeJsonb('{"a":1}'), 'jsonb');
  RoundTripOne(PgsqlOidXml, PgsqlOidXmlArray,
    PgsqlEncodeXml('<a/>'), 'xml');
  RoundTripOne(PgsqlOidBytea, PgsqlOidByteaArray,
    PgsqlEncodeBytea('raw'), 'bytea');
end;

procedure TArraysCodecTests.TestBadDimsRejected;
var
  Head: string;
begin
  Head := B4(0, 0, 0, 7) + B4(0, 0, 0, 0) + B4(0, 0, 0, 23);
  AssertRaises('seven dims', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeArray(Head, PgsqlOidInt4Array);
    end);
  Head := B4(0, 0, 0, 1) + B4(0, 0, 0, 2) + B4(0, 0, 0, 23) +
    B4(0, 0, 0, 1) + B4(0, 0, 0, 1);
  AssertRaises('bad flag', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeArray(Head, PgsqlOidInt4Array);
    end);
  Head := B4(0, 0, 0, 1) + B4(0, 0, 0, 0) + B4(0, 0, 0, 23) +
    B4(255, 255, 255, 255) + B4(0, 0, 0, 1);
  AssertRaises('negative length', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeArray(Head, PgsqlOidInt4Array);
    end);
end;

procedure TArraysCodecTests.TestDecodeEmpty;
var
  Dec: TPgsqlDecodedArray;
begin
  Dec := PgsqlDecodeArray(PgsqlEmptyArrayBind(PgsqlOidText).Payload,
    PgsqlOidTextArray);
  AssertEquals('no dims', 0, Length(Dec.Dims));
  AssertEquals('no items', 0, Length(Dec.Items));
end;

procedure TArraysCodecTests.TestBindFormatCode;
begin
  AssertEquals('binary', 1, PgsqlArrayBindFormatCode());
end;

initialization
  RegisterTest(TArraysCodecTests);

end.
