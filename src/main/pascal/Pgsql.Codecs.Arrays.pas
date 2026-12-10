{ PostgreSQL wire driver — binary array codec.

  Binary ArrayType wire representation: big-endian dimension count, NULL flag,
  element OID, per-dimension lengths/lower bounds and row-major length-prefixed
  element payloads (-1 encodes NULL). SQL NULL is distinguished at the
  DataRow/Bind level (length -1 on the field, owned by extended-query and batch
  INSERT paths): an encoded empty array is a 12-byte header with ndim 0, never
  a NULL. The bundle handed to Bind is TPgsqlArrayBind; when IsNull is set the
  caller sends field length -1 and no payload.

  Element bodies reuse the scalar and rich codecs bare-value routines — no
  second codec layer exists here. Supported element OIDs cover every advertised
  scalar and rich type mapping (bool, int2/int4/int8, float4/float8, text,
  varchar, bytea, uuid, numeric, date, time, timestamp, timestamptz, interval,
  json, jsonb, xml); anything else is rejected explicitly with
  EPgsqlUnsupportedConversion. Products, message sizes and element
  compatibility are checked before allocation (PgsqlMaxArrayDims follows
  PostgreSQL MAXDIM; element count and byte caps bound one Bind).

  Array OIDs resolve through the static well-known map plus an optional
  TPgsqlArrayRegistry for catalog-pinned overrides; pin the registry to the
  database/session generation extended-query owns so a feature change cannot
  silently rebind an OID. Blaise element 0 is PostgreSQL subscript 1.

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Codecs.Arrays;

interface

uses
  SysUtils, StrUtils,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Oids,
  Pgsql.Codecs.Scalar, Pgsql.Codecs.Rich;

const
  { Array-type OIDs (pg_type) for the supported element OIDs. }
  PgsqlOidBoolArray = 1000;
  PgsqlOidByteaArray = 1001;
  PgsqlOidInt2Array = 1005;
  PgsqlOidInt4Array = 1007;
  PgsqlOidTextArray = 1009;
  PgsqlOidVarcharArray = 1015;
  PgsqlOidInt8Array = 1016;
  PgsqlOidFloat4Array = 1021;
  PgsqlOidFloat8Array = 1022;
  PgsqlOidJsonArray = 199;
  PgsqlOidXmlArray = 143;
  PgsqlOidDateArray = 1182;
  PgsqlOidTimeArray = 1183;
  PgsqlOidTimestampArray = 1115;
  PgsqlOidTimestamptzArray = 1185;
  PgsqlOidIntervalArray = 1187;
  PgsqlOidNumericArray = 1231;
  PgsqlOidUuidArray = 2951;
  PgsqlOidJsonbArray = 3807;

  { time/timetz element OID (no Pgsql.Proto.Oids constant exists yet). }
  PgsqlOidTime = 1083;

  { PostgreSQL array_upper limit: at most 6 dimensions. }
  PgsqlMaxArrayDims = 6;
  { Allocation guards: element count and encoded-byte caps per array. }
  PgsqlMaxArrayElements = 33554432;
  PgsqlMaxArrayBytes = 268435456;

type
  { One dimension: element count and 1-based (usually 1) lower bound. }
  TPgsqlArrayDim = record
    Length: Int;
    LowerBound: Int;
  end;

  TPgsqlArrayDims = array of TPgsqlArrayDim;

  { One row-major element: bare element bytes, or IsNull for SQL NULL. }
  TPgsqlArrayItem = record
    Data: string;
    IsNull: Boolean;
  end;

  TPgsqlArrayItems = array of TPgsqlArrayItem;

  { Owned immutable driver payload for one Bind slot. When IsNull is set
    the caller sends field length -1 (SQL NULL) and ignores Payload. }
  TPgsqlArrayBind = record
    IsNull: Boolean;
    ArrayOid: Int;
    ElementOid: Int;
    Payload: string;
  end;

  { Decoded ArrayType value: OIDs, preserved dimensions and row-major
    bare elements. Whole-array NULL never decodes from bytes (the field
    length -1 carries it); see PgsqlNullArrayBind. }
  TPgsqlDecodedArray = record
    ArrayOid: Int;
    ElementOid: Int;
    Dims: TPgsqlArrayDims;
    Items: TPgsqlArrayItems;
  end;

  TPgsqlBooleanArray = array of Boolean;
  TPgsqlInt64Array = array of Int64;
  TPgsqlFloat32Array = array of Float32;
  TPgsqlFloat64Array = array of Float64;
  TPgsqlStringArray = array of string;

  { One array-type codec registration (binary, named 'typname[]'). }
  TPgsqlArrayCodec = class(TObject, IPgsqlCodec)
  private
    FOid: Int;
    FName: string;
  public
    constructor Create(AOid: Int; const AName: string);
    function Oid: Int;
    function Format: TPgsqlFormat;
    function TypeName: string;
  end;

  { Element<->array OID map with catalog-pinned overrides. Static
    well-known entries always resolve; Register shadows them until the
    next Pin. Pin the generation G8 owns (database/session generation)
    so stale pins are detectable. }
  TPgsqlArrayRegistry = class
  private
    FElements: array of Int;
    FArrays: array of Int;
    FGeneration: Int64;
  public
    constructor Create;
    destructor Destroy; override;
    procedure Register(AElementOid, AArrayOid: Int);
    procedure Pin(AGeneration: Int64);
    function Generation: Int64;
    function LookupArray(AElementOid: Int): Int;
    function LookupElement(AArrayOid: Int): Int;
  end;

{ --- OID mapping --- }

{ True for element OIDs with a bare-value codec in G5/G6. }
function PgsqlIsSupportedArrayElement(AElementOid: Int): Boolean;
{ True for array OIDs in the static well-known map. }
function PgsqlIsKnownArrayOid(AArrayOid: Int): Boolean;
{ Static well-known array OID; raises EPgsqlUnsupportedConversion. }
function PgsqlArrayOidForElement(AElementOid: Int): Int;
{ Static well-known element OID; raises EPgsqlUnsupportedConversion. }
function PgsqlElementOidForArray(AArrayOid: Int): Int;
{ Display name such as 'int8[]'; '' when unknown. }
function PgsqlArrayTypeName(AArrayOid: Int): string;
{ Registry-backed lookups (-1 when unknown), static table fallback. }
function PgsqlRegistryArrayOid(AReg: TPgsqlArrayRegistry;
  AElementOid: Int): Int;
function PgsqlRegistryElementOid(AReg: TPgsqlArrayRegistry;
  AArrayOid: Int): Int;
procedure PgsqlRegisterArrayCodecs(AReg: TPgsqlCodecRegistry);

{ --- Dimension / item helpers --- }

{ Product of dimension lengths, guarded before allocation. }
function PgsqlDimsProduct(const ADims: TPgsqlArrayDims): Int64;
function PgsqlSingleDim(ALength: Int; ALowerBound: Int): TPgsqlArrayDims;
function PgsqlNonNullItem(const AData: string): TPgsqlArrayItem;
function PgsqlNullItem: TPgsqlArrayItem;

{ --- Generic encode / decode --- }

{ Pack bare row-major elements under ADims. Item count must equal the
  dimension product (0 dims require 0 items). Computes the NULL flag
  from the items. Raises EPgsqlCodecError on ragged input or
  oversize products, EPgsqlUnsupportedConversion on unknown elements. }
function PgsqlEncodeArray(AElementOid: Int; const ADims: TPgsqlArrayDims;
  const AItems: TPgsqlArrayItems): TPgsqlArrayBind;
{ Whole-array SQL NULL for one typed slot (Bind sends length -1). }
function PgsqlNullArrayBind(AElementOid: Int): TPgsqlArrayBind;
{ Encoded empty array: 12-byte header, ndim 0 — never a NULL. }
function PgsqlEmptyArrayBind(AElementOid: Int): TPgsqlArrayBind;
{ Strict decode: exact consumption, count-vs-product agreement,
  element-OID compatibility. AArrayOid selects the expected array type. }
function PgsqlDecodeArray(const AData: string;
  AArrayOid: Int): TPgsqlDecodedArray;

{ Binary format code for every array Bind (always 1). }
function PgsqlArrayBindFormatCode: Int;

{ --- Typed 1-D conveniences (lower bound 1) --- }
{ ANulls is empty (no NULLs) or parallel to AValues. }

function PgsqlEncodeBoolArray(const AValues: array of Boolean;
  const ANulls: array of Boolean): TPgsqlArrayBind;
function PgsqlEncodeInt2Array(const AValues: array of Int64;
  const ANulls: array of Boolean): TPgsqlArrayBind;
function PgsqlEncodeInt4Array(const AValues: array of Int64;
  const ANulls: array of Boolean): TPgsqlArrayBind;
function PgsqlEncodeInt8Array(const AValues: array of Int64;
  const ANulls: array of Boolean): TPgsqlArrayBind;
function PgsqlEncodeFloat4Array(const AValues: array of Float32;
  const ANulls: array of Boolean): TPgsqlArrayBind;
function PgsqlEncodeFloat8Array(const AValues: array of Float64;
  const ANulls: array of Boolean): TPgsqlArrayBind;
function PgsqlEncodeTextArray(const AValues: array of string;
  const ANulls: array of Boolean): TPgsqlArrayBind;
function PgsqlEncodeByteaArray(const AValues: array of string;
  const ANulls: array of Boolean): TPgsqlArrayBind;
function PgsqlEncodeUuidArray(const AValues: array of string;
  const ANulls: array of Boolean): TPgsqlArrayBind;
function PgsqlEncodeNumericArray(const AValues: array of string;
  const ANulls: array of Boolean): TPgsqlArrayBind;

{ Typed readers over a decoded array: element-OID compatibility is
  checked first (EPgsqlUnsupportedConversion), then each bare element
  decodes through its G5/G6 routine (EPgsqlCodecError on truncation).
  ANulls parallels AValues; AValues holds defaults on NULL slots. }
procedure PgsqlReadBoolArray(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlBooleanArray; out ANulls: TPgsqlBooleanArray);
procedure PgsqlReadInt2Array(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlInt64Array; out ANulls: TPgsqlBooleanArray);
procedure PgsqlReadInt4Array(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlInt64Array; out ANulls: TPgsqlBooleanArray);
procedure PgsqlReadInt8Array(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlInt64Array; out ANulls: TPgsqlBooleanArray);
procedure PgsqlReadFloat4Array(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlFloat32Array; out ANulls: TPgsqlBooleanArray);
procedure PgsqlReadFloat8Array(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlFloat64Array; out ANulls: TPgsqlBooleanArray);
procedure PgsqlReadTextArray(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlStringArray; out ANulls: TPgsqlBooleanArray);
procedure PgsqlReadByteaArray(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlStringArray; out ANulls: TPgsqlBooleanArray);
procedure PgsqlReadUuidArray(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlStringArray; out ANulls: TPgsqlBooleanArray);
procedure PgsqlReadNumericArray(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlStringArray; out ANulls: TPgsqlBooleanArray);

implementation

{ TPgsqlArrayCodec }

constructor TPgsqlArrayCodec.Create(AOid: Int; const AName: string);
begin
  inherited Create();
  FOid := AOid;
  FName := AName;
end;

function TPgsqlArrayCodec.Oid: Int;
begin
  Result := FOid;
end;

function TPgsqlArrayCodec.Format: TPgsqlFormat;
begin
  Result := fmtBinary;
end;

function TPgsqlArrayCodec.TypeName: string;
begin
  Result := FName;
end;

{ TPgsqlArrayRegistry }

constructor TPgsqlArrayRegistry.Create;
begin
  inherited Create();
  SetLength(FElements, 0);
  SetLength(FArrays, 0);
  FGeneration := 0;
end;

destructor TPgsqlArrayRegistry.Destroy;
begin
  SetLength(FElements, 0);
  SetLength(FArrays, 0);
  inherited Destroy();
end;

procedure TPgsqlArrayRegistry.Register(AElementOid, AArrayOid: Int);
var
  I: Int;
begin
  I := 0;
  while I < Length(FElements) do
  begin
    if FElements[I] = AElementOid then
    begin
      FArrays[I] := AArrayOid;
      Exit;
    end;
    I := I + 1;
  end;
  SetLength(FElements, Length(FElements) + 1);
  SetLength(FArrays, Length(FArrays) + 1);
  FElements[Length(FElements) - 1] := AElementOid;
  FArrays[Length(FArrays) - 1] := AArrayOid;
end;

procedure TPgsqlArrayRegistry.Pin(AGeneration: Int64);
begin
  FGeneration := AGeneration;
end;

function TPgsqlArrayRegistry.Generation: Int64;
begin
  Result := FGeneration;
end;

function TPgsqlArrayRegistry.LookupArray(AElementOid: Int): Int;
var
  I: Int;
begin
  I := 0;
  while I < Length(FElements) do
  begin
    if FElements[I] = AElementOid then
    begin
      Result := FArrays[I];
      Exit;
    end;
    I := I + 1;
  end;
  if PgsqlIsSupportedArrayElement(AElementOid) then
  begin
    Result := PgsqlArrayOidForElement(AElementOid);
    Exit;
  end;
  Result := -1;
end;

function TPgsqlArrayRegistry.LookupElement(AArrayOid: Int): Int;
var
  I: Int;
begin
  I := 0;
  while I < Length(FArrays) do
  begin
    if FArrays[I] = AArrayOid then
    begin
      Result := FElements[I];
      Exit;
    end;
    I := I + 1;
  end;
  Result := -1;
  if PgsqlIsKnownArrayOid(AArrayOid) then
    Result := PgsqlElementOidForArray(AArrayOid);
end;

{ --- OID mapping --- }

function PgsqlIsKnownArrayOid(AArrayOid: Int): Boolean;
begin
  case AArrayOid of
    PgsqlOidBoolArray, PgsqlOidByteaArray, PgsqlOidInt2Array,
    PgsqlOidInt4Array, PgsqlOidTextArray, PgsqlOidVarcharArray,
    PgsqlOidInt8Array, PgsqlOidFloat4Array, PgsqlOidFloat8Array,
    PgsqlOidJsonArray, PgsqlOidXmlArray, PgsqlOidDateArray,
    PgsqlOidTimeArray, PgsqlOidTimestampArray, PgsqlOidTimestamptzArray,
    PgsqlOidIntervalArray, PgsqlOidNumericArray, PgsqlOidUuidArray,
    PgsqlOidJsonbArray:
      Result := True;
  else
    Result := False;
  end;
end;

function PgsqlIsSupportedArrayElement(AElementOid: Int): Boolean;
begin
  case AElementOid of
    PgsqlOidBool, PgsqlOidBytea, PgsqlOidInt8, PgsqlOidInt2,
    PgsqlOidInt4, PgsqlOidText, PgsqlOidJson, PgsqlOidXml,
    PgsqlOidFloat4, PgsqlOidFloat8, PgsqlOidVarchar, PgsqlOidDate,
    PgsqlOidTime, PgsqlOidTimestamp, PgsqlOidTimestamptz,
    PgsqlOidInterval, PgsqlOidNumeric, PgsqlOidUuid, PgsqlOidJsonb:
      Result := True;
  else
    Result := False;
  end;
end;

function PgsqlArrayOidForElement(AElementOid: Int): Int;
begin
  case AElementOid of
    PgsqlOidBool: Result := PgsqlOidBoolArray;
    PgsqlOidBytea: Result := PgsqlOidByteaArray;
    PgsqlOidInt2: Result := PgsqlOidInt2Array;
    PgsqlOidInt4: Result := PgsqlOidInt4Array;
    PgsqlOidText: Result := PgsqlOidTextArray;
    PgsqlOidVarchar: Result := PgsqlOidVarcharArray;
    PgsqlOidInt8: Result := PgsqlOidInt8Array;
    PgsqlOidFloat4: Result := PgsqlOidFloat4Array;
    PgsqlOidFloat8: Result := PgsqlOidFloat8Array;
    PgsqlOidJson: Result := PgsqlOidJsonArray;
    PgsqlOidXml: Result := PgsqlOidXmlArray;
    PgsqlOidDate: Result := PgsqlOidDateArray;
    PgsqlOidTime: Result := PgsqlOidTimeArray;
    PgsqlOidTimestamp: Result := PgsqlOidTimestampArray;
    PgsqlOidTimestamptz: Result := PgsqlOidTimestamptzArray;
    PgsqlOidInterval: Result := PgsqlOidIntervalArray;
    PgsqlOidNumeric: Result := PgsqlOidNumericArray;
    PgsqlOidUuid: Result := PgsqlOidUuidArray;
    PgsqlOidJsonb: Result := PgsqlOidJsonbArray;
  else
    PgsqlRaiseUnsupportedConversion(AElementOid, 'array element');
    Result := -1;
  end;
end;

function PgsqlElementOidForArray(AArrayOid: Int): Int;
begin
  case AArrayOid of
    PgsqlOidBoolArray: Result := PgsqlOidBool;
    PgsqlOidByteaArray: Result := PgsqlOidBytea;
    PgsqlOidInt2Array: Result := PgsqlOidInt2;
    PgsqlOidInt4Array: Result := PgsqlOidInt4;
    PgsqlOidTextArray: Result := PgsqlOidText;
    PgsqlOidVarcharArray: Result := PgsqlOidVarchar;
    PgsqlOidInt8Array: Result := PgsqlOidInt8;
    PgsqlOidFloat4Array: Result := PgsqlOidFloat4;
    PgsqlOidFloat8Array: Result := PgsqlOidFloat8;
    PgsqlOidJsonArray: Result := PgsqlOidJson;
    PgsqlOidXmlArray: Result := PgsqlOidXml;
    PgsqlOidDateArray: Result := PgsqlOidDate;
    PgsqlOidTimeArray: Result := PgsqlOidTime;
    PgsqlOidTimestampArray: Result := PgsqlOidTimestamp;
    PgsqlOidTimestamptzArray: Result := PgsqlOidTimestamptz;
    PgsqlOidIntervalArray: Result := PgsqlOidInterval;
    PgsqlOidNumericArray: Result := PgsqlOidNumeric;
    PgsqlOidUuidArray: Result := PgsqlOidUuid;
    PgsqlOidJsonbArray: Result := PgsqlOidJsonb;
  else
    PgsqlRaiseUnsupportedConversion(AArrayOid, 'array element');
    Result := -1;
  end;
end;

function PgsqlArrayTypeName(AArrayOid: Int): string;
begin
  case AArrayOid of
    PgsqlOidBoolArray: Result := 'bool[]';
    PgsqlOidByteaArray: Result := 'bytea[]';
    PgsqlOidInt2Array: Result := 'int2[]';
    PgsqlOidInt4Array: Result := 'int4[]';
    PgsqlOidTextArray: Result := 'text[]';
    PgsqlOidVarcharArray: Result := 'varchar[]';
    PgsqlOidInt8Array: Result := 'int8[]';
    PgsqlOidFloat4Array: Result := 'float4[]';
    PgsqlOidFloat8Array: Result := 'float8[]';
    PgsqlOidJsonArray: Result := 'json[]';
    PgsqlOidXmlArray: Result := 'xml[]';
    PgsqlOidDateArray: Result := 'date[]';
    PgsqlOidTimeArray: Result := 'time[]';
    PgsqlOidTimestampArray: Result := 'timestamp[]';
    PgsqlOidTimestamptzArray: Result := 'timestamptz[]';
    PgsqlOidIntervalArray: Result := 'interval[]';
    PgsqlOidNumericArray: Result := 'numeric[]';
    PgsqlOidUuidArray: Result := 'uuid[]';
    PgsqlOidJsonbArray: Result := 'jsonb[]';
  else
    Result := '';
  end;
end;

function PgsqlRegistryArrayOid(AReg: TPgsqlArrayRegistry;
  AElementOid: Int): Int;
begin
  if AReg <> nil then
  begin
    Result := AReg.LookupArray(AElementOid);
    Exit;
  end;
  if PgsqlIsSupportedArrayElement(AElementOid) then
  begin
    Result := PgsqlArrayOidForElement(AElementOid);
    Exit;
  end;
  Result := -1;
end;

function PgsqlRegistryElementOid(AReg: TPgsqlArrayRegistry;
  AArrayOid: Int): Int;
begin
  if AReg <> nil then
  begin
    Result := AReg.LookupElement(AArrayOid);
    Exit;
  end;
  if PgsqlIsKnownArrayOid(AArrayOid) then
  begin
    Result := PgsqlElementOidForArray(AArrayOid);
    Exit;
  end;
  Result := -1;
end;

procedure PgsqlRegisterArrayCodecs(AReg: TPgsqlCodecRegistry);
begin
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidBoolArray, 'bool[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidByteaArray, 'bytea[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidInt2Array, 'int2[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidInt4Array, 'int4[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidTextArray, 'text[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidVarcharArray,
    'varchar[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidInt8Array, 'int8[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidFloat4Array,
    'float4[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidFloat8Array,
    'float8[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidJsonArray, 'json[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidXmlArray, 'xml[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidDateArray, 'date[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidTimeArray, 'time[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidTimestampArray,
    'timestamp[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidTimestamptzArray,
    'timestamptz[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidIntervalArray,
    'interval[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidNumericArray,
    'numeric[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidUuidArray, 'uuid[]'));
  AReg.Register(TPgsqlArrayCodec.Create(PgsqlOidJsonbArray, 'jsonb[]'));
end;

{ --- Dimension / item helpers --- }

function PgsqlDimsProduct(const ADims: TPgsqlArrayDims): Int64;
var
  I: Int;
  P: Int64;
begin
  { Zero dimensions encode the empty array: no elements follow. }
  if Length(ADims) = 0 then
  begin
    Result := 0;
    Exit;
  end;
  P := 1;
  I := 0;
  while I < Length(ADims) do
  begin
    if ADims[I].Length < 0 then
      raise EPgsqlCodecError.Create('PostgreSQL array: negative ' +
        'dimension length');
    if ADims[I].Length = 0 then
    begin
      Result := 0;
      Exit;
    end;
    P := P * Int64(ADims[I].Length);
    if P > Int64(PgsqlMaxArrayElements) then
      raise EPgsqlRangeError.Create('PostgreSQL array: dimension ' +
        'product exceeds ' + IntToStr(PgsqlMaxArrayElements));
    I := I + 1;
  end;
  Result := P;
end;

function PgsqlSingleDim(ALength: Int; ALowerBound: Int): TPgsqlArrayDims;
begin
  SetLength(Result, 1);
  Result[0].Length := ALength;
  Result[0].LowerBound := ALowerBound;
end;

function PgsqlNonNullItem(const AData: string): TPgsqlArrayItem;
begin
  Result.Data := AData;
  Result.IsNull := False;
end;

function PgsqlNullItem: TPgsqlArrayItem;
begin
  Result.Data := '';
  Result.IsNull := True;
end;

{ --- Generic encode / decode --- }

procedure CheckNullFlags(const AValues: Int; const ANulls: array of Boolean);
begin
  if (Length(ANulls) <> 0) and (Length(ANulls) <> AValues) then
    raise EPgsqlCodecError.Create('PostgreSQL array: null flags ' +
      'must be empty or parallel to values');
end;

function PgsqlEncodeArray(AElementOid: Int; const ADims: TPgsqlArrayDims;
  const AItems: TPgsqlArrayItems): TPgsqlArrayBind;
var
  W: TPgsqlWriter;
  I: Int;
  Want: Int64;
  HasNull: Boolean;
  Total: Int64;
begin
  if not PgsqlIsSupportedArrayElement(AElementOid) then
  begin
    PgsqlRaiseUnsupportedConversion(AElementOid, 'array element');
    Exit;
  end;
  if Length(ADims) > PgsqlMaxArrayDims then
    raise EPgsqlCodecError.Create('PostgreSQL array: too many ' +
      'dimensions');
  Want := PgsqlDimsProduct(ADims);
  if (Length(ADims) = 0) and (Length(AItems) <> 0) then
    raise EPgsqlCodecError.Create('PostgreSQL array: ragged array ' +
      '(items without dimensions)');
  if Int64(Length(AItems)) <> Want then
    raise EPgsqlCodecError.Create('PostgreSQL array: ragged array ' +
      '(want ' + IntToStr(Want) + ' elements, got ' +
      IntToStr(Length(AItems)) + ')');
  HasNull := False;
  Total := 12 + Int64(8 * Length(ADims));
  I := 0;
  while I < Length(AItems) do
  begin
    if AItems[I].IsNull then
      HasNull := True
    else
      Total := Total + 4 + Int64(Length(AItems[I].Data));
    if Total > Int64(PgsqlMaxArrayBytes) then
      raise EPgsqlRangeError.Create('PostgreSQL array: encoded size ' +
        'exceeds limit');
    I := I + 1;
  end;
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(Length(ADims));
    if HasNull then
      W.WriteInt32BE(1)
    else
      W.WriteInt32BE(0);
    W.WriteInt32BE(AElementOid);
    I := 0;
    while I < Length(ADims) do
    begin
      W.WriteInt32BE(ADims[I].Length);
      W.WriteInt32BE(ADims[I].LowerBound);
      I := I + 1;
    end;
    I := 0;
    while I < Length(AItems) do
    begin
      if AItems[I].IsNull then
        W.WriteInt32BE(-1)
      else
      begin
        W.WriteInt32BE(Length(AItems[I].Data));
        W.WriteBytes(AItems[I].Data);
      end;
      I := I + 1;
    end;
    Result.Payload := W.ToBytes();
  finally
    W.Free();
  end;
  Result.IsNull := False;
  Result.ArrayOid := PgsqlArrayOidForElement(AElementOid);
  Result.ElementOid := AElementOid;
end;

function PgsqlNullArrayBind(AElementOid: Int): TPgsqlArrayBind;
begin
  Result.IsNull := True;
  Result.ArrayOid := PgsqlArrayOidForElement(AElementOid);
  Result.ElementOid := AElementOid;
  Result.Payload := '';
end;

function PgsqlEmptyArrayBind(AElementOid: Int): TPgsqlArrayBind;
var
  Empty: TPgsqlArrayDims;
  NoItems: TPgsqlArrayItems;
begin
  SetLength(Empty, 0);
  SetLength(NoItems, 0);
  Result := PgsqlEncodeArray(AElementOid, Empty, NoItems);
end;

function PgsqlDecodeArray(const AData: string;
  AArrayOid: Int): TPgsqlDecodedArray;
var
  R: TPgsqlReader;
  NDim, Flags, ElemOid, I, L, Lb, ItemLen: Int;
  Dims: TPgsqlArrayDims;
  Items: TPgsqlArrayItems;
  Want: Int64;
  Elem: string;
begin
  if not PgsqlIsKnownArrayOid(AArrayOid) then
  begin
    PgsqlRaiseUnsupportedConversion(AArrayOid, 'array decode');
    Exit;
  end;
  if Length(AData) > PgsqlMaxArrayBytes then
    raise EPgsqlRangeError.Create('PostgreSQL array: message exceeds ' +
      'size limit');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    if not R.TryReadInt32BE(NDim) then
      raise EPgsqlCodecError.Create('PostgreSQL array: truncated ' +
        'header');
    if not R.TryReadInt32BE(Flags) then
      raise EPgsqlCodecError.Create('PostgreSQL array: truncated ' +
        'header');
    if not R.TryReadInt32BE(ElemOid) then
      raise EPgsqlCodecError.Create('PostgreSQL array: truncated ' +
        'header');
    if (NDim < 0) or (NDim > PgsqlMaxArrayDims) then
      raise EPgsqlCodecError.Create('PostgreSQL array: bad dimension ' +
        'count');
    if (Flags <> 0) and (Flags <> 1) then
      raise EPgsqlCodecError.Create('PostgreSQL array: bad NULL flag');
    if ElemOid <> PgsqlElementOidForArray(AArrayOid) then
      raise EPgsqlCodecError.Create('PostgreSQL array: element OID ' +
        'mismatch');
    if not PgsqlIsSupportedArrayElement(ElemOid) then
    begin
      PgsqlRaiseUnsupportedConversion(ElemOid, 'array element');
      Exit;
    end;
    SetLength(Dims, NDim);
    I := 0;
    while I < NDim do
    begin
      if not R.TryReadInt32BE(L) then
        raise EPgsqlCodecError.Create('PostgreSQL array: truncated ' +
          'dimensions');
      if not R.TryReadInt32BE(Lb) then
        raise EPgsqlCodecError.Create('PostgreSQL array: truncated ' +
          'dimensions');
      if L < 0 then
        raise EPgsqlCodecError.Create('PostgreSQL array: negative ' +
          'dimension length');
      Dims[I].Length := L;
      Dims[I].LowerBound := Lb;
      I := I + 1;
    end;
    Want := PgsqlDimsProduct(Dims);
    if Want > Int64(PgsqlMaxArrayElements) then
      raise EPgsqlRangeError.Create('PostgreSQL array: dimension ' +
        'product exceeds limit');
    if Want > 2147483647 then
      raise EPgsqlRangeError.Create('PostgreSQL array: too many ' +
        'elements');
    SetLength(Items, Int(Want));
    I := 0;
    while I < Length(Items) do
    begin
      if not R.TryReadInt32BE(ItemLen) then
        raise EPgsqlCodecError.Create('PostgreSQL array: truncated ' +
          'element');
      if ItemLen = -1 then
      begin
        Items[I] := PgsqlNullItem();
      end
      else
      begin
        if (ItemLen < -1) or (ItemLen > R.Buffered()) then
          raise EPgsqlCodecError.Create('PostgreSQL array: bad ' +
            'element length');
        if not R.TryReadBytes(ItemLen, Elem) then
          raise EPgsqlCodecError.Create('PostgreSQL array: truncated ' +
            'element payload');
        Items[I] := PgsqlNonNullItem(Elem);
      end;
      I := I + 1;
    end;
    if not R.AtEnd() then
      raise EPgsqlCodecError.Create('PostgreSQL array: trailing bytes');
  finally
    R.Free();
  end;
  Result.ArrayOid := AArrayOid;
  Result.ElementOid := ElemOid;
  Result.Dims := Dims;
  Result.Items := Items;
end;

function PgsqlArrayBindFormatCode: Int;
begin
  Result := 1;
end;

{ --- Typed 1-D conveniences --- }

function PgsqlEncodeBoolArray(const AValues: array of Boolean;
  const ANulls: array of Boolean): TPgsqlArrayBind;
var
  Items: TPgsqlArrayItems;
  I: Int;
begin
  CheckNullFlags(Length(AValues), ANulls);
  SetLength(Items, Length(AValues));
  I := 0;
  while I < Length(AValues) do
  begin
    if (Length(ANulls) > 0) and ANulls[I] then
      Items[I] := PgsqlNullItem()
    else
      Items[I] := PgsqlNonNullItem(PgsqlEncodeBool(AValues[I]));
    I := I + 1;
  end;
  Result := PgsqlEncodeArray(PgsqlOidBool,
    PgsqlSingleDim(Length(AValues), 1), Items);
end;

function PgsqlEncodeInt2Array(const AValues: array of Int64;
  const ANulls: array of Boolean): TPgsqlArrayBind;
var
  Items: TPgsqlArrayItems;
  I: Int;
begin
  CheckNullFlags(Length(AValues), ANulls);
  SetLength(Items, Length(AValues));
  I := 0;
  while I < Length(AValues) do
  begin
    if (Length(ANulls) > 0) and ANulls[I] then
      Items[I] := PgsqlNullItem()
    else
      Items[I] := PgsqlNonNullItem(PgsqlEncodeInt2(AValues[I]));
    I := I + 1;
  end;
  Result := PgsqlEncodeArray(PgsqlOidInt2,
    PgsqlSingleDim(Length(AValues), 1), Items);
end;

function PgsqlEncodeInt4Array(const AValues: array of Int64;
  const ANulls: array of Boolean): TPgsqlArrayBind;
var
  Items: TPgsqlArrayItems;
  I: Int;
begin
  CheckNullFlags(Length(AValues), ANulls);
  SetLength(Items, Length(AValues));
  I := 0;
  while I < Length(AValues) do
  begin
    if (Length(ANulls) > 0) and ANulls[I] then
      Items[I] := PgsqlNullItem()
    else
      Items[I] := PgsqlNonNullItem(PgsqlEncodeInt4(AValues[I]));
    I := I + 1;
  end;
  Result := PgsqlEncodeArray(PgsqlOidInt4,
    PgsqlSingleDim(Length(AValues), 1), Items);
end;

function PgsqlEncodeInt8Array(const AValues: array of Int64;
  const ANulls: array of Boolean): TPgsqlArrayBind;
var
  Items: TPgsqlArrayItems;
  I: Int;
begin
  CheckNullFlags(Length(AValues), ANulls);
  SetLength(Items, Length(AValues));
  I := 0;
  while I < Length(AValues) do
  begin
    if (Length(ANulls) > 0) and ANulls[I] then
      Items[I] := PgsqlNullItem()
    else
      Items[I] := PgsqlNonNullItem(PgsqlEncodeInt8(AValues[I]));
    I := I + 1;
  end;
  Result := PgsqlEncodeArray(PgsqlOidInt8,
    PgsqlSingleDim(Length(AValues), 1), Items);
end;

function PgsqlEncodeFloat4Array(const AValues: array of Float32;
  const ANulls: array of Boolean): TPgsqlArrayBind;
var
  Items: TPgsqlArrayItems;
  I: Int;
begin
  CheckNullFlags(Length(AValues), ANulls);
  SetLength(Items, Length(AValues));
  I := 0;
  while I < Length(AValues) do
  begin
    if (Length(ANulls) > 0) and ANulls[I] then
      Items[I] := PgsqlNullItem()
    else
      Items[I] := PgsqlNonNullItem(PgsqlEncodeFloat4(AValues[I]));
    I := I + 1;
  end;
  Result := PgsqlEncodeArray(PgsqlOidFloat4,
    PgsqlSingleDim(Length(AValues), 1), Items);
end;

function PgsqlEncodeFloat8Array(const AValues: array of Float64;
  const ANulls: array of Boolean): TPgsqlArrayBind;
var
  Items: TPgsqlArrayItems;
  I: Int;
begin
  CheckNullFlags(Length(AValues), ANulls);
  SetLength(Items, Length(AValues));
  I := 0;
  while I < Length(AValues) do
  begin
    if (Length(ANulls) > 0) and ANulls[I] then
      Items[I] := PgsqlNullItem()
    else
      Items[I] := PgsqlNonNullItem(PgsqlEncodeFloat8(AValues[I]));
    I := I + 1;
  end;
  Result := PgsqlEncodeArray(PgsqlOidFloat8,
    PgsqlSingleDim(Length(AValues), 1), Items);
end;

function PgsqlEncodeTextArray(const AValues: array of string;
  const ANulls: array of Boolean): TPgsqlArrayBind;
var
  Items: TPgsqlArrayItems;
  I: Int;
begin
  CheckNullFlags(Length(AValues), ANulls);
  SetLength(Items, Length(AValues));
  I := 0;
  while I < Length(AValues) do
  begin
    if (Length(ANulls) > 0) and ANulls[I] then
      Items[I] := PgsqlNullItem()
    else
      Items[I] := PgsqlNonNullItem(PgsqlEncodeText(AValues[I]));
    I := I + 1;
  end;
  Result := PgsqlEncodeArray(PgsqlOidText,
    PgsqlSingleDim(Length(AValues), 1), Items);
end;

function PgsqlEncodeByteaArray(const AValues: array of string;
  const ANulls: array of Boolean): TPgsqlArrayBind;
var
  Items: TPgsqlArrayItems;
  I: Int;
begin
  CheckNullFlags(Length(AValues), ANulls);
  SetLength(Items, Length(AValues));
  I := 0;
  while I < Length(AValues) do
  begin
    if (Length(ANulls) > 0) and ANulls[I] then
      Items[I] := PgsqlNullItem()
    else
      Items[I] := PgsqlNonNullItem(PgsqlEncodeBytea(AValues[I]));
    I := I + 1;
  end;
  Result := PgsqlEncodeArray(PgsqlOidBytea,
    PgsqlSingleDim(Length(AValues), 1), Items);
end;

function PgsqlEncodeUuidArray(const AValues: array of string;
  const ANulls: array of Boolean): TPgsqlArrayBind;
var
  Items: TPgsqlArrayItems;
  I: Int;
begin
  CheckNullFlags(Length(AValues), ANulls);
  SetLength(Items, Length(AValues));
  I := 0;
  while I < Length(AValues) do
  begin
    if (Length(ANulls) > 0) and ANulls[I] then
      Items[I] := PgsqlNullItem()
    else
      Items[I] := PgsqlNonNullItem(PgsqlEncodeUuidText(AValues[I]));
    I := I + 1;
  end;
  Result := PgsqlEncodeArray(PgsqlOidUuid,
    PgsqlSingleDim(Length(AValues), 1), Items);
end;

function PgsqlEncodeNumericArray(const AValues: array of string;
  const ANulls: array of Boolean): TPgsqlArrayBind;
var
  Items: TPgsqlArrayItems;
  I: Int;
begin
  CheckNullFlags(Length(AValues), ANulls);
  SetLength(Items, Length(AValues));
  I := 0;
  while I < Length(AValues) do
  begin
    if (Length(ANulls) > 0) and ANulls[I] then
      Items[I] := PgsqlNullItem()
    else
      Items[I] := PgsqlNonNullItem(PgsqlEncodeNumeric(AValues[I]));
    I := I + 1;
  end;
  Result := PgsqlEncodeArray(PgsqlOidNumeric,
    PgsqlSingleDim(Length(AValues), 1), Items);
end;

{ --- Typed readers --- }

procedure CheckElement(const A: TPgsqlDecodedArray; AWant: Int);
begin
  if A.ElementOid <> AWant then
    PgsqlRaiseUnsupportedConversion(A.ElementOid, 'array element read');
end;

procedure PgsqlReadBoolArray(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlBooleanArray; out ANulls: TPgsqlBooleanArray);
var
  I: Int;
begin
  CheckElement(A, PgsqlOidBool);
  SetLength(AValues, Length(A.Items));
  SetLength(ANulls, Length(A.Items));
  I := 0;
  while I < Length(A.Items) do
  begin
    ANulls[I] := A.Items[I].IsNull;
    if A.Items[I].IsNull then
      AValues[I] := False
    else
      AValues[I] := PgsqlDecodeBool(A.Items[I].Data);
    I := I + 1;
  end;
end;

procedure PgsqlReadInt2Array(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlInt64Array; out ANulls: TPgsqlBooleanArray);
var
  I: Int;
begin
  CheckElement(A, PgsqlOidInt2);
  SetLength(AValues, Length(A.Items));
  SetLength(ANulls, Length(A.Items));
  I := 0;
  while I < Length(A.Items) do
  begin
    ANulls[I] := A.Items[I].IsNull;
    if A.Items[I].IsNull then
      AValues[I] := 0
    else
      AValues[I] := PgsqlDecodeInt2(A.Items[I].Data);
    I := I + 1;
  end;
end;

procedure PgsqlReadInt4Array(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlInt64Array; out ANulls: TPgsqlBooleanArray);
var
  I: Int;
begin
  CheckElement(A, PgsqlOidInt4);
  SetLength(AValues, Length(A.Items));
  SetLength(ANulls, Length(A.Items));
  I := 0;
  while I < Length(A.Items) do
  begin
    ANulls[I] := A.Items[I].IsNull;
    if A.Items[I].IsNull then
      AValues[I] := 0
    else
      AValues[I] := PgsqlDecodeInt4(A.Items[I].Data);
    I := I + 1;
  end;
end;

procedure PgsqlReadInt8Array(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlInt64Array; out ANulls: TPgsqlBooleanArray);
var
  I: Int;
begin
  CheckElement(A, PgsqlOidInt8);
  SetLength(AValues, Length(A.Items));
  SetLength(ANulls, Length(A.Items));
  I := 0;
  while I < Length(A.Items) do
  begin
    ANulls[I] := A.Items[I].IsNull;
    if A.Items[I].IsNull then
      AValues[I] := 0
    else
      AValues[I] := PgsqlDecodeInt8(A.Items[I].Data);
    I := I + 1;
  end;
end;

procedure PgsqlReadFloat4Array(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlFloat32Array; out ANulls: TPgsqlBooleanArray);
var
  I: Int;
begin
  CheckElement(A, PgsqlOidFloat4);
  SetLength(AValues, Length(A.Items));
  SetLength(ANulls, Length(A.Items));
  I := 0;
  while I < Length(A.Items) do
  begin
    ANulls[I] := A.Items[I].IsNull;
    if A.Items[I].IsNull then
      AValues[I] := 0
    else
      AValues[I] := PgsqlDecodeFloat4(A.Items[I].Data);
    I := I + 1;
  end;
end;

procedure PgsqlReadFloat8Array(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlFloat64Array; out ANulls: TPgsqlBooleanArray);
var
  I: Int;
begin
  CheckElement(A, PgsqlOidFloat8);
  SetLength(AValues, Length(A.Items));
  SetLength(ANulls, Length(A.Items));
  I := 0;
  while I < Length(A.Items) do
  begin
    ANulls[I] := A.Items[I].IsNull;
    if A.Items[I].IsNull then
      AValues[I] := 0
    else
      AValues[I] := PgsqlDecodeFloat8(A.Items[I].Data);
    I := I + 1;
  end;
end;

procedure PgsqlReadTextArray(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlStringArray; out ANulls: TPgsqlBooleanArray);
var
  I: Int;
begin
  CheckElement(A, PgsqlOidText);
  SetLength(AValues, Length(A.Items));
  SetLength(ANulls, Length(A.Items));
  I := 0;
  while I < Length(A.Items) do
  begin
    ANulls[I] := A.Items[I].IsNull;
    if A.Items[I].IsNull then
      AValues[I] := ''
    else
      AValues[I] := PgsqlDecodeText(A.Items[I].Data);
    I := I + 1;
  end;
end;

procedure PgsqlReadByteaArray(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlStringArray; out ANulls: TPgsqlBooleanArray);
var
  I: Int;
begin
  CheckElement(A, PgsqlOidBytea);
  SetLength(AValues, Length(A.Items));
  SetLength(ANulls, Length(A.Items));
  I := 0;
  while I < Length(A.Items) do
  begin
    ANulls[I] := A.Items[I].IsNull;
    if A.Items[I].IsNull then
      AValues[I] := ''
    else
      AValues[I] := PgsqlDecodeBytea(A.Items[I].Data);
    I := I + 1;
  end;
end;

procedure PgsqlReadUuidArray(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlStringArray; out ANulls: TPgsqlBooleanArray);
var
  I: Int;
begin
  CheckElement(A, PgsqlOidUuid);
  SetLength(AValues, Length(A.Items));
  SetLength(ANulls, Length(A.Items));
  I := 0;
  while I < Length(A.Items) do
  begin
    ANulls[I] := A.Items[I].IsNull;
    if A.Items[I].IsNull then
      AValues[I] := ''
    else
      AValues[I] := PgsqlDecodeUuidText(A.Items[I].Data);
    I := I + 1;
  end;
end;

procedure PgsqlReadNumericArray(const A: TPgsqlDecodedArray;
  out AValues: TPgsqlStringArray; out ANulls: TPgsqlBooleanArray);
var
  I: Int;
begin
  CheckElement(A, PgsqlOidNumeric);
  SetLength(AValues, Length(A.Items));
  SetLength(ANulls, Length(A.Items));
  I := 0;
  while I < Length(A.Items) do
  begin
    ANulls[I] := A.Items[I].IsNull;
    if A.Items[I].IsNull then
      AValues[I] := ''
    else
      AValues[I] := PgsqlDecodeNumeric(A.Items[I].Data);
    I := I + 1;
  end;
end;

end.
