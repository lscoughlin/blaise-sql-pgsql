{  PostgreSQL wire driver — OID constants and codec registry.
  Pgsql.Codecs.Scalar and Pgsql.Codecs.Rich own binary encode/decode per type;
  this unit freezes the type-OID vocabulary and the lookup contract so
  RowDescription decoding and Bind format selection can name types before
  values are encoded or decoded. Unknown OID/format pairs are preserved as
  bounded raw payloads — never silently converted.

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Proto.Oids;

interface

uses
  SysUtils, Pgsql.Proto.IO;

const
  PgsqlOidBool = 16;
  PgsqlOidBytea = 17;
  { name (fixed-length session identifiers like current_user) decodes
    as text; oid (catalog object ids) decodes as an integer. Z1 needs
    both for session and pg_catalog reads. }
  PgsqlOidNameType = 19;
  PgsqlOidInt8 = 20;
  PgsqlOidInt2 = 21;
  PgsqlOidInt4 = 23;
  PgsqlOidText = 25;
  PgsqlOidOidType = 26;
  PgsqlOidJson = 114;
  PgsqlOidXml = 142;
  PgsqlOidFloat4 = 700;
  PgsqlOidFloat8 = 701;
  PgsqlOidVarchar = 1043;
  PgsqlOidDate = 1082;
  PgsqlOidTimestamp = 1114;
  PgsqlOidTimestamptz = 1184;
  PgsqlOidInterval = 1186;
  PgsqlOidNumeric = 1700;
  PgsqlOidUuid = 2950;
  PgsqlOidJsonb = 3802;

type
  { Wire format of one value: text or binary. The driver binds and reads
    binary (format code 1) for every supported type (G5/G8); text survives
    only for unknown-type passthrough. }
  TPgsqlFormat = (
    fmtText,
    fmtBinary
  );

  { One type codec (G5/G6 implement). Oid selects the PostgreSQL type,
    Format the wire representation. Encode/decode bodies arrive with those
    cards; the registry below already speaks this shape. }
  IPgsqlCodec = interface
    function Oid: Int;
    function Format: TPgsqlFormat;
    function TypeName: string;
  end;

  { OID + format dispatch. Register is called once per codec at startup;
    Find returns nil for unknown pairs and the caller preserves the raw
    bytes with unsupported-conversion behavior. Linear scan: the registry
    holds dozens of entries and lookup is not hot (G8 caches per statement). }
  TPgsqlCodecRegistry = class
  private
    FCodecs: array of IPgsqlCodec;
    function GetCount: Int;
  public
    constructor Create;
    destructor Destroy; override;
    procedure Register(ACodec: IPgsqlCodec);
    function Find(AOid: Int; AFormat: TPgsqlFormat): IPgsqlCodec;
    property Count: Int read GetCount;
  end;

{ Human name for a well-known OID, '' when unknown (never raises). }
function PgsqlOidName(AOid: Int): string;

implementation

function PgsqlOidName(AOid: Int): string;
begin
  case AOid of
    PgsqlOidBool: Result := 'bool';
    PgsqlOidBytea: Result := 'bytea';
    PgsqlOidInt8: Result := 'int8';
    PgsqlOidInt2: Result := 'int2';
    PgsqlOidInt4: Result := 'int4';
    PgsqlOidText: Result := 'text';
    PgsqlOidNameType: Result := 'name';
    PgsqlOidOidType: Result := 'oid';
    PgsqlOidJson: Result := 'json';
    PgsqlOidXml: Result := 'xml';
    PgsqlOidFloat4: Result := 'float4';
    PgsqlOidFloat8: Result := 'float8';
    PgsqlOidVarchar: Result := 'varchar';
    PgsqlOidDate: Result := 'date';
    PgsqlOidTimestamp: Result := 'timestamp';
    PgsqlOidTimestamptz: Result := 'timestamptz';
    PgsqlOidInterval: Result := 'interval';
    PgsqlOidNumeric: Result := 'numeric';
    PgsqlOidUuid: Result := 'uuid';
    PgsqlOidJsonb: Result := 'jsonb';
  else
    Result := '';
  end;
end;

{ TPgsqlCodecRegistry }

constructor TPgsqlCodecRegistry.Create;
begin
  inherited Create();
  SetLength(FCodecs, 0);
end;

destructor TPgsqlCodecRegistry.Destroy;
begin
  SetLength(FCodecs, 0);
  inherited Destroy();
end;

function TPgsqlCodecRegistry.GetCount: Int;
begin
  Result := Length(FCodecs);
end;

procedure TPgsqlCodecRegistry.Register(ACodec: IPgsqlCodec);
begin
  if ACodec = nil then
    raise EPgsqlError.Create('TPgsqlCodecRegistry.Register: nil codec');
  SetLength(FCodecs, Length(FCodecs) + 1);
  FCodecs[High(FCodecs)] := ACodec;
end;

function TPgsqlCodecRegistry.Find(AOid: Int; AFormat: TPgsqlFormat): IPgsqlCodec;
var
  I: Int;
begin
  I := 0;
  while I < Length(FCodecs) do
  begin
    if (FCodecs[I].Oid() = AOid) and (FCodecs[I].Format() = AFormat) then
    begin
      Result := FCodecs[I];
      Exit;
    end;
    I := I + 1;
  end;
  Result := nil;
end;

end.
