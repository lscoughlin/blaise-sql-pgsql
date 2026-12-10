{  PostgreSQL wire driver — message ownership. Messages are either owned values
  (complete frame bytes held by a class the holder frees) or bounded views
  (offset/length into a retained buffer string; ARC keeps the buffer alive
  while the view record lives). Pgsql.Proto.Wire owns typed frame parsing; no
  third message representation should be introduced.

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Proto.Messages;

interface

uses
  SysUtils, Pgsql.Proto.IO;

type
  { Complete backend or frontend frame. The tag byte is present exactly when
    HasTag is True (startup/SSLRequest/cancel frames are untagged). Payload
    holds the frame body AFTER the length word — never the length itself. }
  TPgsqlOwnedMessage = class
  private
    FHasTag: Boolean;
    FTag: Byte;
    FPayload: string;
    function GetTag: Byte;
    function GetHasTag: Boolean;
    function GetPayload: string;
  public
    constructor CreateTagged(ATag: Byte; const APayload: string);
    constructor CreateUntagged(const APayload: string);
    destructor Destroy; override;
    { Full wire bytes, ready to send (tag + length + payload, or length +
      payload when untagged). }
    function Encode: string;
    { Body length in bytes (payload only). }
    function BodyLength: Int;
    property HasTag: Boolean read GetHasTag;
    property Tag: Byte read GetTag;
    property Payload: string read GetPayload;
  end;

  { Bounded view into a retained buffer: bytes
    [BodyOffset, BodyOffset + BodyLength) of Buffer. Copying the record keeps
    Buffer alive, so the view is valid while the record is reachable — no
    dangling slices. Use for zero-copy DataRow/field parsing (G1, G8, G9). }
  TPgsqlFrameView = record
    Buffer: string;
    BodyOffset: Int;
    BodyLength: Int;
    HasTag: Boolean;
    Tag: Byte;
  end;

{ View the whole payload of an owned message without copying. }
function PgsqlViewOf(const AMsg: TPgsqlOwnedMessage): TPgsqlFrameView;

{ Copy the viewed bytes into a fresh owned string. }
function PgsqlViewBytes(const AView: TPgsqlFrameView): string;

{ Take one tagged frame (tag + Int32 length + body) from the reader.
  Returns True with an owned message, or False when the frame is incomplete
  (reader rewound to the frame start). Raises EPgsqlFrameError on impossible
  lengths. G1 owns the tag registry; G0 accepts any tag here. }
function PgsqlTakeTaggedFrame(AReader: TPgsqlReader; out AMsg: TPgsqlOwnedMessage): Boolean;

{ Take one untagged frame (Int32 total length + body) from the reader.
  Same partial-frame contract as PgsqlTakeTaggedFrame. }
function PgsqlTakeUntaggedFrame(AReader: TPgsqlReader; out AMsg: TPgsqlOwnedMessage): Boolean;

const
  { Largest single frame body this driver will buffer (16 MB). Larger length
    words are rejected before allocation (G1 enforces field-level caps). }
  PgsqlMaxFrameBody = 16 * 1024 * 1024;

implementation

{ TPgsqlOwnedMessage }

constructor TPgsqlOwnedMessage.CreateTagged(ATag: Byte; const APayload: string);
begin
  inherited Create();
  FHasTag := True;
  FTag := ATag;
  FPayload := APayload;
end;

constructor TPgsqlOwnedMessage.CreateUntagged(const APayload: string);
begin
  inherited Create();
  FHasTag := False;
  FTag := 0;
  FPayload := APayload;
end;

destructor TPgsqlOwnedMessage.Destroy;
begin
  inherited Destroy();
end;

function TPgsqlOwnedMessage.GetTag: Byte;
begin
  Result := FTag;
end;

function TPgsqlOwnedMessage.GetHasTag: Boolean;
begin
  Result := FHasTag;
end;

function TPgsqlOwnedMessage.GetPayload: string;
begin
  Result := FPayload;
end;

function TPgsqlOwnedMessage.Encode: string;
begin
  if FHasTag then
    Result := PgsqlEncodeTaggedFrame(FTag, FPayload)
  else
    Result := PgsqlEncodeUntaggedFrame(FPayload);
end;

function TPgsqlOwnedMessage.BodyLength: Int;
begin
  Result := Length(FPayload);
end;

function PgsqlViewOf(const AMsg: TPgsqlOwnedMessage): TPgsqlFrameView;
begin
  Result.Buffer := AMsg.Payload;
  Result.BodyOffset := 0;
  Result.BodyLength := Length(AMsg.Payload);
  Result.HasTag := AMsg.HasTag;
  Result.Tag := AMsg.Tag;
end;

function PgsqlViewBytes(const AView: TPgsqlFrameView): string;
begin
  Result := PgsqlSlice(AView.Buffer, AView.BodyOffset, AView.BodyLength);
end;

function PgsqlTakeTaggedFrame(AReader: TPgsqlReader; out AMsg: TPgsqlOwnedMessage): Boolean;
var
  Start: Int;
  Tag: Byte;
  Len: Int;
  Body: string;
begin
  AMsg := nil;
  Start := AReader.Position;
  if not AReader.TryReadByte(Tag) then
  begin
    Result := False;
    Exit;
  end;
  if not AReader.TryReadInt32BE(Len) then
  begin
    AReader.RewindTo(Start);
    Result := False;
    Exit;
  end;
  if (Len < 4) or (Len - 4 > PgsqlMaxFrameBody) then
  begin
    AReader.RewindTo(Start);
    raise EPgsqlFrameError.Create('Bad tagged frame length: len=' +
      IntToStr(Len) + ' tag=' + IntToStr(Tag));
  end;
  if AReader.Buffered() < Len - 4 then
  begin
    AReader.RewindTo(Start);
    Result := False;
    Exit;
  end;
  if not AReader.TryReadBytes(Len - 4, Body) then
  begin
    AReader.RewindTo(Start);
    Result := False;
    Exit;
  end;
  AMsg := TPgsqlOwnedMessage.CreateTagged(Tag, Body);
  Result := True;
end;

function PgsqlTakeUntaggedFrame(AReader: TPgsqlReader; out AMsg: TPgsqlOwnedMessage): Boolean;
var
  Start: Int;
  Len: Int;
  Body: string;
begin
  AMsg := nil;
  Start := AReader.Position;
  if not AReader.TryReadInt32BE(Len) then
  begin
    Result := False;
    Exit;
  end;
  if (Len < 4) or (Len - 4 > PgsqlMaxFrameBody) then
  begin
    AReader.RewindTo(Start);
    raise EPgsqlFrameError.Create('Bad untagged frame length: len=' +
      IntToStr(Len));
  end;
  if AReader.Buffered() < Len - 4 then
  begin
    AReader.RewindTo(Start);
    Result := False;
    Exit;
  end;
  if not AReader.TryReadBytes(Len - 4, Body) then
  begin
    AReader.RewindTo(Start);
    Result := False;
    Exit;
  end;
  AMsg := TPgsqlOwnedMessage.CreateUntagged(Body);
  Result := True;
end;

end.
