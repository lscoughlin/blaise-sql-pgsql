{  PostgreSQL wire driver — byte reader/writer. Pgsql.Proto.Wire builds typed
  frames and incremental field streaming; this unit freezes the underlying
  big-endian primitives and the incremental-feed reader every later
  implementation area builds on.

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Proto.IO;

interface

uses
  SysUtils, StrUtils;

type
  { Base error for the driver. Later cards raise this (or a descendant) for
    deterministic protocol violations; transport/auth/codec layers add their
    own descendants without changing these catch sites. }
  EPgsqlError = class(Exception);

  { Raised for malformed frames: truncation, impossible lengths, missing
    terminators. Always deterministic — never a timeout or I/O failure. }
  EPgsqlFrameError = class(EPgsqlError);

  { Incremental big-endian writer. Accumulates an owned byte string that the
    caller sends when complete. Strings are raw bytes throughout. }
  TPgsqlWriter = class
  private
    FBuilder: TStringBuilder;
  public
    constructor Create;
    destructor Destroy; override;
    procedure WriteByte(B: Byte);
    procedure WriteInt16BE(V: Int);
    procedure WriteInt32BE(V: Int);
    { Raw bytes, no length prefix. }
    procedure WriteBytes(const S: string);
    { Bytes followed by a single NUL terminator. }
    procedure WriteCString(const S: string);
    { Int32 byte length followed by the bytes (NOT NUL-terminated). }
    procedure WriteCounted(const S: string);
    function ToBytes: string;
    procedure Reset;
    function GetLength: Int;
    property Length: Int read GetLength;
  end;

  { Incremental big-endian reader over one-byte or coalesced feeds.
    Feed() appends bytes; Try* consumes only on success, so a partial frame
    stays buffered until the rest arrives. Positions are zero-based byte
    offsets. Callers must check bounds before allocation (G1 enforces caps). }
  TPgsqlReader = class
  private
    FBuf: string;
    FPos: Int;
    procedure Compact;
    function PeekInt32(AOffset: Int; out V: Int): Boolean;
  public
    constructor Create;
    destructor Destroy; override;
    { Append a chunk (one byte or many). Never raises. }
    procedure Feed(const AChunk: string);
    { Bytes buffered but not yet consumed. }
    function Buffered: Int;
    { True when every fed byte was consumed. }
    function AtEnd: Boolean;
    function TryReadByte(out B: Byte): Boolean;
    function TryReadInt16BE(out V: Int): Boolean;
    function TryReadInt32BE(out V: Int): Boolean;
    function TryReadBytes(ACount: Int; out S: string): Boolean;
    { Read up to the next NUL (terminator consumed, not returned). False when
      no NUL is buffered yet; -1 lengths are decoded by field readers (G1),
      never here. }
    function TryReadCString(out S: string): Boolean;
    { Byte offset of the next unread byte (diagnostics only). }
    property Position: Int read FPos;
    { Move the read cursor back (framing rollback only): 0 <= APos <= fed
      bytes. Raises EPgsqlFrameError when out of range. }
    procedure RewindTo(APos: Int);
  end;

{ Slice [AOffset, AOffset + ACount) out of S as a fresh owned string.
  Raises EPgsqlFrameError when out of range. }
function PgsqlSlice(const S: string; AOffset, ACount: Int): string;

{ Full wire bytes of a tagged frame: tag byte + Int32 length (itself
  included) + payload. }
function PgsqlEncodeTaggedFrame(ATag: Byte; const APayload: string): string;

{ Full wire bytes of an untagged frame (startup / SSLRequest / cancel):
  Int32 total length (itself included) + payload. }
function PgsqlEncodeUntaggedFrame(const APayload: string): string;

implementation

function PgsqlSlice(const S: string; AOffset, ACount: Int): string;
var
  SB: TStringBuilder;
  I: Int;
begin
  if (AOffset < 0) or (ACount < 0) or (AOffset + ACount > Length(S)) then
    raise EPgsqlFrameError.Create('PgsqlSlice out of range: offset=' +
      IntToStr(AOffset) + ' count=' + IntToStr(ACount) +
      ' len=' + IntToStr(Length(S)));
  SB := TStringBuilder.Create();
  try
    I := 0;
    while I < ACount do
    begin
      SB.AppendByte(Byte(S[AOffset + I]));
      I := I + 1;
    end;
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

function PgsqlEncodeTaggedFrame(ATag: Byte; const APayload: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(ATag);
    W.WriteInt32BE(4 + Length(APayload));
    W.WriteBytes(APayload);
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlEncodeUntaggedFrame(const APayload: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(4 + Length(APayload));
    W.WriteBytes(APayload);
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

{ TPgsqlWriter }

constructor TPgsqlWriter.Create;
begin
  inherited Create();
  FBuilder := TStringBuilder.Create();
end;

destructor TPgsqlWriter.Destroy;
begin
  FBuilder.Free();
  inherited Destroy();
end;

procedure TPgsqlWriter.WriteByte(B: Byte);
begin
  FBuilder.AppendByte(B);
end;

procedure TPgsqlWriter.WriteInt16BE(V: Int);
begin
  FBuilder.AppendByte(Byte((V shr 8) and $FF));
  FBuilder.AppendByte(Byte(V and $FF));
end;

procedure TPgsqlWriter.WriteInt32BE(V: Int);
begin
  FBuilder.AppendByte(Byte((V shr 24) and $FF));
  FBuilder.AppendByte(Byte((V shr 16) and $FF));
  FBuilder.AppendByte(Byte((V shr 8) and $FF));
  FBuilder.AppendByte(Byte(V and $FF));
end;

procedure TPgsqlWriter.WriteBytes(const S: string);
begin
  FBuilder.Append(S);
end;

procedure TPgsqlWriter.WriteCString(const S: string);
begin
  FBuilder.Append(S);
  FBuilder.AppendByte(0);
end;

procedure TPgsqlWriter.WriteCounted(const S: string);
begin
  WriteInt32BE(Length(S));
  FBuilder.Append(S);
end;

function TPgsqlWriter.ToBytes: string;
begin
  Result := FBuilder.ToString();
end;

procedure TPgsqlWriter.Reset;
begin
  FBuilder.Clear();
end;

function TPgsqlWriter.GetLength: Int;
begin
  Result := FBuilder.Length;
end;

{ TPgsqlReader }

constructor TPgsqlReader.Create;
begin
  inherited Create();
  FBuf := '';
  FPos := 0;
end;

destructor TPgsqlReader.Destroy;
begin
  inherited Destroy();
end;

procedure TPgsqlReader.Compact;
begin
  { Drop consumed prefix once it dominates the buffer, keeping memory bounded
    for long-lived sessions (G9 streams DataRow frames through one reader). }
  if (FPos > 4096) and (FPos > Length(FBuf) div 2) then
  begin
    FBuf := PgsqlSlice(FBuf, FPos, Length(FBuf) - FPos);
    FPos := 0;
  end;
end;

procedure TPgsqlReader.Feed(const AChunk: string);
begin
  if Length(AChunk) = 0 then
    Exit;
  Compact();
  FBuf := FBuf + AChunk;
end;

function TPgsqlReader.Buffered: Int;
begin
  Result := Length(FBuf) - FPos;
end;

function TPgsqlReader.AtEnd: Boolean;
begin
  Result := FPos >= Length(FBuf);
end;

function TPgsqlReader.PeekInt32(AOffset: Int; out V: Int): Boolean;
var
  Base: Int;
begin
  Base := FPos + AOffset;
  if (Base < 0) or (Base + 4 > Length(FBuf)) then
  begin
    V := 0;
    Result := False;
    Exit;
  end;
  V := (Int(Byte(FBuf[Base])) shl 24) or
       (Int(Byte(FBuf[Base + 1])) shl 16) or
       (Int(Byte(FBuf[Base + 2])) shl 8) or
       Int(Byte(FBuf[Base + 3]));
  { Sign-extend: -1 arrives as $FFFFFFFF (NULL markers, typmod -1). }
  if V >= 2147483648 then
    V := V - 4294967296;
  Result := True;
end;

function TPgsqlReader.TryReadByte(out B: Byte): Boolean;
begin
  if Buffered() < 1 then
  begin
    B := 0;
    Result := False;
    Exit;
  end;
  B := Byte(FBuf[FPos]);
  FPos := FPos + 1;
  Result := True;
end;

function TPgsqlReader.TryReadInt16BE(out V: Int): Boolean;
begin
  if Buffered() < 2 then
  begin
    V := 0;
    Result := False;
    Exit;
  end;
  V := (Int(Byte(FBuf[FPos])) shl 8) or Int(Byte(FBuf[FPos + 1]));
  FPos := FPos + 2;
  Result := True;
end;

function TPgsqlReader.TryReadInt32BE(out V: Int): Boolean;
begin
  if not PeekInt32(0, V) then
  begin
    V := 0;
    Result := False;
    Exit;
  end;
  FPos := FPos + 4;
  Result := True;
end;

function TPgsqlReader.TryReadBytes(ACount: Int; out S: string): Boolean;
begin
  if (ACount < 0) or (Buffered() < ACount) then
  begin
    S := '';
    Result := False;
    Exit;
  end;
  S := PgsqlSlice(FBuf, FPos, ACount);
  FPos := FPos + ACount;
  Result := True;
end;

procedure TPgsqlReader.RewindTo(APos: Int);
begin
  if (APos < 0) or (APos > Length(FBuf)) then
    raise EPgsqlFrameError.Create('RewindTo out of range: pos=' +
      IntToStr(APos) + ' fed=' + IntToStr(Length(FBuf)));
  FPos := APos;
end;

function TPgsqlReader.TryReadCString(out S: string): Boolean;
var
  SB: TStringBuilder;
  I: Int;
begin
  I := FPos;
  while (I < Length(FBuf)) and (Byte(FBuf[I]) <> 0) do
    I := I + 1;
  if I >= Length(FBuf) then
  begin
    { No terminator buffered yet — leave the reader untouched. }
    S := '';
    Result := False;
    Exit;
  end;
  SB := TStringBuilder.Create();
  try
    while FPos < I do
    begin
      SB.AppendByte(Byte(FBuf[FPos]));
      FPos := FPos + 1;
    end;
    S := SB.ToString();
  finally
    SB.Free();
  end;
  { Consume the NUL itself. }
  FPos := FPos + 1;
  Result := True;
end;

end.
