{  PostgreSQL wire driver — fixture harness. Scripted duplex peer and fake clock
  for frame/session tests. all protocol, codec and session suites reuse these
  doubles so protocol, codec and session tests never need a live server: the
  scripted transport replays hand-checked backend bytes (split at any chunk
  size, including one-byte reads) and records frontend writes for golden
  comparison.}

unit Pgsql.Test.Harness;

interface

uses
  SysUtils, StrUtils, Pgsql.Proto.IO, Pgsql.Proto.Transport;

type
  { Scripted duplex peer. Inbound holds the backend's bytes; each ReadFull
    delivers them in chunks of at most ChunkSize (partial TCP delivery),
    looping until ACount is satisfied or the script is exhausted (short only
    at EOF). Outbound records every byte the frontend wrote. }
  TScriptedTransport = class(TObject, IPgsqlTransport)
  private
    FInbound: string;
    FPos: Int;
    FChunkSize: Int;
    FOutbox: string;
    FClosed: Boolean;
    function GetOutbox: string;
    function GetInboundRemaining: Int;
  public
    constructor Create(const AScript: string; AChunkSize: Int);
    destructor Destroy; override;
    function ReadFull(ACount: Int; ADeadlineMs: Int64): string;
    function WriteAll(const AData: string; ADeadlineMs: Int64): Boolean;
    procedure Close;
    function IsClosed: Boolean;
    property Outbox: string read GetOutbox;
    property InboundRemaining: Int read GetInboundRemaining;
    property ChunkSize: Int read FChunkSize;
  end;

  { Controllable monotonic clock for deadline/barrier tests. }
  TFakeClock = class(TObject, IPgsqlClock)
  private
    FNow: Int64;
  public
    constructor Create(AStartMs: Int64);
    function NowMs: Int64;
    procedure Advance(ADeltaMs: Int64);
    procedure SetNow(ANewMs: Int64);
  end;

implementation

{ TScriptedTransport }

constructor TScriptedTransport.Create(const AScript: string; AChunkSize: Int);
begin
  inherited Create();
  FInbound := AScript;
  FPos := 0;
  if AChunkSize < 1 then
    FChunkSize := 1
  else
    FChunkSize := AChunkSize;
  FOutbox := '';
  FClosed := False;
end;

destructor TScriptedTransport.Destroy;
begin
  inherited Destroy();
end;

function TScriptedTransport.GetOutbox: string;
begin
  Result := FOutbox;
end;

function TScriptedTransport.GetInboundRemaining: Int;
begin
  Result := Length(FInbound) - FPos;
end;

function TScriptedTransport.ReadFull(ACount: Int; ADeadlineMs: Int64): string;
var
  SB: TStringBuilder;
  Take: Int;
begin
  SB := TStringBuilder.Create();
  try
    while (SB.Length < ACount) and (FPos < Length(FInbound)) and not FClosed do
    begin
      Take := FChunkSize;
      if Take > ACount - SB.Length then
        Take := ACount - SB.Length;
      if Take > Length(FInbound) - FPos then
        Take := Length(FInbound) - FPos;
      SB.Append(PgsqlSlice(FInbound, FPos, Take));
      FPos := FPos + Take;
    end;
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

function TScriptedTransport.WriteAll(const AData: string; ADeadlineMs: Int64): Boolean;
begin
  if FClosed then
  begin
    Result := False;
    Exit;
  end;
  FOutbox := FOutbox + AData;
  Result := True;
end;

procedure TScriptedTransport.Close;
begin
  FClosed := True;
end;

function TScriptedTransport.IsClosed: Boolean;
begin
  Result := FClosed;
end;

{ TFakeClock }

constructor TFakeClock.Create(AStartMs: Int64);
begin
  inherited Create();
  FNow := AStartMs;
end;

function TFakeClock.NowMs: Int64;
begin
  Result := FNow;
end;

procedure TFakeClock.Advance(ADeltaMs: Int64);
begin
  FNow := FNow + ADeltaMs;
end;

procedure TFakeClock.SetNow(ANewMs: Int64);
begin
  FNow := ANewMs;
end;

end.
