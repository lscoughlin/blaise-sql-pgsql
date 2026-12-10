{ PostgreSQL wire driver — exact rich-type binary codecs.

  NUMERIC base-10000 digits (sign, weight, dscale preserved — declared
  scale and native identity survive the round-trip), binary date / time /
  timestamp / timestamptz and fixed-duration interval following the
  design's temporal mapping, JSON / JSONB (format version checked) / XML.
  Epoch and unit conversion are checked BEFORE narrowing or scaling, so
  overflow raises instead of wrapping. Civil fields decode independently
  of the session zone; timestamptz decodes as an instant with no original
  offset. Sub-microsecond binds, unrepresentable reads and calendar
  intervals read as a plain duration raise. Non-finite numerics (NaN and
  both infinities) round-trip. Float64 is never a decimal intermediary —
  NUMERIC text is built digit by digit. Every element function works on
  the bare value bytes, so the same routines serve future array element
  codecs. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Codecs.Rich;

interface

uses
  SysUtils, StrUtils,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Oids,
  Pgsql.Codecs.Scalar;

const
  { NUMERIC sign codes (sign mask $C000). }
  PgsqlNumericPos = 0;
  PgsqlNumericNeg = $4000;
  PgsqlNumericNan = $C000;
  PgsqlNumericPInf = $D000;
  PgsqlNumericNInf = $F000;
  PgsqlNumericBase = 10000;

  { Date sentinels (int32). }
  PgsqlDateInfinityPos = 2147483647;
  PgsqlDateInfinityNeg = -2147483648;

  { Microseconds per day; time and timestamp are int64 microsecond counts. }
  PgsqlMicrosPerDay = 86400000000;

  { JSONB binary format version byte. }
  PgsqlJsonbVersion = 1;

type
  { One instant on the PostgreSQL timeline: microseconds since
    2000-01-01 00:00:00 UTC. timestamptz decodes to this with no original
    offset retained. }
  TPgsqlInstant = record
    Micros: Int64;
  end;

  { Fixed interval value: exact months / days / microseconds fields. }
  TPgsqlInterval = record
    Micros: Int64;
    Days: Int;
    Months: Int;
  end;

{ --- NUMERIC --- }

{ Decimal text (optional sign, digits, optional fraction, optional
  exponent; 'NaN', 'Infinity', '-Infinity') to binary NUMERIC.
  Declared scale is preserved: '1.50' keeps dscale 2. Raises
  EPgsqlCodecError on malformed text, EPgsqlRangeError past int16 limits. }
function PgsqlEncodeNumeric(const ADecimal: string): string;
{ Binary NUMERIC to canonical decimal text ('NaN', 'Infinity',
  '-Infinity' for the specials). Raises EPgsqlCodecError on truncation,
  digit-count mismatch or unrepresentable payloads. }
function PgsqlDecodeNumeric(const AData: string): string;
{ Exact NUMERIC binary for an unsigned 64-bit value (the G5 overflow
  alternative). }
function PgsqlEncodeNumericFromUInt64(AValue: UInt64): string;
{ True when the binary NUMERIC is NaN. }
function PgsqlNumericIsNan(const AData: string): Boolean;

{ --- Date (int32 days since 2000-01-01) --- }

function PgsqlDaysFromCivil(AYear, AMonth, ADay: Int): Int64;
procedure PgsqlCivilFromDays(ADays: Int64; out AYear, AMonth, ADay: Int);
function PgsqlEncodeDate(AYear, AMonth, ADay: Int): string;
procedure PgsqlDecodeDate(const AData: string;
  out AYear, AMonth, ADay: Int);
function PgsqlEncodeDateInfinity(APositive: Boolean): string;
function PgsqlDecodeDateIsInfinity(const AData: string;
  out APositive: Boolean): Boolean;

{ --- Time (int64 microseconds since midnight; 24:00:00 allowed) --- }

function PgsqlEncodeTime(AHour, AMinute, ASecond, AMicros: Int): string;
procedure PgsqlDecodeTime(const AData: string;
  out AHour, AMinute, ASecond, AMicros: Int);

{ --- Timestamp / timestamptz (int64 micros since 2000-01-01 00:00) --- }

{ ADays since the PG epoch plus AMicrosOfDay, with ANanosRemainder in
  nanoseconds: any sub-microsecond remainder raises EPgsqlRangeError.
  Overflow is checked before narrowing. }
function PgsqlEncodeTimestamp(ADays: Int64; AMicrosOfDay: Int64;
  ANanosRemainder: Int): string;
procedure PgsqlDecodeTimestamp(const AData: string;
  out ADays: Int64; out AMicrosOfDay: Int64);
function PgsqlEncodeTimestampInfinity(APositive: Boolean): string;
function PgsqlDecodeTimestampIsInfinity(const AData: string;
  out APositive: Boolean): Boolean;
{ timestamptz shares the timestamp wire format; the instant carries no
  original offset. }
function PgsqlEncodeTimestamptz(AInstantMicros: Int64;
  ANanosRemainder: Int): string;
function PgsqlDecodeTimestamptz(const AData: string): TPgsqlInstant;
{ UTC civil fields of an instant, computed arithmetically — never the
  session zone. }
procedure PgsqlInstantToCivilUtc(AInstantMicros: Int64;
  out AYear, AMonth, ADay, AHour, AMinute, ASecond, AMicros: Int);
function PgsqlInstantFromCivilUtc(AYear, AMonth, ADay, AHour, AMinute,
  ASecond, AMicros: Int): Int64;

{ --- Interval (16 bytes: int64 micros + int32 days + int32 months) --- }

function PgsqlEncodeInterval(const AValue: TPgsqlInterval): string;
function PgsqlDecodeInterval(const AData: string): TPgsqlInterval;
{ Exact microsecond duration; raises EPgsqlCodecError for calendar
  intervals (Months <> 0) and EPgsqlRangeError on overflow. }
function PgsqlIntervalToDurationMicros(const AValue: TPgsqlInterval): Int64;

{ --- JSON / JSONB / XML --- }

function PgsqlEncodeJson(const AValue: string): string;
function PgsqlDecodeJson(const AData: string): string;
function PgsqlEncodeJsonb(const AValue: string): string;
function PgsqlDecodeJsonb(const AData: string): string;
function PgsqlEncodeXml(const AValue: string): string;
function PgsqlDecodeXml(const AData: string): string;

implementation

{ Shared small helpers }

function IsDecDigit(B: Byte): Boolean;
begin
  Result := (B >= 48) and (B <= 57);
end;

function LowerAscii(B: Byte): Byte;
begin
  if (B >= 65) and (B <= 90) then
    Result := B + 32
  else
    Result := B;
end;

{ Case-insensitive match of S[I..] against AWord (ASCII letters only). }

function MatchWordCi(const S: string; AFrom: Int; const AWord: string): Boolean;
var
  I: Int;
begin
  if AFrom + Length(AWord) <> Length(S) then
  begin
    Result := False;
    Exit;
  end;
  I := 0;
  while I < Length(AWord) do
  begin
    if LowerAscii(Byte(S[AFrom + I])) <> Byte(AWord[I]) then
    begin
      Result := False;
      Exit;
    end;
    I := I + 1;
  end;
  Result := True;
end;

procedure WriteInt64BE(W: TPgsqlWriter; V: Int64);
begin
  W.WriteInt32BE(Int(V shr 32));
  W.WriteInt32BE(Int(V and $FFFFFFFF));
end;

function ReadInt64BE(R: TPgsqlReader): Int64;
var
  Hi, Lo: Int;
begin
  if not R.TryReadInt32BE(Hi) then
    raise EPgsqlCodecError.Create('PostgreSQL int64: truncated');
  if not R.TryReadInt32BE(Lo) then
    raise EPgsqlCodecError.Create('PostgreSQL int64: truncated');
  Result := (Int64(Hi) shl 32) or (Int64(Lo) and $FFFFFFFF);
end;

{ Floor division for a positive divisor (Hinnant civil math needs floor
  semantics for pre-epoch dates; Blaise div truncates like FPC). }

function FloorDiv(A, B: Int64): Int64;
var
  Q, R: Int64;
begin
  Q := A div B;
  R := A mod B;
  if (R <> 0) and ((R < 0) <> (B < 0)) then
    Q := Q - 1;
  Result := Q;
end;

{ --- NUMERIC text parsing --- }

const
  NumSpecialNone = 0;
  NumSpecialNan = 1;
  NumSpecialInf = 2;

{ Strict decimal parse into raw parts. Returns a special code for
  NaN/Infinity; otherwise fills sign, int/frac digit strings and the
  base-10 exponent. }

function ParseNumericText(const S: string; out ANeg: Boolean;
  out AIntDigits, AFracDigits: string; out AExp: Int): Int;
var
  I, N: Int;
  SB: TStringBuilder;
  NegExp: Boolean;
begin
  ANeg := False;
  AIntDigits := '';
  AFracDigits := '';
  AExp := 0;
  if Length(S) = 0 then
    raise EPgsqlCodecError.Create('PostgreSQL numeric: empty text');
  I := 0;
  N := Length(S);
  if Byte(S[0]) = 45 then
  begin
    ANeg := True;
    I := 1;
  end
  else if Byte(S[0]) = 43 then
    I := 1;
  { Specials (case-insensitive, optional sign already consumed). }
  if MatchWordCi(S, I, 'nan') then
  begin
    Result := NumSpecialNan;
    Exit;
  end;
  if MatchWordCi(S, I, 'infinity') or MatchWordCi(S, I, 'inf') then
  begin
    Result := NumSpecialInf;
    Exit;
  end;
  SB := TStringBuilder.Create();
  try
    while (I < N) and IsDecDigit(Byte(S[I])) do
    begin
      SB.AppendByte(Byte(S[I]));
      I := I + 1;
    end;
    AIntDigits := SB.ToString();
    SB.Clear();
    if (I < N) and (Byte(S[I]) = 46) then
    begin
      I := I + 1;
      while (I < N) and IsDecDigit(Byte(S[I])) do
      begin
        SB.AppendByte(Byte(S[I]));
        I := I + 1;
      end;
      AFracDigits := SB.ToString();
    end;
  finally
    SB.Free();
  end;
  if (Length(AIntDigits) = 0) and (Length(AFracDigits) = 0) then
    raise EPgsqlCodecError.Create('PostgreSQL numeric: no digits');
  if (I < N) and ((Byte(S[I]) = 101) or (Byte(S[I]) = 69)) then
  begin
    I := I + 1;
    NegExp := False;
    if (I < N) and (Byte(S[I]) = 45) then
    begin
      NegExp := True;
      I := I + 1;
    end
    else if (I < N) and (Byte(S[I]) = 43) then
      I := I + 1;
    if (I >= N) or not IsDecDigit(Byte(S[I])) then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: bad exponent');
    while (I < N) and IsDecDigit(Byte(S[I])) do
    begin
      AExp := AExp * 10 + (Int(Byte(S[I])) - 48);
      if AExp > 1000000000 then
        raise EPgsqlRangeError.Create(
          'PostgreSQL numeric: exponent out of range');
      I := I + 1;
    end;
    if NegExp then
      AExp := -AExp;
  end;
  if I <> N then
    raise EPgsqlCodecError.Create('PostgreSQL numeric: bad character');
  Result := NumSpecialNone;
end;

{ --- NUMERIC encode --- }

function GroupValue(const D: string; AFrom: Int): Int;
var
  I, V: Int;
begin
  V := 0;
  I := 0;
  while I < 4 do
  begin
    V := V * 10 + (Int(Byte(D[AFrom + I])) - 48);
    I := I + 1;
  end;
  Result := V;
end;

function PgsqlEncodeNumeric(const ADecimal: string): string;
var
  Neg: Boolean;
  IPart, FPart: string;
  E, K, L, Pad, Weight, DScale, Sign, I, NGroups, G: Int;
  Digits, Frac: string;
  Groups: array of Int;
  W: TPgsqlWriter;
begin
  case ParseNumericText(ADecimal, Neg, IPart, FPart, E) of
    NumSpecialNan:
      begin
        W := TPgsqlWriter.Create();
        try
          W.WriteInt16BE(0);
          W.WriteInt16BE(0);
          W.WriteInt16BE(PgsqlNumericNan);
          W.WriteInt16BE(0);
          Result := W.ToBytes();
        finally
          W.Free();
        end;
        Exit;
      end;
    NumSpecialInf:
      begin
        W := TPgsqlWriter.Create();
        try
          W.WriteInt16BE(0);
          W.WriteInt16BE(0);
          if Neg then
            W.WriteInt16BE(PgsqlNumericNInf)
          else
            W.WriteInt16BE(PgsqlNumericPInf);
          W.WriteInt16BE(0);
          Result := W.ToBytes();
        finally
          W.Free();
        end;
        Exit;
      end;
  end;
  { Plain value: combine, strip leading zeros, locate the point. }
  Digits := IPart + FPart;
  K := Length(IPart) + E;
  I := 0;
  while (I < Length(Digits)) and (Byte(Digits[I]) = 48) do
    I := I + 1;
  if I > 0 then
  begin
    Digits := Copy(Digits, I, Length(Digits) - I);
    K := K - I;
  end;
  if Length(Digits) = 0 then
  begin
    { Zero keeps its declared scale and sign: '0.00' vs '0', '-0'. }
    DScale := Length(FPart) - E;
    if DScale < 0 then
      DScale := 0;
    if DScale > 32767 then
      raise EPgsqlRangeError.Create('PostgreSQL numeric: dscale too large');
    W := TPgsqlWriter.Create();
    try
      W.WriteInt16BE(0);
      W.WriteInt16BE(0);
      if Neg then
        Sign := PgsqlNumericNeg
      else
        Sign := PgsqlNumericPos;
      W.WriteInt16BE(Sign);
      W.WriteInt16BE(DScale);
      Result := W.ToBytes();
    finally
      W.Free();
    end;
    Exit;
  end;
  L := Length(Digits);
  if K > L then
  begin
    Digits := Digits + DupeString('0', K - L);
    L := K;
  end;
  { Integer groups from the point leftwards; weight is the first group's
    power. Trailing zeros stay: they carry the declared scale. }
  SetLength(Groups, 0);
  if K > 0 then
  begin
    Pad := (4 - (K mod 4)) mod 4;
    Digits := DupeString('0', Pad) + Digits;
    L := L + Pad;
    Weight := (K + Pad) div 4 - 1;
    if Weight > 32767 then
      raise EPgsqlRangeError.Create('PostgreSQL numeric: value too large');
    I := 0;
    while I < K + Pad do
    begin
      NGroups := Length(Groups);
      SetLength(Groups, NGroups + 1);
      Groups[NGroups] := GroupValue(Digits, I);
      I := I + 4;
    end;
  end
  else
  begin
    Frac := DupeString('0', -K) + Digits;
    Digits := Frac;
    L := Length(Digits);
    Weight := -1;
  end;
  { Fraction groups from the point rightwards. The declared scale is the
    true fraction length BEFORE padding to full groups; the pad only fills
    the stored wire groups. }
  if K < 0 then
    Frac := Digits
  else
    Frac := Copy(Digits, K + ((4 - (K mod 4)) mod 4),
      L - (K + ((4 - (K mod 4)) mod 4)));
  DScale := Length(Frac);
  if DScale > 32767 then
    raise EPgsqlRangeError.Create('PostgreSQL numeric: dscale too large');
  while Length(Frac) mod 4 <> 0 do
    Frac := Frac + '0';
  I := 0;
  while I < Length(Frac) do
  begin
    NGroups := Length(Groups);
    SetLength(Groups, NGroups + 1);
    Groups[NGroups] := GroupValue(Frac, I);
    I := I + 4;
  end;
  { Strip leading zero groups (a nonzero value always keeps one group). }
  while (Length(Groups) > 1) and (Groups[0] = 0) do
  begin
    I := 1;
    while I < Length(Groups) do
    begin
      Groups[I - 1] := Groups[I];
      I := I + 1;
    end;
    SetLength(Groups, Length(Groups) - 1);
    Weight := Weight - 1;
  end;
  if Length(Groups) > 32767 then
    raise EPgsqlRangeError.Create('PostgreSQL numeric: too many digits');
  if Weight < -32768 then
    raise EPgsqlRangeError.Create('PostgreSQL numeric: value too small');
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(Length(Groups));
    W.WriteInt16BE(Weight);
    if Neg then
      G := PgsqlNumericNeg
    else
      G := PgsqlNumericPos;
    W.WriteInt16BE(G);
    W.WriteInt16BE(DScale);
    I := 0;
    while I < Length(Groups) do
    begin
      W.WriteInt16BE(Groups[I]);
      I := I + 1;
    end;
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlEncodeNumericFromUInt64(AValue: UInt64): string;
begin
  Result := PgsqlEncodeNumeric(PgsqlUInt64ToDecimal(AValue));
end;

{ --- NUMERIC decode --- }

function Pad4(G: Int): string;
var
  S: string;
begin
  S := IntToStr(G);
  while Length(S) < 4 do
    S := '0' + S;
  Result := S;
end;

function PgsqlDecodeNumeric(const AData: string): string;
var
  R: TPgsqlReader;
  NDigits, WeightU, Sign, DScale, I, IntGroups, G: Int;
  Weight: Int64;
  Neg: Boolean;
  Groups: array of Int;
  IntText, FracText: string;
begin
  if Length(AData) < 8 then
    raise EPgsqlCodecError.Create('PostgreSQL numeric: truncated header');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    if not R.TryReadInt16BE(NDigits) then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: truncated');
    if not R.TryReadInt16BE(WeightU) then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: truncated');
    if not R.TryReadInt16BE(Sign) then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: truncated');
    if not R.TryReadInt16BE(DScale) then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: truncated');
    if (NDigits < 0) or (NDigits > 32767) then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: bad ndigits');
    if DScale < 0 then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: bad dscale');
    if DScale > 100000 then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: dscale refused');
    if Length(AData) <> 8 + NDigits * 2 then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: length mismatch');
    if (Sign <> PgsqlNumericPos) and (Sign <> PgsqlNumericNeg) and
      (Sign <> PgsqlNumericNan) and (Sign <> PgsqlNumericPInf) and
      (Sign <> PgsqlNumericNInf) then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: bad sign');
    if (Sign = PgsqlNumericNan) or (Sign = PgsqlNumericPInf) or
      (Sign = PgsqlNumericNInf) then
    begin
      if NDigits <> 0 then
        raise EPgsqlCodecError.Create(
          'PostgreSQL numeric: special with digits');
      if Sign = PgsqlNumericNan then
        Result := 'NaN'
      else if Sign = PgsqlNumericPInf then
        Result := 'Infinity'
      else
        Result := '-Infinity';
      Exit;
    end;
    Neg := Sign = PgsqlNumericNeg;
    if WeightU >= 32768 then
      Weight := Int64(WeightU) - 65536
    else
      Weight := Int64(WeightU);
    SetLength(Groups, NDigits);
    I := 0;
    while I < NDigits do
    begin
      if not R.TryReadInt16BE(Groups[I]) then
        raise EPgsqlCodecError.Create('PostgreSQL numeric: truncated');
      if (Groups[I] < 0) or (Groups[I] > 9999) then
        raise EPgsqlCodecError.Create('PostgreSQL numeric: bad digit');
      I := I + 1;
    end;
    { Integer part: the first weight+1 groups (missing trailing groups are
      implied zeros); weight < 0 means a pure fraction. }
    IntText := '';
    if Weight >= 0 then
    begin
      IntGroups := Int(Weight) + 1;
      I := 0;
      while I < IntGroups do
      begin
        if I < NDigits then
          G := Groups[I]
        else
          G := 0;
        if I = 0 then
          IntText := IntToStr(G)
        else
          IntText := IntText + Pad4(G);
        I := I + 1;
      end;
    end
    else
      IntText := '0';
    { Fraction part: gap zeros for negative weight, then stored groups;
      exactly dscale digits survive (extras must be zero). }
    FracText := '';
    if Weight < 0 then
    begin
      I := Int(Weight) + 1;
      while I < 0 do
      begin
        FracText := FracText + '0000';
        I := I + 1;
      end;
    end;
    if Weight >= 0 then
      I := Int(Weight) + 1
    else
      I := 0;
    while I < NDigits do
    begin
      FracText := FracText + Pad4(Groups[I]);
      I := I + 1;
    end;
    if Length(FracText) > DScale then
    begin
      I := DScale;
      while I < Length(FracText) do
      begin
        if Byte(FracText[I]) <> 48 then
          raise EPgsqlCodecError.Create(
            'PostgreSQL numeric: scale mismatch');
        I := I + 1;
      end;
      FracText := Copy(FracText, 0, DScale);
    end;
    while Length(FracText) < DScale do
      FracText := FracText + '0';
    Result := IntText;
    { One leading zero at most: stored groups never carry padding, but a
      defensive strip keeps the canonical text exact. }
    while (Length(Result) > 1) and (Byte(Result[0]) = 48) do
      Result := Copy(Result, 1, Length(Result) - 1);
    if DScale > 0 then
      Result := Result + '.' + FracText;
    if Neg then
      Result := '-' + Result;
  finally
    R.Free();
  end;
end;

function PgsqlNumericIsNan(const AData: string): Boolean;
var
  R: TPgsqlReader;
  NDigits, Weight, Sign, DScale: Int;
begin
  if Length(AData) < 8 then
    raise EPgsqlCodecError.Create('PostgreSQL numeric: truncated header');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    if not R.TryReadInt16BE(NDigits) then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: truncated');
    if not R.TryReadInt16BE(Weight) then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: truncated');
    if not R.TryReadInt16BE(Sign) then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: truncated');
    if not R.TryReadInt16BE(DScale) then
      raise EPgsqlCodecError.Create('PostgreSQL numeric: truncated');
  finally
    R.Free();
  end;
  Result := Sign = PgsqlNumericNan;
end;

{ --- Date --- }

function IsLeapYear(AYear: Int64): Boolean;
begin
  Result := ((AYear mod 4) = 0) and
    (((AYear mod 100) <> 0) or ((AYear mod 400) = 0));
end;

function DaysInMonth(AYear, AMonth: Int64): Int64;
begin
  case AMonth of
    1, 3, 5, 7, 8, 10, 12:
      Result := 31;
    4, 6, 9, 11:
      Result := 30;
    2:
      if IsLeapYear(AYear) then
        Result := 29
      else
        Result := 28;
  else
    Result := 0;
  end;
end;

function PgsqlDaysFromCivil(AYear, AMonth, ADay: Int): Int64;
var
  Y: Int64;
  Era, Yoe, Doy, Doe, M: Int64;
begin
  { Howard Hinnant's days_from_civil; PG epoch 2000-01-01 is 10957 days
    after the 1970-01-01 anchor. Floor division keeps pre-epoch years
    exact. }
  if (AMonth < 1) or (AMonth > 12) then
    raise EPgsqlCodecError.Create('PostgreSQL date: bad month');
  if (ADay < 1) or (Int64(ADay) > DaysInMonth(Int64(AYear), Int64(AMonth))) then
    raise EPgsqlCodecError.Create('PostgreSQL date: bad day');
  Y := Int64(AYear);
  if AMonth <= 2 then
    Y := Y - 1;
  if Y >= 0 then
    Era := Y div 400
  else
    Era := FloorDiv(Y, 400);
  Yoe := Y - Era * 400;
  M := Int64(AMonth);
  if M > 2 then
    Doy := (153 * (M - 3) + 2) div 5 + Int64(ADay) - 1
  else
    Doy := (153 * (M + 9) + 2) div 5 + Int64(ADay) - 1;
  Doe := Yoe * 365 + Yoe div 4 - Yoe div 100 + Doy;
  Result := Era * 146097 + Doe - 719468 - 10957;
end;

procedure PgsqlCivilFromDays(ADays: Int64; out AYear, AMonth, ADay: Int);
var
  Z, Era, Doe, Yoe, Y, Doy, Mp: Int64;
begin
  Z := ADays + 10957 + 719468;
  Era := FloorDiv(Z, 146097);
  Doe := Z - Era * 146097;
  Yoe := (Doe - Doe div 1460 + Doe div 36524 - Doe div 146096) div 365;
  Y := Yoe + Era * 400;
  Doy := Doe - (365 * Yoe + Yoe div 4 - Yoe div 100);
  Mp := (5 * Doy + 2) div 153;
  ADay := Int(Doy - (153 * Mp + 2) div 5 + 1);
  if Mp < 10 then
    AMonth := Int(Mp + 3)
  else
    AMonth := Int(Mp - 9);
  if AMonth <= 2 then
    Y := Y + 1;
  AYear := Int(Y);
end;

function PgsqlEncodeDate(AYear, AMonth, ADay: Int): string;
var
  Days: Int64;
  W: TPgsqlWriter;
begin
  Days := PgsqlDaysFromCivil(AYear, AMonth, ADay);
  if (Days > 2147483647) or (Days < -2147483648) then
    raise EPgsqlRangeError.Create('PostgreSQL date: day count overflow');
  W := TPgsqlWriter.Create();
  try
    W.WriteInt32BE(Int(Days));
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

procedure PgsqlDecodeDate(const AData: string;
  out AYear, AMonth, ADay: Int);
var
  R: TPgsqlReader;
  Days: Int;
begin
  if Length(AData) <> 4 then
    raise EPgsqlCodecError.Create('PostgreSQL date: bad length');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    if not R.TryReadInt32BE(Days) then
      raise EPgsqlCodecError.Create('PostgreSQL date: truncated');
  finally
    R.Free();
  end;
  if (Days = PgsqlDateInfinityPos) or (Days = PgsqlDateInfinityNeg) then
    raise EPgsqlCodecError.Create('PostgreSQL date: value is infinity');
  PgsqlCivilFromDays(Int64(Days), AYear, AMonth, ADay);
end;

function PgsqlEncodeDateInfinity(APositive: Boolean): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    if APositive then
      W.WriteInt32BE(PgsqlDateInfinityPos)
    else
      W.WriteInt32BE(PgsqlDateInfinityNeg);
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlDecodeDateIsInfinity(const AData: string;
  out APositive: Boolean): Boolean;
var
  R: TPgsqlReader;
  Days: Int;
begin
  if Length(AData) <> 4 then
    raise EPgsqlCodecError.Create('PostgreSQL date: bad length');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    if not R.TryReadInt32BE(Days) then
      raise EPgsqlCodecError.Create('PostgreSQL date: truncated');
  finally
    R.Free();
  end;
  if Days = PgsqlDateInfinityPos then
  begin
    APositive := True;
    Result := True;
  end
  else if Days = PgsqlDateInfinityNeg then
  begin
    APositive := False;
    Result := True;
  end
  else
  begin
    APositive := True;
    Result := False;
  end;
end;

{ --- Time --- }

function PgsqlEncodeTime(AHour, AMinute, ASecond, AMicros: Int): string;
var
  Total: Int64;
  W: TPgsqlWriter;
begin
  if (AHour < 0) or (AHour > 24) then
    raise EPgsqlCodecError.Create('PostgreSQL time: bad hour');
  if (AMinute < 0) or (AMinute > 59) then
    raise EPgsqlCodecError.Create('PostgreSQL time: bad minute');
  if (ASecond < 0) or (ASecond > 59) then
    raise EPgsqlCodecError.Create('PostgreSQL time: bad second');
  if (AMicros < 0) or (AMicros > 999999) then
    raise EPgsqlCodecError.Create('PostgreSQL time: bad micros');
  if (AHour = 24) and ((AMinute <> 0) or (ASecond <> 0) or (AMicros <> 0)) then
    raise EPgsqlCodecError.Create('PostgreSQL time: past 24:00:00');
  Total := ((Int64(AHour) * 60 + Int64(AMinute)) * 60 +
    Int64(ASecond)) * 1000000 + Int64(AMicros);
  W := TPgsqlWriter.Create();
  try
    WriteInt64BE(W, Total);
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

procedure PgsqlDecodeTime(const AData: string;
  out AHour, AMinute, ASecond, AMicros: Int);
var
  R: TPgsqlReader;
  Total, Rest: Int64;
begin
  if Length(AData) <> 8 then
    raise EPgsqlCodecError.Create('PostgreSQL time: bad length');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    Total := ReadInt64BE(R);
  finally
    R.Free();
  end;
  if (Total < 0) or (Total > PgsqlMicrosPerDay) then
    raise EPgsqlCodecError.Create('PostgreSQL time: out of range');
  AHour := Int(Total div 3600000000);
  Rest := Total mod 3600000000;
  AMinute := Int(Rest div 60000000);
  Rest := Rest mod 60000000;
  ASecond := Int(Rest div 1000000);
  AMicros := Int(Rest mod 1000000);
end;

{ --- Timestamp / timestamptz --- }

const
  MaxTimestampDays = 106751991167;

function CheckTimestampTotal(ADays: Int64; AMicrosOfDay: Int64): Int64;
var
  Prod: Int64;
begin
  { Epoch and unit conversion checked BEFORE narrowing: Days beyond the
    int64-microsecond span raise instead of wrapping. }
  if (AMicrosOfDay < 0) or (AMicrosOfDay > 86399999999) then
    raise EPgsqlCodecError.Create('PostgreSQL timestamp: bad micros');
  if (ADays > MaxTimestampDays) or (ADays < -MaxTimestampDays) then
    raise EPgsqlRangeError.Create(
      'PostgreSQL timestamp: days out of int64 span');
  Prod := ADays * PgsqlMicrosPerDay;
  if Prod > 9223372036854775807 - AMicrosOfDay then
    raise EPgsqlRangeError.Create(
      'PostgreSQL timestamp: value overflows int64');
  Result := Prod + AMicrosOfDay;
end;

function PgsqlEncodeTimestamp(ADays: Int64; AMicrosOfDay: Int64;
  ANanosRemainder: Int): string;
var
  W: TPgsqlWriter;
begin
  { Nanosecond remainders are sub-microsecond by definition: any nonzero
    value is a bind the wire format cannot represent. }
  if (ANanosRemainder < 0) or (ANanosRemainder > 999) then
    raise EPgsqlCodecError.Create('PostgreSQL timestamp: bad nanos');
  if ANanosRemainder <> 0 then
    raise EPgsqlRangeError.Create(
      'PostgreSQL timestamp: sub-microsecond bind rejected');
  W := TPgsqlWriter.Create();
  try
    WriteInt64BE(W, CheckTimestampTotal(ADays, AMicrosOfDay));
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

procedure PgsqlDecodeTimestamp(const AData: string;
  out ADays: Int64; out AMicrosOfDay: Int);
var
  R: TPgsqlReader;
  Total: Int64;
begin
  if Length(AData) <> 8 then
    raise EPgsqlCodecError.Create('PostgreSQL timestamp: bad length');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    Total := ReadInt64BE(R);
  finally
    R.Free();
  end;
  if (Total = 9223372036854775807) or (Total = -9223372036854775807 - 1) then
    raise EPgsqlCodecError.Create('PostgreSQL timestamp: value is infinity');
  ADays := FloorDiv(Total, PgsqlMicrosPerDay);
  AMicrosOfDay := Total - ADays * PgsqlMicrosPerDay;
end;

function PgsqlEncodeTimestampInfinity(APositive: Boolean): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    if APositive then
    begin
      W.WriteInt32BE(2147483647);
      W.WriteInt32BE(Int(Int64(4294967295) and $FFFFFFFF));
    end
    else
    begin
      W.WriteInt32BE(-2147483648);
      W.WriteInt32BE(0);
    end;
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlDecodeTimestampIsInfinity(const AData: string;
  out APositive: Boolean): Boolean;
var
  R: TPgsqlReader;
  Total: Int64;
begin
  if Length(AData) <> 8 then
    raise EPgsqlCodecError.Create('PostgreSQL timestamp: bad length');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    Total := ReadInt64BE(R);
  finally
    R.Free();
  end;
  if Total = 9223372036854775807 then
  begin
    APositive := True;
    Result := True;
  end
  else if Total = -9223372036854775807 - 1 then
  begin
    APositive := False;
    Result := True;
  end
  else
  begin
    APositive := True;
    Result := False;
  end;
end;

function PgsqlEncodeTimestamptz(AInstantMicros: Int64;
  ANanosRemainder: Int): string;
var
  Days, MicrosOfDay: Int64;
begin
  if (ANanosRemainder < 0) or (ANanosRemainder > 999) then
    raise EPgsqlCodecError.Create('PostgreSQL timestamptz: bad nanos');
  if ANanosRemainder <> 0 then
    raise EPgsqlRangeError.Create(
      'PostgreSQL timestamptz: sub-microsecond bind rejected');
  Days := FloorDiv(AInstantMicros, PgsqlMicrosPerDay);
  MicrosOfDay := AInstantMicros - Days * PgsqlMicrosPerDay;
  Result := PgsqlEncodeTimestamp(Days, MicrosOfDay, 0);
end;

function PgsqlDecodeTimestamptz(const AData: string): TPgsqlInstant;
var
  Days, MicrosOfDay: Int64;
begin
  PgsqlDecodeTimestamp(AData, Days, MicrosOfDay);
  Result.Micros := Days * PgsqlMicrosPerDay + MicrosOfDay;
end;

procedure PgsqlInstantToCivilUtc(AInstantMicros: Int64;
  out AYear, AMonth, ADay, AHour, AMinute, ASecond, AMicros: Int);
var
  Days, MicrosOfDay: Int64;
begin
  { Pure arithmetic on the UTC timeline — the session zone never enters. }
  Days := FloorDiv(AInstantMicros, PgsqlMicrosPerDay);
  MicrosOfDay := AInstantMicros - Days * PgsqlMicrosPerDay;
  PgsqlCivilFromDays(Days, AYear, AMonth, ADay);
  AHour := Int(MicrosOfDay div 3600000000);
  MicrosOfDay := MicrosOfDay mod 3600000000;
  AMinute := Int(MicrosOfDay div 60000000);
  MicrosOfDay := MicrosOfDay mod 60000000;
  ASecond := Int(MicrosOfDay div 1000000);
  AMicros := Int(MicrosOfDay mod 1000000);
end;

function PgsqlInstantFromCivilUtc(AYear, AMonth, ADay, AHour, AMinute,
  ASecond, AMicros: Int): Int64;
var
  Days: Int64;
  MicrosOfDay: Int64;
begin
  Days := PgsqlDaysFromCivil(AYear, AMonth, ADay);
  if (AHour < 0) or (AHour > 24) then
    raise EPgsqlCodecError.Create('PostgreSQL timestamptz: bad hour');
  if (AMinute < 0) or (AMinute > 59) then
    raise EPgsqlCodecError.Create('PostgreSQL timestamptz: bad minute');
  if (ASecond < 0) or (ASecond > 59) then
    raise EPgsqlCodecError.Create('PostgreSQL timestamptz: bad second');
  if (AMicros < 0) or (AMicros > 999999) then
    raise EPgsqlCodecError.Create('PostgreSQL timestamptz: bad micros');
  if (AHour = 24) and ((AMinute <> 0) or (ASecond <> 0) or (AMicros <> 0)) then
    raise EPgsqlCodecError.Create('PostgreSQL timestamptz: past 24:00:00');
  MicrosOfDay := ((Int64(AHour) * 60 + Int64(AMinute)) * 60 +
    Int64(ASecond)) * 1000000 + Int64(AMicros);
  Result := CheckTimestampTotal(Days, MicrosOfDay);
end;

{ --- Interval --- }

function PgsqlEncodeInterval(const AValue: TPgsqlInterval): string;
var
  W: TPgsqlWriter;
begin
  if (AValue.Days > 2147483647) or (AValue.Days < -2147483648) then
    raise EPgsqlRangeError.Create('PostgreSQL interval: days overflow');
  if (AValue.Months > 2147483647) or (AValue.Months < -2147483648) then
    raise EPgsqlRangeError.Create('PostgreSQL interval: months overflow');
  W := TPgsqlWriter.Create();
  try
    WriteInt64BE(W, AValue.Micros);
    W.WriteInt32BE(Int(AValue.Days));
    W.WriteInt32BE(Int(AValue.Months));
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlDecodeInterval(const AData: string): TPgsqlInterval;
var
  R: TPgsqlReader;
  Days, Months: Int;
begin
  if Length(AData) <> 16 then
    raise EPgsqlCodecError.Create('PostgreSQL interval: bad length');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    Result.Micros := ReadInt64BE(R);
    if not R.TryReadInt32BE(Days) then
      raise EPgsqlCodecError.Create('PostgreSQL interval: truncated');
    if not R.TryReadInt32BE(Months) then
      raise EPgsqlCodecError.Create('PostgreSQL interval: truncated');
  finally
    R.Free();
  end;
  Result.Days := Int64(Days);
  Result.Months := Int64(Months);
end;

function PgsqlIntervalToDurationMicros(
  const AValue: TPgsqlInterval): Int64;
var
  DayMicros: Int64;
begin
  { Calendar intervals (months) have no fixed duration: reading one as a
    plain microsecond count raises instead of guessing. }
  if AValue.Months <> 0 then
    raise EPgsqlCodecError.Create(
      'PostgreSQL interval: calendar interval has no fixed duration');
  if (AValue.Days > MaxTimestampDays) or (AValue.Days < -MaxTimestampDays) then
    raise EPgsqlRangeError.Create(
      'PostgreSQL interval: days out of duration span');
  DayMicros := AValue.Days * PgsqlMicrosPerDay;
  if AValue.Micros >= 0 then
  begin
    if DayMicros > 9223372036854775807 - AValue.Micros then
      raise EPgsqlRangeError.Create('PostgreSQL interval: duration overflow');
  end
  else
  begin
    if DayMicros < -9223372036854775807 - 1 - AValue.Micros then
      raise EPgsqlRangeError.Create('PostgreSQL interval: duration overflow');
  end;
  Result := DayMicros + AValue.Micros;
end;

{ --- JSON / JSONB / XML --- }

function PgsqlEncodeJson(const AValue: string): string;
begin
  if not PgsqlIsValidUtf8(AValue) then
    raise EPgsqlCodecError.Create('PostgreSQL json: invalid UTF-8 bind');
  Result := AValue;
end;

function PgsqlDecodeJson(const AData: string): string;
begin
  Result := AData;
end;

function PgsqlEncodeJsonb(const AValue: string): string;
var
  W: TPgsqlWriter;
begin
  if not PgsqlIsValidUtf8(AValue) then
    raise EPgsqlCodecError.Create('PostgreSQL jsonb: invalid UTF-8 bind');
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(PgsqlJsonbVersion);
    W.WriteBytes(AValue);
    Result := W.ToBytes();
  finally
    W.Free();
  end;
end;

function PgsqlDecodeJsonb(const AData: string): string;
var
  R: TPgsqlReader;
  Version: Int;
begin
  if Length(AData) < 2 then
    raise EPgsqlCodecError.Create('PostgreSQL jsonb: truncated');
  R := TPgsqlReader.Create();
  try
    R.Feed(AData);
    if not R.TryReadInt16BE(Version) then
      raise EPgsqlCodecError.Create('PostgreSQL jsonb: truncated');
    if Version <> PgsqlJsonbVersion then
      raise EPgsqlCodecError.Create('PostgreSQL jsonb: bad version ' +
        IntToStr(Version));
    if not R.TryReadBytes(Length(AData) - 2, Result) then
      raise EPgsqlCodecError.Create('PostgreSQL jsonb: truncated body');
  finally
    R.Free();
  end;
end;

function PgsqlEncodeXml(const AValue: string): string;
begin
  if not PgsqlIsValidUtf8(AValue) then
    raise EPgsqlCodecError.Create('PostgreSQL xml: invalid UTF-8 bind');
  Result := AValue;
end;

function PgsqlDecodeXml(const AData: string): string;
begin
  Result := AData;
end;

end.
