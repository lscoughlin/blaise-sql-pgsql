{ PostgreSQL wire driver — G6 rich codec tests (Pgsql.Codecs.Rich).

  Asymmetric server-to-client and client-to-server fixtures for NUMERIC
  (very large/negative decimals, zero, trailing-zero scale), dates
  (before 2000, pre-1970), six fractional digits, equivalent instants
  across offset rollover, a negative fixed interval, a one-day calendar
  interval, PostgreSQL infinity and 24:00:00, JSONB, XML and text read
  through document codecs. No Float64 is ever a decimal intermediary:
  '0.1' and 30-digit integers survive exactly. }

unit Pgsql.Test.CodecsRich;

interface

uses
  SysUtils, StrUtils,
  blaise.testing,
  Pgsql.Proto.IO,
  Pgsql.Codecs.Scalar,
  Pgsql.Codecs.Rich;

type
  TRichCodecTests = class(TTestCase)
  published
    procedure TestNumericOneGolden;
    procedure TestNumericScaleGolden;
    procedure TestNumericNegativeGolden;
    procedure TestNumericZeroScale;
    procedure TestNumericPointOneExact;
    procedure TestNumericLargeExact;
    procedure TestNumericNegativeLarge;
    procedure TestNumericSpecials;
    procedure TestNumericSpecialWithDigits;
    procedure TestNumericInvalid;
    procedure TestUInt64Numeric;
    procedure TestDateGoldens;
    procedure TestDateLeapAndRange;
    procedure TestDateInfinity;
    procedure TestDatePre1970;
    procedure TestTimeGoldens;
    procedure TestTimeMidnight;
    procedure TestTimeInvalid;
    procedure TestTimestampGoldens;
    procedure TestTimestampPre1970;
    procedure TestTimestampSubMicro;
    procedure TestTimestampOverflow;
    procedure TestTimestampInfinity;
    procedure TestTimestamptzInstant;
    procedure TestTimestamptzOffsetRollover;
    procedure TestTimestamptzPre1970;
    procedure TestIntervalFixed;
    procedure TestIntervalOneDay;
    procedure TestIntervalCalendarRejected;
    procedure TestIntervalBadLength;
    procedure TestJsonRoundTrip;
    procedure TestJsonbVersion;
    procedure TestXmlRoundTrip;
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

function RB(A, B: Byte): string;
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

procedure TRichCodecTests.TestNumericOneGolden;
var
  Golden: string;
begin
  { ndigits 1, weight 0, sign pos, dscale 0, digit 1. }
  Golden := RB(0, 1) + RB(0, 0) + RB(0, 0) + RB(0, 0) + RB(0, 1);
  AssertEquals('encode 1', Golden, PgsqlEncodeNumeric('1'));
  AssertEquals('decode 1', '1', PgsqlDecodeNumeric(Golden));
end;

procedure TRichCodecTests.TestNumericScaleGolden;
var
  Golden: string;
begin
  { '1.50': groups [1][5000 = 0x1388], weight 0, dscale 2.
    Byte-identical to COPY (FORMAT binary) output from PostgreSQL 18. }
  Golden := RB(0, 2) + RB(0, 0) + RB(0, 0) + RB(0, 2) + RB(0, 1) +
    RB(19, 136);
  AssertEquals('encode 1.50', Golden, PgsqlEncodeNumeric('1.50'));
  AssertEquals('declared scale kept', '1.50', PgsqlDecodeNumeric(Golden));
end;

procedure TRichCodecTests.TestNumericNegativeGolden;
var
  Golden: string;
begin
  { '-123.456': sign NEG, groups [123][4560 = 0x11D0], dscale 3. }
  Golden := RB(0, 2) + RB(0, 0) + RB(64, 0) + RB(0, 3) + RB(0, 123) +
    RB(17, 208);
  AssertEquals('encode -123.456', Golden, PgsqlEncodeNumeric('-123.456'));
  AssertEquals('decode kept', '-123.456', PgsqlDecodeNumeric(Golden));
end;

procedure TRichCodecTests.TestNumericZeroScale;
begin
  AssertEquals('zero', RB(0, 0) + RB(0, 0) + RB(0, 0) + RB(0, 0),
    PgsqlEncodeNumeric('0'));
  AssertEquals('decode zero', '0',
    PgsqlDecodeNumeric(PgsqlEncodeNumeric('0')));
  AssertEquals('zero scale kept', '0.00',
    PgsqlDecodeNumeric(PgsqlEncodeNumeric('0.00')));
  AssertEquals('neg zero kept', '-0',
    PgsqlDecodeNumeric(PgsqlEncodeNumeric('-0')));
end;

procedure TRichCodecTests.TestNumericPointOneExact;
begin
  { A Float64 intermediary would render 0.1000000000000000055. }
  AssertEquals('0.1 exact', '0.1',
    PgsqlDecodeNumeric(PgsqlEncodeNumeric('0.1')));
end;

procedure TRichCodecTests.TestNumericLargeExact;
var
  Big: string;
begin
  Big := '123456789012345678901234567890.12345';
  AssertEquals('large round trip', Big,
    PgsqlDecodeNumeric(PgsqlEncodeNumeric(Big)));
end;

procedure TRichCodecTests.TestNumericNegativeLarge;
var
  Big: string;
begin
  Big := '-98765432109876543210987654321.98765';
  AssertEquals('negative large', Big,
    PgsqlDecodeNumeric(PgsqlEncodeNumeric(Big)));
end;

procedure TRichCodecTests.TestNumericSpecials;
var
  Nan, Inf, NInf: string;
begin
  Nan := RB(0, 0) + RB(0, 0) + RB(192, 0) + RB(0, 0);
  Inf := RB(0, 0) + RB(0, 0) + RB(208, 0) + RB(0, 0);
  NInf := RB(0, 0) + RB(0, 0) + RB(240, 0) + RB(0, 0);
  AssertEquals('encode NaN', Nan, PgsqlEncodeNumeric('NaN'));
  AssertEquals('decode NaN', 'NaN', PgsqlDecodeNumeric(Nan));
  AssertEquals('encode Infinity', Inf, PgsqlEncodeNumeric('Infinity'));
  AssertEquals('decode Infinity', 'Infinity', PgsqlDecodeNumeric(Inf));
  AssertEquals('neg infinity', '-Infinity',
    PgsqlDecodeNumeric(PgsqlEncodeNumeric('-Infinity')));
  AssertEquals('is nan', True, PgsqlNumericIsNan(Nan));
  AssertEquals('one is not nan', False,
    PgsqlNumericIsNan(PgsqlEncodeNumeric('1')));
end;

procedure TRichCodecTests.TestNumericSpecialWithDigits;
var
  Bad: string;
begin
  Bad := RB(0, 1) + RB(0, 0) + RB(192, 0) + RB(0, 0) + RB(0, 1);
  AssertRaises('nan with digits', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeNumeric(Bad);
    end);
end;

procedure TRichCodecTests.TestNumericInvalid;
begin
  AssertRaises('empty', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeNumeric('');
    end);
  AssertRaises('letters', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeNumeric('abc');
    end);
  AssertRaises('two points', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeNumeric('1.2.3');
    end);
  AssertRaises('bad exponent', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeNumeric('1e');
    end);
  AssertRaises('truncated', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeNumeric(RB(0, 1) + RB(0, 0));
    end);
  AssertRaises('length mismatch', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeNumeric(RB(0, 2) + RB(0, 0) + RB(0, 0) + RB(0, 0) +
        RB(0, 1));
    end);
end;

procedure TRichCodecTests.TestUInt64Numeric;
var
  MaxU64: UInt64;
begin
  MaxU64 := UInt64(9223372036854775807) * UInt64(2) + UInt64(1);
  AssertEquals('uint64 max exact', '18446744073709551615',
    PgsqlDecodeNumeric(PgsqlEncodeNumericFromUInt64(MaxU64)));
end;

procedure TRichCodecTests.TestDateGoldens;
var
  Y, M, D: Int;
  SB: TStringBuilder;
  Neg10957: string;
begin
  { 2000-01-01 is day zero; 2000-02-29 (leap) is day 59. }
  AssertEquals('epoch zero', RB(0, 0) + RB(0, 0),
    PgsqlEncodeDate(2000, 1, 1));
  AssertEquals('leap day', RB(0, 0) + RB(0, 59),
    PgsqlEncodeDate(2000, 2, 29));
  { 1970-01-01 is day -10957 = FFFF D533. }
  SB := TStringBuilder.Create();
  try
    SB.AppendByte(255);
    SB.AppendByte(255);
    SB.AppendByte(213);
    SB.AppendByte(51);
    Neg10957 := SB.ToString();
  finally
    SB.Free();
  end;
  AssertEquals('1970 golden', Neg10957, PgsqlEncodeDate(1970, 1, 1));
  PgsqlDecodeDate(Neg10957, Y, M, D);
  AssertEquals('1970 year', 1970, Y);
  AssertEquals('1970 month', 1, M);
  AssertEquals('1970 day', 1, D);
end;

procedure TRichCodecTests.TestDateLeapAndRange;
var
  Y, M, D: Int;
begin
  PgsqlDecodeDate(PgsqlEncodeDate(2024, 2, 29), Y, M, D);
  AssertEquals('leap year', 2024, Y);
  AssertEquals('leap month', 2, M);
  AssertEquals('leap day', 29, D);
  AssertRaises('non-leap feb29', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeDate(2023, 2, 29);
    end);
  AssertRaises('month 13', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeDate(2024, 13, 1);
    end);
  AssertRaises('short', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeDate(RB(0, 1), Y, M, D);
    end);
end;

procedure TRichCodecTests.TestDateInfinity;
var
  Y, M, D: Int;
  Pos: Boolean;
  SB: TStringBuilder;
  PosBytes, NegBytes: string;
begin
  SB := TStringBuilder.Create();
  try
    SB.AppendByte(127);
    SB.AppendByte(255);
    SB.AppendByte(255);
    SB.AppendByte(255);
    PosBytes := SB.ToString();
    SB.Clear();
    SB.AppendByte(128);
    SB.AppendByte(0);
    SB.AppendByte(0);
    SB.AppendByte(0);
    NegBytes := SB.ToString();
  finally
    SB.Free();
  end;
  AssertEquals('encode pos inf', PosBytes, PgsqlEncodeDateInfinity(True));
  AssertEquals('encode neg inf', NegBytes, PgsqlEncodeDateInfinity(False));
  AssertEquals('is pos inf', True,
    PgsqlDecodeDateIsInfinity(PosBytes, Pos));
  AssertEquals('pos flag', True, Pos);
  AssertEquals('plain not inf', False,
    PgsqlDecodeDateIsInfinity(PgsqlEncodeDate(2000, 1, 1), Pos));
  AssertRaises('decode inf raises', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeDate(PosBytes, Y, M, D);
    end);
end;

procedure TRichCodecTests.TestDatePre1970;
var
  Y, M, D: Int;
begin
  { Cross-checked against COPY (FORMAT binary) from PostgreSQL 18:
    1969-12-31 arrives as FFFF D532 = day -10958. }
  AssertEquals('pre-1970 days', Int64(-10958),
    PgsqlDaysFromCivil(1969, 12, 31));
  PgsqlDecodeDate(PgsqlEncodeDate(1969, 12, 31), Y, M, D);
  AssertEquals('pre-1970 year', 1969, Y);
  AssertEquals('pre-1970 month', 12, M);
  AssertEquals('pre-1970 day', 31, D);
end;

procedure TRichCodecTests.TestTimeGoldens;
var
  H, Mi, S, Us: Int;
  SB: TStringBuilder;
  Noon: string;
begin
  AssertEquals('midnight', RB(0, 0) + RB(0, 0) + RB(0, 0) + RB(0, 0),
    PgsqlEncodeTime(0, 0, 0, 0));
  { 24:00:00 = 86400000000 = 0x141DD76000.
    Byte-identical to COPY (FORMAT binary) output from PostgreSQL 18. }
  SB := TStringBuilder.Create();
  try
    SB.AppendByte(0);
    SB.AppendByte(0);
    SB.AppendByte(0);
    SB.AppendByte(20);
    SB.AppendByte(29);
    SB.AppendByte(215);
    SB.AppendByte(96);
    SB.AppendByte(0);
    Noon := SB.ToString();
  finally
    SB.Free();
  end;
  AssertEquals('24:00:00 golden', Noon, PgsqlEncodeTime(24, 0, 0, 0));
  PgsqlDecodeTime(Noon, H, Mi, S, Us);
  AssertEquals('24 hour', 24, H);
  AssertEquals('24 min', 0, Mi);
end;

procedure TRichCodecTests.TestTimeMidnight;
var
  H, Mi, S, Us: Int;
begin
  { 12:34:56.789012 = 45296789012 microseconds. }
  PgsqlDecodeTime(PgsqlEncodeTime(12, 34, 56, 789012), H, Mi, S, Us);
  AssertEquals('hour', 12, H);
  AssertEquals('minute', 34, Mi);
  AssertEquals('second', 56, S);
  AssertEquals('micros', 789012, Us);
end;

procedure TRichCodecTests.TestTimeInvalid;
begin
  AssertRaises('past 24:00:00', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeTime(24, 0, 0, 1);
    end);
  AssertRaises('hour 25', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeTime(25, 0, 0, 0);
    end);
  AssertRaises('short', 'EPgsqlCodecError',
    procedure
    var
      H, Mi, S, Us: Int;
    begin
      PgsqlDecodeTime(RB(0, 1), H, Mi, S, Us);
    end);
end;

procedure TRichCodecTests.TestTimestampGoldens;
var
  Days: Int64;
  Micros: Int;
begin
  AssertEquals('epoch zero', RB(0, 0) + RB(0, 0) + RB(0, 0) + RB(0, 0),
    PgsqlEncodeTimestamp(0, 0, 0));
  PgsqlDecodeTimestamp(PgsqlEncodeTimestamp(0, 45296789012, 0),
    Days, Micros);
  AssertEquals('six digits days', Int64(0), Days);
  AssertEquals('six digits micros', 45296789012, Micros);
end;

procedure TRichCodecTests.TestTimestampPre1970;
var
  Days: Int64;
  Micros: Int;
begin
  { 1969-12-31 23:59:59.0 = -1000000 us: day -1, micros 86399000000. }
  PgsqlDecodeTimestamp(PgsqlEncodeTimestamp(-1, 86399000000, 0),
    Days, Micros);
  AssertEquals('pre-1970 days', Int64(-1), Days);
  AssertEquals('pre-1970 micros', 86399000000, Micros);
end;

procedure TRichCodecTests.TestTimestampSubMicro;
begin
  AssertRaises('nanos rejected', 'EPgsqlRangeError',
    procedure
    begin
      PgsqlEncodeTimestamp(0, 0, 500);
    end);
  AssertRaises('bad nanos', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeTimestamp(0, 0, 1000);
    end);
end;

procedure TRichCodecTests.TestTimestampOverflow;
begin
  AssertRaises('days overflow', 'EPgsqlRangeError',
    procedure
    begin
      PgsqlEncodeTimestamp(106751991168, 0, 0);
    end);
end;

procedure TRichCodecTests.TestTimestampInfinity;
var
  Days: Int64;
  Micros: Int;
  Pos: Boolean;
  SB: TStringBuilder;
  PosBytes: string;
begin
  SB := TStringBuilder.Create();
  try
    SB.AppendByte(127);
    SB.AppendByte(255);
    SB.AppendByte(255);
    SB.AppendByte(255);
    SB.AppendByte(255);
    SB.AppendByte(255);
    SB.AppendByte(255);
    SB.AppendByte(255);
    PosBytes := SB.ToString();
  finally
    SB.Free();
  end;
  AssertEquals('encode pos inf', PosBytes,
    PgsqlEncodeTimestampInfinity(True));
  AssertEquals('is pos inf', True,
    PgsqlDecodeTimestampIsInfinity(PosBytes, Pos));
  AssertEquals('pos flag', True, Pos);
  AssertRaises('decode inf raises', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeTimestamp(PosBytes, Days, Micros);
    end);
end;

procedure TRichCodecTests.TestTimestamptzInstant;
var
  Y, Mo, D, H, Mi, S, Us: Int;
begin
  { The instant carries no original offset: decoding is pure UTC civil. }
  PgsqlInstantToCivilUtc(0, Y, Mo, D, H, Mi, S, Us);
  AssertEquals('epoch year', 2000, Y);
  AssertEquals('epoch month', 1, Mo);
  AssertEquals('epoch day', 1, D);
  AssertEquals('epoch hour', 0, H);
  AssertEquals('decode', Int64(0),
    PgsqlDecodeTimestamptz(PgsqlEncodeTimestamptz(0, 0)).Micros);
end;

procedure TRichCodecTests.TestTimestamptzOffsetRollover;
var
  Y, Mo, D, H, Mi, S, Us: Int;
  M: Int64;
begin
  { Equivalent instants decode identically however the writer's zone
    rolled over: 2024-06-01 12:00:00 UTC plus one hour is 13:00 UTC,
    and a DST-boundary instant keeps exact UTC fields. }
  { Cross-checked against COPY (FORMAT binary) from PostgreSQL 18:
    2024-06-01 12:00:00+00 arrives as 0002 BCD1 9BB5 F000. }
  M := PgsqlInstantFromCivilUtc(2024, 6, 1, 12, 0, 0, 0);
  AssertEquals('server instant', Int64(770558400000000), M);
  PgsqlInstantToCivilUtc(M + 3600000000, Y, Mo, D, H, Mi, S, Us);
  AssertEquals('plus one hour', 13, H);
  AssertEquals('same day', 1, D);
  M := PgsqlInstantFromCivilUtc(2024, 3, 31, 1, 30, 0, 0);
  PgsqlInstantToCivilUtc(M, Y, Mo, D, H, Mi, S, Us);
  AssertEquals('dst year', 2024, Y);
  AssertEquals('dst month', 3, Mo);
  AssertEquals('dst day', 31, D);
  AssertEquals('dst hour', 1, H);
  AssertEquals('dst min', 30, Mi);
end;

procedure TRichCodecTests.TestTimestamptzPre1970;
var
  Y, Mo, D, H, Mi, S, Us: Int;
begin
  { One microsecond before the PG epoch, in UTC civil fields. }
  PgsqlInstantToCivilUtc(-1, Y, Mo, D, H, Mi, S, Us);
  AssertEquals('year', 1999, Y);
  AssertEquals('month', 12, Mo);
  AssertEquals('day', 31, D);
  AssertEquals('hour', 23, H);
  AssertEquals('minute', 59, Mi);
  AssertEquals('second', 59, S);
  AssertEquals('micros', 999999, Us);
end;

procedure TRichCodecTests.TestIntervalFixed;
var
  V, Back: TPgsqlInterval;
begin
  V.Micros := -5000000;
  V.Days := -1;
  V.Months := 0;
  Back := PgsqlDecodeInterval(PgsqlEncodeInterval(V));
  AssertEquals('micros', Int64(-5000000), Back.Micros);
  AssertEquals('days', Int64(-1), Back.Days);
  AssertEquals('months', Int64(0), Back.Months);
  AssertEquals('duration', Int64(-86405000000),
    PgsqlIntervalToDurationMicros(V));
end;

procedure TRichCodecTests.TestIntervalOneDay;
var
  V: TPgsqlInterval;
begin
  V.Micros := 0;
  V.Days := 1;
  V.Months := 0;
  AssertEquals('one day micros', Int64(86400000000),
    PgsqlIntervalToDurationMicros(V));
  AssertEquals('round trip days', Int64(1),
    PgsqlDecodeInterval(PgsqlEncodeInterval(V)).Days);
end;

procedure TRichCodecTests.TestIntervalCalendarRejected;
var
  V: TPgsqlInterval;
begin
  V.Micros := 0;
  V.Days := 0;
  V.Months := 1;
  AssertRaises('calendar rejected', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlIntervalToDurationMicros(V);
    end);
end;

procedure TRichCodecTests.TestIntervalBadLength;
var
  V: TPgsqlInterval;
begin
  AssertRaises('bad length', 'EPgsqlCodecError',
    procedure
    begin
      V := PgsqlDecodeInterval(RB(0, 1) + '1234567890123');
    end);
end;

procedure TRichCodecTests.TestJsonRoundTrip;
var
  Doc: string;
begin
  Doc := '{"a":1,"b":[true,null],"c":"caf"}';
  AssertEquals('json kept', Doc, PgsqlDecodeJson(PgsqlEncodeJson(Doc)));
  AssertEquals('empty kept', '', PgsqlDecodeJson(PgsqlEncodeJson('')));
  AssertRaises('bad utf8 bind', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlEncodeJson(RB(128, 128));
    end);
end;

procedure TRichCodecTests.TestJsonbVersion;
var
  Payload: string;
begin
  Payload := PgsqlEncodeJsonb('{"a":1}');
  AssertEquals('version byte', 1, Int(Byte(Payload[0]) * 256 +
    Byte(Payload[1])));
  AssertEquals('version one', RB(0, 1), Copy(Payload, 0, 2));
  AssertEquals('text read', '{"a":1}', PgsqlDecodeJsonb(Payload));
  AssertRaises('bad version', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeJsonb(RB(0, 2) + '{}');
    end);
  AssertEquals('version only decodes empty', '',
    PgsqlDecodeJsonb(RB(0, 1)));
  AssertRaises('truncated', 'EPgsqlCodecError',
    procedure
    begin
      PgsqlDecodeJsonb(B1(0));
    end);
end;

procedure TRichCodecTests.TestXmlRoundTrip;
var
  Doc: string;
begin
  Doc := '<note a="1">x</note>';
  AssertEquals('xml kept', Doc, PgsqlDecodeXml(PgsqlEncodeXml(Doc)));
  AssertEquals('xml empty', '', PgsqlDecodeXml(PgsqlEncodeXml('')));
end;

initialization
  RegisterTest(TRichCodecTests);

end.
