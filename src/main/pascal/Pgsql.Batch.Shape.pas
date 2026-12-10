{ PostgreSQL wire driver — batch shape recognition.

  Recognises the three UNNEST-rewritable statement shapes over the
  placeholder translation token stream (Pgsql.Placeholders): one INSERT
  with an explicit
  target-column list and a single all-parameter VALUES tuple; one
  UPDATE with all-parameter SET assignments and equality on a stable
  key; one DELETE with a single target and a key-equality predicate.
  Literals, quoted identifiers, comments and dollar-quoted bodies can
  never form a candidate: the scanner only reads code words and marker
  atoms from tkText spans, and every other token kind arrives
  pre-classified by placeholder translation.

  The outcome is a typed shape description retaining identifiers and
  a name-to-column mapping. The shape cache is keyed on the original
  SQL, the named-variable pattern and lexical settings — never on
  parameter values, which are cached separately by the batch INSERT,
  UPDATE and DELETE implementations.
  Every unsupported form declines with a stable reason before anything is
  changed or sent: CTEs, multiple commands, ON CONFLICT,
  caller-supplied RETURNING, DEFAULT/expressions, UPDATE FROM, DELETE
  USING, DELETE without WHERE, disjunctions/extra predicates and
  attempts to update the key. 

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Batch.Shape;

interface

uses
  SysUtils, StrUtils,
  Pgsql.Proto.IO, Pgsql.Placeholders;

type
  { Recognised statement shape. Anything else is bsUnsupported with a
    stable Decline reason; Ok mirrors Kind <> bsUnsupported. }
  TPgsqlShapeKind = (
    bsUnsupported,
    bsInsert,
    bsUpdate,
    bsDelete
  );

  { One bound column: the target column (normalised for matching,
    original spelling retained) and the marker bound to it. Native
    $n markers carry IsNative with MarkerOrdinal = n; named markers
    carry Marker = name and the G4 first-use ordinal. }
  TPgsqlShapeColumn = record
    Column: string;
    Original: string;
    Marker: string;
    MarkerOrdinal: Int;
    IsNative: Boolean;
  end;

  TPgsqlShapeColumns = array of TPgsqlShapeColumn;

  { Typed shape description. For bsInsert, Columns lists every target
    column in column-list order. For bsUpdate, Columns lists the SET
    targets in SET order and Key* holds the WHERE key equality. For
    bsDelete, Columns is empty and Key* holds the single key equality.
    Table/Schema/Alias retain both the normalised match form and the
    original spelling. }
  TPgsqlBatchShape = record
    Ok: Boolean;
    Decline: string;
    Kind: TPgsqlShapeKind;
    HasSchema: Boolean;
    Schema: string;
    SchemaOriginal: string;
    Table: string;
    TableOriginal: string;
    HasAlias: Boolean;
    Alias: string;
    AliasOriginal: string;
    Columns: TPgsqlShapeColumns;
    KeyColumn: string;
    KeyOriginal: string;
    KeyMarker: string;
    KeyMarkerOrdinal: Int;
    KeyIsNative: Boolean;
  end;

  { Bounded shape cache keyed by (original SQL, pattern, lexical
    settings). Shapes hold no parameter values, so rebinding the same
    SQL hits the cache. Eviction drops the oldest entry. }
  TPgsqlShapeCache = class
  private
    FSql: array of string;
    FPatterns: array of TPgsqlPlaceholderPattern;
    FScs: array of Boolean;
    FShapes: array of TPgsqlBatchShape;
    FMaxEntries: Int;
    function Find(const ASql: string; APattern: TPgsqlPlaceholderPattern;
      AScs: Boolean): Int;
  public
    constructor Create(AMaxEntries: Int);
    destructor Destroy; override;
    function Get(const ASql: string; APattern: TPgsqlPlaceholderPattern;
      const ALex: TPgsqlLexicalSettings): TPgsqlBatchShape;
    procedure Clear;
    function Count: Int;
  end;

const
  PgsqlDefaultShapeCacheSize = 128;

{ Describe one statement's batch shape. Never raises on SQL content;
  unsupported input yields Ok = False with a stable Decline reason. }
function PgsqlDescribeBatchShape(const ASql: string;
  APattern: TPgsqlPlaceholderPattern;
  const ALex: TPgsqlLexicalSettings): TPgsqlBatchShape;

{ Human name for a shape kind ('INSERT', 'UPDATE', 'DELETE', 'UNSUPPORTED'). }
function PgsqlShapeKindName(AKind: TPgsqlShapeKind): string;

{ Index into Columns for a named marker, or -1 when unmapped. }
function PgsqlShapeMarkerColumn(const AShape: TPgsqlBatchShape;
  const AMarker: string): Int;

implementation

{ --- small scanners --- }

function LowerByte(B: Int): Int;
begin
  if (B >= Ord('A')) and (B <= Ord('Z')) then
    Result := B + 32
  else
    Result := B;
end;

function LowerWord(const S: string): string;
var
  SB: TStringBuilder;
  I: Int;
begin
  SB := TStringBuilder.Create();
  try
    I := 0;
    while I < Length(S) do
    begin
      SB.AppendByte(Byte(LowerByte(Int(Byte(S[I])))));
      I := I + 1;
    end;
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

function IsIdentStart(B: Int): Boolean;
begin
  Result :=
    ((B >= Ord('A')) and (B <= Ord('Z'))) or
    ((B >= Ord('a')) and (B <= Ord('z'))) or
    (B = Ord('_')) or (B >= 128);
end;

function IsIdentChar(B: Int): Boolean;
begin
  Result := IsIdentStart(B) or ((B >= Ord('0')) and (B <= Ord('9')));
end;

function IsDigit(B: Int): Boolean;
begin
  Result := (B >= Ord('0')) and (B <= Ord('9'));
end;

function IsSpace(B: Int): Boolean;
begin
  Result := (B = 32) or (B = 9) or (B = 10) or (B = 13);
end;

{ Strip one pair of double quotes, unescaping "" to ". }
function DequoteIdent(const S: string): string;
var
  SB: TStringBuilder;
  I, N: Int;
begin
  SB := TStringBuilder.Create();
  try
    I := 1;
    N := Length(S) - 1;
    while I < N do
    begin
      if (Byte(S[I]) = Ord('"')) and (I + 1 < N) and
        (Byte(S[I + 1]) = Ord('"')) then
      begin
        SB.AppendByte(Ord('"'));
        I := I + 2;
      end
      else
      begin
        SB.AppendByte(Byte(S[I]));
        I := I + 1;
      end;
    end;
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

{ Normalised match form: dequoted verbatim when quoted, lowercased
  ASCII otherwise (PostgreSQL folds unquoted identifiers). }
function NormaliseWord(const S: string): string;
begin
  Result := LowerWord(S);
end;

function NormaliseQuoted(const S: string): string;
begin
  Result := DequoteIdent(S);
end;

{ --- atom stream --- }

type
  TPgsqlShapeAtomKind = (
    saWord,
    saQuoted,
    saPlaceholder,
    saNative,
    saNumber,
    saPunct,
    saLiteral,
    saSemicolon
  );

  TPgsqlShapeAtom = record
    Kind: TPgsqlShapeAtomKind;
    Text: string;
    Name: string;
    Ordinal: Int;
  end;

  TPgsqlShapeAtoms = array of TPgsqlShapeAtom;

procedure AppendAtom(var AAtoms: TPgsqlShapeAtoms;
  AKind: TPgsqlShapeAtomKind; const AText, AName: string; AOrdinal: Int);
var
  N: Int;
begin
  N := Length(AAtoms);
  SetLength(AAtoms, N + 1);
  AAtoms[N].Kind := AKind;
  AAtoms[N].Text := AText;
  AAtoms[N].Name := AName;
  AAtoms[N].Ordinal := AOrdinal;
end;

function QuotedRaw(const ASrc: string; AStart, ALen: Int): string;
var
  SB: TStringBuilder;
  I: Int;
begin
  SB := TStringBuilder.Create();
  try
    I := 0;
    while I < ALen do
    begin
      SB.AppendByte(Byte(ASrc[AStart + I]));
      I := I + 1;
    end;
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

{ Re-scan tkText spans into words, numbers and single punctuation;
  every other G4 token becomes one opaque atom. Gaps (comments and
  whitespace) vanish — comments may sit between any two atoms. }
function BuildAtoms(const T: TPgsqlTranslation): TPgsqlShapeAtoms;
var
  Atoms: TPgsqlShapeAtoms;
  TI, I, N: Int;
  Tok: TPgsqlToken;
  Src: string;
  SB: TStringBuilder;
  C: Int;
begin
  SetLength(Atoms, 0);
  Src := T.Source;
  TI := 0;
  while TI < Length(T.Tokens) do
  begin
    Tok := T.Tokens[TI];
    if Tok.Kind = tkText then
    begin
      I := Tok.Start;
      N := Tok.Start + Tok.Length;
      while I < N do
      begin
        C := Int(Byte(Src[I]));
        if IsSpace(C) then
          I := I + 1
        else if IsIdentStart(C) then
        begin
          SB := TStringBuilder.Create();
          try
            while (I < N) and IsIdentChar(Int(Byte(Src[I]))) do
            begin
              SB.AppendByte(Byte(Src[I]));
              I := I + 1;
            end;
            AppendAtom(Atoms, saWord, SB.ToString(), '', -1);
          finally
            SB.Free();
          end;
        end
        else if IsDigit(C) then
        begin
          SB := TStringBuilder.Create();
          try
            while (I < N) and
              (IsDigit(Int(Byte(Src[I]))) or
              (Int(Byte(Src[I])) = Ord('.'))) do
            begin
              SB.AppendByte(Byte(Src[I]));
              I := I + 1;
            end;
            AppendAtom(Atoms, saNumber, SB.ToString(), '', -1);
          finally
            SB.Free();
          end;
        end
        else if C = Ord(';') then
        begin
          AppendAtom(Atoms, saSemicolon, ';', '', -1);
          I := I + 1;
        end
        else
        begin
          SB := TStringBuilder.Create();
          try
            SB.AppendByte(Byte(C));
            AppendAtom(Atoms, saPunct, SB.ToString(), '', -1);
          finally
            SB.Free();
          end;
          I := I + 1;
        end;
      end;
    end
    else if Tok.Kind = tkQuotedIdent then
    begin
      AppendAtom(Atoms, saQuoted,
        QuotedRaw(Src, Tok.Start, Tok.Length), '', -1);
    end
    else if Tok.Kind = tkPlaceholder then
    begin
      { Name holds the bare marker name, Ordinal the distinct-marker
        ordinal in first-use order (G4 contract). }
      AppendAtom(Atoms, saPlaceholder, Tok.Name, Tok.Name, Tok.Ordinal);
    end
    else if Tok.Kind = tkNativeMarker then
    begin
      AppendAtom(Atoms, saNative, QuotedRaw(Src, Tok.Start, Tok.Length),
        '', Tok.Ordinal);
    end
    else if Tok.Kind = tkSemicolon then
    begin
      AppendAtom(Atoms, saSemicolon, ';', '', -1);
    end
    else if (Tok.Kind = tkLineComment) or (Tok.Kind = tkBlockComment) then
    begin
      { Gap: comments may sit between any two atoms. }
    end
    else
    begin
      { Strings and dollar-quoted bodies are opaque literals: they can
        never form keywords, identifiers or markers. }
      AppendAtom(Atoms, saLiteral, '', '', -1);
    end;
    TI := TI + 1;
  end;
  Result := Atoms;
end;

{ --- parser --- }

type
  TPgsqlShapeParser = record
    Atoms: TPgsqlShapeAtoms;
    Pos: Int;
  end;

function AtEnd(const P: TPgsqlShapeParser): Boolean;
begin
  Result := P.Pos >= Length(P.Atoms);
end;

function PeekWordIs(const P: TPgsqlShapeParser; const AWord: string): Boolean;
begin
  if AtEnd(P) then
  begin
    Result := False;
    Exit;
  end;
  if P.Atoms[P.Pos].Kind <> saWord then
  begin
    Result := False;
    Exit;
  end;
  Result := LowerWord(P.Atoms[P.Pos].Text) = AWord;
end;

function PeekPunctIs(const P: TPgsqlShapeParser; const APunct: string): Boolean;
begin
  if AtEnd(P) then
  begin
    Result := False;
    Exit;
  end;
  if P.Atoms[P.Pos].Kind <> saPunct then
  begin
    Result := False;
    Exit;
  end;
  Result := P.Atoms[P.Pos].Text = APunct;
end;

function IsReservedFollower(const AWord: string): Boolean;
begin
  Result :=
    (AWord = 'set') or (AWord = 'values') or (AWord = 'where') or
    (AWord = 'from') or (AWord = 'using') or (AWord = 'returning') or
    (AWord = 'on') or (AWord = 'into') or (AWord = 'as');
end;

function ParseIdent(var P: TPgsqlShapeParser; out ANorm,
  AOrig: string): Boolean;
begin
  if AtEnd(P) then
  begin
    Result := False;
    Exit;
  end;
  if P.Atoms[P.Pos].Kind = saWord then
  begin
    AOrig := P.Atoms[P.Pos].Text;
    ANorm := NormaliseWord(AOrig);
    P.Pos := P.Pos + 1;
    Result := True;
    Exit;
  end;
  if P.Atoms[P.Pos].Kind = saQuoted then
  begin
    AOrig := P.Atoms[P.Pos].Text;
    ANorm := NormaliseQuoted(AOrig);
    P.Pos := P.Pos + 1;
    Result := True;
    Exit;
  end;
  Result := False;
end;

{ Table reference: [schema.]table with per-part quoted support. }
function ParseTableRef(var P: TPgsqlShapeParser; out ANormSchema,
  AOrigSchema, ANormTable, AOrigTable: string;
  out AHasSchema: Boolean): Boolean;
var
  FirstNorm, FirstOrig, SecondNorm, SecondOrig, Third: string;
  Dummy: string;
begin
  AHasSchema := False;
  if not ParseIdent(P, FirstNorm, FirstOrig) then
  begin
    Result := False;
    Exit;
  end;
  if PeekPunctIs(P, '.') then
  begin
    P.Pos := P.Pos + 1;
    if not ParseIdent(P, SecondNorm, SecondOrig) then
    begin
      Result := False;
      Exit;
    end;
    if PeekPunctIs(P, '.') then
    begin
      P.Pos := P.Pos + 1;
      if not ParseIdent(P, Third, Dummy) then
      begin
        Result := False;
        Exit;
      end;
      { Three-part names are not writable table references here. }
      ANormTable := '';
      AOrigTable := '';
      ANormSchema := '';
      AOrigSchema := '';
      Result := False;
      Exit;
    end;
    AHasSchema := True;
    ANormSchema := FirstNorm;
    AOrigSchema := FirstOrig;
    ANormTable := SecondNorm;
    AOrigTable := SecondOrig;
  end
  else
  begin
    ANormSchema := '';
    AOrigSchema := '';
    ANormTable := FirstNorm;
    AOrigTable := FirstOrig;
  end;
  Result := True;
end;

{ Optional [AS] alias; refuses reserved followers so a keyword is
  never eaten as an alias. }
procedure ParseOptAlias(var P: TPgsqlShapeParser; out AAlias,
  AAliasOrig: string; out AHasAlias: Boolean);
var
  Norm, Orig: string;
  Save: Int;
begin
  AHasAlias := False;
  AAlias := '';
  AAliasOrig := '';
  if AtEnd(P) then
    Exit;
  if PeekWordIs(P, 'as') then
  begin
    P.Pos := P.Pos + 1;
    if not ParseIdent(P, Norm, Orig) then
    begin
      P.Pos := P.Pos - 1;
      Exit;
    end;
    AHasAlias := True;
    AAlias := Norm;
    AAliasOrig := Orig;
    Exit;
  end;
  Save := P.Pos;
  if ParseIdent(P, Norm, Orig) then
  begin
    if (P.Atoms[Save].Kind = saWord) and
      IsReservedFollower(LowerWord(Norm)) then
    begin
      P.Pos := Save;
      Exit;
    end;
    AHasAlias := True;
    AAlias := Norm;
    AAliasOrig := Orig;
  end;
end;

function ParseMarker(var P: TPgsqlShapeParser; out AMarker: string;
  out AOrdinal: Int; out ANative: Boolean): Boolean;
begin
  if AtEnd(P) then
  begin
    Result := False;
    Exit;
  end;
  if P.Atoms[P.Pos].Kind = saPlaceholder then
  begin
    AMarker := P.Atoms[P.Pos].Name;
    AOrdinal := P.Atoms[P.Pos].Ordinal;
    ANative := False;
    P.Pos := P.Pos + 1;
    Result := True;
    Exit;
  end;
  if P.Atoms[P.Pos].Kind = saNative then
  begin
    AMarker := '';
    AOrdinal := P.Atoms[P.Pos].Ordinal;
    ANative := True;
    P.Pos := P.Pos + 1;
    Result := True;
    Exit;
  end;
  Result := False;
end;

{ Column reference: bare or table-qualified identifier. }
function ParseColRef(var P: TPgsqlShapeParser; out ANorm,
  AOrig: string): Boolean;
var
  FirstNorm, FirstOrig, SecondNorm, SecondOrig: string;
begin
  if not ParseIdent(P, FirstNorm, FirstOrig) then
  begin
    Result := False;
    Exit;
  end;
  if PeekPunctIs(P, '.') then
  begin
    P.Pos := P.Pos + 1;
    if not ParseIdent(P, SecondNorm, SecondOrig) then
    begin
      Result := False;
      Exit;
    end;
    ANorm := SecondNorm;
    AOrig := SecondOrig;
  end
  else
  begin
    ANorm := FirstNorm;
    AOrig := FirstOrig;
  end;
  Result := True;
end;

function FailShape(const ADecline: string;
  AKind: TPgsqlShapeKind): TPgsqlBatchShape;
begin
  Result.Ok := False;
  Result.Decline := ADecline;
  Result.Kind := bsUnsupported;
  Result.HasSchema := False;
  Result.Schema := '';
  Result.SchemaOriginal := '';
  Result.Table := '';
  Result.TableOriginal := '';
  Result.HasAlias := False;
  Result.Alias := '';
  Result.AliasOriginal := '';
  SetLength(Result.Columns, 0);
  Result.KeyColumn := '';
  Result.KeyOriginal := '';
  Result.KeyMarker := '';
  Result.KeyMarkerOrdinal := -1;
  Result.KeyIsNative := False;
end;

{ Only trailing semicolons may follow; anything else declines with a
  specific reason where the card names one. Code after a semicolon is
  a second command, never a tail. }
function CheckTail(var P: TPgsqlShapeParser): string;
var
  SawSemi: Boolean;
begin
  SawSemi := False;
  while not AtEnd(P) do
  begin
    if P.Atoms[P.Pos].Kind = saSemicolon then
    begin
      SawSemi := True;
      P.Pos := P.Pos + 1;
    end
    else if SawSemi then
    begin
      Result := 'MULTI_COMMAND';
      Exit;
    end
    else if (P.Atoms[P.Pos].Kind = saWord) and
      (LowerWord(P.Atoms[P.Pos].Text) = 'returning') then
    begin
      Result := 'RETURNING';
      Exit;
    end
    else if (P.Atoms[P.Pos].Kind = saWord) and
      (LowerWord(P.Atoms[P.Pos].Text) = 'on') then
    begin
      Result := 'ON_CONFLICT';
      Exit;
    end
    else
    begin
      Result := 'TRAILING_SQL';
      Exit;
    end;
  end;
  Result := '';
end;

function ParseInsert(var P: TPgsqlShapeParser): TPgsqlBatchShape;
var
  Shape: TPgsqlBatchShape;
  NormSchema, OrigSchema, NormTable, OrigTable: string;
  HasSchema: Boolean;
  AliasName, AliasOrig: string;
  HasAlias: Boolean;
  ColNorm, ColOrig: string;
  Marker: string;
  Ordinal: Int;
  Native: Boolean;
  N: Int;
  Tail: string;
  I: Int;
begin
  { INTO already consumed by the dispatcher. }
  if not ParseTableRef(P, NormSchema, OrigSchema, NormTable, OrigTable,
    HasSchema) then
  begin
    Result := FailShape('UNRECOGNIZED', bsInsert);
    Exit;
  end;
  ParseOptAlias(P, AliasName, AliasOrig, HasAlias);
  if not PeekPunctIs(P, '(') then
  begin
    Result := FailShape('MISSING_COLUMN_LIST', bsInsert);
    Exit;
  end;
  P.Pos := P.Pos + 1;
  Shape := FailShape('', bsInsert);
  Shape.Kind := bsInsert;
  Shape.Ok := True;
  Shape.HasSchema := HasSchema;
  Shape.Schema := NormSchema;
  Shape.SchemaOriginal := OrigSchema;
  Shape.Table := NormTable;
  Shape.TableOriginal := OrigTable;
  Shape.HasAlias := HasAlias;
  Shape.Alias := AliasName;
  Shape.AliasOriginal := AliasOrig;
  if PeekPunctIs(P, ')') then
  begin
    Result := FailShape('MISSING_COLUMN_LIST', bsInsert);
    Exit;
  end;
  while True do
  begin
    if not ParseIdent(P, ColNorm, ColOrig) then
    begin
      Result := FailShape('UNRECOGNIZED', bsInsert);
      Exit;
    end;
    if PeekPunctIs(P, '.') then
    begin
      Result := FailShape('UNRECOGNIZED', bsInsert);
      Exit;
    end;
    I := 0;
    while I < Length(Shape.Columns) do
    begin
      if Shape.Columns[I].Column = ColNorm then
      begin
        Result := FailShape('DUPLICATE_COLUMN', bsInsert);
        Exit;
      end;
      I := I + 1;
    end;
    N := Length(Shape.Columns);
    SetLength(Shape.Columns, N + 1);
    Shape.Columns[N].Column := ColNorm;
    Shape.Columns[N].Original := ColOrig;
    Shape.Columns[N].Marker := '';
    Shape.Columns[N].MarkerOrdinal := -1;
    Shape.Columns[N].IsNative := False;
    if PeekPunctIs(P, ',') then
      P.Pos := P.Pos + 1
    else
      Break;
  end;
  if not PeekPunctIs(P, ')') then
  begin
    Result := FailShape('UNRECOGNIZED', bsInsert);
    Exit;
  end;
  P.Pos := P.Pos + 1;
  if not PeekWordIs(P, 'values') then
  begin
    Result := FailShape('UNRECOGNIZED', bsInsert);
    Exit;
  end;
  P.Pos := P.Pos + 1;
  if not PeekPunctIs(P, '(') then
  begin
    if PeekWordIs(P, 'select') then
      Result := FailShape('UNRECOGNIZED', bsInsert)
    else
      Result := FailShape('DEFAULT_OR_EXPRESSION', bsInsert);
    Exit;
  end;
  P.Pos := P.Pos + 1;
  N := 0;
  while True do
  begin
    if N >= Length(Shape.Columns) then
    begin
      Result := FailShape('COLUMN_VALUE_MISMATCH', bsInsert);
      Exit;
    end;
    if not ParseMarker(P, Marker, Ordinal, Native) then
    begin
      Result := FailShape('DEFAULT_OR_EXPRESSION', bsInsert);
      Exit;
    end;
    Shape.Columns[N].Marker := Marker;
    Shape.Columns[N].MarkerOrdinal := Ordinal;
    Shape.Columns[N].IsNative := Native;
    N := N + 1;
    if PeekPunctIs(P, ',') then
      P.Pos := P.Pos + 1
    else
      Break;
  end;
  if not PeekPunctIs(P, ')') then
  begin
    Result := FailShape('DEFAULT_OR_EXPRESSION', bsInsert);
    Exit;
  end;
  P.Pos := P.Pos + 1;
  if N <> Length(Shape.Columns) then
  begin
    Result := FailShape('COLUMN_VALUE_MISMATCH', bsInsert);
    Exit;
  end;
  if PeekPunctIs(P, '(') then
  begin
    Result := FailShape('MULTI_VALUES_TUPLE', bsInsert);
    Exit;
  end;
  if PeekWordIs(P, 'values') then
  begin
    Result := FailShape('MULTI_VALUES_TUPLE', bsInsert);
    Exit;
  end;
  if PeekPunctIs(P, ',') then
  begin
    Result := FailShape('MULTI_VALUES_TUPLE', bsInsert);
    Exit;
  end;
  Tail := CheckTail(P);
  if Tail <> '' then
  begin
    Result := FailShape(Tail, bsInsert);
    Exit;
  end;
  Result := Shape;
  Result.Ok := True;
  Result.Decline := '';
end;

function ParseKeyEquality(var P: TPgsqlShapeParser; out AColNorm,
  AColOrig, AMarker: string; out AOrdinal: Int;
  out ANative: Boolean): Boolean;
var
  Save: Int;
  CNorm, COrig, M: string;
  O: Int;
  Nat: Boolean;
begin
  Save := P.Pos;
  { Column = marker. }
  if ParseColRef(P, CNorm, COrig) then
  begin
    if PeekPunctIs(P, '=') then
    begin
      P.Pos := P.Pos + 1;
      if PeekPunctIs(P, '=') then
      begin
        P.Pos := Save;
        Result := False;
        Exit;
      end;
      if ParseMarker(P, M, O, Nat) then
      begin
        AColNorm := CNorm;
        AColOrig := COrig;
        AMarker := M;
        AOrdinal := O;
        ANative := Nat;
        Result := True;
        Exit;
      end;
    end;
    P.Pos := Save;
  end;
  { Marker = column. }
  if ParseMarker(P, M, O, Nat) then
  begin
    if PeekPunctIs(P, '=') then
    begin
      P.Pos := P.Pos + 1;
      if PeekPunctIs(P, '=') then
      begin
        P.Pos := Save;
        Result := False;
        Exit;
      end;
      if ParseColRef(P, CNorm, COrig) then
      begin
        AColNorm := CNorm;
        AColOrig := COrig;
        AMarker := M;
        AOrdinal := O;
        ANative := Nat;
        Result := True;
        Exit;
      end;
    end;
    P.Pos := Save;
  end;
  P.Pos := Save;
  Result := False;
end;

{ Shared WHERE tail for UPDATE/DELETE: exactly one key equality, then
  only semicolons. }
function ParseWhereTail(var P: TPgsqlShapeParser; var AShape: TPgsqlBatchShape;
  AKind: TPgsqlShapeKind): Boolean;
var
  ColNorm, ColOrig, Marker: string;
  Ordinal: Int;
  Native: Boolean;
  Tail: string;
begin
  if not PeekWordIs(P, 'where') then
  begin
    AShape := FailShape('MISSING_WHERE', AKind);
    Result := False;
    Exit;
  end;
  P.Pos := P.Pos + 1;
  if not ParseKeyEquality(P, ColNorm, ColOrig, Marker, Ordinal, Native) then
  begin
    AShape := FailShape('KEY_MUST_BE_EQUALITY', AKind);
    Result := False;
    Exit;
  end;
  AShape.KeyColumn := ColNorm;
  AShape.KeyOriginal := ColOrig;
  AShape.KeyMarker := Marker;
  AShape.KeyMarkerOrdinal := Ordinal;
  AShape.KeyIsNative := Native;
  if not AtEnd(P) then
  begin
    if (P.Atoms[P.Pos].Kind = saWord) and
      (LowerWord(P.Atoms[P.Pos].Text) = 'or') then
    begin
      AShape := FailShape('DISJUNCTION', AKind);
      Result := False;
      Exit;
    end;
    if (P.Atoms[P.Pos].Kind = saWord) and
      (LowerWord(P.Atoms[P.Pos].Text) = 'and') then
    begin
      AShape := FailShape('EXTRA_PREDICATE', AKind);
      Result := False;
      Exit;
    end;
    Tail := CheckTail(P);
    if Tail <> '' then
    begin
      AShape := FailShape(Tail, AKind);
      Result := False;
      Exit;
    end;
  end;
  Result := True;
end;

function ParseUpdate(var P: TPgsqlShapeParser): TPgsqlBatchShape;
var
  Shape: TPgsqlBatchShape;
  NormSchema, OrigSchema, NormTable, OrigTable: string;
  HasSchema: Boolean;
  AliasName, AliasOrig: string;
  HasAlias: Boolean;
  ColNorm, ColOrig, Marker: string;
  Ordinal: Int;
  Native: Boolean;
  N, I, Q: Int;
  Tail: string;
begin
  if not ParseTableRef(P, NormSchema, OrigSchema, NormTable, OrigTable,
    HasSchema) then
  begin
    Result := FailShape('UNRECOGNIZED', bsUpdate);
    Exit;
  end;
  ParseOptAlias(P, AliasName, AliasOrig, HasAlias);
  if not PeekWordIs(P, 'set') then
  begin
    Result := FailShape('UNRECOGNIZED', bsUpdate);
    Exit;
  end;
  P.Pos := P.Pos + 1;
  Shape := FailShape('', bsUpdate);
  Shape.Kind := bsUpdate;
  Shape.Ok := True;
  Shape.HasSchema := HasSchema;
  Shape.Schema := NormSchema;
  Shape.SchemaOriginal := OrigSchema;
  Shape.Table := NormTable;
  Shape.TableOriginal := OrigTable;
  Shape.HasAlias := HasAlias;
  Shape.Alias := AliasName;
  Shape.AliasOriginal := AliasOrig;
  while True do
  begin
    if not ParseColRef(P, ColNorm, ColOrig) then
    begin
      Result := FailShape('UNRECOGNIZED', bsUpdate);
      Exit;
    end;
    if not PeekPunctIs(P, '=') then
    begin
      Result := FailShape('DEFAULT_OR_EXPRESSION', bsUpdate);
      Exit;
    end;
    P.Pos := P.Pos + 1;
    if PeekPunctIs(P, '=') then
    begin
      Result := FailShape('DEFAULT_OR_EXPRESSION', bsUpdate);
      Exit;
    end;
    if not ParseMarker(P, Marker, Ordinal, Native) then
    begin
      Result := FailShape('DEFAULT_OR_EXPRESSION', bsUpdate);
      Exit;
    end;
    N := Length(Shape.Columns);
    SetLength(Shape.Columns, N + 1);
    Shape.Columns[N].Column := ColNorm;
    Shape.Columns[N].Original := ColOrig;
    Shape.Columns[N].Marker := Marker;
    Shape.Columns[N].MarkerOrdinal := Ordinal;
    Shape.Columns[N].IsNative := Native;
    if PeekPunctIs(P, ',') then
      P.Pos := P.Pos + 1
    else
      Break;
  end;
  if Length(Shape.Columns) = 0 then
  begin
    Result := FailShape('UNRECOGNIZED', bsUpdate);
    Exit;
  end;
  if PeekWordIs(P, 'from') then
  begin
    Result := FailShape('UPDATE_FROM', bsUpdate);
    Exit;
  end;
  if not PeekWordIs(P, 'where') then
  begin
    { Trailing expression junk declines as an expression; a clean end
      without WHERE declines as a missing key. }
    Q := P.Pos;
    while (Q < Length(P.Atoms)) and
      (P.Atoms[Q].Kind = saSemicolon) do
      Q := Q + 1;
    if Q >= Length(P.Atoms) then
      Result := FailShape('MISSING_WHERE', bsUpdate)
    else
      Result := FailShape('DEFAULT_OR_EXPRESSION', bsUpdate);
    Exit;
  end;
  if not ParseWhereTail(P, Shape, bsUpdate) then
  begin
    Result := Shape;
    Exit;
  end;
  I := 0;
  while I < Length(Shape.Columns) do
  begin
    if Shape.Columns[I].Column = Shape.KeyColumn then
    begin
      Result := FailShape('KEY_UPDATED', bsUpdate);
      Exit;
    end;
    I := I + 1;
  end;
  Tail := CheckTail(P);
  if Tail <> '' then
  begin
    Result := FailShape(Tail, bsUpdate);
    Exit;
  end;
  Result := Shape;
  Result.Ok := True;
  Result.Decline := '';
end;

function ParseDelete(var P: TPgsqlShapeParser): TPgsqlBatchShape;
var
  Shape: TPgsqlBatchShape;
  NormSchema, OrigSchema, NormTable, OrigTable: string;
  HasSchema: Boolean;
  AliasName, AliasOrig: string;
  HasAlias: Boolean;
  Tail: string;
begin
  if not PeekWordIs(P, 'from') then
  begin
    Result := FailShape('UNRECOGNIZED', bsDelete);
    Exit;
  end;
  P.Pos := P.Pos + 1;
  if not ParseTableRef(P, NormSchema, OrigSchema, NormTable, OrigTable,
    HasSchema) then
  begin
    Result := FailShape('UNRECOGNIZED', bsDelete);
    Exit;
  end;
  ParseOptAlias(P, AliasName, AliasOrig, HasAlias);
  if PeekWordIs(P, 'using') then
  begin
    Result := FailShape('DELETE_USING', bsDelete);
    Exit;
  end;
  Shape := FailShape('', bsDelete);
  Shape.Kind := bsDelete;
  Shape.Ok := True;
  Shape.HasSchema := HasSchema;
  Shape.Schema := NormSchema;
  Shape.SchemaOriginal := OrigSchema;
  Shape.Table := NormTable;
  Shape.TableOriginal := OrigTable;
  Shape.HasAlias := HasAlias;
  Shape.Alias := AliasName;
  Shape.AliasOriginal := AliasOrig;
  if not ParseWhereTail(P, Shape, bsDelete) then
  begin
    Result := Shape;
    Exit;
  end;
  Tail := CheckTail(P);
  if Tail <> '' then
  begin
    Result := FailShape(Tail, bsDelete);
    Exit;
  end;
  Result := Shape;
  Result.Ok := True;
  Result.Decline := '';
end;

function PgsqlDescribeBatchShape(const ASql: string;
  APattern: TPgsqlPlaceholderPattern;
  const ALex: TPgsqlLexicalSettings): TPgsqlBatchShape;
var
  T: TPgsqlTranslation;
  P: TPgsqlShapeParser;
  First: string;
begin
  T := PgsqlTokenize(ASql, APattern, ALex);
  P.Atoms := BuildAtoms(T);
  P.Pos := 0;
  while not AtEnd(P) do
  begin
    if P.Atoms[P.Pos].Kind = saSemicolon then
      P.Pos := P.Pos + 1
    else
      Break;
  end;
  if AtEnd(P) then
  begin
    Result := FailShape('EMPTY', bsUnsupported);
    Exit;
  end;
  if P.Atoms[P.Pos].Kind <> saWord then
  begin
    Result := FailShape('NOT_REWRITABLE', bsUnsupported);
    Exit;
  end;
  First := LowerWord(P.Atoms[P.Pos].Text);
  if First = 'with' then
  begin
    Result := FailShape('CTE', bsUnsupported);
    Exit;
  end;
  if First = 'insert' then
  begin
    P.Pos := P.Pos + 1;
    if not PeekWordIs(P, 'into') then
    begin
      Result := FailShape('UNRECOGNIZED', bsInsert);
      Exit;
    end;
    P.Pos := P.Pos + 1;
    Result := ParseInsert(P);
    Exit;
  end;
  if First = 'update' then
  begin
    P.Pos := P.Pos + 1;
    Result := ParseUpdate(P);
    Exit;
  end;
  if First = 'delete' then
  begin
    P.Pos := P.Pos + 1;
    Result := ParseDelete(P);
    Exit;
  end;
  if (First = 'begin') or (First = 'start') or (First = 'commit') or
    (First = 'rollback') or (First = 'end') or (First = 'abort') or
    (First = 'savepoint') or (First = 'release') then
  begin
    Result := FailShape('TRANSACTION_CONTROL', bsUnsupported);
    Exit;
  end;
  Result := FailShape('NOT_REWRITABLE', bsUnsupported);
end;

function PgsqlShapeKindName(AKind: TPgsqlShapeKind): string;
begin
  if AKind = bsInsert then
    Result := 'INSERT'
  else if AKind = bsUpdate then
    Result := 'UPDATE'
  else if AKind = bsDelete then
    Result := 'DELETE'
  else
    Result := 'UNSUPPORTED';
end;

function PgsqlShapeMarkerColumn(const AShape: TPgsqlBatchShape;
  const AMarker: string): Int;
var
  I: Int;
begin
  I := 0;
  while I < Length(AShape.Columns) do
  begin
    if (not AShape.Columns[I].IsNative) and
      (AShape.Columns[I].Marker = AMarker) then
    begin
      Result := I;
      Exit;
    end;
    I := I + 1;
  end;
  Result := -1;
end;

{ TPgsqlShapeCache }

constructor TPgsqlShapeCache.Create(AMaxEntries: Int);
begin
  inherited Create();
  SetLength(FSql, 0);
  SetLength(FPatterns, 0);
  SetLength(FScs, 0);
  SetLength(FShapes, 0);
  if AMaxEntries < 1 then
    FMaxEntries := 1
  else
    FMaxEntries := AMaxEntries;
end;

destructor TPgsqlShapeCache.Destroy;
begin
  Clear();
  inherited Destroy();
end;

function TPgsqlShapeCache.Find(const ASql: string;
  APattern: TPgsqlPlaceholderPattern; AScs: Boolean): Int;
var
  I: Int;
begin
  I := 0;
  while I < Length(FSql) do
  begin
    if (FSql[I] = ASql) and (FPatterns[I] = APattern) and
      (FScs[I] = AScs) then
    begin
      Result := I;
      Exit;
    end;
    I := I + 1;
  end;
  Result := -1;
end;

function TPgsqlShapeCache.Get(const ASql: string;
  APattern: TPgsqlPlaceholderPattern;
  const ALex: TPgsqlLexicalSettings): TPgsqlBatchShape;
var
  At, I: Int;
  Scs: Boolean;
begin
  Scs := ALex.StandardConformingStrings;
  At := Find(ASql, APattern, Scs);
  if At >= 0 then
  begin
    Result := FShapes[At];
    Exit;
  end;
  Result := PgsqlDescribeBatchShape(ASql, APattern, ALex);
  if Length(FSql) >= FMaxEntries then
  begin
    I := 1;
    while I < Length(FSql) do
    begin
      FSql[I - 1] := FSql[I];
      FPatterns[I - 1] := FPatterns[I];
      FScs[I - 1] := FScs[I];
      FShapes[I - 1] := FShapes[I];
      I := I + 1;
    end;
    SetLength(FSql, Length(FSql) - 1);
    SetLength(FPatterns, Length(FPatterns) - 1);
    SetLength(FScs, Length(FScs) - 1);
    SetLength(FShapes, Length(FShapes) - 1);
  end;
  At := Length(FSql);
  SetLength(FSql, At + 1);
  SetLength(FPatterns, At + 1);
  SetLength(FScs, At + 1);
  SetLength(FShapes, At + 1);
  FSql[At] := ASql;
  FPatterns[At] := APattern;
  FScs[At] := Scs;
  FShapes[At] := Result;
end;

procedure TPgsqlShapeCache.Clear;
begin
  SetLength(FSql, 0);
  SetLength(FPatterns, 0);
  SetLength(FScs, 0);
  SetLength(FShapes, 0);
end;

function TPgsqlShapeCache.Count: Int;
begin
  Result := Length(FSql);
end;

end.
