{ PostgreSQL wire driver — named placeholder translation.
  Tokenize the PostgreSQL dialect, produce untouched literal spans plus typed
  named occurrences, assign zero-based ordinals to distinct markers in
  first-use order, and render logical slots as PostgreSQL $n markers.

  Patterns (parameter positions only — never inside strings, quoted
  identifiers, dollar-quoted bodies or comments):
    ColonPrefix  :name     (a double colon '::' cast is never a marker)
    AtPrefix     @name     (the '@>' / '@?' operators are never markers)
    Mustash      double-brace name, optional whitespace inside

  A bare '$' followed by digits in a binding position is a native positional
  marker ($1, $2, ...). Named markers and native markers in one statement are
  rejected as mixed. '$' starting '$tag$' or '$$' opens a dollar-quoted
  string when the closing tag exists, otherwise it stays literal text.

  The translation cache is keyed by (SQL text, pattern, lexical settings). The
  token list is exposed for batch-shape and rewrite analysis; the classifier
  helpers (transaction control, command count, rewrite candidacy) share the
  renderer fixtures so classification and rendering can never disagree.

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Placeholders;

interface

uses
  SysUtils, StrUtils, Pgsql.Proto.IO;

type
  { Raised for mixed named/positional markers and for bind-count mismatches.
    Messages carry counts and marker names only — never SQL secrets. }
  EPgsqlPlaceholderError = class(EPgsqlError);

  { Which named-variable spelling is recognised in binding positions. }
  TPgsqlPlaceholderPattern = (
    ppColon,
    ppAt,
    ppMustash
  );

  { Lexical settings that change tokenization. Only
    StandardConformingStrings matters here: when False, backslash escapes
    inside single-quoted literals (affects where the literal ends). }
  TPgsqlLexicalSettings = record
    StandardConformingStrings: Boolean;
  end;

  { Token kinds. tkText spans are untouched SQL; every other literal kind is
    likewise reproduced verbatim. Only tkPlaceholder spans are rewritten. }
  TPgsqlTokenKind = (
    tkText,
    tkLineComment,
    tkBlockComment,
    tkString,
    tkQuotedIdent,
    tkDollarString,
    tkPlaceholder,
    tkNativeMarker,
    tkSemicolon
  );

  { One token span: bytes [Start, Start + Length) of Source (zero-based).
    Name holds the bare marker name for tkPlaceholder; Ordinal holds the
    distinct-marker ordinal (first-use order) for tkPlaceholder and the
    positional number for tkNativeMarker, else -1. }
  TPgsqlToken = record
    Kind: TPgsqlTokenKind;
    Start: Int;
    Length: Int;
    Name: string;
    Ordinal: Int;
  end;

  TPgsqlTokens = array of TPgsqlToken;

  { One named occurrence: the marker text span plus its resolved identity. }
  TPgsqlOccurrence = record
    Name: string;
    Ordinal: Int;
    Start: Int;
    Length: Int;
  end;

  TPgsqlOccurrences = array of TPgsqlOccurrence;

  { Full translation of one statement under one pattern. Names lists the
    distinct marker names in first-use order; Occurrences lists every use;
    Rendered replaces each named occurrence with $n (ordinal + 1) and keeps
    every other byte untouched. NativeCount counts $n markers found in
    binding positions (kept verbatim in Rendered). }
  TPgsqlTranslation = record
    Source: string;
    Pattern: TPgsqlPlaceholderPattern;
    StandardConformingStrings: Boolean;
    Rendered: string;
    Names: array of string;
    Occurrences: TPgsqlOccurrences;
    Tokens: TPgsqlTokens;
    NativeCount: Int;
  end;

  { Bounded translation cache keyed by (SQL, pattern, lexical settings).
    Linear lookup is deliberate: entries belong to one session's prepared
    statements (G8) and stay small; eviction drops the oldest entry. }
  TPgsqlTranslationCache = class
  private
    FEntries: array of TPgsqlTranslation;
    FMaxEntries: Int;
    function Find(const ASql: string; APattern: TPgsqlPlaceholderPattern;
      AScs: Boolean): Int;
  public
    constructor Create(AMaxEntries: Int);
    destructor Destroy; override;
    function Get(const ASql: string; APattern: TPgsqlPlaceholderPattern;
      const ALex: TPgsqlLexicalSettings): TPgsqlTranslation;
    procedure Clear;
    function Count: Int;
  end;

const
  { Default translation cache capacity (entries). }
  PgsqlDefaultCacheSize = 256;

{ Default lexical settings: standard_conforming_strings = on. }
function PgsqlDefaultLexicalSettings: TPgsqlLexicalSettings;

{ Public spelling names: 'ColonPrefix', 'AtPrefix', 'Mustash'. }
function PgsqlPatternName(APattern: TPgsqlPlaceholderPattern): string;

{ Cache key preview (pattern | scs flag | length-prefixed SQL). }
function PgsqlCacheKey(const ASql: string; APattern: TPgsqlPlaceholderPattern;
  const ALex: TPgsqlLexicalSettings): string;

{ Tokenize + render. Raises EPgsqlPlaceholderError on mixed named/positional
  markers found in binding positions. }
function PgsqlTokenize(const ASql: string; APattern: TPgsqlPlaceholderPattern;
  const ALex: TPgsqlLexicalSettings): TPgsqlTranslation;

{ Raise EPgsqlPlaceholderError unless AParamCount equals the distinct
  marker count (missing when fewer, extra when more). }
procedure PgsqlCheckBindings(const ATranslation: TPgsqlTranslation;
  AParamCount: Int);

{ True when the first command is caller-issued transaction or savepoint
  control: BEGIN, START TRANSACTION, COMMIT/END/ABORT, ROLLBACK (incl. TO),
  SAVEPOINT, RELEASE. Case-insensitive; comments and literals are skipped. }
function PgsqlIsTransactionControl(const ATranslation: TPgsqlTranslation): Boolean;

{ Number of ';'-terminated commands containing code (comments do not count;
  strings and markers do). Empty input counts 0. }
function PgsqlCommandCount(const ATranslation: TPgsqlTranslation): Int;

{ Conservative hook for U1/U2: single non-transaction INSERT, UPDATE or
  DELETE — the only statements eligible for the array-rewrite path. }
function PgsqlIsRewriteCandidate(const ATranslation: TPgsqlTranslation): Boolean;

implementation

function PgsqlDefaultLexicalSettings: TPgsqlLexicalSettings;
begin
  Result.StandardConformingStrings := True;
end;

function PgsqlPatternName(APattern: TPgsqlPlaceholderPattern): string;
begin
  if APattern = ppColon then
    Result := 'ColonPrefix'
  else if APattern = ppAt then
    Result := 'AtPrefix'
  else
    Result := 'Mustash';
end;

function PgsqlCacheKey(const ASql: string; APattern: TPgsqlPlaceholderPattern;
  const ALex: TPgsqlLexicalSettings): string;
var
  Flag: string;
begin
  if ALex.StandardConformingStrings then
    Flag := 'scs=1'
  else
    Flag := 'scs=0';
  Result := PgsqlPatternName(APattern) + '|' + Flag + '|' +
    IntToStr(Length(ASql)) + ':' + ASql;
end;

{ Byte at I, or -1 when out of range. }
function PeekByte(const S: string; I: Int): Int;
begin
  if (I < 0) or (I >= Length(S)) then
  begin
    Result := -1;
    Exit;
  end;
  Result := Int(Byte(S[I]));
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

function AsciiLower(B: Int): Int;
begin
  if (B >= Ord('A')) and (B <= Ord('Z')) then
    Result := B + 32
  else
    Result := B;
end;

{ Lowercase a whole string (ASCII only; SQL keywords are ASCII). }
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
      SB.AppendByte(Byte(AsciiLower(Int(Byte(S[I])))));
      I := I + 1;
    end;
    Result := SB.ToString();
  finally
    SB.Free();
  end;
end;

{ Offset of the closing '$tag$' at or after From, or -1. TagStart/TagLen
  locate the opening tag text (TagLen 0 for '$$'). }
function FindDollarClose(const S: string; TagStart, TagLen, From: Int): Int;
var
  OpenLen, M, K: Int;
  Match: Boolean;
begin
  Result := -1;
  OpenLen := TagLen + 2;
  M := From;
  while M + OpenLen <= Length(S) do
  begin
    if PeekByte(S, M) = Ord('$') then
    begin
      Match := True;
      K := 0;
      while K < TagLen do
      begin
        if PeekByte(S, M + 1 + K) <> PeekByte(S, TagStart + K) then
        begin
          Match := False;
          Break;
        end;
        K := K + 1;
      end;
      if Match and (PeekByte(S, M + 1 + TagLen) = Ord('$')) then
      begin
        Result := M;
        Exit;
      end;
    end;
    M := M + 1;
  end;
end;

function PgsqlTokenize(const ASql: string; APattern: TPgsqlPlaceholderPattern;
  const ALex: TPgsqlLexicalSettings): TPgsqlTranslation;
var
  S: string;
  Scs: Boolean;
  N, I, J, K, L, M: Int;
  C: Int;
  TStart: Int;
  Tokens: TPgsqlTokens;
  Names: array of string;
  Occs: TPgsqlOccurrences;
  NativeCount: Int;
  Nm: string;
  Ordinal: Int;
  E: Int;
  V: Int64;
  TooBig: Boolean;
  TagLen, OpenLen, CloseAt: Int;
  ValidTag: Boolean;
  SB: TStringBuilder;
  TI: Int;
begin
  S := ASql;
  Scs := ALex.StandardConformingStrings;
  N := Length(S);
  SetLength(Tokens, 0);
  SetLength(Names, 0);
  SetLength(Occs, 0);
  NativeCount := 0;
  TStart := 0;
  I := 0;
  while I < N do
  begin
    C := PeekByte(S, I);
    if (C = Ord('-')) and (PeekByte(S, I + 1) = Ord('-')) then
    begin
      { Line comment through but excluding the newline. }
      J := I + 2;
      while (J < N) and (PeekByte(S, J) <> 10) do
        J := J + 1;
      if I > TStart then
      begin
        SetLength(Tokens, Length(Tokens) + 1);
        Tokens[Length(Tokens) - 1].Kind := tkText;
        Tokens[Length(Tokens) - 1].Start := TStart;
        Tokens[Length(Tokens) - 1].Length := I - TStart;
        Tokens[Length(Tokens) - 1].Name := '';
        Tokens[Length(Tokens) - 1].Ordinal := -1;
      end;
      SetLength(Tokens, Length(Tokens) + 1);
      Tokens[Length(Tokens) - 1].Kind := tkLineComment;
      Tokens[Length(Tokens) - 1].Start := I;
      Tokens[Length(Tokens) - 1].Length := J - I;
      Tokens[Length(Tokens) - 1].Name := '';
      Tokens[Length(Tokens) - 1].Ordinal := -1;
      I := J;
      TStart := I;
    end
    else if (C = Ord('/')) and (PeekByte(S, I + 1) = Ord('*')) then
    begin
      { Block comment, nesting per the PostgreSQL dialect. }
      J := I + 2;
      M := 1;
      while (J < N) and (M > 0) do
      begin
        if (PeekByte(S, J) = Ord('/')) and (PeekByte(S, J + 1) = Ord('*')) then
        begin
          M := M + 1;
          J := J + 2;
        end
        else if (PeekByte(S, J) = Ord('*')) and (PeekByte(S, J + 1) = Ord('/')) then
        begin
          M := M - 1;
          J := J + 2;
        end
        else
          J := J + 1;
      end;
      if J > N then
        J := N;
      if I > TStart then
      begin
        SetLength(Tokens, Length(Tokens) + 1);
        Tokens[Length(Tokens) - 1].Kind := tkText;
        Tokens[Length(Tokens) - 1].Start := TStart;
        Tokens[Length(Tokens) - 1].Length := I - TStart;
        Tokens[Length(Tokens) - 1].Name := '';
        Tokens[Length(Tokens) - 1].Ordinal := -1;
      end;
      SetLength(Tokens, Length(Tokens) + 1);
      Tokens[Length(Tokens) - 1].Kind := tkBlockComment;
      Tokens[Length(Tokens) - 1].Start := I;
      Tokens[Length(Tokens) - 1].Length := J - I;
      Tokens[Length(Tokens) - 1].Name := '';
      Tokens[Length(Tokens) - 1].Ordinal := -1;
      I := J;
      TStart := I;
    end
    else if C = Ord('''') then
    begin
      { Single-quoted literal; '' always escapes, backslash only when
        standard_conforming_strings is off. }
      J := I + 1;
      while J < N do
      begin
        if PeekByte(S, J) = Ord('''') then
        begin
          if PeekByte(S, J + 1) = Ord('''') then
            J := J + 2
          else
          begin
            J := J + 1;
            Break;
          end;
        end
        else if (not Scs) and (PeekByte(S, J) = 92) then
          J := J + 2
        else
          J := J + 1;
      end;
      if J > N then
        J := N;
      if I > TStart then
      begin
        SetLength(Tokens, Length(Tokens) + 1);
        Tokens[Length(Tokens) - 1].Kind := tkText;
        Tokens[Length(Tokens) - 1].Start := TStart;
        Tokens[Length(Tokens) - 1].Length := I - TStart;
        Tokens[Length(Tokens) - 1].Name := '';
        Tokens[Length(Tokens) - 1].Ordinal := -1;
      end;
      SetLength(Tokens, Length(Tokens) + 1);
      Tokens[Length(Tokens) - 1].Kind := tkString;
      Tokens[Length(Tokens) - 1].Start := I;
      Tokens[Length(Tokens) - 1].Length := J - I;
      Tokens[Length(Tokens) - 1].Name := '';
      Tokens[Length(Tokens) - 1].Ordinal := -1;
      I := J;
      TStart := I;
    end
    else if C = Ord('"') then
    begin
      { Quoted identifier; "" escapes. }
      J := I + 1;
      while J < N do
      begin
        if PeekByte(S, J) = Ord('"') then
        begin
          if PeekByte(S, J + 1) = Ord('"') then
            J := J + 2
          else
          begin
            J := J + 1;
            Break;
          end;
        end
        else
          J := J + 1;
      end;
      if J > N then
        J := N;
      if I > TStart then
      begin
        SetLength(Tokens, Length(Tokens) + 1);
        Tokens[Length(Tokens) - 1].Kind := tkText;
        Tokens[Length(Tokens) - 1].Start := TStart;
        Tokens[Length(Tokens) - 1].Length := I - TStart;
        Tokens[Length(Tokens) - 1].Name := '';
        Tokens[Length(Tokens) - 1].Ordinal := -1;
      end;
      SetLength(Tokens, Length(Tokens) + 1);
      Tokens[Length(Tokens) - 1].Kind := tkQuotedIdent;
      Tokens[Length(Tokens) - 1].Start := I;
      Tokens[Length(Tokens) - 1].Length := J - I;
      Tokens[Length(Tokens) - 1].Name := '';
      Tokens[Length(Tokens) - 1].Ordinal := -1;
      I := J;
      TStart := I;
    end
    else if C = Ord('$') then
    begin
      if IsDigit(PeekByte(S, I + 1)) then
      begin
        { Native positional marker in a binding position. }
        J := I + 1;
        V := 0;
        TooBig := False;
        while (J < N) and IsDigit(PeekByte(S, J)) do
        begin
          V := V * 10 + Int64(PeekByte(S, J) - Ord('0'));
          if V > 1000000 then
            TooBig := True;
          J := J + 1;
        end;
        if TooBig then
        begin
          { Absurd number: leave the '$' as literal text. }
          I := I + 1;
        end
        else
        begin
          if I > TStart then
          begin
            SetLength(Tokens, Length(Tokens) + 1);
            Tokens[Length(Tokens) - 1].Kind := tkText;
            Tokens[Length(Tokens) - 1].Start := TStart;
            Tokens[Length(Tokens) - 1].Length := I - TStart;
            Tokens[Length(Tokens) - 1].Name := '';
            Tokens[Length(Tokens) - 1].Ordinal := -1;
          end;
          SetLength(Tokens, Length(Tokens) + 1);
          Tokens[Length(Tokens) - 1].Kind := tkNativeMarker;
          Tokens[Length(Tokens) - 1].Start := I;
          Tokens[Length(Tokens) - 1].Length := J - I;
          Tokens[Length(Tokens) - 1].Name := '';
          Tokens[Length(Tokens) - 1].Ordinal := Int(V);
          NativeCount := NativeCount + 1;
          I := J;
          TStart := I;
        end;
      end
      else
      begin
        { Possible dollar-quote open: '$tag$' with an identifier tag. }
        K := I + 1;
        while (K < N) and IsIdentChar(PeekByte(S, K)) do
          K := K + 1;
        ValidTag := False;
        if (K < N) and (PeekByte(S, K) = Ord('$')) then
        begin
          TagLen := K - (I + 1);
          if TagLen = 0 then
            ValidTag := True
          else if IsIdentStart(PeekByte(S, I + 1)) then
            ValidTag := True;
        end;
        if ValidTag then
        begin
          TagLen := K - (I + 1);
          OpenLen := TagLen + 2;
          CloseAt := FindDollarClose(S, I + 1, TagLen, K + 1);
          if CloseAt >= 0 then
          begin
            if I > TStart then
            begin
              SetLength(Tokens, Length(Tokens) + 1);
              Tokens[Length(Tokens) - 1].Kind := tkText;
              Tokens[Length(Tokens) - 1].Start := TStart;
              Tokens[Length(Tokens) - 1].Length := I - TStart;
              Tokens[Length(Tokens) - 1].Name := '';
              Tokens[Length(Tokens) - 1].Ordinal := -1;
            end;
            SetLength(Tokens, Length(Tokens) + 1);
            Tokens[Length(Tokens) - 1].Kind := tkDollarString;
            Tokens[Length(Tokens) - 1].Start := I;
            Tokens[Length(Tokens) - 1].Length := (CloseAt + OpenLen) - I;
            Tokens[Length(Tokens) - 1].Name := '';
            Tokens[Length(Tokens) - 1].Ordinal := -1;
            I := CloseAt + OpenLen;
            TStart := I;
          end
          else
            I := I + 1;
        end
        else
          I := I + 1;
      end;
    end
    else if (C = Ord(':')) and (APattern = ppColon) then
    begin
      if PeekByte(S, I + 1) = Ord(':') then
        I := I + 2
      else if IsIdentStart(PeekByte(S, I + 1)) then
      begin
        J := I + 1;
        while (J < N) and IsIdentChar(PeekByte(S, J)) do
          J := J + 1;
        Nm := Copy(S, I + 1, J - (I + 1));
        Ordinal := -1;
        E := 0;
        while E < Length(Names) do
        begin
          if Names[E] = Nm then
          begin
            Ordinal := E;
            Break;
          end;
          E := E + 1;
        end;
        if Ordinal < 0 then
        begin
          Ordinal := Length(Names);
          SetLength(Names, Ordinal + 1);
          Names[Ordinal] := Nm;
        end;
        SetLength(Occs, Length(Occs) + 1);
        Occs[Length(Occs) - 1].Name := Nm;
        Occs[Length(Occs) - 1].Ordinal := Ordinal;
        Occs[Length(Occs) - 1].Start := I;
        Occs[Length(Occs) - 1].Length := J - I;
        if I > TStart then
        begin
          SetLength(Tokens, Length(Tokens) + 1);
          Tokens[Length(Tokens) - 1].Kind := tkText;
          Tokens[Length(Tokens) - 1].Start := TStart;
          Tokens[Length(Tokens) - 1].Length := I - TStart;
          Tokens[Length(Tokens) - 1].Name := '';
          Tokens[Length(Tokens) - 1].Ordinal := -1;
        end;
        SetLength(Tokens, Length(Tokens) + 1);
        Tokens[Length(Tokens) - 1].Kind := tkPlaceholder;
        Tokens[Length(Tokens) - 1].Start := I;
        Tokens[Length(Tokens) - 1].Length := J - I;
        Tokens[Length(Tokens) - 1].Name := Nm;
        Tokens[Length(Tokens) - 1].Ordinal := Ordinal;
        I := J;
        TStart := I;
      end
      else
        I := I + 1;
    end
    else if (C = Ord('@')) and (APattern = ppAt) then
    begin
      if IsIdentStart(PeekByte(S, I + 1)) then
      begin
        J := I + 1;
        while (J < N) and IsIdentChar(PeekByte(S, J)) do
          J := J + 1;
        Nm := Copy(S, I + 1, J - (I + 1));
        Ordinal := -1;
        E := 0;
        while E < Length(Names) do
        begin
          if Names[E] = Nm then
          begin
            Ordinal := E;
            Break;
          end;
          E := E + 1;
        end;
        if Ordinal < 0 then
        begin
          Ordinal := Length(Names);
          SetLength(Names, Ordinal + 1);
          Names[Ordinal] := Nm;
        end;
        SetLength(Occs, Length(Occs) + 1);
        Occs[Length(Occs) - 1].Name := Nm;
        Occs[Length(Occs) - 1].Ordinal := Ordinal;
        Occs[Length(Occs) - 1].Start := I;
        Occs[Length(Occs) - 1].Length := J - I;
        if I > TStart then
        begin
          SetLength(Tokens, Length(Tokens) + 1);
          Tokens[Length(Tokens) - 1].Kind := tkText;
          Tokens[Length(Tokens) - 1].Start := TStart;
          Tokens[Length(Tokens) - 1].Length := I - TStart;
          Tokens[Length(Tokens) - 1].Name := '';
          Tokens[Length(Tokens) - 1].Ordinal := -1;
        end;
        SetLength(Tokens, Length(Tokens) + 1);
        Tokens[Length(Tokens) - 1].Kind := tkPlaceholder;
        Tokens[Length(Tokens) - 1].Start := I;
        Tokens[Length(Tokens) - 1].Length := J - I;
        Tokens[Length(Tokens) - 1].Name := Nm;
        Tokens[Length(Tokens) - 1].Ordinal := Ordinal;
        I := J;
        TStart := I;
      end
      else
        I := I + 1;
    end
    else if (C = Ord('{')) and (APattern = ppMustash) and
      (PeekByte(S, I + 1) = Ord('{')) then
    begin
      J := I + 2;
      while (J < N) and IsSpace(PeekByte(S, J)) do
        J := J + 1;
      K := J;
      if (K < N) and IsIdentStart(PeekByte(S, K)) then
      begin
        K := K + 1;
        while (K < N) and IsIdentChar(PeekByte(S, K)) do
          K := K + 1;
      end;
      L := K;
      while (L < N) and IsSpace(PeekByte(S, L)) do
        L := L + 1;
      if (K > J) and (PeekByte(S, L) = Ord('}')) and
        (PeekByte(S, L + 1) = Ord('}')) then
      begin
        Nm := Copy(S, J, K - J);
        Ordinal := -1;
        E := 0;
        while E < Length(Names) do
        begin
          if Names[E] = Nm then
          begin
            Ordinal := E;
            Break;
          end;
          E := E + 1;
        end;
        if Ordinal < 0 then
        begin
          Ordinal := Length(Names);
          SetLength(Names, Ordinal + 1);
          Names[Ordinal] := Nm;
        end;
        SetLength(Occs, Length(Occs) + 1);
        Occs[Length(Occs) - 1].Name := Nm;
        Occs[Length(Occs) - 1].Ordinal := Ordinal;
        Occs[Length(Occs) - 1].Start := I;
        Occs[Length(Occs) - 1].Length := (L + 2) - I;
        if I > TStart then
        begin
          SetLength(Tokens, Length(Tokens) + 1);
          Tokens[Length(Tokens) - 1].Kind := tkText;
          Tokens[Length(Tokens) - 1].Start := TStart;
          Tokens[Length(Tokens) - 1].Length := I - TStart;
          Tokens[Length(Tokens) - 1].Name := '';
          Tokens[Length(Tokens) - 1].Ordinal := -1;
        end;
        SetLength(Tokens, Length(Tokens) + 1);
        Tokens[Length(Tokens) - 1].Kind := tkPlaceholder;
        Tokens[Length(Tokens) - 1].Start := I;
        Tokens[Length(Tokens) - 1].Length := (L + 2) - I;
        Tokens[Length(Tokens) - 1].Name := Nm;
        Tokens[Length(Tokens) - 1].Ordinal := Ordinal;
        I := L + 2;
        TStart := I;
      end
      else
        I := I + 2;
    end
    else if C = Ord(';') then
    begin
      if I > TStart then
      begin
        SetLength(Tokens, Length(Tokens) + 1);
        Tokens[Length(Tokens) - 1].Kind := tkText;
        Tokens[Length(Tokens) - 1].Start := TStart;
        Tokens[Length(Tokens) - 1].Length := I - TStart;
        Tokens[Length(Tokens) - 1].Name := '';
        Tokens[Length(Tokens) - 1].Ordinal := -1;
      end;
      SetLength(Tokens, Length(Tokens) + 1);
      Tokens[Length(Tokens) - 1].Kind := tkSemicolon;
      Tokens[Length(Tokens) - 1].Start := I;
      Tokens[Length(Tokens) - 1].Length := 1;
      Tokens[Length(Tokens) - 1].Name := '';
      Tokens[Length(Tokens) - 1].Ordinal := -1;
      I := I + 1;
      TStart := I;
    end
    else
      I := I + 1;
  end;
  if N > TStart then
  begin
    SetLength(Tokens, Length(Tokens) + 1);
    Tokens[Length(Tokens) - 1].Kind := tkText;
    Tokens[Length(Tokens) - 1].Start := TStart;
    Tokens[Length(Tokens) - 1].Length := N - TStart;
    Tokens[Length(Tokens) - 1].Name := '';
    Tokens[Length(Tokens) - 1].Ordinal := -1;
  end;
  if (Length(Names) > 0) and (NativeCount > 0) then
    raise EPgsqlPlaceholderError.Create(
      'mixed named (' + PgsqlPatternName(APattern) + ') and positional ($) markers');
  SB := TStringBuilder.Create();
  try
    TI := 0;
    while TI < Length(Tokens) do
    begin
      if Tokens[TI].Kind = tkPlaceholder then
      begin
        SB.AppendByte(Byte(Ord('$')));
        SB.Append(IntToStr(Tokens[TI].Ordinal + 1));
      end
      else
        SB.Append(Copy(S, Tokens[TI].Start, Tokens[TI].Length));
      TI := TI + 1;
    end;
    Result.Source := S;
    Result.Pattern := APattern;
    Result.StandardConformingStrings := Scs;
    Result.Rendered := SB.ToString();
    Result.Names := Names;
    Result.Occurrences := Occs;
    Result.Tokens := Tokens;
    Result.NativeCount := NativeCount;
  finally
    SB.Free();
  end;
end;

procedure PgsqlCheckBindings(const ATranslation: TPgsqlTranslation;
  AParamCount: Int);
var
  Want: Int;
begin
  Want := Length(ATranslation.Names);
  if AParamCount = Want then
    Exit;
  if AParamCount < Want then
    raise EPgsqlPlaceholderError.Create('missing parameters: have ' +
      IntToStr(AParamCount) + ' want ' + IntToStr(Want) +
      ' (' + PgsqlPatternName(ATranslation.Pattern) + ')')
  else
    raise EPgsqlPlaceholderError.Create('extra parameters: have ' +
      IntToStr(AParamCount) + ' want ' + IntToStr(Want) +
      ' (' + PgsqlPatternName(ATranslation.Pattern) + ')');
end;

{ Lowercased code words of the first command (up to the first ';').
  Comments contribute nothing; literals, identifiers and markers are not
  words, so quoted keywords never classify a statement. }
function FirstWords(const ATranslation: TPgsqlTranslation): array of string;
var
  Words: array of string;
  I, P, Q: Int;
  Tok: TPgsqlToken;
  WStart: Int;
  Wd: string;
begin
  SetLength(Words, 0);
  I := 0;
  while I < Length(ATranslation.Tokens) do
  begin
    Tok := ATranslation.Tokens[I];
    if Tok.Kind = tkSemicolon then
      Break;
    if Tok.Kind = tkText then
    begin
      P := Tok.Start;
      Q := P + Tok.Length;
      while P < Q do
      begin
        while (P < Q) and not IsIdentChar(PeekByte(ATranslation.Source, P)) do
          P := P + 1;
        if P >= Q then
          Break;
        WStart := P;
        while (P < Q) and IsIdentChar(PeekByte(ATranslation.Source, P)) do
          P := P + 1;
        Wd := LowerWord(Copy(ATranslation.Source, WStart, P - WStart));
        SetLength(Words, Length(Words) + 1);
        Words[Length(Words) - 1] := Wd;
      end;
    end;
    I := I + 1;
  end;
  Result := Words;
end;

function PgsqlIsTransactionControl(const ATranslation: TPgsqlTranslation): Boolean;
var
  Words: array of string;
  Second: string;
begin
  Result := False;
  Words := FirstWords(ATranslation);
  if Length(Words) = 0 then
    Exit;
  if Words[0] = 'begin' then
    Result := True
  else if Words[0] = 'start' then
  begin
    Second := '';
    if Length(Words) > 1 then
      Second := Words[1];
    Result := (Second = 'transaction') or (Second = 'work');
  end
  else if Words[0] = 'commit' then
    Result := True
  else if Words[0] = 'end' then
    Result := True
  else if Words[0] = 'abort' then
    Result := True
  else if Words[0] = 'rollback' then
    Result := True
  else if Words[0] = 'savepoint' then
    Result := True
  else if Words[0] = 'release' then
    Result := True;
end;

{ True when the span holds at least one byte above blank (space/CR/LF/TAB). }
function SpanHasCode(const S: string; Start, Len: Int): Boolean;
var
  P: Int;
begin
  Result := False;
  P := Start;
  while P < Start + Len do
  begin
    if PeekByte(S, P) > 32 then
    begin
      Result := True;
      Exit;
    end;
    P := P + 1;
  end;
end;

function PgsqlCommandCount(const ATranslation: TPgsqlTranslation): Int;
var
  Segs: Int;
  Cur: Boolean;
  I: Int;
  Tok: TPgsqlToken;
begin
  Segs := 0;
  Cur := False;
  I := 0;
  while I < Length(ATranslation.Tokens) do
  begin
    Tok := ATranslation.Tokens[I];
    if Tok.Kind = tkSemicolon then
    begin
      if Cur then
      begin
        Segs := Segs + 1;
        Cur := False;
      end;
    end
    else if (Tok.Kind = tkLineComment) or (Tok.Kind = tkBlockComment) then
    begin
      { Comments alone never form a command. }
    end
    else if Tok.Kind = tkText then
    begin
      if SpanHasCode(ATranslation.Source, Tok.Start, Tok.Length) then
        Cur := True;
    end
    else
      Cur := True;
    I := I + 1;
  end;
  if Cur then
    Segs := Segs + 1;
  Result := Segs;
end;

function PgsqlIsRewriteCandidate(const ATranslation: TPgsqlTranslation): Boolean;
var
  Words: array of string;
begin
  Result := False;
  if PgsqlCommandCount(ATranslation) <> 1 then
    Exit;
  if PgsqlIsTransactionControl(ATranslation) then
    Exit;
  Words := FirstWords(ATranslation);
  if Length(Words) = 0 then
    Exit;
  Result := (Words[0] = 'insert') or (Words[0] = 'update') or
    (Words[0] = 'delete');
end;

{ TPgsqlTranslationCache }

constructor TPgsqlTranslationCache.Create(AMaxEntries: Int);
begin
  inherited Create();
  if AMaxEntries < 1 then
    FMaxEntries := 1
  else
    FMaxEntries := AMaxEntries;
  SetLength(FEntries, 0);
end;

destructor TPgsqlTranslationCache.Destroy;
begin
  inherited Destroy();
end;

function TPgsqlTranslationCache.Find(const ASql: string;
  APattern: TPgsqlPlaceholderPattern; AScs: Boolean): Int;
var
  E: Int;
begin
  Result := -1;
  E := 0;
  while E < Length(FEntries) do
  begin
    if (FEntries[E].Source = ASql) and (FEntries[E].Pattern = APattern) and
      (FEntries[E].StandardConformingStrings = AScs) then
    begin
      Result := E;
      Exit;
    end;
    E := E + 1;
  end;
end;

function TPgsqlTranslationCache.Get(const ASql: string;
  APattern: TPgsqlPlaceholderPattern;
  const ALex: TPgsqlLexicalSettings): TPgsqlTranslation;
var
  Idx, K: Int;
  T: TPgsqlTranslation;
begin
  Idx := Find(ASql, APattern, ALex.StandardConformingStrings);
  if Idx >= 0 then
  begin
    Result := FEntries[Idx];
    Exit;
  end;
  T := PgsqlTokenize(ASql, APattern, ALex);
  if Length(FEntries) >= FMaxEntries then
  begin
    K := 0;
    while K < Length(FEntries) - 1 do
    begin
      FEntries[K] := FEntries[K + 1];
      K := K + 1;
    end;
    SetLength(FEntries, Length(FEntries) - 1);
  end;
  SetLength(FEntries, Length(FEntries) + 1);
  FEntries[Length(FEntries) - 1] := T;
  Result := T;
end;

procedure TPgsqlTranslationCache.Clear;
begin
  SetLength(FEntries, 0);
end;

function TPgsqlTranslationCache.Count: Int;
begin
  Result := Length(FEntries);
end;

end.
