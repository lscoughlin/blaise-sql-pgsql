{  PostgreSQL wire driver — result decoding. The scalar and rich units own value
  codecs; the session and extended-query units own execution; this unit freezes
  the decoded shapes every result path shares: column metadata, cells (NULL vs
  zero-length preserved), command tags and server diagnostics with SQLSTATE.
  All decoders raise EPgsqlFrameError on truncation — never a partial row.

  Design context: docs/design.adoc in this repository. }

unit Pgsql.Proto.Results;

interface

uses
  SysUtils, StrUtils, Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Oids;

type
  { One RowDescription column. TypeMod is the raw pg_attribute typmod
    (-1 when absent); Format is 0 (text) or 1 (binary). }
  TPgsqlColumnMeta = record
    Name: string;
    TableOid: Int;
    AttrNo: Int;
    TypeOid: Int;
    TypeLen: Int;
    TypeMod: Int;
    Format: Int;
  end;

  TPgsqlRowColumns = array of TPgsqlColumnMeta;

  { One DataRow cell: owned bytes. IsNull is True only for the -1 marker;
    a zero-length value (length 0) is present-but-empty — never confused. }
  TPgsqlCell = record
    IsNull: Boolean;
    Data: string;
  end;

  TPgsqlRowCells = array of TPgsqlCell;

  { Parsed CommandComplete tag. Rows is the affected-row count when the tag
    carries one (DELETE/UPDATE/SELECT/INSERT/FETCH/MOVE/COPY), else -1.
    Unknown tags keep Rows = -1 and are distinguished by Tag text (G8). }
  TPgsqlCommandResult = record
    Tag: string;
    Rows: Int64;
  end;

  { Typed server diagnostic from ErrorResponse/NoticeResponse field list.
    Code is the SQLSTATE ('C' field); the remaining fields of interest are
    kept verbatim. Passwords/secrets never appear here — the backend never
    echoes them. }
  TPgsqlNotice = record
    Severity: string;
    SqlState: string;
    Message: string;
    Detail: string;
    Hint: string;
  end;

{ Decode a RowDescription body (after the tag+length) into owned metadata. }
function PgsqlDecodeRowDescription(const APayload: string): TPgsqlRowColumns;

{ Decode a DataRow body with exactly AColCount columns. }
function PgsqlDecodeDataRow(const APayload: string; AColCount: Int): TPgsqlRowCells;

{ Parse a CommandComplete body (NUL-terminated tag, terminator included). }
function PgsqlParseCommandTag(const APayload: string): TPgsqlCommandResult;

{ Decode an ErrorResponse/NoticeResponse body (field code + CStrings + NUL). }
function PgsqlDecodeNotice(const APayload: string): TPgsqlNotice;

{ Field codes of the notice body: S everity, C ode (SQLSTATE),
  M essage, D etail, H int. }
const
  PgsqlNoticeSeverity = 83;
  PgsqlNoticeCode = 67;
  PgsqlNoticeMessage = 77;
  PgsqlNoticeDetail = 68;
  PgsqlNoticeHint = 72;

implementation

function StartsWith(const S, P: string): Boolean;
var
  I: Int;
begin
  if Length(S) < Length(P) then
  begin
    Result := False;
    Exit;
  end;
  I := 0;
  while I < Length(P) do
  begin
    if Byte(S[I]) <> Byte(P[I]) then
    begin
      Result := False;
      Exit;
    end;
    I := I + 1;
  end;
  Result := True;
end;

function HasCountedPrefix(const ATag: string): Boolean;
begin
  Result :=
    StartsWith(ATag, 'SELECT ') or
    StartsWith(ATag, 'DELETE ') or
    StartsWith(ATag, 'UPDATE ') or
    StartsWith(ATag, 'INSERT ') or
    StartsWith(ATag, 'MOVE ') or
    StartsWith(ATag, 'FETCH ') or
    StartsWith(ATag, 'COPY ');
end;

{ Trailing space-separated all-digit word as Int64, or -1. }
function TrailingCount(const ATag: string): Int64;
var
  I, J: Int;
  V: Int64;
begin
  Result := -1;
  I := Length(ATag);
  while (I > 0) and (Byte(ATag[I - 1]) = 32) do
    I := I - 1;
  J := I;
  while (J > 0) and (Byte(ATag[J - 1]) >= 48) and (Byte(ATag[J - 1]) <= 57) do
    J := J - 1;
  if (J >= I) or ((J > 0) and (Byte(ATag[J - 1]) <> 32)) then
    Exit;
  V := 0;
  while J < I do
  begin
    V := V * 10 + (Int(Byte(ATag[J])) - 48);
    J := J + 1;
  end;
  Result := V;
end;

function PgsqlDecodeRowDescription(const APayload: string): TPgsqlRowColumns;
var
  R: TPgsqlReader;
  Count, I: Int;
  Cols: TPgsqlRowColumns;
  Nm: string;
  TableOid, AttrNo, TypeOid, TypeLen, TypeMod, Fmt: Int;
begin
  R := TPgsqlReader.Create();
  try
    R.Feed(APayload);
    if not R.TryReadInt16BE(Count) then
      raise EPgsqlFrameError.Create('RowDescription truncated: no count');
    if (Count < 0) or (Count > 4096) then
      raise EPgsqlFrameError.Create('RowDescription bad count: ' + IntToStr(Count));
    SetLength(Cols, Count);
    I := 0;
    while I < Count do
    begin
      if not R.TryReadCString(Nm) then
        raise EPgsqlFrameError.Create('RowDescription truncated: col name');
      if not R.TryReadInt32BE(TableOid) then
        raise EPgsqlFrameError.Create('RowDescription truncated: table oid');
      if not R.TryReadInt16BE(AttrNo) then
        raise EPgsqlFrameError.Create('RowDescription truncated: attr no');
      if not R.TryReadInt32BE(TypeOid) then
        raise EPgsqlFrameError.Create('RowDescription truncated: type oid');
      if not R.TryReadInt16BE(TypeLen) then
        raise EPgsqlFrameError.Create('RowDescription truncated: type len');
      if not R.TryReadInt32BE(TypeMod) then
        raise EPgsqlFrameError.Create('RowDescription truncated: type mod');
      if not R.TryReadInt16BE(Fmt) then
        raise EPgsqlFrameError.Create('RowDescription truncated: format');
      Cols[I].Name := Nm;
      Cols[I].TableOid := TableOid;
      Cols[I].AttrNo := AttrNo;
      Cols[I].TypeOid := TypeOid;
      Cols[I].TypeLen := TypeLen;
      Cols[I].TypeMod := TypeMod;
      Cols[I].Format := Fmt;
      I := I + 1;
    end;
    Result := Cols;
  finally
    R.Free();
  end;
end;

function PgsqlDecodeDataRow(const APayload: string; AColCount: Int): TPgsqlRowCells;
var
  R: TPgsqlReader;
  Count, I, Len: Int;
  Cells: TPgsqlRowCells;
  Data: string;
begin
  if AColCount < 0 then
    raise EPgsqlFrameError.Create('DataRow bad column count');
  R := TPgsqlReader.Create();
  try
    R.Feed(APayload);
    if not R.TryReadInt16BE(Count) then
      raise EPgsqlFrameError.Create('DataRow truncated: no count');
    if Count <> AColCount then
      raise EPgsqlFrameError.Create('DataRow count mismatch: got ' +
        IntToStr(Count) + ' want ' + IntToStr(AColCount));
    SetLength(Cells, Count);
    I := 0;
    while I < Count do
    begin
      if not R.TryReadInt32BE(Len) then
        raise EPgsqlFrameError.Create('DataRow truncated: cell length');
      if Len = -1 then
      begin
        Cells[I].IsNull := True;
        Cells[I].Data := '';
      end
      else
      begin
        if (Len < -1) or (Len > PgsqlMaxFrameBody) then
          raise EPgsqlFrameError.Create('DataRow bad cell length: ' + IntToStr(Len));
        if not R.TryReadBytes(Len, Data) then
          raise EPgsqlFrameError.Create('DataRow truncated: cell bytes');
        Cells[I].IsNull := False;
        Cells[I].Data := Data;
      end;
      I := I + 1;
    end;
    Result := Cells;
  finally
    R.Free();
  end;
end;

function PgsqlParseCommandTag(const APayload: string): TPgsqlCommandResult;
var
  R: TPgsqlReader;
  Tag: string;
begin
  R := TPgsqlReader.Create();
  try
    R.Feed(APayload);
    if not R.TryReadCString(Tag) then
      raise EPgsqlFrameError.Create('CommandComplete truncated: no tag');
  finally
    R.Free();
  end;
  Result.Tag := Tag;
  Result.Rows := -1;
  { Only the known prefixes carry a count (SELECT/INSERT/UPDATE/DELETE/MOVE/
    FETCH/COPY); unknown tags (G8 distinguishes them) keep Rows = -1. }
  if HasCountedPrefix(Tag) then
    Result.Rows := TrailingCount(Tag);
end;

function PgsqlDecodeNotice(const APayload: string): TPgsqlNotice;
var
  R: TPgsqlReader;
  Code: Byte;
  Text: string;
begin
  Result.Severity := '';
  Result.SqlState := '';
  Result.Message := '';
  Result.Detail := '';
  Result.Hint := '';
  R := TPgsqlReader.Create();
  try
    R.Feed(APayload);
    while True do
    begin
      if not R.TryReadByte(Code) then
        raise EPgsqlFrameError.Create('Notice truncated: no field code');
      if Code = 0 then
        Break;
      if not R.TryReadCString(Text) then
        raise EPgsqlFrameError.Create('Notice truncated: field text');
      if Code = PgsqlNoticeSeverity then
        Result.Severity := Text
      else if Code = PgsqlNoticeCode then
        Result.SqlState := Text
      else if Code = PgsqlNoticeMessage then
        Result.Message := Text
      else if Code = PgsqlNoticeDetail then
        Result.Detail := Text
      else if Code = PgsqlNoticeHint then
        Result.Hint := Text;
    end;
  finally
    R.Free();
  end;
end;

end.
