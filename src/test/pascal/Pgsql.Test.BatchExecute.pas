{ PostgreSQL wire driver — U5 batch Execute tests
  (Pgsql.Test.BatchExecute).

  Scripted coverage (no live server): chunking across Parse+Bind pairs
  with identical N-independent SQL, ordinal mapping with a nonzero
  chunk start, whole-batch duplicate/null-key decline before chunking,
  oversize streamed values declining before submission, zero/one entry,
  unsupported shapes, later-chunk failure reporting the known
  acknowledged prefix with an unknown input index, and the transaction
  verbs (BEGIN/COMMIT/ROLLBACK/SAVEPOINT outbox goldens plus guards).
  Every scripted batch asserts the driver-visible outcome
  (TPgsqlDriverSession.LastBatch: accepted path with chunk count or the
  stable decline reason) — the fixture path recording.

  Live coverage (BLAISE_PGSQL_LIVE=1, same variables as the G9 suite):
  all three shapes through the public PrepareBatch path in autocommit
  and inside an explicit transaction, N ordinary Exec calls and N
  unbatched command-set statements against the batch result, a
  threshold-crossing insert, zero/one entry batches, scalar equivalence
  on decline shapes, a later-chunk failure in autocommit over the live
  wire, a named-set foreign-key failure in a later chunk proving
  rollback-to restores earlier deletes, and a benchmark comparison of
  one batch against N scalar executions. }

unit Pgsql.Test.BatchExecute;

interface

uses
  SysUtils, StrUtils,
  blaise.testing,
  Uuid, Numerics.Decimal,
  Sql.Client, Sql.Types, Sql.Driver,
  Pgsql.Proto.IO, Pgsql.Proto.Messages, Pgsql.Proto.Oids,
  Pgsql.Proto.Results, Pgsql.Proto.Transport, Pgsql.Proto.Wire,
  Pgsql.Proto.Startup, Pgsql.Connection,
  Pgsql.Codecs.Scalar, Pgsql.Codecs.Rich, Pgsql.Codecs.Arrays,
  Pgsql.Batch.Shape, Pgsql.Batch.Keys, Pgsql.Batch.Insert,
  Pgsql.Batch.Update, Pgsql.Batch.Delete, Pgsql.Batch.Execute,
  Pgsql.Placeholders, Pgsql.Session, Pgsql.Transport,
  Pgsql.Test.Harness,
  Sql.Pgsql;

type
  TXBIntArray = array of Int;

  TBatchExecuteTests = class(TTestCase)
  published
    procedure TestEstimateEntryBytes;
    procedure TestChunkedInsertThreeChunks;
    procedure TestChunkOrdinalUpdate;
    procedure TestChunkedDeleteOrdinals;
    procedure TestDupKeysDeclineWholeBatch;
    procedure TestOversizeDeclinesBeforeSend;
    procedure TestZeroOneEntry;
    procedure TestUnsupportedDeclines;
    procedure TestLaterChunkFailureReportsAcked;
    procedure TestTxBeginCommitScripted;
    procedure TestTxSavepointScripted;
    procedure TestTxDoubleBeginGuard;
    procedure TestLiveExecAllShapesAutocommit;
    procedure TestLiveExecAllShapesInTransaction;
    procedure TestLiveScalarEquivalence;
    procedure TestLiveProbeTruth;
    procedure TestLiveThresholdCrossing;
    procedure TestLiveZeroOneEntry;
    procedure TestLiveLaterChunkFailAutocommit;
    procedure TestLiveNamedSetLaterChunkFk;
    procedure TestLiveBenchmarkComparison;
  end;

implementation

function XXLexOn: TPgsqlLexicalSettings;
begin
  Result := PgsqlDefaultLexicalSettings();
end;

function XXDescribe(const ASql: string): TPgsqlBatchShape;
begin
  Result := PgsqlDescribeBatchShape(ASql, ppColon, XXLexOn());
end;

function XXBCmd(const ASql: string;
  const AValues: array of TSqlValue): TSqlBoundCommand;
var
  I: Int;
begin
  Result.Sql := ASql;
  Result.Pattern := ColonPrefix;
  SetLength(Result.Binds, Length(AValues));
  I := 0;
  while I < Length(AValues) do
  begin
    Result.Binds[I] := AValues[I];
    I := I + 1;
  end;
end;

{ --- scripted backend frames --- }

function XXStartup: string;
begin
  Result := PgsqlBuildAuthenticationOk() +
    PgsqlBuildParameterStatus('client_encoding', 'UTF8') +
    PgsqlBuildParameterStatus('server_version', '18.0') +
    PgsqlBuildBackendKeyData(1234, 5678) +
    PgsqlBuildReadyForQuery(PgsqlReadyIdle);
end;

function XXParseComplete: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagParseComplete, '');
end;

function XXParamDesc(const AOids: array of Int): string;
var
  W: TPgsqlWriter;
  I: Int;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(Length(AOids));
    I := 0;
    while I < Length(AOids) do
    begin
      W.WriteInt32BE(AOids[I]);
      I := I + 1;
    end;
    Result := PgsqlEncodeTaggedFrame(PgsqlTagParameterDescription,
      W.ToBytes());
  finally
    W.Free();
  end;
end;

procedure XXCol(W: TPgsqlWriter; const AName: string; AOid, ALen: Int);
begin
  W.WriteCString(AName);
  W.WriteInt32BE(0);
  W.WriteInt16BE(0);
  W.WriteInt32BE(AOid);
  W.WriteInt16BE(ALen);
  W.WriteInt32BE(-1);
  W.WriteInt16BE(1);
end;

function XXCatalogDesc: string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(8);
    XXCol(W, 'attname', PgsqlOidText, -1);
    XXCol(W, 'atttypid', PgsqlOidInt4, 4);
    XXCol(W, 'attnotnull', PgsqlOidBool, 1);
    XXCol(W, 'is_generated', PgsqlOidBool, 1);
    XXCol(W, 'is_unique', PgsqlOidBool, 1);
    XXCol(W, 'has_triggers', PgsqlOidBool, 1);
    XXCol(W, 'has_rules', PgsqlOidBool, 1);
    XXCol(W, 'has_select', PgsqlOidBool, 1);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagRowDescription,
      W.ToBytes());
  finally
    W.Free();
  end;
end;

function XXSingleDesc(const AName: string; AOid, ALen: Int): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(1);
    XXCol(W, AName, AOid, ALen);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagRowDescription,
      W.ToBytes());
  finally
    W.Free();
  end;
end;

function XXNoData: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagNoData, '');
end;

function XXBindComplete: string;
begin
  Result := PgsqlEncodeTaggedFrame(PgsqlTagBindComplete, '');
end;

function XXNoNulls: array of Boolean;
begin
  SetLength(Result, 0);
end;

function XXDataRow(const ACells: array of string;
  const ANulls: array of Boolean): string;
var
  W: TPgsqlWriter;
  I: Int;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteInt16BE(Length(ACells));
    I := 0;
    while I < Length(ACells) do
    begin
      if (I < Length(ANulls)) and ANulls[I] then
        W.WriteInt32BE(-1)
      else
      begin
        W.WriteInt32BE(Length(ACells[I]));
        W.WriteBytes(ACells[I]);
      end;
      I := I + 1;
    end;
    Result := PgsqlEncodeTaggedFrame(PgsqlTagDataRow, W.ToBytes());
  finally
    W.Free();
  end;
end;

function XXCatRow(const AName: string; AOid: Int; ANotNull, AGen,
  AUnique, ASel: Boolean): string;
var
  Cells: array of string;
begin
  SetLength(Cells, 8);
  Cells[0] := PgsqlEncodeText(AName);
  Cells[1] := PgsqlEncodeInt4(AOid);
  Cells[2] := PgsqlEncodeBool(ANotNull);
  Cells[3] := PgsqlEncodeBool(AGen);
  Cells[4] := PgsqlEncodeBool(AUnique);
  Cells[5] := PgsqlEncodeBool(False);
  Cells[6] := PgsqlEncodeBool(False);
  Cells[7] := PgsqlEncodeBool(ASel);
  Result := XXDataRow(Cells, XXNoNulls());
end;

function XXCommand(const ATag: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteCString(ATag);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagCommandComplete,
      W.ToBytes());
  finally
    W.Free();
  end;
end;

function XXReady(AStatus: Byte): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(AStatus);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagReadyForQuery,
      W.ToBytes());
  finally
    W.Free();
  end;
end;

function XXError(const ASqlState, AMessage: string): string;
var
  W: TPgsqlWriter;
begin
  W := TPgsqlWriter.Create();
  try
    W.WriteByte(PgsqlNoticeSeverity);
    W.WriteCString('ERROR');
    W.WriteByte(PgsqlNoticeCode);
    W.WriteCString(ASqlState);
    W.WriteByte(PgsqlNoticeMessage);
    W.WriteCString(AMessage);
    W.WriteByte(0);
    Result := PgsqlEncodeTaggedFrame(PgsqlTagErrorResponse,
      W.ToBytes());
  finally
    W.Free();
  end;
end;

function XXOpen(const AScript: string; out S: TPgsqlSession;
  out T: TScriptedTransport; out Clock: TFakeClock): Boolean;
begin
  T := TScriptedTransport.Create(AScript, 1);
  Clock := TFakeClock.Create(1000);
  S := TPgsqlSession.Create(PgsqlDefaultParams('u', 'd'), Clock);
  S.ConnectOver(T);
  Result := S.IsOpen();
end;

{ Frontend tags after the untagged StartupMessage, in send order. }
function XXTags(const AOutbox: string; out ATags: string): Boolean;
var
  R: TPgsqlReader;
  Msg: TPgsqlOwnedMessage;
  SB: TStringBuilder;
  Len, I: Int;
  Skip: string;
begin
  Result := False;
  ATags := '';
  SB := TStringBuilder.Create();
  R := TPgsqlReader.Create();
  try
    R.Feed(AOutbox);
    if not R.TryReadInt32BE(Len) then
      Exit;
    I := 0;
    while I < Len - 4 do
    begin
      if not R.TryReadBytes(1, Skip) then
        Exit;
      I := I + 1;
    end;
    while PgsqlTakeFrontendFrame(R, Msg) do
    begin
      try
        SB.AppendByte(Msg.Tag);
      finally
        Msg.Free();
      end;
    end;
    if not R.AtEnd() then
      Exit;
    ATags := SB.ToString();
    Result := True;
  finally
    R.Free();
    SB.Free();
  end;
end;

function XXCountParse(const AOutbox: string): Int;
var
  Tags: string;
  I: Int;
begin
  Result := -1;
  if not XXTags(AOutbox, Tags) then
    Exit;
  Result := 0;
  I := 0;
  while I < Length(Tags) do
  begin
    if Byte(Tags[I]) = PgsqlTagParse then
      Result := Result + 1;
    I := I + 1;
  end;
end;

{ Nth Parse payload (0-based) among the frontend frames. }
function XXNthParse(const AOutbox: string; AWant: Int;
  out AQuery: string; out AOids: TXBIntArray): Boolean;
var
  R: TPgsqlReader;
  Msg: TPgsqlOwnedMessage;
  Len, I, Seen, N: Int;
  Skip, Stmt, Q: string;
  FR: TPgsqlReader;
begin
  Result := False;
  R := TPgsqlReader.Create();
  try
    R.Feed(AOutbox);
    if not R.TryReadInt32BE(Len) then
      Exit;
    I := 0;
    while I < Len - 4 do
    begin
      if not R.TryReadBytes(1, Skip) then
        Exit;
      I := I + 1;
    end;
    Seen := 0;
    while PgsqlTakeFrontendFrame(R, Msg) do
    begin
      try
        if Msg.Tag <> PgsqlTagParse then
          Continue;
        if Seen <> AWant then
        begin
          Seen := Seen + 1;
          Continue;
        end;
        FR := TPgsqlReader.Create();
        try
          FR.Feed(Msg.Payload);
          if not FR.TryReadCString(Stmt) then
            Exit;
          if not FR.TryReadCString(Q) then
            Exit;
          if not FR.TryReadInt16BE(N) then
            Exit;
          SetLength(AOids, N);
          I := 0;
          while I < N do
          begin
            if not FR.TryReadInt32BE(AOids[I]) then
              Exit;
            I := I + 1;
          end;
          AQuery := Q;
          Result := True;
          Exit;
        finally
          FR.Free();
        end;
      finally
        Msg.Free();
      end;
    end;
  finally
    R.Free();
  end;
end;

{ Frontend Query count (simple-protocol control statements). }
function XXCountQuery(const AOutbox: string): Int;
var
  Tags: string;
  I: Int;
begin
  Result := -1;
  if not XXTags(AOutbox, Tags) then
    Exit;
  Result := 0;
  I := 0;
  while I < Length(Tags) do
  begin
    if Byte(Tags[I]) = PgsqlTagQuery then
      Result := Result + 1;
    I := I + 1;
  end;
end;

{ Nth Query payload (0-based) among the frontend frames: the SQL text. }
function XXNthQuery(const AOutbox: string; AWant: Int;
  out AQuery: string): Boolean;
var
  R: TPgsqlReader;
  Msg: TPgsqlOwnedMessage;
  Len, I, Seen: Int;
  Skip: string;
  FR: TPgsqlReader;
begin
  Result := False;
  R := TPgsqlReader.Create();
  try
    R.Feed(AOutbox);
    if not R.TryReadInt32BE(Len) then
      Exit;
    I := 0;
    while I < Len - 4 do
    begin
      if not R.TryReadBytes(1, Skip) then
        Exit;
      I := I + 1;
    end;
    Seen := 0;
    while PgsqlTakeFrontendFrame(R, Msg) do
    begin
      try
        if Msg.Tag <> PgsqlTagQuery then
          Continue;
        if Seen <> AWant then
        begin
          Seen := Seen + 1;
          Continue;
        end;
        FR := TPgsqlReader.Create();
        try
          FR.Feed(Msg.Payload);
          if not FR.TryReadCString(AQuery) then
            Exit;
          Result := True;
          Exit;
        finally
          FR.Free();
        end;
      finally
        Msg.Free();
      end;
    end;
  finally
    R.Free();
  end;
end;

{ Nth Bind body (0-based): param format codes and result formats. }
function XXNthBindFormats(const AOutbox: string; AWant: Int;
  out AFormats: TXBIntArray; out AResultFormats: TXBIntArray): Boolean;
var
  R: TPgsqlReader;
  Msg: TPgsqlOwnedMessage;
  Len, I, Seen: Int;
  Skip, Portal, Stmt: string;
  NFormats, NParams, NResults, Count: Int;
  FR: TPgsqlReader;
  Dummy: string;
begin
  Result := False;
  R := TPgsqlReader.Create();
  try
    R.Feed(AOutbox);
    if not R.TryReadInt32BE(Len) then
      Exit;
    I := 0;
    while I < Len - 4 do
    begin
      if not R.TryReadBytes(1, Skip) then
        Exit;
      I := I + 1;
    end;
    Seen := 0;
    while PgsqlTakeFrontendFrame(R, Msg) do
    begin
      try
        if Msg.Tag <> PgsqlTagBind then
          Continue;
        if Seen <> AWant then
        begin
          Seen := Seen + 1;
          Continue;
        end;
        FR := TPgsqlReader.Create();
        try
          FR.Feed(Msg.Payload);
          if not FR.TryReadCString(Portal) then
            Exit;
          if not FR.TryReadCString(Stmt) then
            Exit;
          if not FR.TryReadInt16BE(NFormats) then
            Exit;
          SetLength(AFormats, NFormats);
          I := 0;
          while I < NFormats do
          begin
            if not FR.TryReadInt16BE(AFormats[I]) then
              Exit;
            I := I + 1;
          end;
          if not FR.TryReadInt16BE(NParams) then
            Exit;
          I := 0;
          while I < NParams do
          begin
            if not FR.TryReadInt32BE(Count) then
              Exit;
            if (Count >= 0) and
              not FR.TryReadBytes(Count, Dummy) then
              Exit;
            I := I + 1;
          end;
          if not FR.TryReadInt16BE(NResults) then
            Exit;
          SetLength(AResultFormats, NResults);
          I := 0;
          while I < NResults do
          begin
            if not FR.TryReadInt16BE(AResultFormats[I]) then
              Exit;
            I := I + 1;
          end;
          Result := True;
          Exit;
        finally
          FR.Free();
        end;
      finally
        Msg.Free();
      end;
    end;
  finally
    R.Free();
  end;
end;

{ --- scripted Execute tests --- }

function XXSmallPolicy: TPgsqlBatchPolicy;
begin
  Result.MaxEntriesPerChunk := 2;
  Result.MaxPayloadBytesPerChunk := 1048576;
end;

function XXInsertEntries5: TSqlBoundCommandArray;
begin
  SetLength(Result, 5);
  Result[0] := XXBCmd(
    'INSERT INTO batch_exec_orders (id, total) VALUES ($1, $2)',
    [SqlInt64(10), SqlDecimal(DecFromStr('1.5'))]);
  Result[1] := XXBCmd(
    'INSERT INTO batch_exec_orders (id, total) VALUES ($1, $2)',
    [SqlInt64(20), SqlNull(skDecimal)]);
  Result[2] := XXBCmd(
    'INSERT INTO batch_exec_orders (id, total) VALUES ($1, $2)',
    [SqlInt64(30), SqlDecimal(DecFromStr('2.25'))]);
  Result[3] := XXBCmd(
    'INSERT INTO batch_exec_orders (id, total) VALUES ($1, $2)',
    [SqlInt64(40), SqlDecimal(DecFromStr('3.5'))]);
  Result[4] := XXBCmd(
    'INSERT INTO batch_exec_orders (id, total) VALUES ($1, $2)',
    [SqlInt64(50), SqlNull(skDecimal)]);
end;

function XXProbeOrders: string;
begin
  Result := XXParseComplete() + XXParamDesc([PgsqlOidText]) +
    XXCatalogDesc() + XXBindComplete() + XXCatalogDesc() +
    XXCatRow('id', PgsqlOidInt8, True, False, True, True) +
    XXCatRow('total', PgsqlOidNumeric, False, False, False, True) +
    XXCommand('SELECT 2') + XXReady(PgsqlReadyIdle);
end;

function XXInsertOids: TXBIntArray;
begin
  SetLength(Result, 2);
  Result[0] := PgsqlOidInt8Array;
  Result[1] := PgsqlOidNumericArray;
end;

function XXInsertChunk(const AKeys: array of Int64): string;
var
  I: Int;
begin
  Result := XXParseComplete() + XXParamDesc(XXInsertOids()) +
    XXSingleDesc('id', PgsqlOidInt8, 8) + XXBindComplete() +
    XXSingleDesc('id', PgsqlOidInt8, 8);
  I := 0;
  while I < Length(AKeys) do
  begin
    Result := Result + XXDataRow([PgsqlEncodeInt8(AKeys[I])],
      XXNoNulls());
    I := I + 1;
  end;
  Result := Result + XXCommand(
    'INSERT 0 ' + IntToStr(Length(AKeys))) +
    XXReady(PgsqlReadyIdle);
end;

{ Hit-form chunk reply: the second and later chunks reuse the prepared
  server plan (no Parse/ParameterDescription/statement Describe), so
  the inbound script carries only BindComplete, the portal description,
  rows, the tag and ReadyForQuery. }
function XXInsertChunkHit(const AKeys: array of Int64): string;
var
  I: Int;
begin
  Result := XXBindComplete() +
    XXSingleDesc('id', PgsqlOidInt8, 8);
  I := 0;
  while I < Length(AKeys) do
  begin
    Result := Result + XXDataRow([PgsqlEncodeInt8(AKeys[I])],
      XXNoNulls());
    I := I + 1;
  end;
  Result := Result + XXCommand(
    'INSERT 0 ' + IntToStr(Length(AKeys))) +
    XXReady(PgsqlReadyIdle);
end;

function XXUpdateChunkHit(const AOrds: array of Int64): string;
var
  I: Int;
begin
  Result := XXBindComplete() +
    XXSingleDesc('ord', PgsqlOidInt8, 8);
  I := 0;
  while I < Length(AOrds) do
  begin
    Result := Result + XXDataRow([PgsqlEncodeInt8(AOrds[I])],
      XXNoNulls());
    I := I + 1;
  end;
  Result := Result + XXCommand('UPDATE ' + IntToStr(Length(AOrds))) +
    XXReady(PgsqlReadyIdle);
end;

function XXDeleteChunkHit(const AOrds: array of Int64): string;
var
  I: Int;
begin
  Result := XXBindComplete() +
    XXSingleDesc('ord', PgsqlOidInt8, 8);
  I := 0;
  while I < Length(AOrds) do
  begin
    Result := Result + XXDataRow([PgsqlEncodeInt8(AOrds[I])],
      XXNoNulls());
    I := I + 1;
  end;
  Result := Result + XXCommand('DELETE ' + IntToStr(Length(AOrds))) +
    XXReady(PgsqlReadyIdle);
end;

procedure TBatchExecuteTests.TestEstimateEntryBytes;
var
  E: TSqlBoundCommand;
begin
  E := XXBCmd('q', [SqlInt64(1), SqlNull(skDecimal)]);
  AssertEquals('fixed widths plus null prefix', True,
    PgsqlEstimateBatchEntryBytes(E) = 64 + (4 + 8) + 4);
  E := XXBCmd('q', [SqlText('abcdefgh')]);
  AssertEquals('inline text uses payload size', True,
    PgsqlEstimateBatchEntryBytes(E) = 64 + 4 + 8);
  E := XXBCmd('q', [SqlBytes([1, 2, 3])]);
  AssertEquals('binary uses payload size', True,
    PgsqlEstimateBatchEntryBytes(E) = 64 + 4 + 3);
end;

procedure TBatchExecuteTests.TestChunkedInsertThreeChunks;
var
  Script: string;
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  Cache: TPgsqlShapeCache;
  Entries: TSqlBoundCommandArray;
  Results: TSqlCommandResults;
  Outcome: TPgsqlBatchOutcome;
  Used: Boolean;
  Q0: string;
  O0: TXBIntArray;
  F0, F1, R0, R1: TXBIntArray;
  I: Int;
begin
  { Five entries at two per chunk: one Parse+Bind plus two Bind-only
    executions carrying the same N-independent SQL, ordered per-entry
    results. }
  Script := XXStartup() + XXProbeOrders() +
    XXInsertChunk([10, 20]) + XXInsertChunkHit([30, 40]) +
    XXInsertChunkHit([50]);
  AssertEquals('scripted open', True, XXOpen(Script, S, T, Clock));
  Cache := TPgsqlShapeCache.Create(PgsqlDefaultShapeCacheSize);
  try
    Entries := XXInsertEntries5();
    Used := PgsqlExecBatch(S, Cache, Entries, XXSmallPolicy(),
      PgsqlNoDeadline, Results, Outcome);
    AssertEquals('driver takes batch', True, Used);
    try
      AssertEquals('accepted', True, Outcome.Accepted);
      AssertEquals('three chunks', 3, Outcome.Chunks);
      AssertEquals('five entries', 5, Outcome.Entries);
      AssertEquals('no decline', '', Outcome.Decline);
      AssertEquals('five results', 5, Results.Count);
      I := 0;
      while I < 5 do
      begin
        AssertEquals('row present', True,
          Results[I].HasRowsAffected);
        AssertEquals('row one', Int64(1),
          Results[I].RowsAffected);
        I := I + 1;
      end;
    finally
      Results.Free();
    end;
    { One probe Parse plus one batch Parse: chunks two and three reuse
      the prepared server plan (N-independent: values never enter the
      cache key), sending Bind only. }
    AssertEquals('two parses (probe plus one batch parse)', 2,
      XXCountParse(T.Outbox));
    AssertEquals('chunk 0 sql', True,
      XXNthParse(T.Outbox, 1, Q0, O0));
    AssertEquals('batch sql',
      'INSERT INTO batch_exec_orders (id, total) ' +
      'SELECT b.id, b.total ' +
      'FROM unnest($1::bigint[], $2::numeric[]) AS b(id, total) ' +
      'RETURNING id', Q0);
    AssertEquals('chunk oids', 2, Length(O0));
    AssertEquals('key array oid', PgsqlOidInt8Array, O0[0]);
    AssertEquals('total array oid', PgsqlOidNumericArray, O0[1]);
    AssertEquals('bind formats chunk 1', True,
      XXNthBindFormats(T.Outbox, 1, F0, R0));
    AssertEquals('two params', 2, Length(F0));
    AssertEquals('binary array 0', 1, F0[0]);
    AssertEquals('binary array 1', 1, F0[1]);
    AssertEquals('result binary', 1, R0[0]);
    AssertEquals('bind formats chunk 2', True,
      XXNthBindFormats(T.Outbox, 2, F1, R1));
    AssertEquals('binary array 0', 1, F1[0]);
    AssertEquals('binary array 1', 1, F1[1]);
    AssertEquals('bind formats chunk 3', True,
      XXNthBindFormats(T.Outbox, 3, F1, R1));
    AssertEquals('binary array 0', 1, F1[0]);
    AssertEquals('binary array 1', 1, F1[1]);
  finally
    Cache.Free();
    S.Free();
    T.Free();
    Clock.Free();
  end;
end;

function XXUpdateEntries5: TSqlBoundCommandArray;
begin
  { Matched, missing, matched, matched, missing. }
  SetLength(Result, 5);
  Result[0] := XXBCmd(
    'UPDATE batch_exec_update SET total = $1 WHERE id = $2',
    [SqlDecimal(DecFromStr('99.5')), SqlInt64(1)]);
  Result[1] := XXBCmd(
    'UPDATE batch_exec_update SET total = $1 WHERE id = $2',
    [SqlNull(skDecimal), SqlInt64(999)]);
  Result[2] := XXBCmd(
    'UPDATE batch_exec_update SET total = $1 WHERE id = $2',
    [SqlDecimal(DecFromStr('7.25')), SqlInt64(2)]);
  Result[3] := XXBCmd(
    'UPDATE batch_exec_update SET total = $1 WHERE id = $2',
    [SqlDecimal(DecFromStr('8.5')), SqlInt64(3)]);
  Result[4] := XXBCmd(
    'UPDATE batch_exec_update SET total = $1 WHERE id = $2',
    [SqlNull(skDecimal), SqlInt64(998)]);
end;

function XXProbeUpdate: string;
begin
  Result := XXParseComplete() + XXParamDesc([PgsqlOidText]) +
    XXCatalogDesc() + XXBindComplete() + XXCatalogDesc() +
    XXCatRow('id', PgsqlOidInt8, True, False, True, True) +
    XXCatRow('total', PgsqlOidNumeric, False, False, False, True) +
    XXCommand('SELECT 2') + XXReady(PgsqlReadyIdle);
end;

function XXUpdateChunk(const AOrds: array of Int64): string;
var
  I: Int;
begin
  Result := XXParseComplete() +
    XXParamDesc([PgsqlOidInt8Array, PgsqlOidNumericArray]) +
    XXSingleDesc('ord', PgsqlOidInt8, 8) + XXBindComplete() +
    XXSingleDesc('ord', PgsqlOidInt8, 8);
  I := 0;
  while I < Length(AOrds) do
  begin
    Result := Result + XXDataRow([PgsqlEncodeInt8(AOrds[I])],
      XXNoNulls());
    I := I + 1;
  end;
  Result := Result + XXCommand('UPDATE ' + IntToStr(Length(AOrds))) +
    XXReady(PgsqlReadyIdle);
end;

procedure TBatchExecuteTests.TestChunkOrdinalUpdate;
var
  Script: string;
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  Cache: TPgsqlShapeCache;
  Entries: TSqlBoundCommandArray;
  Results: TSqlCommandResults;
  Outcome: TPgsqlBatchOutcome;
  Used: Boolean;
  Q1: string;
  O1: TXBIntArray;
begin
  { The chunk starting at batch index 2 returns ordinals 1 and 2; they
    must set result indexes 2 and 3 — never 0 and 1. Later chunks reuse
    the prepared plan (Bind only). }
  Script := XXStartup() + XXProbeUpdate() +
    XXUpdateChunk([1]) + XXUpdateChunkHit([1, 2]) +
    XXUpdateChunkHit([]);
  AssertEquals('scripted open', True, XXOpen(Script, S, T, Clock));
  Cache := TPgsqlShapeCache.Create(PgsqlDefaultShapeCacheSize);
  try
    Entries := XXUpdateEntries5();
    Used := PgsqlExecBatch(S, Cache, Entries, XXSmallPolicy(),
      PgsqlNoDeadline, Results, Outcome);
    AssertEquals('driver takes batch', True, Used);
    try
      AssertEquals('three chunks', 3, Outcome.Chunks);
      AssertEquals('five results', 5, Results.Count);
      AssertEquals('matched', Int64(1), Results[0].RowsAffected);
      AssertEquals('missing', Int64(0), Results[1].RowsAffected);
      AssertEquals('matched', Int64(1), Results[2].RowsAffected);
      AssertEquals('matched', Int64(1), Results[3].RowsAffected);
      AssertEquals('missing', Int64(0), Results[4].RowsAffected);
    finally
      Results.Free();
    end;
    AssertEquals('probe plus one batch parse', 2,
      XXCountParse(T.Outbox));
    AssertEquals('chunk 0 sql found', True,
      XXNthParse(T.Outbox, 1, Q1, O1));
    AssertEquals('chunk sql',
      'UPDATE batch_exec_update AS t SET total = b.total ' +
      'FROM unnest($1::bigint[], $2::numeric[]) WITH ORDINALITY ' +
      'AS b(id, total, ord) WHERE t.id = b.id RETURNING b.ord', Q1);
  finally
    Cache.Free();
    S.Free();
    T.Free();
    Clock.Free();
  end;
end;

function XXDeleteEntries4: TSqlBoundCommandArray;
begin
  SetLength(Result, 4);
  Result[0] := XXBCmd(
    'DELETE FROM batch_exec_delete WHERE id = $1', [SqlInt64(5)]);
  Result[1] := XXBCmd(
    'DELETE FROM batch_exec_delete WHERE id = $1', [SqlInt64(6)]);
  Result[2] := XXBCmd(
    'DELETE FROM batch_exec_delete WHERE id = $1', [SqlInt64(7)]);
  Result[3] := XXBCmd(
    'DELETE FROM batch_exec_delete WHERE id = $1', [SqlInt64(999)]);
end;

function XXProbeDelete: string;
begin
  Result := XXParseComplete() + XXParamDesc([PgsqlOidText]) +
    XXCatalogDesc() + XXBindComplete() + XXCatalogDesc() +
    XXCatRow('id', PgsqlOidInt8, True, False, True, True) +
    XXCommand('SELECT 1') + XXReady(PgsqlReadyIdle);
end;

function XXDeleteChunk(const AOrds: array of Int64): string;
var
  I: Int;
begin
  Result := XXParseComplete() +
    XXParamDesc([PgsqlOidInt8Array]) +
    XXSingleDesc('ord', PgsqlOidInt8, 8) + XXBindComplete() +
    XXSingleDesc('ord', PgsqlOidInt8, 8);
  I := 0;
  while I < Length(AOrds) do
  begin
    Result := Result + XXDataRow([PgsqlEncodeInt8(AOrds[I])],
      XXNoNulls());
    I := I + 1;
  end;
  Result := Result + XXCommand('DELETE ' + IntToStr(Length(AOrds))) +
    XXReady(PgsqlReadyIdle);
end;

procedure TBatchExecuteTests.TestChunkedDeleteOrdinals;
var
  Script: string;
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  Cache: TPgsqlShapeCache;
  Entries: TSqlBoundCommandArray;
  Results: TSqlCommandResults;
  Outcome: TPgsqlBatchOutcome;
  Used: Boolean;
  Policy: TPgsqlBatchPolicy;
begin
  { Four deletes at three per chunk: the trailing chunk starts at batch
    index 3 and its ordinal 1 sets result index 3. The trailing chunk
    reuses the prepared plan (Bind only). }
  Script := XXStartup() + XXProbeDelete() +
    XXDeleteChunk([1, 2, 3]) + XXDeleteChunkHit([]);
  AssertEquals('scripted open', True, XXOpen(Script, S, T, Clock));
  Cache := TPgsqlShapeCache.Create(PgsqlDefaultShapeCacheSize);
  try
    Policy.MaxEntriesPerChunk := 3;
    Policy.MaxPayloadBytesPerChunk := 1048576;
    Entries := XXDeleteEntries4();
    Used := PgsqlExecBatch(S, Cache, Entries, Policy,
      PgsqlNoDeadline, Results, Outcome);
    AssertEquals('driver takes batch', True, Used);
    try
      AssertEquals('two chunks', 2, Outcome.Chunks);
      AssertEquals('four results', 4, Results.Count);
      AssertEquals('deleted', Int64(1), Results[0].RowsAffected);
      AssertEquals('deleted', Int64(1), Results[1].RowsAffected);
      AssertEquals('deleted', Int64(1), Results[2].RowsAffected);
      AssertEquals('absent', Int64(0), Results[3].RowsAffected);
    finally
      Results.Free();
    end;
  finally
    Cache.Free();
    S.Free();
    T.Free();
    Clock.Free();
  end;
end;

procedure TBatchExecuteTests.TestDupKeysDeclineWholeBatch;
var
  Script: string;
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  Cache: TPgsqlShapeCache;
  Entries: TSqlBoundCommandArray;
  Results: TSqlCommandResults;
  Outcome: TPgsqlBatchOutcome;
  Used: Boolean;
begin
  { Duplicate keys at batch indexes 0 and 3 would split across two
    chunks (two per chunk): the whole batch declines before any chunk
    is planned or sent. }
  SetLength(Entries, 4);
  Entries[0] := XXBCmd(
    'UPDATE batch_exec_update SET total = $1 WHERE id = $2',
    [SqlDecimal(DecFromStr('1')), SqlInt64(5)]);
  Entries[1] := XXBCmd(
    'UPDATE batch_exec_update SET total = $1 WHERE id = $2',
    [SqlDecimal(DecFromStr('2')), SqlInt64(6)]);
  Entries[2] := XXBCmd(
    'UPDATE batch_exec_update SET total = $1 WHERE id = $2',
    [SqlDecimal(DecFromStr('3')), SqlInt64(7)]);
  Entries[3] := XXBCmd(
    'UPDATE batch_exec_update SET total = $1 WHERE id = $2',
    [SqlDecimal(DecFromStr('4')), SqlInt64(5)]);
  Script := XXStartup() + XXProbeUpdate();
  AssertEquals('scripted open', True, XXOpen(Script, S, T, Clock));
  Cache := TPgsqlShapeCache.Create(PgsqlDefaultShapeCacheSize);
  try
    Used := PgsqlExecBatch(S, Cache, Entries, XXSmallPolicy(),
      PgsqlNoDeadline, Results, Outcome);
    AssertEquals('declines to scalar fallback', False, Used);
    AssertEquals('reason', 'DUP_KEYS', Outcome.Decline);
    AssertEquals('accepted', False, Outcome.Accepted);
    AssertEquals('no chunks', 0, Outcome.Chunks);
    AssertEquals('only the probe parsed', 1, XXCountParse(T.Outbox));
  finally
    Cache.Free();
    S.Free();
    T.Free();
    Clock.Free();
  end;
end;

procedure TBatchExecuteTests.TestOversizeDeclinesBeforeSend;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  Cache: TPgsqlShapeCache;
  Entries: TSqlBoundCommandArray;
  Results: TSqlCommandResults;
  Outcome: TPgsqlBatchOutcome;
  Used: Boolean;
  Policy: TPgsqlBatchPolicy;
  Big: string;
  K: Int;
begin
  { One 200-byte text value against a 64-byte chunk budget can never
    fit: decline before the probe, so the streaming scalar path sends
    it without buffering an oversized array. }
  Big := '';
  K := 0;
  while K < 200 do
  begin
    Big := Big + 'x';
    K := K + 1;
  end;
  SetLength(Entries, 1);
  Entries[0] := XXBCmd(
    'INSERT INTO batch_exec_notes (id, note) VALUES ($1, $2)',
    [SqlInt64(1), SqlText(Big)]);
  AssertEquals('scripted open', True, XXOpen(XXStartup(), S, T, Clock));
  Cache := TPgsqlShapeCache.Create(PgsqlDefaultShapeCacheSize);
  try
    Policy.MaxEntriesPerChunk := 8;
    Policy.MaxPayloadBytesPerChunk := 64;
    Used := PgsqlExecBatch(S, Cache, Entries, Policy,
      PgsqlNoDeadline, Results, Outcome);
    AssertEquals('declines to scalar fallback', False, Used);
    AssertEquals('reason', 'OVERSIZE_VALUE', Outcome.Decline);
    AssertEquals('nothing parsed', 0, XXCountParse(T.Outbox));
  finally
    Cache.Free();
    S.Free();
    T.Free();
    Clock.Free();
  end;
end;

procedure TBatchExecuteTests.TestZeroOneEntry;
var
  Script: string;
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Entries: TSqlBoundCommandArray;
  Results: TSqlCommandResults;
  Used: Boolean;
  Info: TPgsqlBatchOutcome;
begin
  { An empty queue returns False with no I/O; one entry takes exactly
    one chunk through the public TryExecBatch hook. }
  Script := XXStartup() + XXProbeOrders() + XXInsertChunk([10]);
  AssertEquals('scripted open', True, XXOpen(Script, S, T, Clock));
  DS := TPgsqlDriverSession.Create(S);
  try
    S := nil;
    SetLength(Entries, 0);
    Used := DS.TryExecBatch(Entries, SqlNoDeadline(), Results);
    AssertEquals('empty declines', False, Used);
    Info := DS.LastBatch();
    AssertEquals('empty decline recorded', 'NO_ENTRIES',
      Info.Decline);
    SetLength(Entries, 1);
    Entries[0] := XXBCmd(
      'INSERT INTO batch_exec_orders (id, total) VALUES ($1, $2)',
      [SqlInt64(10), SqlDecimal(DecFromStr('1.5'))]);
    Used := DS.TryExecBatch(Entries, SqlNoDeadline(), Results);
    AssertEquals('driver takes one entry', True, Used);
    try
      AssertEquals('one result', 1, Results.Count);
      AssertEquals('inserted', Int64(1), Results[0].RowsAffected);
    finally
      Results.Free();
    end;
    Info := DS.LastBatch();
    AssertEquals('accepted', True, Info.Accepted);
    AssertEquals('one chunk', 1, Info.Chunks);
    AssertEquals('two parses', 2, XXCountParse(T.Outbox));
  finally
    DS.Free();
    if S <> nil then
      S.Free();
    T.Free();
    Clock.Free();
  end;
end;

procedure TBatchExecuteTests.TestUnsupportedDeclines;
var
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  Cache: TPgsqlShapeCache;
  Entries: TSqlBoundCommandArray;
  Results: TSqlCommandResults;
  Outcome: TPgsqlBatchOutcome;
  Used: Boolean;
begin
  { A tenant predicate is never dropped to make a shape eligible: the
    batch declines before any probe or plan. }
  SetLength(Entries, 2);
  Entries[0] := XXBCmd(
    'DELETE FROM batch_exec_orders WHERE id = $1 AND note = $2',
    [SqlInt64(1), SqlText('keep')]);
  Entries[1] := XXBCmd(
    'DELETE FROM batch_exec_orders WHERE id = $1 AND note = $2',
    [SqlInt64(2), SqlText('keep')]);
  AssertEquals('scripted open', True, XXOpen(XXStartup(), S, T, Clock));
  Cache := TPgsqlShapeCache.Create(PgsqlDefaultShapeCacheSize);
  try
    Used := PgsqlExecBatch(S, Cache, Entries, XXSmallPolicy(),
      PgsqlNoDeadline, Results, Outcome);
    AssertEquals('declines to scalar fallback', False, Used);
    AssertEquals('a reason is recorded', True, Outcome.Decline <> '');
    AssertEquals('nothing parsed', 0, XXCountParse(T.Outbox));
  finally
    Cache.Free();
    S.Free();
    T.Free();
    Clock.Free();
  end;
end;

procedure TBatchExecuteTests.TestLaterChunkFailureReportsAcked;
var
  Script: string;
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  Cache: TPgsqlShapeCache;
  Entries: TSqlBoundCommandArray;
  Results: TSqlCommandResults;
  Outcome: TPgsqlBatchOutcome;
  Used: Boolean;
  Got: Boolean;
  Acked, Entry: Int;
  State: string;
begin
  { The second chunk hits a unique violation: the error reports the
    known acknowledged prefix (2) and an unknown input index (-1). The
    first chunk stays acknowledged; nothing retries. }
  SetLength(Entries, 4);
  Entries[0] := XXBCmd(
    'INSERT INTO batch_exec_orders (id, total) VALUES ($1, $2)',
    [SqlInt64(1), SqlDecimal(DecFromStr('1'))]);
  Entries[1] := XXBCmd(
    'INSERT INTO batch_exec_orders (id, total) VALUES ($1, $2)',
    [SqlInt64(2), SqlDecimal(DecFromStr('2'))]);
  Entries[2] := XXBCmd(
    'INSERT INTO batch_exec_orders (id, total) VALUES ($1, $2)',
    [SqlInt64(3), SqlDecimal(DecFromStr('3'))]);
  Entries[3] := XXBCmd(
    'INSERT INTO batch_exec_orders (id, total) VALUES ($1, $2)',
    [SqlInt64(4), SqlDecimal(DecFromStr('4'))]);
  Script := XXStartup() + XXProbeOrders() + XXInsertChunk([1, 2]) +
    XXBindComplete() +
    XXSingleDesc('id', PgsqlOidInt8, 8) +
    XXError('23505',
      'duplicate key value violates unique constraint') +
    XXReady(PgsqlReadyFailed);
  AssertEquals('scripted open', True, XXOpen(Script, S, T, Clock));
  Cache := TPgsqlShapeCache.Create(PgsqlDefaultShapeCacheSize);
  try
    Got := False;
    Acked := -99;
    Entry := -99;
    State := '';
    try
      Used := PgsqlExecBatch(S, Cache, Entries, XXSmallPolicy(),
        PgsqlNoDeadline, Results, Outcome);
    except
      on E: ESqlError do
      begin
        Got := True;
        Acked := E.AckedEntries;
        Entry := E.EntryIndex;
        State := E.SqlState;
      end;
    end;
    AssertEquals('chunk failure raises', True, Got);
    AssertEquals('acked prefix is chunk start', 2, Acked);
    AssertEquals('input index unknown', -1, Entry);
    AssertEquals('sqlstate preserved', '23505', State);
    AssertEquals('probe plus one batch parse', 2,
      XXCountParse(T.Outbox));
  finally
    Cache.Free();
    S.Free();
    T.Free();
    Clock.Free();
  end;
end;

{ --- scripted transaction verbs (merged tx wiring: Z2 simple-protocol
  control statements over the live session) --- }

function XXControlReply(const ATag: string; AStatus: Byte): string;
begin
  Result := XXCommand(ATag) + XXReady(AStatus);
end;

procedure TBatchExecuteTests.TestTxBeginCommitScripted;
var
  Script: string;
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Q: string;
begin
  Script := XXStartup() +
    XXControlReply('BEGIN', PgsqlReadyInTx) +
    XXControlReply('COMMIT', PgsqlReadyIdle);
  AssertEquals('scripted open', True, XXOpen(Script, S, T, Clock));
  DS := TPgsqlDriverSession.Create(S);
  try
    S := nil;
    AssertEquals('starts idle', True,
      DS.InnerSession.ReadyStatus() = rsIdle);
    DS.BeginTx(SqlDefaultTxOptions(), SqlNoDeadline());
    AssertEquals('in transaction', True,
      DS.InnerSession.ReadyStatus() = rsInTransaction);
    AssertEquals('begin sent', True, XXNthQuery(T.Outbox, 0, Q));
    AssertEquals('begin sql',
      'BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE', Q);
    DS.Commit(SqlNoDeadline());
    AssertEquals('back to idle', True,
      DS.InnerSession.ReadyStatus() = rsIdle);
    AssertEquals('commit sent', True, XXNthQuery(T.Outbox, 1, Q));
    AssertEquals('commit sql', 'COMMIT', Q);
    AssertEquals('two control queries', 2, XXCountQuery(T.Outbox));
  finally
    DS.Free();
    if S <> nil then
      S.Free();
    T.Free();
    Clock.Free();
  end;
end;

procedure TBatchExecuteTests.TestTxSavepointScripted;
var
  Script: string;
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Q: string;
  Got: Boolean;
begin
  Script := XXStartup() +
    XXControlReply('BEGIN', PgsqlReadyInTx) +
    XXControlReply('SAVEPOINT', PgsqlReadyInTx) +
    XXControlReply('ROLLBACK', PgsqlReadyInTx) +
    XXControlReply('RELEASE', PgsqlReadyInTx) +
    XXControlReply('ROLLBACK', PgsqlReadyIdle);
  AssertEquals('scripted open', True, XXOpen(Script, S, T, Clock));
  DS := TPgsqlDriverSession.Create(S);
  try
    S := nil;
    DS.BeginTx(SqlDefaultTxOptions(), SqlNoDeadline());
    DS.CreateSavepoint('u5batch', SqlNoDeadline());
    AssertEquals('savepoint sent', True,
      XXNthQuery(T.Outbox, 1, Q));
    AssertEquals('savepoint sql', 'SAVEPOINT "u5batch"', Q);
    DS.RollbackToSavepoint('u5batch', SqlNoDeadline());
    AssertEquals('rollback-to sent', True,
      XXNthQuery(T.Outbox, 2, Q));
    AssertEquals('rollback-to sql',
      'ROLLBACK TO SAVEPOINT "u5batch"', Q);
    DS.ReleaseSavepoint('u5batch', SqlNoDeadline());
    AssertEquals('release sent', True,
      XXNthQuery(T.Outbox, 3, Q));
    AssertEquals('release sql', 'RELEASE SAVEPOINT "u5batch"', Q);
    DS.Rollback(SqlNoDeadline());
    AssertEquals('back to idle', True,
      DS.InnerSession.ReadyStatus() = rsIdle);
    Got := False;
    try
      DS.CreateSavepoint('', SqlNoDeadline());
    except
      on E: ESqlStateError do
        Got := True;
    end;
    AssertEquals('empty name rejected', True, Got);
    AssertEquals('no send on bad name', 5, XXCountQuery(T.Outbox));
  finally
    DS.Free();
    if S <> nil then
      S.Free();
    T.Free();
    Clock.Free();
  end;
end;

procedure TBatchExecuteTests.TestTxDoubleBeginGuard;
var
  Script: string;
  S: TPgsqlSession;
  T: TScriptedTransport;
  Clock: TFakeClock;
  DS: TPgsqlDriverSession;
  Got: Boolean;
begin
  Script := XXStartup() +
    XXControlReply('BEGIN', PgsqlReadyInTx);
  AssertEquals('scripted open', True, XXOpen(Script, S, T, Clock));
  DS := TPgsqlDriverSession.Create(S);
  try
    S := nil;
    DS.BeginTx(SqlDefaultTxOptions(), SqlNoDeadline());
    Got := False;
    try
      DS.BeginTx(SqlDefaultTxOptions(), SqlNoDeadline());
    except
      on E: ESqlStateError do
        Got := True;
    end;
    AssertEquals('second begin rejected', True, Got);
    AssertEquals('no second begin sent', 1, XXCountQuery(T.Outbox));
    AssertEquals('still in transaction', True,
      DS.InnerSession.ReadyStatus() = rsInTransaction);
  finally
    DS.Free();
    if S <> nil then
      S.Free();
    T.Free();
    Clock.Free();
  end;
end;

{ --- live acceptance (BLAISE_PGSQL_LIVE=1, docker postgres:18) --- }

function XXLiveEnabled: Boolean;
begin
  Result := GetEnvironmentVariable('BLAISE_PGSQL_LIVE') <> '';
end;

function XXLiveValue(const AName, ADefault: string): string;
begin
  Result := GetEnvironmentVariable(AName);
  if Result = '' then
    Result := ADefault;
end;

function XXLiveParams: TPgsqlConnectionParams;
var
  PortS: string;
begin
  Result.Host := XXLiveValue('BLAISE_PGSQL_HOST', '127.0.0.1');
  PortS := XXLiveValue('BLAISE_PGSQL_PORT', '55432');
  Result.Port := StrToIntDef(PortS, 55432);
  Result.User := XXLiveValue('BLAISE_PGSQL_USER', 'postgres');
  Result.Password := XXLiveValue('BLAISE_PGSQL_PASSWORD', 'postgres');
  Result.Database := XXLiveValue('BLAISE_PGSQL_DB', 'postgres');
  Result.SslMode := smPrefer;
  Result.ConnectTimeoutMs := 10000;
  Result.RequireChannelBinding := False;
end;

function XXLiveConnector: TPgsqlDriverConnector;
begin
  Result := TPgsqlDriverConnector.Create(XXLiveParams(), nil);
end;

function XXNoParams: TSqlParamArray;
begin
  SetLength(Result, 0);
end;

function XXParams1(const AName1: string;
  const AValue1: TSqlValue): TSqlParamArray;
begin
  SetLength(Result, 1);
  Result[0] := SqlParam(AName1, AValue1);
end;

function XXParams2(const AName1: string; const AValue1: TSqlValue;
  const AName2: string; const AValue2: TSqlValue): TSqlParamArray;
begin
  SetLength(Result, 2);
  Result[0] := SqlParam(AName1, AValue1);
  Result[1] := SqlParam(AName2, AValue2);
end;

procedure XXLiveSetup(Conn: TSqlConnection);
begin
  Conn.Exec(
    'CREATE TABLE IF NOT EXISTS batch_exec_orders ' +
    '(id BIGINT PRIMARY KEY, total NUMERIC, note TEXT)',
    XXNoParams(), SqlNoDeadline());
  Conn.Exec(
    'CREATE TABLE IF NOT EXISTS batch_exec_parents ' +
    '(id BIGINT PRIMARY KEY, total NUMERIC)',
    XXNoParams(), SqlNoDeadline());
  Conn.Exec(
    'CREATE TABLE IF NOT EXISTS batch_exec_children ' +
    '(id BIGINT PRIMARY KEY, parent_id BIGINT NOT NULL ' +
    'REFERENCES batch_exec_parents(id))',
    XXNoParams(), SqlNoDeadline());
  Conn.Exec('DELETE FROM batch_exec_children',
    XXNoParams(), SqlNoDeadline());
  Conn.Exec('DELETE FROM batch_exec_parents',
    XXNoParams(), SqlNoDeadline());
  Conn.Exec('DELETE FROM batch_exec_orders',
    XXNoParams(), SqlNoDeadline());
end;

function XXCountRows(Conn: TSqlConnection;
  const ATable: string): Int64;
var
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  I: Int64;
begin
  { -1 when the row is missing or unreadable: every call site asserts
    a non-negative expectation, so a sentinel fails loudly there. }
  Result := -1;
  RS := Conn.Query('SELECT count(*) FROM ' + ATable, XXNoParams(),
    SqlNoDeadline());
  try
    E := RS.GetEnumerator();
    try
      if not E.MoveNext() then
        Exit;
      R := E.GetCurrent();
      if not R.ReadInt64(0, I) then
        Exit;
      Result := I;
    finally
      E.Free();
    end;
  finally
    RS.Close();
    RS.Free();
  end;
end;

function XXMaxId(Conn: TSqlConnection;
  const ATable: string): Int64;
var
  RS: TSqlRowSet;
  E: TSqlRowEnumerator;
  R: TSqlRow;
  I: Int64;
begin
  Result := -1;
  RS := Conn.Query('SELECT max(id) FROM ' + ATable, XXNoParams(),
    SqlNoDeadline());
  try
    E := RS.GetEnumerator();
    try
      if not E.MoveNext() then
        Exit;
      R := E.GetCurrent();
      if not R.ReadInt64(0, I) then
        Exit;
      Result := I;
    finally
      E.Free();
    end;
  finally
    RS.Close();
    RS.Free();
  end;
end;

procedure TBatchExecuteTests.TestLiveExecAllShapesAutocommit;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  B: TBatchStatement;
  Res: TSqlCommandResults;
  I: Int;
begin
  if not XXLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := XXLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      XXLiveSetup(Conn);
      B := Conn.PrepareBatch(
        'INSERT INTO batch_exec_orders (id, total, note) ' +
        'VALUES (:id, :total, :note)');
      try
        B.Bind('id', SqlInt64(1));
        B.Bind('total', SqlDecimal(DecFromStr('10.5')));
        B.Bind('note', SqlText('alpha'));
        B.AddBatch();
        B.Bind('id', SqlInt64(2));
        B.Bind('total', SqlNull(skDecimal));
        B.Bind('note', SqlNull(skText));
        B.AddBatch();
        B.Bind('id', SqlInt64(3));
        B.Bind('total', SqlDecimal(DecFromStr('-0.25')));
        B.Bind('note', SqlText('NULL'));
        B.AddBatch();
        Res := B.Exec();
        try
          AssertEquals('three results', 3, Res.Count);
          I := 0;
          while I < 3 do
          begin
            AssertEquals('inserted', Int64(1),
              Res[I].RowsAffected);
            I := I + 1;
          end;
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      B := Conn.PrepareBatch(
        'UPDATE batch_exec_orders SET total = :total ' +
        'WHERE id = :id');
      try
        B.Bind('total', SqlDecimal(DecFromStr('99.5')));
        B.Bind('id', SqlInt64(1));
        B.AddBatch();
        B.Bind('total', SqlDecimal(DecFromStr('0')));
        B.Bind('id', SqlInt64(999));
        B.AddBatch();
        B.Bind('total', SqlNull(skDecimal));
        B.Bind('id', SqlInt64(2));
        B.AddBatch();
        Res := B.Exec();
        try
          AssertEquals('three results', 3, Res.Count);
          AssertEquals('matched', Int64(1), Res[0].RowsAffected);
          AssertEquals('missing', Int64(0), Res[1].RowsAffected);
          AssertEquals('matched', Int64(1), Res[2].RowsAffected);
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      B := Conn.PrepareBatch(
        'DELETE FROM batch_exec_orders WHERE id = :id');
      try
        B.Bind('id', SqlInt64(2));
        B.AddBatch();
        B.Bind('id', SqlInt64(3));
        B.AddBatch();
        B.Bind('id', SqlInt64(999));
        B.AddBatch();
        Res := B.Exec();
        try
          AssertEquals('three results', 3, Res.Count);
          AssertEquals('deleted', Int64(1), Res[0].RowsAffected);
          AssertEquals('deleted', Int64(1), Res[1].RowsAffected);
          AssertEquals('absent', Int64(0), Res[2].RowsAffected);
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      AssertEquals('one survivor', 1,
        XXCountRows(Conn, 'batch_exec_orders'));
    finally
      Conn.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TBatchExecuteTests.TestLiveExecAllShapesInTransaction;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  Tx: TSqlTransaction;
  B: TBatchStatement;
  Res: TSqlCommandResults;
begin
  if not XXLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := XXLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      XXLiveSetup(Conn);
      Tx := Conn.BeginTransaction(SqlDefaultTxOptions(),
        SqlNoDeadline());
      try
        B := Tx.PrepareBatch(
          'INSERT INTO batch_exec_orders (id, total) ' +
          'VALUES (:id, :total)');
        try
          B.Bind('id', SqlInt64(11));
          B.Bind('total', SqlDecimal(DecFromStr('1')));
          B.AddBatch();
          B.Bind('id', SqlInt64(12));
          B.Bind('total', SqlDecimal(DecFromStr('2')));
          B.AddBatch();
          Res := B.Exec();
          try
            AssertEquals('two results', 2, Res.Count);
            AssertEquals('ins', Int64(1), Res[0].RowsAffected);
            AssertEquals('ins', Int64(1), Res[1].RowsAffected);
          finally
            Res.Free();
          end;
        finally
          B.Free();
        end;
        B := Tx.PrepareBatch(
          'UPDATE batch_exec_orders SET total = :total ' +
          'WHERE id = :id');
        try
          B.Bind('total', SqlDecimal(DecFromStr('5')));
          B.Bind('id', SqlInt64(11));
          B.AddBatch();
          Res := B.Exec();
          try
            AssertEquals('one result', 1, Res.Count);
            AssertEquals('matched', Int64(1),
              Res[0].RowsAffected);
          finally
            Res.Free();
          end;
        finally
          B.Free();
        end;
        B := Tx.PrepareBatch(
          'DELETE FROM batch_exec_orders WHERE id = :id');
        try
          B.Bind('id', SqlInt64(12));
          B.AddBatch();
          Res := B.Exec();
          try
            AssertEquals('one result', 1, Res.Count);
            AssertEquals('deleted', Int64(1),
              Res[0].RowsAffected);
          finally
            Res.Free();
          end;
        finally
          B.Free();
        end;
        Tx.Commit(SqlNoDeadline());
      finally
        Tx.Free();
      end;
      AssertEquals('one row committed', 1,
        XXCountRows(Conn, 'batch_exec_orders'));
      Tx := Conn.BeginTransaction(SqlDefaultTxOptions(),
        SqlNoDeadline());
      try
        B := Tx.PrepareBatch(
          'DELETE FROM batch_exec_orders WHERE id = :id');
        try
          B.Bind('id', SqlInt64(11));
          B.AddBatch();
          Res := B.Exec();
          Res.Free();
        finally
          B.Free();
        end;
        Tx.Rollback(SqlNoDeadline());
      finally
        Tx.Free();
      end;
      AssertEquals('rollback restored the row', 1,
        XXCountRows(Conn, 'batch_exec_orders'));
    finally
      Conn.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TBatchExecuteTests.TestLiveProbeTruth;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  Pgc: TPgConnection;
  DS: TPgsqlDriverSession;
  Cat: TPgsqlTableCatalog;
  Idx: Int;
  Flags: string;
begin
  { The catalog probe must report the live relation facts truthfully:
    id is unique NOT NULL and not generated, total is nullable. This
    pins the fixture path recording to real relation facts. }
  if not XXLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := XXLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      XXLiveSetup(Conn);
    finally
      Conn.Free();
    end;
    Pgc := PgConnect(C, SqlNoDeadline());
    try
      DS := Pgc.DriverSession();
      Cat := PgsqlFetchTableCatalog(DS.InnerSession, '', 'batch_exec_orders',
        False, PgsqlNoDeadline);
      AssertEquals('catalog found', True, Cat.Found);
      AssertEquals('no rules', False, Cat.HasRules);
      AssertEquals('no user triggers', False, Cat.HasUserTriggers);
      Idx := PgsqlCatalogColumnIndex(Cat, 'id');
      AssertEquals('id present', True, Idx >= 0);
      Flags := '';
      if Cat.Columns[Idx].NotNull then
        Flags := Flags + 'N';
      if Cat.Columns[Idx].Unique then
        Flags := Flags + 'U';
      if Cat.Columns[Idx].Generated then
        Flags := Flags + 'G';
      if Cat.Columns[Idx].HasSelect then
        Flags := Flags + 'S';
      AssertEquals('id flags NUS', 'NUS', Flags);
      Idx := PgsqlCatalogColumnIndex(Cat, 'total');
      AssertEquals('total present', True, Idx >= 0);
      Flags := '';
      if Cat.Columns[Idx].NotNull then
        Flags := Flags + 'N';
      if Cat.Columns[Idx].Unique then
        Flags := Flags + 'U';
      if Cat.Columns[Idx].Generated then
        Flags := Flags + 'G';
      AssertEquals('total flags empty', '', Flags);
    finally
      Pgc.Close();
      Pgc.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TBatchExecuteTests.TestLiveScalarEquivalence;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  B: TBatchStatement;
  Res: TSqlCommandResults;
  R: TSqlCommandResult;
  CS: TSqlCommandSet;
  St: TSqlStatement;
begin
  { N ordinary Exec calls and N separately added unbatched statements
    each run their own execution; both paths agree with the batch. }
  if not XXLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := XXLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      XXLiveSetup(Conn);
      B := Conn.PrepareBatch(
        'INSERT INTO batch_exec_orders (id, total) ' +
        'VALUES (:id, :total)');
      try
        B.Bind('id', SqlInt64(21));
        B.Bind('total', SqlDecimal(DecFromStr('1')));
        B.AddBatch();
        B.Bind('id', SqlInt64(22));
        B.Bind('total', SqlDecimal(DecFromStr('2')));
        B.AddBatch();
        B.Bind('id', SqlInt64(23));
        B.Bind('total', SqlDecimal(DecFromStr('3')));
        B.AddBatch();
        Res := B.Exec();
        Res.Free();
      finally
        B.Free();
      end;
      R := Conn.Exec(
        'UPDATE batch_exec_orders SET total = :total WHERE id = :id',
        XXParams2('total', SqlDecimal(DecFromStr('10')),
        'id', SqlInt64(21)), SqlNoDeadline());
      AssertEquals('ordinary matched', Int64(1), R.RowsAffected);
      R := Conn.Exec(
        'UPDATE batch_exec_orders SET total = :total WHERE id = :id',
        XXParams2('total', SqlDecimal(DecFromStr('10')),
        'id', SqlInt64(999)), SqlNoDeadline());
      AssertEquals('ordinary missing', Int64(0), R.RowsAffected);
      R := Conn.Exec(
        'UPDATE batch_exec_orders SET total = :total WHERE id = :id',
        XXParams2('total', SqlNull(skDecimal),
        'id', SqlInt64(22)), SqlNoDeadline());
      AssertEquals('ordinary matched null', Int64(1),
        R.RowsAffected);
      CS := Conn.CreateCommandSet();
      try
        St := Conn.Prepare(
          'DELETE FROM batch_exec_orders WHERE id = :id');
        try
          St.Bind('id', SqlInt64(21));
          CS.Add(St);
          St.Bind('id', SqlInt64(22));
          CS.Add(St);
          St.Bind('id', SqlInt64(999));
          CS.Add(St);
          Res := CS.Exec();
          try
            AssertEquals('three set results', 3, Res.Count);
            AssertEquals('scalar delete', Int64(1),
              Res[0].RowsAffected);
            AssertEquals('scalar delete', Int64(1),
              Res[1].RowsAffected);
            AssertEquals('scalar absent', Int64(0),
              Res[2].RowsAffected);
          finally
            Res.Free();
          end;
        finally
          St.Free();
        end;
      finally
        CS.Close();
        CS.Free();
      end;
      AssertEquals('one survivor', 1,
        XXCountRows(Conn, 'batch_exec_orders'));
      AssertEquals('survivor is 23', Int64(23),
        XXMaxId(Conn, 'batch_exec_orders'));
    finally
      Conn.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TBatchExecuteTests.TestLiveThresholdCrossing;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  B: TBatchStatement;
  Res: TSqlCommandResults;
  I: Int;
begin
  { 600 entries cross the default chunk threshold mid-batch: two
    Parse+Bind executions assemble 600 ordered results. }
  if not XXLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := XXLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      XXLiveSetup(Conn);
      B := Conn.PrepareBatch(
        'INSERT INTO batch_exec_orders (id, total) ' +
        'VALUES (:id, :total)');
      try
        I := 0;
        while I < 600 do
        begin
          B.Bind('id', SqlInt64(1000 + I));
          B.Bind('total', SqlInt64(I));
          B.AddBatch();
          I := I + 1;
        end;
        Res := B.Exec();
        try
          AssertEquals('six hundred results', 600, Res.Count);
          I := 0;
          while I < 600 do
          begin
            AssertEquals('inserted', Int64(1),
              Res[I].RowsAffected);
            I := I + 1;
          end;
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      AssertEquals('six hundred rows', Int64(600),
        XXCountRows(Conn, 'batch_exec_orders'));
      AssertEquals('max key', Int64(1599),
        XXMaxId(Conn, 'batch_exec_orders'));
    finally
      Conn.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TBatchExecuteTests.TestLiveZeroOneEntry;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  B: TBatchStatement;
  Res: TSqlCommandResults;
begin
  if not XXLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := XXLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      XXLiveSetup(Conn);
      B := Conn.PrepareBatch(
        'INSERT INTO batch_exec_orders (id, total) ' +
        'VALUES (:id, :total)');
      try
        Res := B.Exec();
        try
          AssertEquals('empty batch, empty results', 0, Res.Count);
        finally
          Res.Free();
        end;
        B.Bind('id', SqlInt64(7));
        B.Bind('total', SqlDecimal(DecFromStr('1.25')));
        B.AddBatch();
        Res := B.Exec();
        try
          AssertEquals('one result', 1, Res.Count);
          AssertEquals('inserted', Int64(1),
            Res[0].RowsAffected);
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      AssertEquals('one row', Int64(1),
        XXCountRows(Conn, 'batch_exec_orders'));
    finally
      Conn.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TBatchExecuteTests.TestLiveLaterChunkFailAutocommit;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  Pgc: TPgConnection;
  DS: TPgsqlDriverSession;
  Entries: TSqlBoundCommandArray;
  Results: TSqlCommandResults;
  Used: Boolean;
  I: Int;
  Got: Boolean;
  Took: Boolean;
  Acked, Entry: Int;
  State: string;
  Decline: string;
  Info: TPgsqlBatchOutcome;
  TookStr: string;
begin
  { Over the live wire at driver level: 520 inserts cross the default
    chunk boundary; entry 515 duplicates key 1, so the second chunk
    fails with a unique violation. The first chunk stays committed;
    the error reports AckedEntries = 512 and an unknown input index. }
  if not XXLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := XXLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      XXLiveSetup(Conn);
    finally
      Conn.Free();
    end;
    Pgc := PgConnect(C, SqlNoDeadline());
    try
      DS := Pgc.DriverSession();
      SetLength(Entries, 520);
      I := 0;
      while I < 520 do
      begin
        Entries[I].Sql :=
          'INSERT INTO batch_exec_orders (id, total) VALUES ($1, $2)';
        Entries[I].Pattern := ColonPrefix;
        SetLength(Entries[I].Binds, 2);
        if I = 515 then
          Entries[I].Binds[0] := SqlInt64(1)
        else
          Entries[I].Binds[0] := SqlInt64(I + 1);
        Entries[I].Binds[1] := SqlInt64(I);
        I := I + 1;
      end;
      Got := False;
      Took := False;
      Acked := -99;
      Entry := -99;
      State := '';
      Decline := '';
      try
        Used := DS.TryExecBatch(Entries, SqlNoDeadline(), Results);
        Took := Used;
        if Used then
          Results.Free();
      except
        on E: ESqlError do
        begin
          Got := True;
          Acked := E.AckedEntries;
          Entry := E.EntryIndex;
          State := E.SqlState;
        end;
      end;
      Info := DS.LastBatch();
      Decline := Info.Decline;
      TookStr := 'false';
      if Took then
        TookStr := 'true';
      WriteLn('U5 later-chunk autocommit: took=' + TookStr +
        ' decline=' + Decline + ' chunks=' +
        IntToStr(Info.Chunks) + ' state=' + State +
        ' acked=' + IntToStr(Acked) + ' entry=' + IntToStr(Entry));
      { Either the driver owns the batch (and then must raise, never
        decline) or it raises: a silent decline is the failure. }
      AssertEquals('driver took batch or raised', True, Took or Got);
      AssertEquals('chunk failure raises', True, Got);
      AssertEquals('acked prefix is 512', 512, Acked);
      AssertEquals('input index unknown', -1, Entry);
      AssertEquals('unique violation', '23505', State);
      AssertEquals('no retry (single raise)', True, Got);
    finally
      Pgc.Close();
      Pgc.Free();
    end;
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      AssertEquals('first chunk committed', Int64(512),
        XXCountRows(Conn, 'batch_exec_orders'));
      AssertEquals('max committed key', Int64(512),
        XXMaxId(Conn, 'batch_exec_orders'));
      Conn.Exec('DELETE FROM batch_exec_orders', XXNoParams(),
        SqlNoDeadline());
    finally
      Conn.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TBatchExecuteTests.TestLiveNamedSetLaterChunkFk;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  Tx: TSqlTransaction;
  CS: TSqlCommandSet;
  B: TBatchStatement;
  Res: TSqlCommandResults;
  I: Int;
  Got: Boolean;
begin
  { A named command set deletes 520 parents in two chunks; the later
    chunk hits the child foreign key. The set recovers to its
    savepoint: no partial write survives and the error is raised once
    with no retry. }
  if not XXLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := XXLiveConnector();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      XXLiveSetup(Conn);
      B := Conn.PrepareBatch(
        'INSERT INTO batch_exec_parents (id, total) ' +
        'VALUES (:id, :total)');
      try
        I := 0;
        while I < 520 do
        begin
          B.Bind('id', SqlInt64(I + 1));
          B.Bind('total', SqlInt64(I));
          B.AddBatch();
          I := I + 1;
        end;
        Res := B.Exec();
        Res.Free();
      finally
        B.Free();
      end;
      Conn.Exec(
        'INSERT INTO batch_exec_children (id, parent_id) ' +
        'VALUES (:id, :parent)',
        XXParams2('id', SqlInt64(1),
        'parent', SqlInt64(519)), SqlNoDeadline());
      Tx := Conn.BeginTransaction(SqlDefaultTxOptions(),
        SqlNoDeadline());
      try
        CS := Tx.CreateCommandSet('u5fk');
        try
          B := Tx.PrepareBatch(
            'DELETE FROM batch_exec_parents WHERE id = :id');
          try
            I := 0;
            while I < 520 do
            begin
              B.Bind('id', SqlInt64(I + 1));
              B.AddBatch();
              I := I + 1;
            end;
            CS.Add(B);
          finally
            B.Free();
          end;
          Got := False;
          try
            Res := CS.Exec();
            Res.Free();
          except
            on E: ESqlError do
              Got := True;
          end;
          AssertEquals('fk failure raises', True, Got);
        finally
          CS.Close();
          CS.Free();
        end;
        Tx.Rollback(SqlNoDeadline());
      finally
        Tx.Free();
      end;
      AssertEquals('earlier deletes restored', Int64(520),
        XXCountRows(Conn, 'batch_exec_parents'));
      AssertEquals('child intact', Int64(1),
        XXCountRows(Conn, 'batch_exec_children'));
      Conn.Exec('DELETE FROM batch_exec_children', XXNoParams(),
        SqlNoDeadline());
      Conn.Exec('DELETE FROM batch_exec_parents', XXNoParams(),
        SqlNoDeadline());
    finally
      Conn.Free();
    end;
  finally
    C.Free();
  end;
end;

procedure TBatchExecuteTests.TestLiveBenchmarkComparison;
var
  C: TPgsqlDriverConnector;
  Conn: TSqlConnection;
  B: TBatchStatement;
  Res: TSqlCommandResults;
  R: TSqlCommandResult;
  Clock: TPgsqlSystemClock;
  T0, T1, BatchMs, ScalarMs: Int64;
  I: Int;
  BatchRows, ScalarRows: Int64;
begin
  { Benchmark: one 600-entry batch against 600 scalar prepared Exec
    calls on the same private server. Correctness is asserted; the
    timings print one summary line for the record (versions and run
    counts travel with the harness log). }
  if not XXLiveEnabled() then
  begin
    Ignore('live PG not configured (BLAISE_PGSQL_LIVE)');
    Exit;
  end;
  C := XXLiveConnector();
  Clock := TPgsqlSystemClock.Create();
  try
    Conn := SqlConnect(C, SqlNoDeadline());
    try
      XXLiveSetup(Conn);
      B := Conn.PrepareBatch(
        'INSERT INTO batch_exec_orders (id, total) ' +
        'VALUES (:id, :total)');
      try
        I := 0;
        while I < 600 do
        begin
          B.Bind('id', SqlInt64(2000 + I));
          B.Bind('total', SqlInt64(I));
          B.AddBatch();
          I := I + 1;
        end;
        T0 := Clock.NowMs();
        Res := B.Exec();
        T1 := Clock.NowMs();
        BatchMs := T1 - T0;
        try
          AssertEquals('batch results', 600, Res.Count);
        finally
          Res.Free();
        end;
      finally
        B.Free();
      end;
      BatchRows := XXCountRows(Conn, 'batch_exec_orders');
      Conn.Exec('DELETE FROM batch_exec_orders', XXNoParams(),
        SqlNoDeadline());
      T0 := Clock.NowMs();
      I := 0;
      while I < 600 do
      begin
        R := Conn.Exec(
          'INSERT INTO batch_exec_orders (id, total) ' +
          'VALUES (:id, :total)',
          XXParams2('id', SqlInt64(2000 + I),
          'total', SqlInt64(I)), SqlNoDeadline());
        if R.RowsAffected <> 1 then
          Fail('scalar insert miscounted');
        I := I + 1;
      end;
      T1 := Clock.NowMs();
      ScalarMs := T1 - T0;
      ScalarRows := XXCountRows(Conn, 'batch_exec_orders');
      AssertEquals('batch rows', Int64(600), BatchRows);
      AssertEquals('scalar rows', Int64(600), ScalarRows);
      WriteLn('U5 bench rows=600 batch_ms=' + IntToStr(BatchMs) +
        ' scalar_ms=' + IntToStr(ScalarMs));
      Conn.Exec('DELETE FROM batch_exec_orders', XXNoParams(),
        SqlNoDeadline());
    finally
      Conn.Free();
    end;
  finally
    Clock.Free();
    C.Free();
  end;
end;

initialization
  RegisterTest(TBatchExecuteTests);

end.
