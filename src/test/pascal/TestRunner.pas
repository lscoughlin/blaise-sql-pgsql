{ Test runner for blaise-sql-pgsql (card G0 scaffold).
  Each card owns its test unit and registers it via initialization;
  the runner pulls every suite in through uses. Per-card anchors:

  G0  Pgsql.Test.G0        scaffold: frames over one-byte reads (this card)
  G1  Pgsql.Test.Wire      golden bytes, split reads, -1 semantics
  G2  Pgsql.Test.Transport TLS/handshake, deadlines, cleanup
  G3  Pgsql.Test.Auth      SCRAM vectors, policy failures
  G4  Pgsql.Test.Placeholders (Haiku)
  G5  Pgsql.Test.CodecsScalar (Haiku)
  G6  Pgsql.Test.CodecsRich
  U1  Pgsql.Test.CodecsArrays  binary ArrayType codec
  U2  Pgsql.Test.BatchShape    INSERT/UPDATE/DELETE shape recognition
  G7  Pgsql.Test.Startup   live + scripted transcripts
  G8  Pgsql.Test.Extended  prepare/bind/execute pump
  G9  Pgsql.Test.Session   cursor/result lifetime over live PG
  Z1  Pgsql.Test.Basic     first live consumer: Sql.Client + pool
  G10 Pgsql.Test.Transactions
  G11 Pgsql.Test.Cancel
  G12 Pgsql.Test.Copy
  U1  Pgsql.Test.CodecsArrays  binary array codec incl. PG18 goldens
  U2  Pgsql.Test.BatchShape    INSERT/UPDATE/DELETE shape recognition
  U3/U4/U6 Pgsql.Test.BatchWrite  UNNEST INSERT/UPDATE/DELETE rewrites
  U5  Pgsql.Test.BatchExecute  batch Execute orchestration + tx wiring
  Z2  Pgsql.Test.Z2  transactions/concurrency/fault-injection facade
  Z3  Pgsql.Test.Z3  named set recovering after a batched entry fails

  Add the unit name to uses as its card lands; suites self-register. }

program TestRunner;

uses
  blaise.testing,
  blaise.testing.runner.text,
  Pgsql.Test.Basic,
  Pgsql.Test.G0,
  Pgsql.Test.Wire,
  Pgsql.Test.Transport,
  Pgsql.Test.Auth,
  Pgsql.Test.Placeholders,
  Pgsql.Test.CodecsScalar,
  Pgsql.Test.CodecsRich,
  Pgsql.Test.CodecsArrays,
  Pgsql.Test.BatchShape,
  Pgsql.Test.BatchWrite,
  Pgsql.Test.BatchExecute,
  Pgsql.Test.Startup,
  Pgsql.Test.Extended,
  Pgsql.Test.Session,
  Pgsql.Test.Transactions,
  Pgsql.Test.Cancel,
  Pgsql.Test.Copy,
  Pgsql.Test.Z2,
  Pgsql.Test.Z3,
  Pgsql.Test.Config,
  Pgsql.Test.NeutralInit;

begin
  Halt(RunAll());
end.
