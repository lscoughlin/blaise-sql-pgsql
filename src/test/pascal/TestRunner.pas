{ Test runner for blaise-sql-pgsql.

  Every included test unit self-registers during initialization, and
  this runner executes all registered suites with the text runner.

  Included suites cover protocol framing and incremental reads, TCP/TLS
  transport, SCRAM authentication, startup transcripts, placeholder
  translation, scalar/rich/array codecs, extended-query execution,
  physical sessions and cursors, transaction control, cancellation,
  COPY FROM STDIN, UNNEST batch recognition and execution, public
  transactions and concurrency, configuration and driver-neutral
  initialization, and live PostgreSQL behavior when the live-test
  environment variables enable it. }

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
