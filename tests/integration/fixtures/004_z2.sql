-- Z2 reference fixture: transaction/concurrency probe table.
-- Applied with psql -v ON_ERROR_STOP=1 through the harness bring-up.
-- Keep this file free of passwords, keys and environment-specific names.
-- Live suites and consumers clean the table per test, so two runs in
-- independent clusters never interfere.

CREATE TABLE IF NOT EXISTS z2_probe (
  id   BIGINT PRIMARY KEY,
  body TEXT
);
