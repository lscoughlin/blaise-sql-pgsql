-- U3/U4/U6/U5 reference tables: UNNEST batch rewrite targets.
-- Applied with psql -v ON_ERROR_STOP=1 through the harness bring-up
-- (run_tests.sh applies this file alongside 001_base/002_arrays/
-- 003_basic). Keep this file free of passwords, keys and
-- environment-specific names. The driver live tests create the same
-- tables idempotently, so this fixture doubles as documentation for
-- manual runs.
--
-- 002_arrays.sql stays a standalone psql reference: no Blaise test
-- depends on its tables (it asserts codec/shape assumptions with DO
-- blocks and temp tables only). This file is different: the U5 live
-- suites write the tables below, so the harness must apply it.

CREATE TABLE IF NOT EXISTS batch_write_orders (
  id    BIGINT PRIMARY KEY,
  total NUMERIC,
  note  TEXT
);

CREATE TABLE IF NOT EXISTS batch_write_guids (
  id    UUID PRIMARY KEY,
  total NUMERIC
);

-- U5 Execute targets: chunked/autocommit/transactional batches plus the
-- named-set foreign-key test (children.parent_id references parents).
CREATE TABLE IF NOT EXISTS batch_exec_orders (
  id    BIGINT PRIMARY KEY,
  total NUMERIC,
  note  TEXT
);

CREATE TABLE IF NOT EXISTS batch_exec_parents (
  id    BIGINT PRIMARY KEY,
  total NUMERIC
);

CREATE TABLE IF NOT EXISTS batch_exec_children (
  id         BIGINT PRIMARY KEY,
  parent_id  BIGINT NOT NULL REFERENCES batch_exec_parents(id)
);
