-- U3/U4/U6 reference tables: UNNEST batch rewrite targets.
-- Applied with psql -v ON_ERROR_STOP=1 through the harness bring-up.
-- Keep this file free of passwords, keys and environment-specific names.
-- The driver live tests create the same tables idempotently, so this
-- fixture is documentation for manual runs.

CREATE TABLE IF NOT EXISTS batch_write_orders (
  id    BIGINT PRIMARY KEY,
  total NUMERIC,
  note  TEXT
);

CREATE TABLE IF NOT EXISTS batch_write_guids (
  id    UUID PRIMARY KEY,
  total NUMERIC
);
