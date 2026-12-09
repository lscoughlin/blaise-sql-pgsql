-- Z0 reference fixture: base schema and seed data.
-- Applied with psql -v ON_ERROR_STOP=1 through the harness bring-up.
-- Keep this file free of passwords, keys and environment-specific names.

CREATE TABLE IF NOT EXISTS z0_smoke (
  id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  body TEXT NOT NULL,
  tag  TEXT
);

INSERT INTO z0_smoke (body, tag) VALUES
  ('alpha', 'a'),
  ('beta',  'b'),
  ('gamma', NULL)
ON CONFLICT DO NOTHING;
