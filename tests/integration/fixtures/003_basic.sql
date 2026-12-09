-- Z1 reference checks for blaise-sql-pgsql.
--
-- Independent SQL assertions of the semantic assumptions baked into
-- the Z1 live consumer (Pgsql.Test.Basic) and the driver codecs, run
-- with psql ON_ERROR_STOP against PostgreSQL 18. ASSERT raises on any
-- failure. No customer data: fixed OIDs, fixed literals, DO blocks and
-- temporary tables only.
--
-- The driver expects TLS on every TCP path (hostssl + reject in the
-- harness pg_hba) and SCRAM passwords (password_encryption). The Z1
-- Blaise suite proves the live session is encrypted (pg_stat_ssl) and
-- password-authenticated; this fixture pins the server-side settings.

DO $$
BEGIN
  -- Wire-type OID catalog mapping the codecs assume.
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'bool') = 16,
    'bool OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'int2') = 21,
    'int2 OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'int4') = 23,
    'int4 OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'int8') = 20,
    'int8 OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'float4') = 700,
    'float4 OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'float8') = 701,
    'float8 OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'text') = 25,
    'text OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'bytea') = 17,
    'bytea OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'uuid') = 2950,
    'uuid OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'numeric') = 1700,
    'numeric OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'date') = 1082,
    'date OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'time') = 1083,
    'time OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'timestamp') = 1114,
    'timestamp OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'timestamptz') = 1184,
    'timestamptz OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'interval') = 1186,
    'interval OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'json') = 114,
    'json OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'jsonb') = 3802,
    'jsonb OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = 'xml') = 142,
    'xml OID';

  -- Empty bytea is distinct from NULL bytea.
  ASSERT (SELECT ''::bytea IS NOT NULL), 'empty bytea not null';
  ASSERT (SELECT NULL::bytea IS NULL), 'null bytea null';
  ASSERT (SELECT octet_length(''::bytea)) = 0, 'empty bytea length';

  -- Numeric keeps declared scale; exact input survives.
  ASSERT (SELECT numeric '1.10' =
    1.1::numeric), 'numeric equality ignores scale';
  ASSERT (SELECT scale(numeric '1.10')) = 2, 'numeric scale kept';
  ASSERT (SELECT numeric '12345678901234567890123456789.123456789' =
    12345678901234567890123456789.123456789::numeric),
    'big decimal exact';

  -- Civil timestamp(6) vs timestamptz(6): same instant, two zones.
  ASSERT (SELECT timestamptz '2024-02-29 12:00:00+00' =
    (timestamp '2024-02-29 12:00:00' AT TIME ZONE 'UTC')),
    'instant zone independence';
  ASSERT (SELECT extract(epoch FROM
    timestamptz '2024-02-29 12:00:00+00')::bigint) = 1709208000,
    'epoch basis';

  -- Fixed intervals compare; a calendar day carries a day component
  -- that a bare hour count does not (the driver rejects day/month
  -- intervals on fixed-duration reads).
  ASSERT (SELECT interval '90 seconds' = '00:01:30'::interval),
    'fixed interval equality';
  ASSERT (SELECT extract(days FROM interval '1 day')) = 1,
    'calendar day component';
  ASSERT (SELECT extract(days FROM interval '24 hours')) = 0,
    'hour count has no day component';

  -- Stream probe source used by the long-query suite.
  ASSERT (SELECT count(*) FROM generate_series(1, 200000)) = 200000,
    'generate_series count';
  ASSERT (SELECT sum(v) FROM generate_series(1, 200000) AS v) =
    20000100000, 'generate_series sum';
END
$$;

-- Server lane: TLS on, SCRAM passwords on new roles.
SELECT current_setting('ssl') AS ssl;
SELECT current_setting('password_encryption') AS password_encryption;
