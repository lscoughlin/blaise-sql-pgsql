-- U1/U2 live PostgreSQL assertions for blaise-sql-pgsql.
--
-- Independent SQL checks of the semantic assumptions baked into
-- Pgsql.Codecs.Arrays and Pgsql.Batch.Shape, run with psql
-- ON_ERROR_STOP against PostgreSQL 18. ASSERT raises on any failure.
-- No customer data: fixed OIDs, fixed literals, temp tables only.

DO $$
DECLARE
  v_int8  bigint[];
  v_text  text[];
  v_empty bigint[];
BEGIN
  -- Array OID catalog mapping used by the codec (element <-> array).
  ASSERT (SELECT oid FROM pg_type WHERE typname = '_int8') = 1016,
    'int8[] OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = '_text') = 1009,
    'text[] OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = '_uuid') = 2951,
    'uuid[] OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = '_numeric') = 1231,
    'numeric[] OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = '_int2') = 1005,
    'int2[] OID';
  ASSERT (SELECT oid FROM pg_type WHERE typname = '_int4') = 1007,
    'int4[] OID';

  -- Blaise element 0 is SQL subscript 1 (1-based subscripts).
  v_int8 := ARRAY[10, 20, 30];
  ASSERT v_int8[1] = 10, 'subscript 1 is first element';
  ASSERT v_int8[3] = 30, 'subscript 3 is third element';
  ASSERT cardinality(v_int8) = 3, 'cardinality';
  ASSERT array_dims(v_int8) = '[1:3]', 'array_dims 1-based';

  -- Non-1 lower bound preserved on the wire.
  v_int8 := '[5:6]={7,8}'::bigint[];
  ASSERT array_dims(v_int8) = '[5:6]', 'non-1 bounds kept';
  ASSERT v_int8[5] = 7, 'lower-bound subscript reads first element';

  -- NULL array vs empty array are distinct.
  v_int8 := NULL;
  ASSERT v_int8 IS NULL, 'NULL array IS NULL';
  v_empty := '{}'::bigint[];
  ASSERT v_empty IS NOT NULL, 'empty array IS NOT NULL';
  ASSERT cardinality(v_empty) = 0, 'empty cardinality is 0';
  ASSERT array_length(v_empty, 1) IS NULL, 'empty length is NULL';

  -- NULL elements vs a literal 'NULL' text element.
  v_text := ARRAY['a,b', 'c"d', 'NULL', NULL];
  ASSERT v_text[3] = 'NULL', 'literal NULL text is live';
  ASSERT v_text[4] IS NULL, 'real NULL element';
  ASSERT cardinality(v_text) = 4, 'text cardinality';

  -- unnest order matches row-major codec order, WITH ORDINALITY 1-based.
  ASSERT (SELECT count(*) FROM unnest(ARRAY[1,2,3]::bigint[])) = 3,
    'unnest count';
  ASSERT (SELECT min(ord) FROM
    unnest(ARRAY[9,8]::bigint[]) WITH ORDINALITY AS u(v, ord)) = 1,
    'ordinal starts at 1';

  -- ANY over a typed array slot (the AddBatch-independent bind path).
  CREATE TEMP TABLE u1_orders (id bigint PRIMARY KEY, total numeric);
  INSERT INTO u1_orders VALUES (1, 1.50), (2, NULL), (3, 2.00);
  ASSERT (SELECT count(*) FROM u1_orders
    WHERE id = ANY (ARRAY[1,3]::bigint[])) = 2, 'ANY bigint[]';
  ASSERT (SELECT total FROM u1_orders WHERE id = 1) = 1.50,
    'numeric scale kept';
  ASSERT (SELECT total FROM u1_orders WHERE id = 2) IS NULL,
    'NULL total kept';
  DROP TABLE u1_orders;
END
$$;
