#!/bin/bash
# Z0 integration harness for blaise-sql-pgsql.
#
# Brings up an isolated PostgreSQL server per run (temporary cluster,
# private socket directory, free loopback TCP port), loads the SCRAM +
# TLS lane, applies fixture migrations and runs psql reference checks
# with ON_ERROR_STOP. Tears the server down on exit; logs survive.
#
# Usage:
#   PB="$PB" BLAISE="$BLAISE" PG_BINDIR="$(pg_config --bindir)" \
#     bash tests/integration/run_tests.sh
#
# Environment:
#   PB, BLAISE        pasbuild + blaise binaries (unit gate).
#   PG_BINDIR         directory with initdb/pg_ctl/psql (default: pg_config).
#   INITDB/PG_CTL/PSQL/OPENSSL  per-binary overrides.
#   PG_TEST_DSN       explicitly dedicated test DSN; when set, no local
#                     cluster is created and reference checks run against it.
#                     Only PSQL is required in this mode (a docker-psql
#                     wrapper works); the Blaise live lane additionally
#                     needs BLAISE_PGSQL_HOST/PORT/USER/PASSWORD/DB plus
#                     BLAISE_PGSQL_LIVE=1 in the caller environment.
#   SKIP_UNIT=1       skip the pasbuild unit gate (script validation only).
#   SKIP_BASIC=1      skip the Z1 live basic lane (consumer + live units).
#   SKIP_BATCH=1      skip the U5 live batch lane (batch Execute suites).
#   SKIP_Z2=1         skip the Z2 live transactions/concurrency lane.
#   SKIP_Z3=1         skip the Z3 final-acceptance lane (named-set/batch
#                     recovery suites + COPY combine + clean consumers).
#   BLAISE_SQL_SRC    blaise-sql checkout for the install lane
#                     (default: <driver>/../blaise-sql).
#   PB_TEST_ARGS      extra args for the live pasbuild test invocation
#                     (e.g. --no-incremental for gate evidence).
#   INTEG_LOGDIR      log directory override (default target/integration).
#   KEEP_WORK=1       keep the temp cluster dir for post-mortem (else rm).
#
# Exit status: 0 when the unit gate, bring-up, every reference check,
# the Z1 live basic lane (live-gated Blaise suites + clean consumer
# diffed against psql), the U5 live batch lane, the Z2
# transactions/concurrency lane (live TZ2Tests suite + clean consumers
# + psql observer checks) and the Z3 final-acceptance lane (live
# TZ3Tests + TCopyTests suites, the batches clean consumer diffed
# against static expected output with psql observer checks, and the
# bench consumer token checks) all pass.

set -eu

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
FIXTURES="$SCRIPT_DIR/fixtures"
LOGDIR="${INTEG_LOGDIR:-$PROJECT_ROOT/target/integration}"
RUNSTAMP="$(date +%Y%m%d-%H%M%S)-$$"
RUNLOG="$LOGDIR/run-$RUNSTAMP.log"
WORK="${TMPDIR:-/tmp}/blaise-pgsql-integ.$$-XXXXXX"
STARTED_SERVER=0

mkdir -p "$LOGDIR"
WORK="$(mktemp -d "$WORK")"
SOCKDIR="$WORK/socket"
DATADIR="$WORK/data"
CERTDIR="$WORK/certs"
mkdir -p "$SOCKDIR" "$DATADIR" "$CERTDIR"
chmod 700 "$SOCKDIR" "$DATADIR" "$CERTDIR"

TEST_ROLE="blaise_test"
TEST_DB="blaise_test"
TEST_PORT=""
TEST_HOST="127.0.0.1"
PGPASSWORD_FILE="$WORK/pw"
SERVERLOG="$WORK/pg.log"

log()  { echo "$@" | tee -a "$RUNLOG"; }
fail() { echo "FAIL: $@" | tee -a "$RUNLOG"; exit 1; }

cleanup() {
  code=$?
  # Never leak the password into the shell environment.
  unset PGPASSWORD || true
  if [ "$STARTED_SERVER" = 1 ]; then
    "$PG_CTL" -D "$DATADIR" -m fast stop >/dev/null 2>&1 || true
  fi
  if [ "${KEEP_WORK:-0}" = 1 ]; then
    echo "KEEP_WORK=1: cluster dir retained at $WORK" | tee -a "$RUNLOG"
  else
    rm -rf "$WORK"
  fi
  exit "$code"
}
trap cleanup EXIT INT TERM

# --- toolchain ---------------------------------------------------------
if [ -n "${PG_TEST_DSN:-}" ]; then
  # Dedicated DSN mode: no local cluster, so only a psql client is
  # needed (PG_TEST_DSN target must already enforce the SCRAM+TLS lane).
  if [ -z "${PSQL:-}" ]; then
    PSQL="$(command -v psql 2>/dev/null || true)"
  fi
  [ -n "${PSQL:-}" ] || fail "PSQL not set and psql not on PATH (dedicated DSN mode)"
  [ -x "$PSQL" ] || fail "psql not executable: $PSQL"
  OPENSSL="${OPENSSL:-openssl}"
  PSQL_VERSION="$("$PSQL" --version)"
  log "pg client   : $PSQL ($PSQL_VERSION) DSN mode"
else
  if [ -z "${PG_BINDIR:-}" ]; then
    PG_BINDIR="$(pg_config --bindir 2>/dev/null || true)"
  fi
  [ -n "${PG_BINDIR:-}" ] || fail "no PG_BINDIR and pg_config not on PATH"
  INITDB="${INITDB:-$PG_BINDIR/initdb}"
  PG_CTL="${PG_CTL:-$PG_BINDIR/pg_ctl}"
  PSQL="${PSQL:-$PG_BINDIR/psql}"
  OPENSSL="${OPENSSL:-openssl}"
  [ -x "$INITDB" ] || fail "initdb not executable: $INITDB"
  [ -x "$PG_CTL" ] || fail "pg_ctl not executable: $PG_CTL"
  [ -x "$PSQL" ] || fail "psql not executable: $PSQL"
  command -v "$OPENSSL" >/dev/null 2>&1 || fail "openssl required for TLS lane: $OPENSSL"

  PG_VERSION="$("$PG_BINDIR/pg_config" --version 2>/dev/null || echo unknown)"
  PSQL_VERSION="$("$PSQL" --version)"
  log "pg binaries : $PG_BINDIR ($PG_VERSION / $PSQL_VERSION)"
fi

# --- unit gate -----------------------------------------------------------
UNIT_STATE="SKIPPED"
if [ "${SKIP_UNIT:-0}" = 1 ]; then
  log "unit gate : SKIPPED (SKIP_UNIT=1)"
else
  [ -n "${PB:-}" ] || fail "PB (pasbuild) not set"
  [ -n "${BLAISE:-}" ] || fail "BLAISE (blaise compiler) not set"
  log "unit gate : $PB test --compiler $BLAISE"
  UNITLOG="$LOGDIR/unit-$RUNSTAMP.log"
  # The unit gate is always the no-live gate: a caller-exported
  # BLAISE_PGSQL_LIVE must not switch it to the live suites (those run
  # in the basic lane, scoped to the TLS-capable suites).
  # shellcheck disable=SC2086
  (cd "$PROJECT_ROOT" && env -u BLAISE_PGSQL_LIVE "$PB" test --compiler "$BLAISE" ${PB_TEST_ARGS:-}) >"$UNITLOG" 2>&1 \
    || { tail -30 "$UNITLOG" | tee -a "$RUNLOG"; fail "unit gate failed (see $UNITLOG)"; }
  log "unit gate : PASS"
  UNIT_STATE="PASS"
  grep -Ei "tests|passed|failed" "$UNITLOG" | tail -5 | tee -a "$RUNLOG" || true
fi

# --- port ----------------------------------------------------------------
free_port() {
  p=${1:-54321}
  while [ "$p" -le 54421 ]; do
    if command -v python3 >/dev/null 2>&1; then
      if python3 -c "import socket,sys; s=socket.socket(); s.settimeout(0.5); sys.exit(0 if s.connect_ex(('127.0.0.1',$p))==0 else 1)"; then
        p=$((p+1)); continue
      fi
    else
      if (echo > /dev/tcp/127.0.0.1/$p) 2>/dev/null; then
        p=$((p+1)); continue
      fi
    fi
    echo "$p"
    return 0
  done
  return 1
}

# --- dedicated DSN alternative -------------------------------------------
if [ -n "${PG_TEST_DSN:-}" ]; then
  log "mode      : dedicated DSN (no local cluster)"
  DSN="$PG_TEST_DSN"
else
  log "mode      : temporary cluster in $WORK"
  TEST_PORT="$(free_port 54321)" || fail "no free loopback TCP port"
  log "port      : $TEST_PORT"

  # Password lives in a 0600 file; only PGPASSWORD carries it to libpq.
  "$OPENSSL" rand -hex 16 > "$PGPASSWORD_FILE"
  chmod 600 "$PGPASSWORD_FILE"

  # Test CA + server certificate (CN/SAN localhost, 375-day validity).
  "$OPENSSL" req -x509 -newkey rsa:2048 -nodes \
    -keyout "$CERTDIR/ca.key" -out "$CERTDIR/ca.crt" \
    -days 375 -subj "/CN=blaise-pgsql-test-ca" >>"$RUNLOG" 2>&1
  "$OPENSSL" req -newkey rsa:2048 -nodes \
    -keyout "$CERTDIR/server.key" -out "$CERTDIR/server.csr" \
    -subj "/CN=localhost" >>"$RUNLOG" 2>&1
  printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n' > "$CERTDIR/san.ext"
  "$OPENSSL" x509 -req -in "$CERTDIR/server.csr" \
    -CA "$CERTDIR/ca.crt" -CAkey "$CERTDIR/ca.key" -CAcreateserial \
    -days 375 -extfile "$CERTDIR/san.ext" \
    -out "$CERTDIR/server.crt" >>"$RUNLOG" 2>&1
  chmod 600 "$CERTDIR/server.key" "$CERTDIR/ca.key"
  rm -f "$CERTDIR/server.csr"

  log "initdb    : scram-sha-256, UTF8"
  "$INITDB" -D "$DATADIR" -U postgres -E UTF8 \
    --auth=scram-sha-256 --pwfile="$PGPASSWORD_FILE" >>"$RUNLOG" 2>&1

  cat >> "$DATADIR/postgresql.conf" <<EOF
listen_addresses = 'localhost'
port = $TEST_PORT
unix_socket_directories = '$SOCKDIR'
ssl = on
ssl_ca_file = '$CERTDIR/ca.crt'
ssl_cert_file = '$CERTDIR/server.crt'
ssl_key_file = '$CERTDIR/server.key'
log_connections = on
EOF
  # SCRAM on every TCP path; socket peers may use trust for setup only.
  cat > "$DATADIR/pg_hba.conf" <<EOF
local all all trust
hostssl all all 127.0.0.1/32 scram-sha-256
hostssl all all ::1/128 scram-sha-256
host all all 127.0.0.1/32 reject
host all all ::1/128 reject
EOF

  log "start     : pg_ctl -w (log $SERVERLOG)"
  "$PG_CTL" -D "$DATADIR" -l "$SERVERLOG" -w start >>"$RUNLOG" 2>&1
  STARTED_SERVER=1

  export PGPASSWORD="$(cat "$PGPASSWORD_FILE")"
  SUPER_DSN="host=$TEST_HOST port=$TEST_PORT dbname=postgres user=postgres sslmode=prefer"

  log "setup     : role/database + settings evidence"
  # Password-bearing statements live in a 0600 file, never on argv or logs.
  {
    echo "DO \$\$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '$TEST_ROLE')"
    echo "THEN CREATE ROLE $TEST_ROLE LOGIN PASSWORD '$(cat "$PGPASSWORD_FILE")'; END IF; END \$\$;"
  } > "$WORK/setup_role.sql"
  chmod 600 "$WORK/setup_role.sql"
  "$PSQL" "$SUPER_DSN" -v ON_ERROR_STOP=1 -q -f "$WORK/setup_role.sql" >>"$RUNLOG" 2>&1
  rm -f "$WORK/setup_role.sql"
  "$PSQL" "$SUPER_DSN" -v ON_ERROR_STOP=1 -q -c \
    "CREATE DATABASE $TEST_DB OWNER $TEST_ROLE;" >>"$RUNLOG" 2>&1 || true
  "$PSQL" "$SUPER_DSN" -v ON_ERROR_STOP=1 -q \
    -c "SHOW server_version;" \
    -c "SHOW ssl;" \
    -c "SHOW password_encryption;" | tee -a "$RUNLOG"

  DSN="host=$TEST_HOST port=$TEST_PORT dbname=$TEST_DB user=$TEST_ROLE sslmode=verify-full sslrootcert=$CERTDIR/ca.crt"
fi

# --- reference SQL (psql, ON_ERROR_STOP) -----------------------------------
log "database  : $TEST_DB"
log "fixtures  : $FIXTURES/001_base.sql $FIXTURES/002_arrays.sql $FIXTURES/003_basic.sql $FIXTURES/003_batch.sql $FIXTURES/004_z2.sql"
export PGSSLMODE=verify-full
# Fixtures stream over stdin (not -f) so a caller-supplied PSQL that
# runs elsewhere (e.g. docker exec) can still read them.
# Z3 decision: 002_arrays.sql stays a standalone psql reference (no
# Blaise test reads its tables). It pins the server/catalog assumptions
# the codec and shape units share (array OIDs, 1-based subscripts,
# non-1 bounds); the binary wire itself is covered by the live batch
# suites, which assert the same facts through the driver (probe-truth
# catalog flags, golden Bind payloads). 003_batch.sql is applied
# because the U5 live suites write its batch_exec_* tables (reused by
# the Z3 lane), and 004_z2.sql because the Z2 lane writes its z2_probe
# table.
"$PSQL" "$DSN" -v ON_ERROR_STOP=1 -q <"$FIXTURES/001_base.sql" >>"$RUNLOG" 2>&1 \
  || fail "fixture migration failed"
"$PSQL" "$DSN" -v ON_ERROR_STOP=1 -q <"$FIXTURES/002_arrays.sql" >>"$RUNLOG" 2>&1 \
  || fail "array fixture failed"
"$PSQL" "$DSN" -v ON_ERROR_STOP=1 -q <"$FIXTURES/003_basic.sql" >>"$RUNLOG" 2>&1 \
  || fail "basic fixture failed"
"$PSQL" "$DSN" -v ON_ERROR_STOP=1 -q <"$FIXTURES/003_batch.sql" >>"$RUNLOG" 2>&1 \
  || fail "batch fixture failed"
"$PSQL" "$DSN" -v ON_ERROR_STOP=1 -q <"$FIXTURES/004_z2.sql" >>"$RUNLOG" 2>&1 \
  || fail "z2 fixture failed"

log "reference : version/ssl/session checks"
"$PSQL" "$DSN" -v ON_ERROR_STOP=1 -q \
  -c "SELECT version();" \
  -c "SHOW ssl;" \
  -c "SHOW password_encryption;" \
  -c "SELECT current_user, current_database();" | tee -a "$RUNLOG"
[ "$(printf '%s' "$("$PSQL" "$DSN" -v ON_ERROR_STOP=1 -qAt -c "SHOW ssl;")")" = "on" ] \
  || fail "TLS lane not active (SHOW ssl <> on)"
[ "$(printf '%s' "$("$PSQL" "$DSN" -v ON_ERROR_STOP=1 -qAt -c "SHOW password_encryption;")")" = "scram-sha-256" ] \
  || fail "password lane not SCRAM"

log "reference : smoke rows"
ROWS="$("$PSQL" "$DSN" -v ON_ERROR_STOP=1 -qAt -c "SELECT count(*) FROM z0_smoke;")"
[ "$ROWS" = "3" ] || fail "expected 3 smoke rows, got $ROWS"
log "smoke rows: $ROWS"

if [ -z "${PG_TEST_DSN:-}" ]; then
  log "reference : pg_hba SCRAM on TCP (superuser)"
  HBA="$("$PSQL" "$SUPER_DSN" -v ON_ERROR_STOP=1 -qAt -c \
    "SELECT string_agg(type || '/' || database || '/' || auth_method, ',' ORDER BY line_number) FROM pg_hba_file_rules WHERE address IS NOT NULL;")"
  log "pg_hba tcp : $HBA"
  case "$HBA" in
    *scram-sha-256*) log "pg_hba    : SCRAM on TCP confirmed" ;;
    *) fail "pg_hba does not offer SCRAM on TCP: $HBA" ;;
  esac
fi

# --- live environment (shared by the basic and z2 lanes) -------------------
# Cluster mode publishes the bring-up connection; dedicated-DSN mode
# requires a preset live environment from the caller.
if [ "${SKIP_BASIC:-0}" = 1 ] && [ "${SKIP_Z2:-0}" = 1 ]; then
  log "live env    : SKIPPED (no live lane)"
elif [ -z "${PG_TEST_DSN:-}" ]; then
  export BLAISE_PGSQL_HOST="$TEST_HOST"
  export BLAISE_PGSQL_PORT="$TEST_PORT"
  export BLAISE_PGSQL_USER="$TEST_ROLE"
  export BLAISE_PGSQL_PASSWORD="$(cat "$PGPASSWORD_FILE")"
  export BLAISE_PGSQL_DB="$TEST_DB"
  export BLAISE_PGSQL_LIVE=1
else
  [ -n "${BLAISE_PGSQL_LIVE:-}" ] \
    || fail "dedicated DSN mode needs BLAISE_PGSQL_LIVE=1 with BLAISE_PGSQL_HOST/PORT/USER/PASSWORD/DB preset"
fi

# --- Z1 basic lane ---------------------------------------------------------
# Live-gated Blaise suites: Pgsql.Test.Basic (the Z1 first consumer:
# SCRAM/TLS session, scalar binds, NULL/bytea, decimals/temporal/
# UUID/doc, catalog OIDs, the long stream, overload probes, direct +
# pool paths) plus the G9/G7 live companions, all of which connect with
# smPrefer and pass on the TLS-only lane. G10/G11 live suites connect
# with smDisable (and cancel cannot upgrade to TLS), so they need a
# plaintext-capable server and stay on their own docker-stock evidence;
# they are not run on this lane. The clean consumer in
# tests/integration/basic/ is diffed against independent psql output.
BASIC_STATE="SKIPPED"
CONSUMER_STATE="SKIPPED"
if [ "${SKIP_BASIC:-0}" = 1 ]; then
  log "basic lane  : SKIPPED (SKIP_BASIC=1)"
else
  [ -n "${PB:-}" ] || fail "PB (pasbuild) not set"
  [ -n "${BLAISE:-}" ] || fail "BLAISE (blaise compiler) not set"
  [ -n "${BLAISE_PGSQL_LIVE:-}" ] \
    || fail "basic lane needs the live environment (see live env above)"
  log "basic lane  : live Blaise suites (BLAISE_PGSQL_LIVE=1)"
  BASICLOG="$LOGDIR/basic-$RUNSTAMP.log"
  # pasbuild test does not forward runner args (it only appends
  # configured framework options), so compile through pasbuild and run
  # the TLS-capable suites in the built binary directly, debug and
  # release (each profile rebuilds target/TestRunner in place).
  for PB_PROFILE in debug release; do
    log "basic lane  : profile $PB_PROFILE"
    # shellcheck disable=SC2086
    (cd "$PROJECT_ROOT" && "$PB" test-compile -p "$PB_PROFILE" --compiler "$BLAISE" ${PB_TEST_ARGS:-}) >"$BASICLOG.$PB_PROFILE" 2>&1 \
      || { tail -30 "$BASICLOG.$PB_PROFILE" | tee -a "$RUNLOG"; fail "basic test-compile ($PB_PROFILE) failed"; }
    (cd "$PROJECT_ROOT/target" && ./TestRunner --suite TBasicTests,TSessionTests,TStartupTests --verbose) >>"$BASICLOG.$PB_PROFILE" 2>&1 \
      || { tail -30 "$BASICLOG.$PB_PROFILE" | tee -a "$RUNLOG"; fail "basic live suites ($PB_PROFILE) failed"; }
    grep -E "OK \(|FAIL" "$BASICLOG.$PB_PROFILE" | tail -3 | tee -a "$RUNLOG" || true
  done
  log "basic lane  : PASS (debug+release)"
  BASIC_STATE="PASS"

  log "consumer    : install core + driver, build clean consumer"
  BLAISE_SQL_SRC="${BLAISE_SQL_SRC:-$PROJECT_ROOT/../blaise-sql}"
  [ -d "$BLAISE_SQL_SRC" ] || fail "blaise-sql checkout not found: $BLAISE_SQL_SRC"
  (cd "$BLAISE_SQL_SRC" && "$PB" install --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
    || fail "blaise-sql install failed"
  (cd "$PROJECT_ROOT" && "$PB" install --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
    || fail "blaise-sql-pgsql install failed"
  BASIC_DIR="$SCRIPT_DIR/basic"
  (cd "$BASIC_DIR/consumer" && "$PB" compile --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
    || fail "clean consumer build failed"
  CONSUMER_BIN="$BASIC_DIR/consumer/target/z1consumer"
  [ -x "$CONSUMER_BIN" ] || fail "consumer binary missing: $CONSUMER_BIN"

  log "consumer    : psql expected vs consumer actual"
  "$PSQL" "$DSN" -v ON_ERROR_STOP=1 -qAt \
    -c "SELECT 'Z1 session user=' || current_user;" \
    -c "SELECT 'Z1 session db=' || current_database();" \
    -c "SELECT 'Z1 session version18=' || ((current_setting('server_version_num')::bigint / 10000)::bigint = 18);" \
    -c "SELECT 'Z1 session ssl=' || ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid();" \
    -c "SELECT 'Z1 scalar flag=' || true || ' num=' || (-42) || ' unum=' || 42 || ' fmatch=' || (1.5 = 1.5) || ' txt=z1-text hex=' || encode('\x0001faff'::bytea, 'hex') || ' bigun=' || numeric '10000000000000000000';" \
    -c "SELECT 'Z1 nulls nisnull=' || (NULL::int IS NULL) || ' elen=' || octet_length(''::bytea) || ' nilint_null=' || (NULL::int IS NULL) || ' lit0_null=' || (''::bytea IS NULL) || ' litnull_null=' || (NULL::bytea IS NULL);" \
    -c "SELECT 'Z1 rich date=' || date '2024-02-29' || ' time=' || time '09:30:05.123456' || ' epoch=' || (extract(epoch FROM timestamptz '2024-02-29 12:00:00+00'))::bigint || ' dsecs=' || (extract(epoch FROM interval '90 seconds'))::bigint || ' uuid=' || uuid '123e4567-e89b-12d3-a456-426614174000' || ' json_a=' || ((('{\"a\":1}'::jsonb)->>'a')) || ' xml_total=' || ((xpath('/order/total/text()', '<order id=\"7\"><total>19.99</total></order>'::xml))[1]::text) || ' big=' || numeric '12345678901234567890123456789.123456789' || ' scaled=' || numeric '1.10';" \
    -c "SELECT 'Z1 stream count=' || count(*) || ' sum=' || sum(v) FROM generate_series(1, 200000) AS v;" \
    -c "SELECT 'Z1 pool txt=pool-one-shot';" \
    -c "SELECT 'Z1 native one=' || 1;" \
    >"$WORK/expected.txt" 2>>"$RUNLOG" || fail "psql expected capture failed"
  "$CONSUMER_BIN" >"$WORK/actual.txt" 2>>"$RUNLOG" || fail "clean consumer run failed"
  # The consumer's trailing progress line has no psql mirror.
  grep -v '^Z1 done ' "$WORK/actual.txt" >"$WORK/actual_cmp.txt"
  if diff -u "$WORK/expected.txt" "$WORK/actual_cmp.txt" | tee -a "$RUNLOG"; then
    log "consumer    : PASS (psql diff clean)"
    CONSUMER_STATE="PASS"
  else
    cp "$WORK/expected.txt" "$LOGDIR/basic-expected-$RUNSTAMP.txt" || true
    cp "$WORK/actual.txt" "$LOGDIR/basic-actual-$RUNSTAMP.txt" || true
    fail "consumer output differs from psql expected"
  fi
fi

# --- U5 batch lane ---------------------------------------------------------
# Live-gated Blaise suites: Pgsql.Test.BatchExecute (U5 chunking/size/
# deadline policy, tx wiring, chunked ordinals, later-chunk failures,
# named-set FK recovery, benchmark) plus Pgsql.Test.BatchWrite (U3/U4/U6
# rewrites, which need the fixed catalog probe to take the driver path).
# All connect with smPrefer and pass on the TLS-only lane.
BATCH_STATE="SKIPPED"
if [ "${SKIP_BATCH:-0}" = 1 ]; then
  log "batch lane  : SKIPPED (SKIP_BATCH=1)"
elif [ "${SKIP_BASIC:-0}" = 1 ]; then
  log "batch lane  : SKIPPED (SKIP_BASIC=1 holds the live env too)"
else
  [ -n "${PB:-}" ] || fail "PB (pasbuild) not set"
  [ -n "${BLAISE:-}" ] || fail "BLAISE (blaise compiler) not set"
  if [ -z "${PG_TEST_DSN:-}" ]; then
    export BLAISE_PGSQL_HOST="$TEST_HOST"
    export BLAISE_PGSQL_PORT="$TEST_PORT"
    export BLAISE_PGSQL_USER="$TEST_ROLE"
    export BLAISE_PGSQL_PASSWORD="$(cat "$PGPASSWORD_FILE")"
    export BLAISE_PGSQL_DB="$TEST_DB"
    export BLAISE_PGSQL_LIVE=1
  else
    [ -n "${BLAISE_PGSQL_LIVE:-}" ] \
      || fail "dedicated DSN mode needs BLAISE_PGSQL_LIVE=1 with BLAISE_PGSQL_HOST/PORT/USER/PASSWORD/DB preset"
  fi
  log "batch lane  : live Blaise suites (BLAISE_PGSQL_LIVE=1)"
  BATCHLOG="$LOGDIR/batch-$RUNSTAMP.log"
  for PB_PROFILE in debug release; do
    log "batch lane  : profile $PB_PROFILE"
    # shellcheck disable=SC2086
    (cd "$PROJECT_ROOT" && "$PB" test-compile -p "$PB_PROFILE" --compiler "$BLAISE" ${PB_TEST_ARGS:-}) >"$BATCHLOG.$PB_PROFILE" 2>&1 \
      || { tail -30 "$BATCHLOG.$PB_PROFILE" | tee -a "$RUNLOG"; fail "batch test-compile ($PB_PROFILE) failed"; }
    (cd "$PROJECT_ROOT/target" && ./TestRunner --suite TBatchExecuteTests,TBatchWriteTests --verbose) >>"$BATCHLOG.$PB_PROFILE" 2>&1 \
      || { tail -30 "$BATCHLOG.$PB_PROFILE" | tee -a "$RUNLOG"; fail "batch live suites ($PB_PROFILE) failed"; }
    grep -E "OK \(|FAIL" "$BATCHLOG.$PB_PROFILE" | tail -3 | tee -a "$RUNLOG" || true
  done
  log "batch lane  : PASS (debug+release)"
  BATCH_STATE="PASS"
fi

# --- Z2 transactions/concurrency lane --------------------------------------
# Live-gated Blaise suite: Pgsql.Test.Z2 (scripted fault-injection
# peers run in the unit gate; the live half exercises transaction,
# savepoint, cancellation and reset through the public facade) plus
# the transactions/concurrency consumers, diffed against static
# expected output with independent psql observer checks. The scripted
# lost-acknowledgement peers are catalogued in
# tests/integration/fault-injection/peers.adoc.
Z2_STATE="SKIPPED"
Z2CONSUMER_STATE="SKIPPED"
if [ "${SKIP_Z2:-0}" = 1 ]; then
  log "z2 lane     : SKIPPED (SKIP_Z2=1)"
else
  [ -n "${PB:-}" ] || fail "PB (pasbuild) not set"
  [ -n "${BLAISE:-}" ] || fail "BLAISE (blaise compiler) not set"
  [ -n "${BLAISE_PGSQL_LIVE:-}" ] \
    || fail "z2 lane needs the live environment (see live env above)"
  log "z2 lane     : live Blaise suite TZ2Tests (BLAISE_PGSQL_LIVE=1)"
  Z2LOG="$LOGDIR/z2-$RUNSTAMP.log"
  # shellcheck disable=SC2086
  for PB_PROFILE in debug release; do
    log "z2 lane     : profile $PB_PROFILE"
    (cd "$PROJECT_ROOT" && "$PB" test-compile -p "$PB_PROFILE" --compiler "$BLAISE" ${PB_TEST_ARGS:-}) >"$Z2LOG.$PB_PROFILE" 2>&1 \
      || { tail -30 "$Z2LOG.$PB_PROFILE" | tee -a "$RUNLOG"; fail "z2 test-compile ($PB_PROFILE) failed"; }
    (cd "$PROJECT_ROOT/target" && ./TestRunner --suite TZ2Tests --verbose) >>"$Z2LOG.$PB_PROFILE" 2>&1 \
      || { tail -30 "$Z2LOG.$PB_PROFILE" | tee -a "$RUNLOG"; fail "z2 live suite ($PB_PROFILE) failed"; }
    grep -E "OK \(|FAIL" "$Z2LOG.$PB_PROFILE" | tail -3 | tee -a "$RUNLOG" || true
  done
  log "z2 lane     : PASS (debug+release)"
  Z2_STATE="PASS"

  log "z2 consumer : install core + driver, build clean consumers"
  BLAISE_SQL_SRC="${BLAISE_SQL_SRC:-$PROJECT_ROOT/../blaise-sql}"
  [ -d "$BLAISE_SQL_SRC" ] || fail "blaise-sql checkout not found: $BLAISE_SQL_SRC"
  (cd "$BLAISE_SQL_SRC" && "$PB" install --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
    || fail "blaise-sql install failed (z2 lane)"
  (cd "$PROJECT_ROOT" && "$PB" install --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
    || fail "blaise-sql-pgsql install failed (z2 lane)"
  Z2TX_DIR="$SCRIPT_DIR/transactions"
  Z2CONC_DIR="$SCRIPT_DIR/concurrency"
  (cd "$Z2TX_DIR/consumer" && "$PB" compile --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
    || fail "z2tx consumer build failed"
  (cd "$Z2CONC_DIR/consumer" && "$PB" compile --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
    || fail "z2conc consumer build failed"
  Z2TX_BIN="$Z2TX_DIR/consumer/target/z2tx"
  Z2CONC_BIN="$Z2CONC_DIR/consumer/target/z2conc"
  [ -x "$Z2TX_BIN" ] || fail "z2tx binary missing: $Z2TX_BIN"
  [ -x "$Z2CONC_BIN" ] || fail "z2conc binary missing: $Z2CONC_BIN"

  log "z2 consumer : tx matrix vs static expected"
  printf '%s\n' \
    'Z2 tx committed_visible=1' \
    'Z2 tx rolledback_invisible=1' \
    'Z2 tx joined_outcome=scoCallerOwned caller_visible=2' \
    'Z2 tx savepoint_ids=1,3' >"$WORK/z2tx_expected.txt"
  "$Z2TX_BIN" >"$WORK/z2tx_actual.txt" 2>>"$RUNLOG" || fail "z2tx consumer run failed"
  # The consumer's trailing progress line has no static mirror.
  grep -v '^Z2 tx done ' "$WORK/z2tx_actual.txt" >"$WORK/z2tx_cmp.txt"
  if diff -u "$WORK/z2tx_expected.txt" "$WORK/z2tx_cmp.txt" | tee -a "$RUNLOG"; then
    log "z2 consumer : tx PASS (static expected clean)"
  else
    cp "$WORK/z2tx_expected.txt" "$LOGDIR/z2tx-expected-$RUNSTAMP.txt" || true
    cp "$WORK/z2tx_actual.txt" "$LOGDIR/z2tx-actual-$RUNSTAMP.txt" || true
    fail "z2tx consumer output differs from expected"
  fi
  log "z2 observer : independent psql check of final tx state"
  TXCOUNT="$("$PSQL" "$DSN" -v ON_ERROR_STOP=1 -qAt -c "SELECT count(*) FROM z2_probe;")"
  [ "$TXCOUNT" = "2" ] || fail "observer: expected 2 z2_probe rows, got $TXCOUNT"
  TXIDS="$("$PSQL" "$DSN" -v ON_ERROR_STOP=1 -qAt -c "SELECT string_agg(id::text, ',' ORDER BY id) FROM z2_probe;")"
  [ "$TXIDS" = "1,3" ] || fail "observer: expected ids 1,3, got $TXIDS"

  log "z2 consumer : concurrency proofs vs static expected"
  printf '%s\n' \
    'Z2 conc reuse=true' \
    'Z2 conc reset_clean=true' \
    'Z2 conc waiter_timeout=true waiters=0 active=1' \
    'Z2 conc cancel_sqlstate=57014' \
    'Z2 conc cancel_reuse=true' \
    'Z2 conc abandon_fresh=true' >"$WORK/z2conc_expected.txt"
  "$Z2CONC_BIN" >"$WORK/z2conc_actual.txt" 2>>"$RUNLOG" || fail "z2conc consumer run failed"
  grep -v '^Z2 conc done ' "$WORK/z2conc_actual.txt" >"$WORK/z2conc_cmp.txt"
  if diff -u "$WORK/z2conc_expected.txt" "$WORK/z2conc_cmp.txt" | tee -a "$RUNLOG"; then
    log "z2 consumer : concurrency PASS (static expected clean)"
    Z2CONSUMER_STATE="PASS"
  else
    cp "$WORK/z2conc_expected.txt" "$LOGDIR/z2conc-expected-$RUNSTAMP.txt" || true
    cp "$WORK/z2conc_actual.txt" "$LOGDIR/z2conc-actual-$RUNSTAMP.txt" || true
    fail "z2conc consumer output differs from expected"
  fi
fi

# --- Z3 final-acceptance lane ------------------------------------------------
# Live-gated Blaise suites: Pgsql.Test.Z3 (a multi-statement NAMED
# command set whose batched entry fails and recovers at its named
# savepoint while the caller commits) plus Pgsql.Test.Copy (the G12
# guarded COPY combine: two-chunk commit runs on this same lane).
# The batches clean consumer replays the headline through the public
# entry points and is diffed against static expected output with
# independent psql observer checks; the bench consumer prints
# versions and measured timings (tokens required, values vary).
Z3_STATE="SKIPPED"
Z3CONSUMER_STATE="SKIPPED"
BENCH_STATE="SKIPPED"
if [ "${SKIP_Z3:-0}" = 1 ]; then
  log "z3 lane     : SKIPPED (SKIP_Z3=1)"
elif [ "${SKIP_BASIC:-0}" = 1 ]; then
  log "z3 lane     : SKIPPED (SKIP_BASIC=1 holds the live env too)"
else
  [ -n "${PB:-}" ] || fail "PB (pasbuild) not set"
  [ -n "${BLAISE:-}" ] || fail "BLAISE (blaise compiler) not set"
  [ -n "${BLAISE_PGSQL_LIVE:-}" ] \
    || fail "z3 lane needs the live environment (see live env above)"
  log "z3 lane     : live Blaise suites TZ3Tests,TCopyTests (BLAISE_PGSQL_LIVE=1)"
  Z3LOG="$LOGDIR/z3-$RUNSTAMP.log"
  # shellcheck disable=SC2086
  for PB_PROFILE in debug release; do
    log "z3 lane     : profile $PB_PROFILE"
    (cd "$PROJECT_ROOT" && "$PB" test-compile -p "$PB_PROFILE" --compiler "$BLAISE" ${PB_TEST_ARGS:-}) >"$Z3LOG.$PB_PROFILE" 2>&1 \
      || { tail -30 "$Z3LOG.$PB_PROFILE" | tee -a "$RUNLOG"; fail "z3 test-compile ($PB_PROFILE) failed"; }
    (cd "$PROJECT_ROOT/target" && ./TestRunner --suite TZ3Tests,TCopyTests --verbose) >>"$Z3LOG.$PB_PROFILE" 2>&1 \
      || { tail -30 "$Z3LOG.$PB_PROFILE" | tee -a "$RUNLOG"; fail "z3 live suites ($PB_PROFILE) failed"; }
    grep -E "OK \(|FAIL" "$Z3LOG.$PB_PROFILE" | tail -3 | tee -a "$RUNLOG" || true
  done
  log "z3 lane     : PASS (debug+release)"
  Z3_STATE="PASS"

  log "z3 consumer : install core + driver, build clean consumers"
  BLAISE_SQL_SRC="${BLAISE_SQL_SRC:-$PROJECT_ROOT/../blaise-sql}"
  [ -d "$BLAISE_SQL_SRC" ] || fail "blaise-sql checkout not found: $BLAISE_SQL_SRC"
  (cd "$BLAISE_SQL_SRC" && "$PB" install --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
    || fail "blaise-sql install failed (z3 lane)"
  (cd "$PROJECT_ROOT" && "$PB" install --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
    || fail "blaise-sql-pgsql install failed (z3 lane)"
  Z3BATCH_DIR="$SCRIPT_DIR/batches"
  Z3BENCH_DIR="$SCRIPT_DIR/../bench"
  (cd "$Z3BATCH_DIR/consumer" && "$PB" compile --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
    || fail "z3batches consumer build failed"
  (cd "$Z3BENCH_DIR/consumer" && "$PB" compile --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
    || fail "z3bench consumer build failed"
  Z3BATCH_BIN="$Z3BATCH_DIR/consumer/target/z3batches"
  Z3BENCH_BIN="$Z3BENCH_DIR/consumer/target/z3bench"
  [ -x "$Z3BATCH_BIN" ] || fail "z3batches binary missing: $Z3BATCH_BIN"
  [ -x "$Z3BENCH_BIN" ] || fail "z3bench binary missing: $Z3BENCH_BIN"

  log "z3 consumer : batch matrix vs static expected"
  printf '%s\n' \
    'Z3 versions pg18=true ssl=true scram=true' \
    'Z3 tx committed_visible=1' \
    'Z3 tx rolledback_invisible=0' \
    'Z3 set failed_once=true sqlstate=23503 outcome=scoCallerOwned caller_active=true survivors=9001,9004' \
    'Z3 copy rows=50 observed=50' >"$WORK/z3_expected.txt"
  "$Z3BATCH_BIN" >"$WORK/z3_actual.txt" 2>>"$RUNLOG" || fail "z3batches consumer run failed"
  grep -v '^Z3 done ' "$WORK/z3_actual.txt" >"$WORK/z3_cmp.txt"
  if diff -u "$WORK/z3_expected.txt" "$WORK/z3_cmp.txt" | tee -a "$RUNLOG"; then
    log "z3 consumer : batches PASS (static expected clean)"
  else
    cp "$WORK/z3_expected.txt" "$LOGDIR/z3-expected-$RUNSTAMP.txt" || true
    cp "$WORK/z3_actual.txt" "$LOGDIR/z3-actual-$RUNSTAMP.txt" || true
    fail "z3batches consumer output differs from expected"
  fi
  log "z3 observer : independent psql check of set recovery + copy"
  SURVIVORS="$("$PSQL" "$DSN" -v ON_ERROR_STOP=1 -qAt -c "SELECT string_agg(id::text, ',' ORDER BY id) FROM batch_exec_orders WHERE id >= 9000 AND id < 9500;")"
  [ "$SURVIVORS" = "9001,9004" ] || fail "observer: expected survivors 9001,9004, got $SURVIVORS"
  PARENTS="$("$PSQL" "$DSN" -v ON_ERROR_STOP=1 -qAt -c "SELECT count(*) FROM batch_exec_parents;")"
  [ "$PARENTS" = "50" ] || fail "observer: expected 50 parents, got $PARENTS"
  CHILDREN="$("$PSQL" "$DSN" -v ON_ERROR_STOP=1 -qAt -c "SELECT count(*) FROM batch_exec_children;")"
  [ "$CHILDREN" = "1" ] || fail "observer: expected 1 child, got $CHILDREN"
  COPYROWS="$("$PSQL" "$DSN" -v ON_ERROR_STOP=1 -qAt -c "SELECT count(*) FROM batch_exec_orders WHERE id >= 9500 AND id < 9700;")"
  [ "$COPYROWS" = "50" ] || fail "observer: expected 50 copy rows, got $COPYROWS"
  log "z3 observer : survivors=$SURVIVORS parents=$PARENTS children=$CHILDREN copy=$COPYROWS"
  Z3CONSUMER_STATE="PASS"

  log "z3 bench   : versions + measured timings (tokens required)"
  "$Z3BENCH_BIN" >"$WORK/z3bench_actual.txt" 2>>"$RUNLOG" || fail "z3bench consumer run failed"
  tee -a "$RUNLOG" <"$WORK/z3bench_actual.txt"
  grep -q '^Z3 bench pg18=true ssl=true$' "$WORK/z3bench_actual.txt" \
    || fail "bench: versions token missing"
  grep -q '^Z3 bench rows=600 batch_ms=[0-9][0-9]* scalar_ms=[0-9][0-9]*$' "$WORK/z3bench_actual.txt" \
    || fail "bench: insert comparison token missing"
  grep -q '^Z3 bench wide_cols=51 read_ok=true$' "$WORK/z3bench_actual.txt" \
    || fail "bench: wide-row token missing"
  grep -q '^Z3 bench scan_rows=1000000 scan_ms=[0-9][0-9]*$' "$WORK/z3bench_actual.txt" \
    || fail "bench: scan token missing"
  grep -q '^Z3 bench copy_rows=2000 copy_ms=[0-9][0-9]*$' "$WORK/z3bench_actual.txt" \
    || fail "bench: copy token missing"
  log "z3 bench   : PASS"
  BENCH_STATE="PASS"
fi

# Never leak the test password or the Blaise live password into later output.
unset BLAISE_PGSQL_PASSWORD || true
unset PGPASSWORD || true

if [ -n "${PG_TEST_DSN:-}" ]; then
  BRINGUP="dsn"
else
  BRINGUP="cluster"
fi
log "summary   : unit=$UNIT_STATE bringup=$BRINGUP reference=PASS basic=$BASIC_STATE consumer=$CONSUMER_STATE batch=$BATCH_STATE z2=$Z2_STATE z2consumer=$Z2CONSUMER_STATE z3=$Z3_STATE z3consumer=$Z3CONSUMER_STATE bench=$BENCH_STATE db=$TEST_DB"
[ -n "${PG_TEST_DSN:-}" ] || cp "$SERVERLOG" "$LOGDIR/server-$RUNSTAMP.log" || true
log "logs      : $RUNLOG"
