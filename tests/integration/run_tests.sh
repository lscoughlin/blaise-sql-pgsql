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
#   SKIP_UNIT=1       skip the pasbuild unit gate (script validation only).
#   INTEG_LOGDIR      log directory override (default target/integration).
#   KEEP_WORK=1       keep the temp cluster dir for post-mortem (else rm).
#
# Exit status: 0 when the unit gate, bring-up and every reference check
# pass. Driver suites (G9+) report PENDING until they land; PENDING is not
# a live pass and never prints PASS.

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

# --- unit gate -----------------------------------------------------------
UNIT_STATE="SKIPPED"
if [ "${SKIP_UNIT:-0}" = 1 ]; then
  log "unit gate : SKIPPED (SKIP_UNIT=1)"
else
  [ -n "${PB:-}" ] || fail "PB (pasbuild) not set"
  [ -n "${BLAISE:-}" ] || fail "BLAISE (blaise compiler) not set"
  log "unit gate : $PB test --compiler $BLAISE"
  UNITLOG="$LOGDIR/unit-$RUNSTAMP.log"
  (cd "$PROJECT_ROOT" && "$PB" test --compiler "$BLAISE") >"$UNITLOG" 2>&1 \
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
log "fixtures  : $FIXTURES/001_base.sql"
export PGSSLMODE=verify-full
"$PSQL" "$DSN" -v ON_ERROR_STOP=1 -q -f "$FIXTURES/001_base.sql" >>"$RUNLOG" 2>&1 \
  || fail "fixture migration failed"

log "reference : version/ssl/session checks"
"$PSQL" "$DSN" -v ON_ERROR_STOP=1 -q \
  -c "SELECT version();" \
  -c "SHOW ssl;" \
  -c "SELECT current_user, current_database();" | tee -a "$RUNLOG"
[ "$(printf '%s' "$("$PSQL" "$DSN" -v ON_ERROR_STOP=1 -qAt -c "SHOW ssl;")")" = "on" ] \
  || fail "TLS lane not active (SHOW ssl <> on)"

log "reference : smoke rows"
ROWS="$("$PSQL" "$DSN" -v ON_ERROR_STOP=1 -qAt -c "SELECT count(*) FROM z0_smoke;")"
[ "$ROWS" = "3" ] || fail "expected 3 smoke rows, got $ROWS"
log "smoke rows: $ROWS"

# --- driver suites (G9+) ---------------------------------------------------
# No linked driver session exists yet (G7/G9 unlanded), so there is no
# executable driver suite to run. PENDING is recorded explicitly and is
# never a live pass.
log "driver suites: PENDING (G9 session/cursor unlanded)"

log "summary   : unit=$UNIT_STATE cluster=PASS reference=PASS driver=PENDING db=$TEST_DB"
[ -n "${PG_TEST_DSN:-}" ] || cp "$SERVERLOG" "$LOGDIR/server-$RUNSTAMP.log" || true
log "logs      : $RUNLOG"
