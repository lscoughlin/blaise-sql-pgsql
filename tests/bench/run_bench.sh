#!/bin/bash
# Z3-BENCH bench gate for blaise-sql-pgsql.
#
# Deterministic bench application over the installed packages plus the
# 1-Execute-per-chunk vs N-scalar evidence on the final revision pair:
#
#   1. pasbuild install of blaise-sql, then blaise-sql-pgsql
#      (PasBuild source/compiled-artifact rules: the consumer below
#      resolves both libraries from the install, never from source).
#   2. Build the clean consumer in tests/bench/deterministic/consumer
#      (relocated by the Z3+Z3-BENCH merge; tests/bench/consumer holds
#      the Z3 capability consumer wired into run_tests.sh).
#   3. Run it: one 600-entry PrepareBatch/AddBatch/Exec (one B.Exec
#      call; the driver chunks at most 512 entries per binary-array
#      Execute, so 600 entries take exactly 2 chunk-Executes) against
#      600 scalar Conn.Exec calls on the same server/table.
#   4. Diff the deterministic Z3 lines; record the timing line.
#   5. Independent psql observer: count(*), sum(total), min/max id.
#
# Live database: preset like the run_tests.sh dedicated-DSN mode
# (BLAISE_PGSQL_HOST/PORT/USER/PASSWORD/DB plus BLAISE_PGSQL_LIVE=1
# and PSQL pointing at a psql client), or let this script start a
# stock docker postgres:18 container (needs docker on PATH).
#
# Usage:
#   PB="$PB" BLAISE="$BLAISE" bash tests/bench/run_bench.sh
#
# Environment:
#   PB, BLAISE            pasbuild + blaise binaries (required).
#   BLAISE_SQL_SRC        blaise-sql checkout (default:
#                         <driver>/../blaise-sql).
#   BLAISE_PGSQL_*        preset live server (skips docker bring-up).
#   PSQL                  psql client for the observer checks when the
#                         live server is preset (default: psql on PATH).
#   BENCH_PORT            docker host port (default 55436).
#   BENCH_LOGDIR          log directory (default target/bench).
#   KEEP_WORK=1           keep the docker container for post-mortem.
#
# Exit status: 0 when install, build, consumer run, deterministic
# diff and observer checks all pass.

set -eu

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
CONSUMER_DIR="$SCRIPT_DIR/deterministic/consumer"
LOGDIR="${BENCH_LOGDIR:-$PROJECT_ROOT/target/bench}"
RUNSTAMP="$(date +%Y%m%d-%H%M%S)-$$"
RUNLOG="$LOGDIR/run-$RUNSTAMP.log"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/blaise-z3bench-XXXXXX")"

mkdir -p "$LOGDIR"

log()  { echo "$@" | tee -a "$RUNLOG"; }
fail() { echo "FAIL: $@" | tee -a "$RUNLOG"; exit 1; }

STARTED_CONTAINER=0
CONTAINER_NAME="z3benchpg-$RUNSTAMP"

cleanup() {
  code=$?
  unset BLAISE_PGSQL_PASSWORD || true
  if [ "$STARTED_CONTAINER" = 1 ]; then
    if [ "${KEEP_WORK:-0}" = 1 ]; then
      echo "KEEP_WORK=1: container retained: $CONTAINER_NAME" | tee -a "$RUNLOG"
    else
      docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
    fi
  fi
  rm -rf "$WORK"
  exit "$code"
}
trap cleanup EXIT INT TERM

[ -n "${PB:-}" ] || fail "PB (pasbuild) not set"
[ -n "${BLAISE:-}" ] || fail "BLAISE (blaise compiler) not set"
BLAISE_SQL_SRC="${BLAISE_SQL_SRC:-$PROJECT_ROOT/../blaise-sql}"
[ -d "$BLAISE_SQL_SRC" ] || fail "blaise-sql checkout not found: $BLAISE_SQL_SRC"

# --- live database -------------------------------------------------------
if [ -n "${BLAISE_PGSQL_LIVE:-}" ]; then
  log "mode      : preset live server"
  [ -n "${BLAISE_PGSQL_HOST:-}" ] || fail "BLAISE_PGSQL_HOST not set"
  [ -n "${BLAISE_PGSQL_PORT:-}" ] || fail "BLAISE_PGSQL_PORT not set"
  [ -n "${BLAISE_PGSQL_USER:-}" ] || fail "BLAISE_PGSQL_USER not set"
  [ -n "${BLAISE_PGSQL_PASSWORD:-}" ] || fail "BLAISE_PGSQL_PASSWORD not set"
  [ -n "${BLAISE_PGSQL_DB:-}" ] || fail "BLAISE_PGSQL_DB not set"
  PSQL="${PSQL:-$(command -v psql 2>/dev/null || true)}"
  [ -n "$PSQL" ] || fail "PSQL not set and psql not on PATH (preset mode)"
  DSN_USER="$BLAISE_PGSQL_USER"
  export PGPASSWORD="$BLAISE_PGSQL_PASSWORD"
  OBSERVE=(env PGPASSWORD="$BLAISE_PGSQL_PASSWORD" "$PSQL" -h "$BLAISE_PGSQL_HOST" \
    -p "$BLAISE_PGSQL_PORT" -U "$BLAISE_PGSQL_USER" -d "$BLAISE_PGSQL_DB" \
    -v ON_ERROR_STOP=1 -qAt)
else
  command -v docker >/dev/null 2>&1 || fail "no preset live server and docker not on PATH"
  BENCH_PORT="${BENCH_PORT:-55436}"
  TEST_ROLE="blaise_test"
  TEST_DB="blaise_test"
  TEST_PW="$(openssl rand -hex 16 2>/dev/null || date +%s%N)"
  echo "$TEST_PW" > "$WORK/pw"
  chmod 600 "$WORK/pw"
  log "mode      : docker postgres:18 ($CONTAINER_NAME, port $BENCH_PORT)"
  docker run -d --name "$CONTAINER_NAME" \
    -e POSTGRES_PASSWORD="$TEST_PW" \
    -p "127.0.0.1:$BENCH_PORT:5432" \
    postgres:18 >/dev/null || fail "docker run postgres:18 failed"
  STARTED_CONTAINER=1
  READY=""
  for _ in $(seq 1 60); do
    if docker exec -e PGPASSWORD="$TEST_PW" "$CONTAINER_NAME" \
      pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; then
      READY=1
      break
    fi
    sleep 1
  done
  [ -n "$READY" ] || fail "postgres container never became ready"
  SUPER=(docker exec -i -e PGPASSWORD="$TEST_PW" "$CONTAINER_NAME" \
    psql -h 127.0.0.1 -U postgres -d postgres -v ON_ERROR_STOP=1 -q)
  printf "CREATE ROLE %s LOGIN PASSWORD '%s';\n" "$TEST_ROLE" "$TEST_PW" \
    | "${SUPER[@]}" >>"$RUNLOG" 2>&1 || fail "role create failed"
  "${SUPER[@]}" -c "CREATE DATABASE $TEST_DB OWNER $TEST_ROLE;" \
    >>"$RUNLOG" 2>&1 || fail "database create failed"
  export BLAISE_PGSQL_HOST="127.0.0.1"
  export BLAISE_PGSQL_PORT="$BENCH_PORT"
  export BLAISE_PGSQL_USER="$TEST_ROLE"
  export BLAISE_PGSQL_PASSWORD="$TEST_PW"
  export BLAISE_PGSQL_DB="$TEST_DB"
  export BLAISE_PGSQL_LIVE=1
  DSN_USER="$TEST_ROLE"
  OBSERVE=(docker exec -i -e PGPASSWORD="$TEST_PW" "$CONTAINER_NAME" \
    psql -h 127.0.0.1 -U "$TEST_ROLE" -d "$TEST_DB" \
    -v ON_ERROR_STOP=1 -qAt)
fi

log "versions  : $($PB --version 2>&1 | head -1)"
log "versions  : $("$BLAISE" 2>/dev/null | head -1)"
log "versions  : $("${OBSERVE[@]}" -c "SELECT version();" 2>/dev/null | head -1)"
log "database  : $BLAISE_PGSQL_DB as $DSN_USER @ $BLAISE_PGSQL_HOST:$BLAISE_PGSQL_PORT"

# --- install lane (source/compiled-artifact rules) -------------------------
log "install   : blaise-sql from $BLAISE_SQL_SRC"
(cd "$BLAISE_SQL_SRC" && "$PB" install --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
  || fail "blaise-sql install failed"
log "install   : blaise-sql-pgsql from $PROJECT_ROOT"
(cd "$PROJECT_ROOT" && "$PB" install --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
  || fail "blaise-sql-pgsql install failed"
log "install   : PASS"

# --- build + run the deterministic clean application ----------------------
log "consumer  : build z3bench"
(cd "$CONSUMER_DIR" && "$PB" compile --compiler "$BLAISE") >>"$RUNLOG" 2>&1 \
  || fail "z3bench build failed"
CONSUMER_BIN="$CONSUMER_DIR/target/z3bench"
[ -x "$CONSUMER_BIN" ] || fail "bench binary missing: $CONSUMER_BIN"

log "consumer  : run z3bench"
"$CONSUMER_BIN" >"$WORK/actual.txt" 2>>"$RUNLOG" || fail "z3bench run failed"

printf '%s\n' \
  'Z3 bench entries=600' \
  'Z3 bench batch exec_calls=1 batch results=600' \
  'Z3 bench batch rows=600 sum=179700' \
  'Z3 bench scalar exec_calls=600 scalar affected=600' \
  'Z3 bench scalar rows=600 sum=179700' \
  >"$WORK/expected.txt"
grep -v '^Z3 bench batch_ms=' "$WORK/actual.txt" | grep -v '^Z3 done ' \
  >"$WORK/actual_cmp.txt"
if diff -u "$WORK/expected.txt" "$WORK/actual_cmp.txt" | tee -a "$RUNLOG"; then
  log "consumer  : PASS (deterministic lines match)"
else
  cp "$WORK/expected.txt" "$LOGDIR/bench-expected-$RUNSTAMP.txt" || true
  cp "$WORK/actual.txt" "$LOGDIR/bench-actual-$RUNSTAMP.txt" || true
  fail "z3bench output differs from expected"
fi
TIMING="$(grep '^Z3 bench batch_ms=' "$WORK/actual.txt" || true)"
[ -n "$TIMING" ] || fail "timing line missing"
log "timing    : $TIMING"

# --- independent psql observer --------------------------------------------
log "observer  : independent psql check of final table state"
OBS_COUNT="$("${OBSERVE[@]}" -c "SELECT count(*) FROM z3bench_orders;")"
OBS_SUM="$("${OBSERVE[@]}" -c "SELECT sum(total) FROM z3bench_orders;")"
OBS_MINMAX="$("${OBSERVE[@]}" -c "SELECT min(id), max(id) FROM z3bench_orders;")"
log "observer  : count=$OBS_COUNT sum=$OBS_SUM minmax=$OBS_MINMAX"
[ "$OBS_COUNT" = "600" ] || fail "observer: expected 600 rows, got $OBS_COUNT"
[ "$OBS_SUM" = "179700" ] || fail "observer: expected sum 179700, got $OBS_SUM"
[ "$OBS_MINMAX" = "2000|2599" ] || fail "observer: expected ids 2000|2599, got $OBS_MINMAX"
log "observer  : PASS"

# --- cleanup -----------------------------------------------------------------
"${OBSERVE[@]}" -c "DELETE FROM z3bench_orders;" >>"$RUNLOG" 2>&1 \
  || fail "bench table cleanup failed"

unset BLAISE_PGSQL_PASSWORD || true
log "summary   : install=PASS consumer=PASS observer=PASS $TIMING"
log "logs      : $RUNLOG"
