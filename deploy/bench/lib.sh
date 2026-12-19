#!/usr/bin/env bash
# Shared helpers for the benchmark scripts. Sourced, not run.
set -euo pipefail
BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$BENCH_DIR/../.." && pwd)"
OUT="${BENCH_OUT:-$ROOT/bench-out}/$(date -u +%Y%m%dT%H%M%SZ)-$SCENARIO"
mkdir -p "$OUT"
# PG_URL is the administrator (for counting and loading); APP_URL is an ordinary role, which the
# platform uses, so row-level security applies as it does in production.
export PG_URL="${BENCH_PG_URL:-postgres://bench:bench@127.0.0.1:55432/bench}"
export APP_URL="${BENCH_APP_URL:-postgres://app:app@127.0.0.1:55432/bench}"
CLI="${CLI:-$ROOT/target/release/pipeline-cli}"

log() { echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$OUT/log.txt"; }

# Stops unless this machine has the cores and the free disk the scenario needs (plus 10 GB spare).
need() { # need <cores> <disk_gb>
  local cores free
  cores=$(nproc); free=$(df -BG --output=avail "$ROOT" | tail -1 | tr -dc 0-9)
  log "machine: ${cores} cores, $(free -g | awk '/Mem:/{print $2}') GB RAM, ${free} GB free disk"
  if [ "${BENCH_REHEARSAL:-0}" = 1 ]; then log "rehearsal: size check skipped; the numbers from this run mean nothing"; return 0; fi
  local spare="${BENCH_SPARE_GB:-10}"
  if [ "$cores" -lt "$1" ] || [ "$free" -lt $(($2 + spare)) ]; then
    log "does not fit: needs ${1} cores and $(($2 + spare)) GB free (its disk plus ${spare} GB spare). Stopping."
    exit 3
  fi
  { echo "cores=$cores"; echo "free_gb=$free"; uname -a; lscpu | sed -n '1,20p'; } > "$OUT/machine.txt"
}

build() { # a release build of the platform
  [ -x "$CLI" ] && return 0
  log "building release pipeline-cli (first run: 10 to 20 minutes)"
  [ -f "$HOME/.cargo/env" ] && . "$HOME/.cargo/env"
  if ! (cd "$ROOT" && cargo build --release -p pipeline-cli) >> "$OUT/build.log" 2>&1; then
    log "the release build failed; last lines of build.log:"; tail -n 15 "$OUT/build.log" | tee -a "$OUT/log.txt"
    exit 4
  fi
  if [ "${BENCH_SLIM:-0}" = 1 ]; then
    # Small disk: keep the binary, drop the 5 GB of build products around it.
    mkdir -p "$ROOT/.bench-bin" && cp "$CLI" "$ROOT/.bench-bin/pipeline-cli"
    rm -rf "$ROOT/target"; mkdir -p "$ROOT/target/release"; cp "$ROOT/.bench-bin/pipeline-cli" "$CLI"
    log "slim build: kept the binary, removed the rest of target/ ($(df -BG --output=avail "$ROOT" | tail -1 | tr -dc 0-9) GB free now)"
  fi
}

db_up() { # starts the bench database, unless BENCH_PG_URL points at one already running
  if [ -n "${BENCH_PG_URL:-}" ]; then log "using the database at BENCH_PG_URL"; return 0; fi
  log "starting PostgreSQL 17 (compose project cdp-bench)"
  docker compose -f "$BENCH_DIR/compose.yml" up -d --wait >> "$OUT/compose.log" 2>&1 \
    || { log "docker compose could not start the database; last lines:"; tail -n 15 "$OUT/compose.log"; return 5; }
  # Belt and braces: a database that is "running" may not accept connections for a few seconds.
  for _ in $(seq 1 60); do psql "$PG_URL" -qAt -c "select 1" >/dev/null 2>&1 && break; sleep 2; done
  psql "$PG_URL" -qAt -c "create role app login password 'app'" -c "grant create on database bench to app" >> "$OUT/compose.log" 2>&1 \
    || { log "the database did not accept a connection; last lines:"; tail -n 15 "$OUT/compose.log"; return 6; }
}

# Drops a schema the run made (matters when BENCH_PG_URL is a database that outlives the run).
drop_schema() { psql "$PG_URL" -qAt -c "drop schema if exists $1 cascade" >> "$OUT/log.txt" 2>&1 || true; }

# Always runs on exit: stops the server, drops the database, proves nothing labelled is left.
teardown() {
  set +e
  [ -n "${SERVER_PID:-}" ] && kill "$SERVER_PID" 2>/dev/null
  # shellcheck disable=SC2046
  kill $(jobs -p) 2>/dev/null
  if [ -z "${BENCH_PG_URL:-}" ]; then
    docker compose -f "$BENCH_DIR/compose.yml" down -v >> "$OUT/compose.log" 2>&1
    left=$(docker ps -aq --filter label=cdp.bench=true | wc -l)
    vols=$(docker volume ls -q --filter label=cdp.bench=true | wc -l)
    log "teardown: ${left} containers and ${vols} volumes labelled cdp.bench left (both must be 0)"
  fi
  log "results are in $OUT"
}
trap teardown EXIT

sql() { psql "$PG_URL" -v ON_ERROR_STOP=1 -qAt -c "$1"; }

# Starts the platform on a schema; sets SERVER_PID and BASE.
serve() { # serve <schema> <port> [notoken]
  local token=t0ken; [ "${3:-}" = notoken ] && token=
  CDP_CONTROL_URL="$APP_URL" CDP_CONTROL_SCHEMA="$1" CDP_API_TOKEN="$token" CDP_SECRET_LANDING="$APP_URL" \
    "$CLI" serve --listen "127.0.0.1:$2" >> "$OUT/server.log" 2>&1 &
  SERVER_PID=$!
  BASE="http://127.0.0.1:$2"
  for _ in $(seq 1 60); do
    curl -fs -o /dev/null "$BASE/healthz" 2>/dev/null && return 0
    if ! kill -0 "$SERVER_PID" 2>/dev/null; then log "the server exited at start"; break; fi
    sleep 1
  done
  log "the server did not answer; last lines of server.log:"; tail -n 20 "$OUT/server.log" 2>&1 | tee -a "$OUT/log.txt"
  log "schemas and roles seen by the app role:"
  psql "$APP_URL" -qAt -c "select current_user, current_schema()" 2>&1 | tee -a "$OUT/log.txt"
  return 1
}

# Best effort against a Codespace going idle: prints a line to the terminal every 4 minutes. A
# background process alone is not activity, so keep the terminal or browser tab open (README).
keepalive() { ( while true; do echo "[alive $(date -u +%H:%M)]"; sleep 240; done ) & KEEPALIVE_PID=$!; trap 'kill $KEEPALIVE_PID 2>/dev/null; teardown' EXIT; }
