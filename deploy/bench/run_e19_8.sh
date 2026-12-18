#!/usr/bin/env bash
# E19-8: ingestion soak with a restart in the middle.
#   deploy/bench/run_e19_8.sh            4 hours, API restarted once at the half
#   BENCH_HOURS=0.01 deploy/bench/run_e19_8.sh   a short rehearsal
# Needs 8 cores and 40 GB free. Reads back the stored rows after each half and compares them
# with what the client was told was accepted; any difference fails the run.
# shellcheck disable=SC2034
SCENARIO=e19-8
source "$(dirname "$0")/lib.sh"
need "${BENCH_MIN_CORES:-4}" "${BENCH_DISK_GB:-40}"
HOURS="${BENCH_HOURS:-4}"
HALF=$(python3 -c "print(max(5,int($HOURS*3600/2)))")
build; db_up; keepalive
SCHEMA="soak_$$"
sql "create schema $SCHEMA authorization $(python3 -c "import urllib.parse,os;print(urllib.parse.urlparse(os.environ['APP_URL']).username)")" >/dev/null
accepted_total=0
for part in 1 2; do
  serve "$SCHEMA" 18080
  log "part $part: $HALF s, 4 threads, 200-event batches"
  python3 "$ROOT/benchmarks/ingest_load.py" --url "$BASE" --token t0ken --seconds "$HALF" --threads 4 \
    --batch 200 --sleep-ms "${BENCH_SLEEP_MS:-0}" --id-prefix "p${part}-" > "$OUT/load-$part.json" 2> "$OUT/load-$part.err" &
  LOAD=$!
  # Sample table size and the server's memory every minute while the load runs.
  while kill -0 "$LOAD" 2>/dev/null; do
    echo "$(date -u +%FT%TZ) $(sql "select pg_total_relation_size('$SCHEMA.customer_events')" 2>/dev/null || echo 0) $(grep VmRSS /proc/$SERVER_PID/status 2>/dev/null | tr -dc 0-9)" >> "$OUT/samples.txt"
    sleep 60
  done
  wait "$LOAD" || { log "part $part: the load script reported a failed check (see load-$part.json)"; FAILED=1; }
  acc=$(python3 -c "import json;d=json.load(open('$OUT/load-$part.json'));print(d['accepted'])")
  accepted_total=$((accepted_total + acc))
  stored=$(psql "$PG_URL" -qAt -c "set cdp.workspace='default'" -c "select count(*) from $SCHEMA.customer_events where event_id like 'p%-t%'" 2>/dev/null | tail -1)
  stored=${stored:--1}
  log "part $part: accepted $acc, accepted so far $accepted_total, stored $stored"
  echo "{\"part\":$part,\"accepted_so_far\":$accepted_total,\"stored\":$stored}" >> "$OUT/stored.jsonl"
  [ "$stored" = "$accepted_total" ] || { log "MISMATCH: stored rows differ from accepted"; FAILED=1; }
  kill "$SERVER_PID"; wait "$SERVER_PID" 2>/dev/null || true   # the restart between the halves
done
log "done; failed=${FAILED:-0}"
exit "${FAILED:-0}"
