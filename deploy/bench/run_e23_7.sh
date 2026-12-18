#!/usr/bin/env bash
# E23-7: the Explorer at 10 million profiles on a release build, write cost with 1, 4 and 16
# concurrent writers, and the events-timeline scale script.
#   deploy/bench/run_e23_7.sh          needs 8 cores and 30 GB free; about 2 hours
# shellcheck disable=SC2034
SCENARIO=e23-7
source "$(dirname "$0")/lib.sh"
need "${BENCH_MIN_CORES:-8}" "${BENCH_DISK_GB:-30}"
N="${BENCH_PROFILES:-10000000}"
build; db_up; keepalive
SCHEMA="e237_$$"
psql "$PG_URL" -qAt -c "create schema $SCHEMA authorization $(python3 -c "import urllib.parse,os;print(urllib.parse.urlparse(os.environ['APP_URL']).username)")" >/dev/null
serve "$SCHEMA" 18940 notoken; SERVER1=$SERVER_PID    # creates the tables
log "loading $N profiles (one million per statement)"
for ((from = 1; from <= N; from += 1000000)); do
  to=$((from + 999999)); [ "$to" -gt "$N" ] && to=$N
  psql "$PG_URL" -v ON_ERROR_STOP=1 -qAt >/dev/null <<SQL
select set_config('cdp.workspace','default',false);
insert into $SCHEMA.customer_profiles (workspace, profile_id, attributes)
select 'default', 'p'||g, jsonb_build_object(
  'city', 'city'||(g % 500),
  'country', (array['IN','NO','GB','PE','UA','US','DE','FR'])[1 + g % 8],
  'lifecycle_stage', (array['lead','active','churned'])[1 + g % 3],
  'lifetime_value', g % 5000,
  'email_verified', (g % 2 = 0),
  'email', 'user'||g||'@example.test')
from generate_series($from, $to) g;
SQL
  log "loaded up to $to"
done
psql "$PG_URL" -qAt -c "analyze $SCHEMA.customer_profiles" >/dev/null
log "table size: $(psql "$PG_URL" -qAt -c "select pg_size_pretty(pg_total_relation_size('$SCHEMA.customer_profiles'))")"
for a in city country lifecycle_stage lifetime_value; do
  curl -fsS -X POST -H 'Content-Type: application/json' -d "{\"attribute\":\"$a\"}" \
    "http://127.0.0.1:18940/v1/customers/indexes" >> "$OUT/indexes.log" 2>&1 && log "indexed $a" || log "index on $a failed"
done
log "explorer timings"
python3 "$ROOT/benchmarks/explorer_scale.py" > "$OUT/explorer.txt" 2>&1 || log "explorer_scale.py reported an error"
serve "$SCHEMA" 18941 notoken   # the write-cost script talks to this port
for w in 1 4 16; do
  log "write cost, $w concurrent writers"
  python3 "$ROOT/benchmarks/profile_write_cost.py" 2000 1 "$w" > "$OUT/write-cost-$w.txt" 2>&1 || log "write cost ($w) reported an error"
done
log "events timeline"
CDP_CONTROL_URL="$APP_URL" CDP_CONTROL_SCHEMA=e237_tl CDP_API_TOKEN='' "$CLI" serve --listen 127.0.0.1:18961 >> "$OUT/server.log" 2>&1 &
S2=$!
psql "$PG_URL" -qAt -c "create schema e237_tl authorization $(python3 -c "import urllib.parse,os;print(urllib.parse.urlparse(os.environ['APP_URL']).username)")" >/dev/null 2>&1 || true
sleep 5
TL_SCHEMA=e237_tl TL_PG_URL="$APP_URL" python3 "$ROOT/benchmarks/timeline_scale.py" > "$OUT/timeline.txt" 2>&1 || log "timeline_scale.py reported an error"
kill "$S2" 2>/dev/null
drop_schema "$SCHEMA"; drop_schema e237_tl
log "done"
