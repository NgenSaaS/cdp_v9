#!/usr/bin/env bash
# E21-10: scored matching on 10 million profiles: full scan, incremental scan with nothing changed,
# incremental scan with a few hundred new profiles, and the peak memory of the scanning process.
#   deploy/bench/run_e21_10.sh                  10 million; needs 8 cores and 60 GB free
#   BENCH_PROFILES=5000000 deploy/bench/run_e21_10.sh    a smaller, labelled size
# shellcheck disable=SC2034
SCENARIO=e21-10
source "$(dirname "$0")/lib.sh"
N="${BENCH_PROFILES:-10000000}"
need "${BENCH_MIN_CORES:-8}" "${BENCH_DISK_GB:-$(python3 -c "print(int($N/10_000_000*60)+1)")}"
db_up; keepalive
log "profiles: $N (the test builds them in SQL, then times the scans)"
cd "$ROOT" || exit 1
CDP_IT_PG_URL="$PG_URL" CDP_SCALE_PROFILES="$N" \
  /usr/bin/time -v -o "$OUT/time.txt" \
  cargo test --release -p pipeline-cli --features it --test match_scale -- --ignored --nocapture \
  > "$OUT/match_scale.txt" 2>&1 || log "the measurement failed (see match_scale.txt)"
grep -E "scan|profiles|pairs" "$OUT/match_scale.txt" | tee -a "$OUT/log.txt" || true
log "peak memory of the test process tree: $(grep 'Maximum resident' "$OUT/time.txt" | tr -dc 0-9) KB (includes the build if it ran in this call)"
log "done"
