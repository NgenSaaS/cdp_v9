#!/usr/bin/env bash
# Reproducible benchmark: CSV to PostgreSQL at 1M and 10M rows.
#
#   benchmarks/run.sh [rows ...]        default: 1000000 10000000
#
# Needs: a release pipeline-cli (cargo build --release -p pipeline-cli), a
# PostgreSQL URL in BENCH_PG_URL, python3. It measures this platform always,
# and Sling or faucet-stream only when their commands are on PATH (`sling`,
# `faucet-stream`) and BENCH_SLING / BENCH_FAUCET are set to 1. The other
# tools are never installed or assumed: a row for a tool that did not run is
# "not run", not a guess.
#
# BENCH_REPEAT=n loads each size n times (default 1); every load is recorded.
#
# Output: benchmarks/results/<timestamp>.json (each load) and
# <timestamp>.machine.json (CPU, memory, PostgreSQL, tool versions, commit), and
# a table on stdout. Copy the machine, tool versions and the numbers into
# docs/BENCHMARKS.md when you publish a run.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${BENCH_PG_URL:?set BENCH_PG_URL, e.g. postgres://platform:platform@localhost:55432/platform_test}"
CLI="${CLI:-target/release/pipeline-cli}"
[ -x "$CLI" ] || { echo "build first: cargo build --release -p pipeline-cli" >&2; exit 2; }
ROWS=("$@"); [ ${#ROWS[@]} -gt 0 ] || ROWS=(1000000 10000000)
WORK="$(mktemp -d)"; trap 'rm -rf "$WORK"' EXIT
mkdir -p benchmarks/results
OUT="benchmarks/results/$(date -u +%Y%m%dT%H%M%SZ).json"
SQL() { python3 - "$BENCH_PG_URL" "$1" <<'P'
import sys, psycopg2
c = psycopg2.connect(sys.argv[1]); c.autocommit = True
cur = c.cursor(); cur.execute(sys.argv[2])
if cur.description: print(cur.fetchone()[0])
P
}
now() { python3 -c 'import time;print(time.time())'; }
REPEAT="${BENCH_REPEAT:-1}"
# What the numbers were measured on.
python3 - "${OUT%.json}.machine.json" "$CLI" "$BENCH_PG_URL" <<'P'
import json, os, platform, subprocess, sys
def run(*cmd):
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=30).stdout.strip()
    except Exception:
        return None
cpu = None
try:
    for line in open("/proc/cpuinfo"):
        if line.startswith("model name"):
            cpu = line.split(":", 1)[1].strip(); break
except OSError:
    pass
mem = None
try:
    for line in open("/proc/meminfo"):
        if line.startswith("MemTotal"):
            mem = line.split(":", 1)[1].strip(); break
except OSError:
    pass
import psycopg2
c = psycopg2.connect(sys.argv[3]); cur = c.cursor()
cur.execute("select version()"); pg = cur.fetchone()[0]
settings = {}
for name in ("shared_buffers", "synchronous_commit", "wal_level", "max_wal_size", "fsync"):
    cur.execute("select current_setting(%s)", (name,)); settings[name] = cur.fetchone()[0]
json.dump({
    "cpu": cpu, "cpus": os.cpu_count(), "memory": mem, "os": platform.platform(),
    "postgresql": pg, "postgresql_settings": settings,
    "cdp": run(sys.argv[2], "--version"), "sling": run("sling", "--version"),
    "commit": os.environ.get("GITHUB_SHA") or run("git", "rev-parse", "HEAD"),
    "runner": os.environ.get("RUNNER_NAME"), "repeat": int(os.environ.get("BENCH_REPEAT", "1")),
}, open(sys.argv[1], "w"), indent=2)
P
echo '[' > "$OUT"; first=1
record() { # tool rows seconds count
  [ $first = 1 ] || echo ',' >> "$OUT"; first=0
  printf '{"tool":"%s","rows":%s,"seconds":%s,"loaded":%s}' "$1" "$2" "$3" "$4" >> "$OUT"
  python3 -c "print(f'{\"$1\":<14}{int($2):>12,} rows {float($3):>9.2f} s {int($2)/float($3):>12,.0f} rows/s  loaded={$4}')"
}
for n in "${ROWS[@]}"; do
  python3 - "$WORK/data.csv" "$n" <<'P'
import sys, random
random.seed(7)
with open(sys.argv[1], "w") as f:
    f.write("id,name,amount,status\n")
    for i in range(int(sys.argv[2])):
        f.write(f"{i},name{i % 1000},{random.randint(0, 100000) / 100:.2f},{'A' if i % 3 else 'B'}\n")
P
  for _ in $(seq 1 "$REPEAT"); do
  SQL "drop table if exists bench_cdp" >/dev/null
  SQL "create table bench_cdp (id text, name text, amount text, status text)" >/dev/null
  cat > "$WORK/p.yaml" <<Y
apiVersion: platform/v2
kind: Pipeline
metadata: { name: bench }
spec:
  solution: one-time-ingestion
  profile: lean
  source: { connector: csv, config: { path: $WORK/data.csv } }
  sink:
    connector: postgresql
    config: { url: secret://env/BENCH_PG_URL, table: bench_cdp, mode: append }
Y
  s=$(now); (cd "$WORK" && CDP_STATE_DIR="$WORK/state" CDP_EVIDENCE_DIR="$WORK/ev" "$OLDPWD/$CLI" run p.yaml >/dev/null); e=$(now)
  record cdp "$n" "$(python3 -c "print($e-$s)")" "$(SQL 'select count(*) from bench_cdp')"
  if [ "${BENCH_SLING:-0}" = 1 ] && command -v sling >/dev/null; then
    SQL "drop table if exists public.bench_sling" >/dev/null
    export PG="$BENCH_PG_URL"
    s=$(now); sling run --src-stream "file://$WORK/data.csv" --tgt-conn PG --tgt-object public.bench_sling >/dev/null; e=$(now)
    record sling "$n" "$(python3 -c "print($e-$s)")" "$(SQL 'select count(*) from bench_sling')"
  fi
  if [ "${BENCH_FAUCET:-0}" = 1 ] && command -v faucet-stream >/dev/null; then
    echo "faucet-stream: its command line is not wired in this script; add it here with the vendor's documented invocation" >&2
  fi
  done
done
echo ']' >> "$OUT"
echo "wrote $OUT and ${OUT%.json}.machine.json"
