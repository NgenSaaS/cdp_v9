#!/usr/bin/env bash
# Point-in-time restore drill (E37-9).
#
#   PG_BIN=/usr/lib/postgresql/17/bin CDP_BIN=pipeline-cli \
#     scripts/pitr-drill.sh <base backup dir> <WAL archive dir> '<target time>'
#
# Restores a base backup (pg_basebackup, plain format) and replays the archived WAL up to the
# target time, in a scratch data directory on a free port: never on the live server. It then
# opens the restored control schema with pipeline-cli, verifies the audit chain, and prints a
# JSON report with how long recovery took and how many pipelines, runs and audit entries existed
# at the target. The scratch server is stopped and removed at the end (CDP_DRILL_KEEP=1 keeps it).
#
# Settings:
#   PG_BIN              where initdb, pg_ctl and postgres are (default: from pg_config)
#   CDP_BIN             the pipeline-cli to check with (default pipeline-cli)
#   CDP_CONTROL_SCHEMA  the control schema (default cdp_control)
#   CDP_DRILL_USER      the database user to connect as (default: the base backup's superuser,
#                       as named in PGUSER, else postgres)
set -euo pipefail

base=${1:?usage: $0 <base backup dir> <WAL archive dir> <target time>}
archive=${2:?usage: $0 <base backup dir> <WAL archive dir> <target time>}
target=${3:?usage: $0 <base backup dir> <WAL archive dir> <target time>}
bin=${PG_BIN:-$(pg_config --bindir)}
cli=${CDP_BIN:-pipeline-cli}
schema=${CDP_CONTROL_SCHEMA:-cdp_control}
user=${CDP_DRILL_USER:-${PGUSER:-postgres}}

fail() { printf 'PITR DRILL FAILED: %s\n' "$*" >&2; exit 1; }
case "$schema" in
  *[!a-zA-Z0-9_]* | "") fail "control schema: letters, digits and underscores only" ;;
esac
[ -f "$base/PG_VERSION" ] || fail "$base is not a plain-format base backup (no PG_VERSION)"
[ -d "$archive" ] || fail "no WAL archive directory: $archive"
for tool in pg_ctl postgres psql; do
  [ -x "$bin/$tool" ] || fail "no $tool in $bin (set PG_BIN)"
done

# A moment before the base backup cannot be reached from it.
started_at=$(sed -n 's/^START TIME: //p' "$base/backup_label" 2>/dev/null || true)
if [ -n "$started_at" ]; then
  wanted=$(date -d "$target" +%s 2>/dev/null) || fail "not a time: $target"
  [ "$wanted" -ge "$(date -d "$started_at" +%s)" ] \
    || fail "the target $target is before the base backup started ($started_at); use an older base backup"
fi

work=$(mktemp -d)
data="$work/data"
cleanup() {
  "$bin/pg_ctl" -D "$data" -m immediate stop >/dev/null 2>&1 || true
  if [ "${CDP_DRILL_KEEP:-0}" != 1 ]; then rm -rf "$work"; fi
}
trap cleanup EXIT

cp -a "$base" "$data"
chmod 700 "$data"
rm -f "$data/postmaster.pid" "$data/standby.signal"
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
cat >>"$data/postgresql.auto.conf" <<CONF
# Point-in-time restore drill
port = $port
listen_addresses = '127.0.0.1'
unix_socket_directories = '$work'
archive_mode = off
restore_command = 'cp "$archive/%f" "%p"'
recovery_target_time = '$target'
recovery_target_action = 'promote'
CONF
touch "$data/recovery.signal"

started=$(date +%s.%N)
"$bin/pg_ctl" -D "$data" -l "$work/server.log" -w -t 300 start >/dev/null \
  || { tail -20 "$work/server.log" >&2; fail "the restored server did not start"; }
url="postgres://$user@127.0.0.1:$port/postgres"
for _ in $(seq 1 600); do
  state=$("$bin/psql" "$url" -XtAq -c "SELECT pg_is_in_recovery()" 2>/dev/null || echo starting)
  [ "$state" = "f" ] && break
  sleep 0.5
done
[ "$state" = "f" ] || { tail -20 "$work/server.log" >&2; fail "recovery did not finish"; }
recovered=$(date +%s.%N)
grep -q "recovery stopping before" "$work/server.log" \
  || grep -q "recovery stopping after" "$work/server.log" \
  || fail "recovery did not reach the target time (the archive ends before it?)"

verified=$(CDP_CONTROL_URL="$url" CDP_CONTROL_SCHEMA="$schema" "$cli" audit --verify --json) \
  || fail "the platform could not verify the restored audit log: $verified"
entries=$(printf '%s' "$verified" | python3 -c 'import json,sys; print(json.load(sys.stdin)["entries"])')
count() { "$bin/psql" "$url" -XtAq -v ON_ERROR_STOP=1 -c "SELECT count(*) FROM $schema.$1"; }
pipelines=$(count pipelines)
jobs=$(count jobs)
finished=$(date +%s.%N)

python3 - <<PY
import json
print(json.dumps({
    "target_time": "$target",
    "recovery_seconds": round($recovered - $started, 1),
    "recovery_time_seconds": round($finished - $started, 1),
    "audit_entries_verified": $entries,
    "pipelines": $pipelines,
    "jobs": $jobs,
    "result": "passed",
}))
PY
