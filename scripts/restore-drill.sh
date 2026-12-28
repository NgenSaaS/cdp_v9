#!/usr/bin/env bash
# Restore drill (E37-5): restores a backup made by scripts/backup.sh into an empty database,
# checks that the platform can use it, and says how long it took.
#
#   CDP_DRILL_PG_URL=... scripts/restore-drill.sh /backups/cdp-20261228T020000Z.dump
#
# Settings (from the environment):
#   CDP_DRILL_PG_URL     an EMPTY database to restore into (never the live one: the drill refuses
#                        a database that already holds the control schema)
#                        (or CDP_DRILL_PG_URL_FILE: a file holding it)
#   CDP_CONTROL_SCHEMA   the control schema in the backup (default: the manifest's, else cdp_control)
#   CDP_BIN              the pipeline-cli to check with (default pipeline-cli)
#   PG_RESTORE, PSQL     the client programs (default pg_restore, psql)
#   CDP_DRILL_REPORT     where to write the JSON report (default: next to the dump, .drill.json)
#
# The checks: the dump's SHA-256 matches; pg_restore finishes with no error; the platform opens
# the restored control schema (its migrations see nothing to do, or apply what the backup's
# version lacks); the audit hash chain verifies; and the control tables hold at least what the
# manifest counted when the backup was taken. The report gives the backup's age (what a restore
# now would lose, the recovery point) and the restore's duration (the recovery time).
set -euo pipefail

dump=${1:?usage: $0 <backup .dump file>}
url=${CDP_DRILL_PG_URL:-}
if [ -z "$url" ] && [ -n "${CDP_DRILL_PG_URL_FILE:-}" ]; then
  url=$(tr -d '\r\n' <"$CDP_DRILL_PG_URL_FILE")
fi
: "${url:?set CDP_DRILL_PG_URL or CDP_DRILL_PG_URL_FILE (an empty database)}"
pg_restore=${PG_RESTORE:-pg_restore}
psql=${PSQL:-psql}
cli=${CDP_BIN:-pipeline-cli}
manifest="${dump%.dump}.json"
report=${CDP_DRILL_REPORT:-"${dump%.dump}.drill.json"}

fail() { printf 'DRILL FAILED: %s\n' "$*" >&2; exit 1; }
field() { python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); v=d
for k in sys.argv[2].split("."): v=v.get(k) if isinstance(v,dict) else None
print("" if v is None else v)' "$manifest" "$1"; }

[ -f "$dump" ] || fail "no such file: $dump"
[ -f "$manifest" ] || fail "no manifest next to the dump: $manifest"
schema=${CDP_CONTROL_SCHEMA:-$(field control_schema)}
schema=${schema:-cdp_control}
case "$schema" in
  *[!a-zA-Z0-9_]* | "") fail "control schema: letters, digits and underscores only" ;;
esac

# 1. The file is the one that was written.
expected=$(field sha256)
actual=$(sha256sum "$dump" | cut -d' ' -f1)
[ "$expected" = "$actual" ] || fail "the dump's SHA-256 does not match its manifest"

# 2. The target is empty of the platform: never restore over a live control schema.
present=$("$psql" "$url" -XtAq -v ON_ERROR_STOP=1 \
  -c "SELECT count(*) FROM information_schema.schemata WHERE schema_name = '$schema'")
[ "$present" = "0" ] || fail "the drill database already has the schema $schema; use an empty database"

# The restore writes every customer's rows into tables with row-level security.
bypass=$("$psql" "$url" -XtAq -v ON_ERROR_STOP=1 \
  -c "SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = current_user")
[ "$bypass" = "t" ] || fail "the restore role must have BYPASSRLS (or be a superuser)"

# 3. Restore, timed.
started=$(date +%s.%N)
"$pg_restore" --exit-on-error --no-owner --no-privileges --dbname="$url" "$dump"
restored=$(date +%s.%N)

# 4. The platform opens it and the audit chain verifies.
verified=$(CDP_CONTROL_URL="$url" CDP_CONTROL_SCHEMA="$schema" "$cli" audit --verify --json) \
  || fail "the platform could not verify the restored audit log: $verified"
entries=$(printf '%s' "$verified" | python3 -c 'import json,sys; print(json.load(sys.stdin)["entries"])')
finished=$(date +%s.%N)

# 5. Nothing the backup counted is missing.
for table in pipelines jobs audit_log; do
  want=$(field "counts.$table")
  [ -n "$want" ] || continue
  got=$("$psql" "$url" -XtAq -v ON_ERROR_STOP=1 -c "SELECT count(*) FROM $schema.$table")
  [ "$got" -ge "$want" ] || fail "$table: $got rows restored, the backup counted $want"
done

taken=$(field taken_at)
age=$(( $(date -u +%s) - $(date -u -d "$taken" +%s) ))
python3 - "$report" <<PY
import json, sys
report = {
    "dump": "$(basename "$dump")",
    "taken_at": "$taken",
    "backup_age_seconds": $age,
    "restore_seconds": round($restored - $started, 1),
    "check_seconds": round($finished - $restored, 1),
    "recovery_time_seconds": round($finished - $started, 1),
    "audit_entries_verified": $entries,
    "control_schema": "$schema",
    "result": "passed",
}
json.dump(report, open(sys.argv[1], "w"), indent=2)
print(json.dumps(report))
PY
