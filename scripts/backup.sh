#!/usr/bin/env bash
# Backup of the platform's PostgreSQL database (E37-5).
#
#   CDP_BACKUP_PG_URL=... CDP_BACKUP_DIR=/backups scripts/backup.sh
#
# Writes one pg_dump file in custom format, its SHA-256, and a manifest with the time of the
# dump and the size of the control tables it holds (the restore drill compares against them).
#
# Settings (all from the environment; never put the URL in a file you commit):
#   CDP_BACKUP_PG_URL       the database to back up, e.g. postgres://cdp@db:5432/cdp?sslmode=verify-full
#                           (or CDP_BACKUP_PG_URL_FILE: a file holding it, e.g. a mounted secret)
#   CDP_BACKUP_DIR          where the files go (created if missing)
#   CDP_CONTROL_SCHEMA      the control schema whose tables are counted (default cdp_control)
#   CDP_BACKUP_SCHEMAS      optional comma-separated schemas to dump instead of the whole database
#   CDP_BACKUP_KEEP_DAYS    remove this script's own dumps older than this many days (default 14; 0 keeps all)
#   PG_DUMP, PSQL           the client programs (default pg_dump, psql); the client must be at
#                           least the server's major version
#
# The role in the URL must have BYPASSRLS (or be a superuser): the platform's tables use row-level
# security, and a backup must hold every customer's rows.
#
# This is a logical backup: it restores to the moment it was taken. For point-in-time recovery
# turn on WAL archiving on the server as well (docs/runbooks/BACKUP.md).
set -euo pipefail

url=${CDP_BACKUP_PG_URL:-}
if [ -z "$url" ] && [ -n "${CDP_BACKUP_PG_URL_FILE:-}" ]; then
  url=$(tr -d '\r\n' <"$CDP_BACKUP_PG_URL_FILE")
fi
: "${url:?set CDP_BACKUP_PG_URL or CDP_BACKUP_PG_URL_FILE}"
dir=${CDP_BACKUP_DIR:?set CDP_BACKUP_DIR}
schema=${CDP_CONTROL_SCHEMA:-cdp_control}
keep=${CDP_BACKUP_KEEP_DAYS:-14}
pg_dump=${PG_DUMP:-pg_dump}
psql=${PSQL:-psql}

case "$schema" in
  *[!a-zA-Z0-9_]* | "") echo "CDP_CONTROL_SCHEMA: letters, digits and underscores only" >&2; exit 2 ;;
esac
mkdir -p "$dir"
stamp=$(date -u +%Y%m%dT%H%M%SZ)
base="$dir/cdp-$stamp"

# The platform forces row-level security on its customer tables, so a role that obeys it would
# dump only some rows; pg_dump refuses rather than do that. The backup role must bypass it.
bypass=$("$psql" "$url" -XtAq -v ON_ERROR_STOP=1 \
  -c "SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = current_user")
if [ "$bypass" != "t" ]; then
  echo "the backup role must have BYPASSRLS (ALTER ROLE <role> BYPASSRLS) or be a superuser:" \
    "the platform's tables use row-level security, and a dump must hold every row" >&2
  exit 2
fi

# The counts first, so the dump holds at least what the manifest says.
count() {
  "$psql" "$url" -XtAq -v ON_ERROR_STOP=1 -c "SELECT count(*) FROM $schema.$1" 2>/dev/null || echo null
}
pipelines=$(count pipelines)
jobs=$(count jobs)
audit=$(count audit_log)

args=(--format=custom --no-owner --no-privileges --file="$base.dump.partial")
if [ -n "${CDP_BACKUP_SCHEMAS:-}" ]; then
  IFS=',' read -ra wanted <<<"$CDP_BACKUP_SCHEMAS"
  for s in "${wanted[@]}"; do args+=(--schema="$s"); done
fi
started=$(date +%s)
"$pg_dump" "${args[@]}" "$url"
mv "$base.dump.partial" "$base.dump"
took=$(( $(date +%s) - started ))
sum=$(sha256sum "$base.dump" | cut -d' ' -f1)
echo "$sum  $(basename "$base.dump")" >"$base.dump.sha256"
bytes=$(stat -c %s "$base.dump")
cat >"$base.json" <<JSON
{"taken_at": "$(date -u +%Y-%m-%dT%H:%M:%SZ)", "dump": "$(basename "$base.dump")", "sha256": "$sum",
 "bytes": $bytes, "seconds": $took, "control_schema": "$schema",
 "counts": {"pipelines": $pipelines, "jobs": $jobs, "audit_log": $audit}}
JSON

# Only this script's own files are removed, and only by age.
if [ "$keep" -gt 0 ]; then
  find "$dir" -maxdepth 1 -type f \
    \( -name 'cdp-*Z.dump' -o -name 'cdp-*Z.dump.sha256' -o -name 'cdp-*Z.json' \) \
    -mtime +"$keep" -print -delete
fi
echo "backup written: $base.dump ($bytes bytes, ${took}s)"
