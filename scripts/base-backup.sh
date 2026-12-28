#!/usr/bin/env bash
# Base backup for point-in-time recovery (E37-9).
#
#   CDP_BACKUP_PG_URL=... CDP_BACKUP_DIR=/backups CDP_WAL_ARCHIVE_DIR=/wal-archive scripts/base-backup.sh
#
# Takes a physical base backup with pg_basebackup (plain format, WAL included) into
# $CDP_BACKUP_DIR/base-<time>, keeps the newest CDP_BASE_BACKUP_KEEP (default 7) of its own base
# backups, and removes the archived WAL that no kept base backup needs any more. With the WAL
# archive the server writes (archive_mode = on), scripts/pitr-drill.sh can then restore to any
# moment after the oldest kept base backup.
#
# Settings (from the environment; never put the URL in a file you commit):
#   CDP_BACKUP_PG_URL        the server, as a role with REPLICATION (or a superuser)
#                            (or CDP_BACKUP_PG_URL_FILE: a file holding it)
#   CDP_BACKUP_DIR           where base backups go
#   CDP_WAL_ARCHIVE_DIR      the server's WAL archive, to prune (optional: nothing is pruned without it)
#   CDP_BASE_BACKUP_KEEP     how many of this script's base backups to keep (default 7)
#   PG_BIN                   where pg_basebackup and pg_archivecleanup are (default: on PATH)
set -euo pipefail

url=${CDP_BACKUP_PG_URL:-}
if [ -z "$url" ] && [ -n "${CDP_BACKUP_PG_URL_FILE:-}" ]; then
  url=$(tr -d '\r\n' <"$CDP_BACKUP_PG_URL_FILE")
fi
: "${url:?set CDP_BACKUP_PG_URL or CDP_BACKUP_PG_URL_FILE}"
dir=${CDP_BACKUP_DIR:?set CDP_BACKUP_DIR}
keep=${CDP_BASE_BACKUP_KEEP:-7}
tool() { if [ -n "${PG_BIN:-}" ]; then echo "$PG_BIN/$1"; else echo "$1"; fi; }

[ "$keep" -ge 1 ] || { echo "CDP_BASE_BACKUP_KEEP: at least 1" >&2; exit 2; }
mkdir -p "$dir"
stamp=$(date -u +%Y%m%dT%H%M%SZ)
target="$dir/base-$stamp"
"$(tool pg_basebackup)" -d "$url" -D "$target.partial" -X fetch --checkpoint=fast
mv "$target.partial" "$target"
echo "base backup written: $target"

# Keep the newest few; only this script's own directories are removed.
mapfile -t all < <(find "$dir" -maxdepth 1 -type d -name 'base-*Z' | sort)
while [ "${#all[@]}" -gt "$keep" ]; do
  rm -rf -- "${all[0]}"
  echo "removed old base backup: ${all[0]}"
  all=("${all[@]:1}")
done

# WAL older than the oldest kept base backup is no longer needed.
if [ -n "${CDP_WAL_ARCHIVE_DIR:-}" ]; then
  oldest=${all[0]}
  first=$(sed -n 's/^START WAL LOCATION: .* (file \([0-9A-F]*\))$/\1/p' "$oldest/backup_label")
  if [ -n "$first" ]; then
    "$(tool pg_archivecleanup)" "$CDP_WAL_ARCHIVE_DIR" "$first"
    echo "archived WAL before $first removed"
  fi
fi
