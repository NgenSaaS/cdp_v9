# Backup and restore

The platform keeps everything it knows in one PostgreSQL database: the control schema
(`cdp_control`: pipelines, versions, schedules, the job queue, runs, the catalog, client accounts,
keys and the audit log), the state store when it is PostgreSQL (`cdp_state`: checkpoints), and the
customer data modules. Losing it loses every client's pipelines, history and checkpoints. Back it
up, and prove the backup restores (E37-5).

What is **not** in the database, and needs its own backup:

- the secret store (OpenBao or Vault, or your cloud secret manager): back it up with its own tools;
- evidence bundles and staged files under `CDP_EVIDENCE_DIR` and the file roots, when they are on a
  local disk rather than object storage;
- the data your pipelines wrote to their sinks: that is the client's data, in the client's systems.

## Take a backup

`scripts/backup.sh` writes one `pg_dump` file in custom format, its SHA-256, and a manifest with the
time and the size of the control tables:

```sh
export CDP_BACKUP_PG_URL_FILE=/run/secrets/backup-url   # or CDP_BACKUP_PG_URL; never commit it
export CDP_BACKUP_DIR=/backups
scripts/backup.sh
# backup written: /backups/cdp-20261228T020000Z.dump (48211964 bytes, 41s)
```

- **The role.** The role in the URL must have `BYPASSRLS` (or be a superuser). The platform's
  customer tables force row-level security, so a role that obeys it would back up only some rows;
  the script refuses such a role rather than write a partial backup. Give it read access only:
  `CREATE ROLE cdp_backup LOGIN BYPASSRLS; GRANT pg_read_all_data TO cdp_backup;`
- **Keep the password out of the URL** where you can: a `.pgpass` file or a client certificate
  (`sslcert`, `sslkey`) keeps it out of the process list.
- **Client version.** `pg_dump` must be at least the server's major version (`PG_DUMP` to point at
  another one).
- **Old backups.** Each run removes its own dumps older than `CDP_BACKUP_KEEP_DAYS` (default 14;
  `0` keeps all). It never touches other files in the directory.
- **Copy them away.** A backup on the database's own disk does not survive that disk. Copy the
  directory to object storage with versioning or an object lock.
- **When.** Daily at least, and always before an upgrade ([UPGRADE.md](UPGRADE.md)). On Kubernetes,
  run the script from a CronJob with the URL from a Secret; with Compose, from the host's cron.

## Point-in-time recovery

A dump restores to the moment it was taken, so everything after it is lost (the **recovery
point**). To lose less, the server also archives its write-ahead log (WAL), and a restore replays
it to any moment you choose (E37-9).

- **Compose.** The shipped `deploy/compose` PostgreSQL archives every WAL segment to the
  `wal-archive` volume (`archive_mode=on`, a segment at least every 5 minutes). Set
  `CDP_WAL_ARCHIVE=off` in `.env` to turn it off.
- **A managed service** (Amazon RDS or Aurora, Azure Database for PostgreSQL, Cloud SQL): turn on
  automated backups with point-in-time recovery and set the retention. The provider does the rest.
- **Your own server:** set `wal_level = replica`, `archive_mode = on` and an `archive_command`
  that copies `%p` to safe storage (or use pgBackRest or WAL-G).

Take a base backup daily with `scripts/base-backup.sh`. It runs `pg_basebackup` into
`$CDP_BACKUP_DIR/base-<time>` and keeps `CDP_BASE_BACKUP_KEEP` of them (default 7). With
`CDP_WAL_ARCHIVE_DIR` set, it also removes the archived WAL that no kept base backup needs, so the
archive does not grow without end. Its role needs `REPLICATION`.

```sh
CDP_BACKUP_PG_URL_FILE=/run/secrets/replication-url CDP_BACKUP_DIR=/backups \
  CDP_WAL_ARCHIVE_DIR=/srv/wal-archive scripts/base-backup.sh
```

With Compose, run it on the host with the PostgreSQL 17 client programs, against the database's
address, and give it the `wal-archive` volume's directory
(`docker volume inspect <project>_wal-archive --format '{{ .Mountpoint }}'`) so it can prune.

Copy the base backups and the archive off the machine, as for the dumps. Keep taking the daily
dump either way: it is the copy you can check, move and restore anywhere.

### The point-in-time drill

`scripts/pitr-drill.sh <base backup> <WAL archive> '<time>'` restores a base backup in a scratch
data directory on a free port, never on the live server, and replays the archive up to the time.
It then opens the control schema with `pipeline-cli`, verifies the audit chain, and prints how
long recovery took and how many pipelines and runs existed at that moment. It refuses a time
before the base backup started, and fails if the archive ends before the time. It needs the
server programs (`PG_BIN`) and must not run as root. CI runs it on every change
(`tests/pitr.rs`): it restores to a moment between two registrations and finds the first and
not the second.

## Prove it restores: the drill

`scripts/restore-drill.sh` restores a dump into an **empty** database and checks it:

```sh
createdb cdp_drill                                   # on any server; never the live database
CDP_DRILL_PG_URL=postgres://cdp_restore@db:5432/cdp_drill CDP_BIN=pipeline-cli \
  scripts/restore-drill.sh /backups/cdp-20261228T020000Z.dump
```

The drill:

1. checks the dump's SHA-256 against its manifest;
2. refuses a database that already holds the control schema, so it can never restore over a live one;
3. restores with `pg_restore` (the role needs `BYPASSRLS`, as for the backup);
4. opens the restored control schema with `pipeline-cli` and verifies the audit hash chain;
5. checks that the pipelines, jobs and audit tables hold at least what the manifest counted.

It writes a report next to the dump (`.drill.json`):

```json
{ "backup_age_seconds": 3720, "restore_seconds": 52.4, "check_seconds": 3.1,
  "recovery_time_seconds": 55.5, "audit_entries_verified": 18234, "result": "passed" }
```

`backup_age_seconds` is what a restore now would lose; `recovery_time_seconds` is how long the
database part of a recovery takes. Write both down with the date, and run the drill monthly and
after every upgrade. Drop the drill database afterwards. CI runs the same drill on every change
(`tests/backup_restore.rs`).

## Restore for real

Follow [ROLLBACK.md](ROLLBACK.md#database-restore): stop every platform process, restore into the
database the platform uses (an empty one, then point `CDP_CONTROL_URL` at it, is safest), start the
release that matches the backup, and reconcile the runs made since the backup.
