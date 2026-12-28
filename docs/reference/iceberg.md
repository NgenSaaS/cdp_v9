# Iceberg sink (E12-2) and source (E38-1)

The sink and the source share these settings; `mode` and `expire` are the sink's.

| Setting | Meaning |
| --- | --- |
| `url` | The catalog's URI: an HTTP(S) REST endpoint, or `postgres://...` for a `sql` catalog. Reference a secret for anything with a password (`PLAT-SECRET-001` otherwise). |
| `token` | Bearer token for a REST catalog (a secret reference). |
| `table` | `namespace.table`. The namespace and the table are created if missing. |
| `mode` | `append` (the only mode). |
| `catalog.type` | `rest` (default) or `sql`. |
| `catalog.name` | Catalog name, default `cdp`; part of the dataset's name in the lineage (`iceberg://<name>`). The URI never appears there. |
| `catalog.warehouse` | Where tables live: `file:///path` or `s3://bucket/path`. |
| `catalog.properties` | Other catalog and storage properties, for example `s3.endpoint`, `s3.region`, `s3.access-key-id`. |
| `expire.older_than_days` | Sink upkeep: after each append, expire snapshots older than this many days (at least 1). |
| `expire.retain_last` | Sink upkeep: keep at least this many snapshots (default 1). Given alone, every snapshot but the newest N is expired. |

## Reading a table (E38-1)

```yaml
source:
  connector: iceberg
  config:
    url: secret://vault/lake/catalog
    table: sales.orders
    catalog: { type: rest, name: lake, warehouse: 's3://lake/wh' }
    as_of: '2026-12-01T00:00:00Z'   # or snapshot_id: 4713..., or neither for the current table
    columns: [id, amount]           # optional
```

- `snapshot_id` reads that snapshot; `as_of` (RFC 3339) reads the newest snapshot taken at or before that time. A snapshot the table does not have, or a time before its first snapshot, stops the run with `PLAT-ICE-006`. `snapshot_id` wins when both are given.
- The scan (Iceberg's own planning, with deletes applied by the `iceberg` crate) is written to a local Parquet spool in the temp directory and read from there in the platform's batch size. The spool is unlinked as soon as it is open, so nothing is left behind, but the temp directory needs room for the scan.
- A whole table is read each run: there is no incremental (snapshot-to-snapshot) read yet.

## Upkeep (E38-1)

`expire` on the sink runs `expire_snapshots` after every append, so the table's metadata does not grow without end and time travel reaches back only as far as you choose. It removes snapshots from the metadata; data files that only expired snapshots used stay in storage until an engine's orphan-file cleanup (Spark `remove_orphan_files`, for example) removes them. Compaction is not offered: the `iceberg` crate (0.11) has no commit that replaces data files, so small files from frequent runs are compacted with an engine.

## Guarantees

- **One snapshot per run.** Rows are spooled to a local Parquet file while the run reads, written as Iceberg data files at commit and added in a single `fast_append`. A run that fails earlier leaves the table untouched.
- **Additive schema evolution.** The first run creates the table from its columns. A later run with extra columns adds them as optional columns; rows from earlier runs read as null. A column whose type differs from the table's stops the run with `PLAT-ICE-004` before anything is written. Dropping or renaming columns is not done by the sink.
- **Readable elsewhere.** Tables written by the sink are read back by PyIceberg in the test suite, with a PostgreSQL catalog and (in CI) a REST catalog.

## Limits

- Append only. No upsert, delete, overwrite or compaction (see Upkeep). Re-running a run that already committed (a crash between the snapshot and the checkpoint) appends its rows again.
- A failure during the snapshot commit can leave orphaned data files in the table's `data/` folder; expire them with the catalog's maintenance tooling.
- Unpartitioned tables. Partition specs are not created.
- The CSV, JSON and other text sources produce text columns, so tables made from them have string columns; cast in the pipeline first (`cast` step) for typed columns.
- The `sql` catalog is PostgreSQL only: SQLite is left out because `sqlx-sqlite` pins a `libsqlite3-sys` that RUSTSEC-2026-0459 flags.
- Local and S3-compatible storage. Azure and GCS warehouses are not wired in.
- The REST and PostgreSQL catalogs were exercised against `tabulario/iceberg-rest` and PostgreSQL only; other REST servers (Polaris, Nessie, Unity) follow the same protocol but were not tested.
- Needs `--features iceberg` (adds about 300 crates, including a second Arrow version). Without it the sink stops with `PLAT-ICE-005`.

Errors: `PLAT-ICE-001` configuration, `-002` catalog or storage, `-003` spool, `-004` schema mismatch, `-005` build without the feature, `-006` unknown snapshot or a time before the table's first.
