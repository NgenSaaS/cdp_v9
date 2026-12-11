# Iceberg sink (E12-2)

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

## Guarantees

- **One snapshot per run.** Rows are spooled to a local Parquet file while the run reads, written as Iceberg data files at commit and added in a single `fast_append`. A run that fails earlier leaves the table untouched.
- **Additive schema evolution.** The first run creates the table from its columns. A later run with extra columns adds them as optional columns; rows from earlier runs read as null. A column whose type differs from the table's stops the run with `PLAT-ICE-004` before anything is written. Dropping or renaming columns is not done by the sink.
- **Readable elsewhere.** Tables written by the sink are read back by PyIceberg in the test suite, with a PostgreSQL catalog and (in CI) a REST catalog.

## Limits

- Append only. No upsert, delete, overwrite or compaction. Re-running a run that already committed (a crash between the snapshot and the checkpoint) appends its rows again.
- A failure during the snapshot commit can leave orphaned data files in the table's `data/` folder; expire them with the catalog's maintenance tooling.
- Unpartitioned tables. Partition specs are not created.
- The CSV, JSON and other text sources produce text columns, so tables made from them have string columns; cast in the pipeline first (`cast` step) for typed columns.
- The `sql` catalog is PostgreSQL only: SQLite is left out because `sqlx-sqlite` pins a `libsqlite3-sys` that RUSTSEC-2026-0459 flags.
- Local and S3-compatible storage. Azure and GCS warehouses are not wired in.
- The REST and PostgreSQL catalogs were exercised against `tabulario/iceberg-rest` and PostgreSQL only; other REST servers (Polaris, Nessie, Unity) follow the same protocol but were not tested.
- Needs `--features iceberg` (adds about 300 crates, including a second Arrow version). Without it the sink stops with `PLAT-ICE-005`.

Errors: `PLAT-ICE-001` configuration, `-002` catalog or storage, `-003` spool, `-004` schema mismatch, `-005` build without the feature.
