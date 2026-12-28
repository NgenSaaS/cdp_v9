# Connectors: capabilities and limitations

This page is generated from the connector registry (`connectors::reference::page`). A test fails when it differs from the code, so update the connector and then this page.

Each connector names its conformance tests. Every database connector runs the shared contract suite (`apps/pipeline-cli/tests/contract.rs`), which covers the round trip, atomic failure, incremental resume, replace and the TLS refusal. A test in `connectors` checks that every named test exists.

## `api`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | GET endpoints returning JSON records; page, offset, cursor and link paging |
| incremental_read | yes | cursor=largest value of the column | the endpoint must filter by a query parameter; the cursor is the largest value of the column seen |
| write | no | — | no API sink: write Parquet or a database |

- **Configuration schema:** `api/v1`; secret references: `url`, `auth.value`, `auth.token`, `auth.password`, `auth.client_secret`.
- **State:** the cursor is the largest value of the incremental column; it commits after the sink.
- **Retries:** 429 waits for Retry-After; 5xx and network errors back off, up to four retries.
- **Limitations:**
  - credentials are sent only over https or to a loopback address
  - every page is staged on local disk before the run reads it
- **Conformance tests:**
  - `apps/pipeline-cli/tests/api_source.rs::an_api_feed_pages_authenticates_and_resumes`
  - `crates/connectors/src/api_io.rs::credentials_need_https`

## `bigquery`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | one query or table over BigQuery jobs.query, read page by page; integers, floating numbers and booleans typed; other values as text |
| write | yes | — | append or upsert on keys; the table must exist; rows are staged and moved in at commit in one statement; upsert keeps the run's rows in memory to keep the last row of each key |

- **Configuration schema:** `bigquery/v1`; secret references: `url`, `token`.
- **State:** the table changes only at commit, in one statement; a run that stops earlier leaves it untouched and drops its staging table.
- **Retries:** caller-managed; a running statement is asked about for up to two minutes.
- **Limitations:**
  - a bearer token (Snowflake programmatic access token or key-pair JWT, Databricks token, Google access token); tokens are not refreshed
  - tested against a local server that speaks each API's shape, not against the live services
- **Conformance tests:**
  - `apps/pipeline-cli/tests/warehouse_connectors.rs::each_warehouse_round_trips_through_its_api`
  - `crates/connectors/src/warehouse_io.rs::names_are_checked_and_quoted_per_warehouse`

## `csv`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | — |
| write | yes | — | one local file per run, moved into place at commit |
| predicate_pushdown | no | — | evaluated by native executor |

- **Configuration schema:** `csv/v1`; secret references: none.
- **State:** stateless batch file reader; files can be archived after a committed run.
- **Retries:** caller-managed; local file reads are not retried.
- **Limitations:**
  - local files and glob patterns; columns are text
  - malformed rows are skipped, quarantined or fail the run
- **Conformance tests:**
  - `crates/connectors/src/files.rs::csv_streams_text_columns_in_batches`
  - `crates/connectors/src/files.rs::csv_options_and_header_checks`
  - `crates/connectors/src/files.rs::csv_malformed_policies`
  - `apps/pipeline-cli/tests/file_feeds.rs::wildcard_csv_feed_loads_then_archives_and_mismatched_files_are_named`

## `databricks`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | one query or table over the Databricks SQL Statement Execution API, read page by page; integers, floating numbers and booleans typed; other values as text |
| write | yes | — | append or upsert on keys; the table must exist; rows are staged and moved in at commit in one statement; upsert keeps the run's rows in memory to keep the last row of each key |

- **Configuration schema:** `databricks/v1`; secret references: `url`, `token`.
- **State:** the table changes only at commit, in one statement; a run that stops earlier leaves it untouched and drops its staging table.
- **Retries:** caller-managed; a running statement is asked about for up to two minutes.
- **Limitations:**
  - a bearer token (Snowflake programmatic access token or key-pair JWT, Databricks token, Google access token); tokens are not refreshed
  - tested against a local server that speaks each API's shape, not against the live services
- **Conformance tests:**
  - `apps/pipeline-cli/tests/warehouse_connectors.rs::each_warehouse_round_trips_through_its_api`
  - `crates/connectors/src/warehouse_io.rs::names_are_checked_and_quoted_per_warehouse`

## `delta`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | latest version only; partitioned tables, deletion vectors, column mapping and logs without commit 0 are refused |
| write | no | — | source only |

- **Configuration schema:** `delta/v1`; secret references: none.
- **State:** none: a run reads the latest version.
- **Retries:** caller-managed; a table is read from a snapshot of its log.
- **Limitations:**
  - source only, latest version
- **Conformance tests:**
  - `crates/connectors/src/delta.rs::the_active_files_are_the_added_ones_minus_the_removed`
  - `apps/pipeline-cli/tests/delta.rs::a_delta_table_loads_only_its_current_files_and_refuses_what_it_would_misread`

## `excel`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | one sheet per source; whole sheet read into memory |

- **Configuration schema:** `excel/v1`; secret references: none.
- **State:** stateless batch file reader; files can be archived after a committed run.
- **Retries:** caller-managed; local file reads are not retried.
- **Limitations:**
  - xlsx, xlsm, xls and ods; formulas arrive as their cached values; columns are text
- **Conformance tests:**
  - `crates/connectors/tests/excel.rs::reads_a_named_sheet_with_typed_cells_as_text`
  - `apps/pipeline-cli/tests/file_feeds.rs::excel_to_parquet_and_fixed_width_to_postgres`

## `fixed_width`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | UTF-8 text; positions count characters |

- **Configuration schema:** `fixed_width/v1`; secret references: none.
- **State:** stateless batch file reader; files can be archived after a committed run.
- **Retries:** caller-managed; local file reads are not retried.
- **Limitations:**
  - UTF-8 only; columns are text
- **Conformance tests:**
  - `crates/connectors/src/formats.rs::fixed_width_layouts_trim_and_malformed_lines`
  - `apps/pipeline-cli/tests/file_feeds.rs::excel_to_parquet_and_fixed_width_to_postgres`

## `iceberg`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | time travel by snapshot_id or as_of; columns narrows the scan; built with --features iceberg; read through a local Parquet spool, as large as the scan |
| write | yes | — | append only; a run's rows arrive in one snapshot; built with --features iceberg |
| storage_format | yes | format=iceberg, version=2 | readable by PyIceberg, Spark, Trino and DuckDB |
| x-schema-evolution | yes | — | new columns are added as optional; a retyped column stops the run |

- **Configuration schema:** `iceberg/v1`; secret references: `url`, `token`.
- **State:** the table changes only at commit, in one snapshot; a run that stops earlier leaves it untouched.
- **Retries:** caller-managed; the snapshot commit is not retried.
- **Limitations:**
  - a run that fails after the commit and before its checkpoint writes its rows again on the retry (append mode)
  - data files written by a run that fails during the commit are left in the table's data directory
- **Conformance tests:**
  - `apps/pipeline-cli/tests/iceberg_sink.rs::rows_arrive_in_one_snapshot_and_new_columns_are_added`

## `json`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | records must be objects |
| write | no | — | no JSON sink: write Parquet or a database |

- **Configuration schema:** `json/v1`; secret references: none.
- **State:** stateless batch file reader; files can be archived after a committed run.
- **Retries:** caller-managed; local file reads are not retried.
- **Limitations:**
  - JSON lines or one array of objects; local files and glob patterns
- **Conformance tests:**
  - `crates/connectors/src/files.rs::jsonl_and_array_with_schema_alignment`

## `kafka`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | one partition per pipeline; JSON objects, or Debezium change events with format: debezium; the offset is the platform's checkpoint (last offset), no consumer group is used; built with --features kafka |
| write | yes | — | one JSON record per row to one partition; the broker acknowledges every batch before the run completes; at least once: a rerun publishes the rows again (no idempotent producer); TLS (verified, system roots or tls_ca_file) and SASL PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512; tested live against SASL PLAIN over TLS only, not SCRAM, OAUTHBEARER or client certificates; built with --features kafka |

- **Configuration schema:** `kafka/v1`; secret references: `url`.
- **State:** records are in the topic once acknowledged; a run that stops midway leaves the records already published.
- **Retries:** caller-managed; a failed publish stops the run; no consumer group is used.
- **Limitations:**
  - records published before a failure are not withdrawn
- **Conformance tests:**
  - `apps/pipeline-cli/tests/kafka_sink.rs::a_source_reads_each_message_once_across_runs`
  - `apps/pipeline-cli/tests/kafka_sink.rs::every_row_is_a_record_and_a_key_column_is_the_record_key`

## `mysql`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | — |
| write | yes | — | — |
| incremental_read | yes | cursor=monotonic | source column must be monotonic |
| predicate_pushdown | no | — | filters run in the executor |

- **Configuration schema:** `mysql/v1`; secret references: `url`.
- **State:** incremental cursor is committed after durable sink effect.
- **Retries:** no automatic retry; a failed run rolls back and reruns from the last checkpoint.
- **Conformance tests:**
  - `apps/pipeline-cli/tests/contract.rs::contract_mysql`
  - `apps/pipeline-cli/tests/mysql.rs::mysql_types_incremental_upsert_and_replace`

## `mysql_cdc`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | one table per pipeline; inserts, updates and deletes as rows with _op; starts at the end of the log, no initial snapshot |
| cdc | yes | ordering=commit order | needs binlog_format=ROW, binlog_row_image=FULL and binlog_row_metadata=FULL; a changed column list ends the run before that transaction |
| write | no | — | a source only |

- **Configuration schema:** `mysql_cdc/v1`; secret references: `url`.
- **State:** the log position is the checkpoint, saved after the sink commit; a crash in between re-delivers, which a keyed sink applies idempotently.
- **Retries:** caller-managed; a read whose checkpoint was not saved is delivered again.
- **Limitations:**
  - an account with REPLICATION SLAVE and REPLICATION CLIENT
  - a purged log file at the checkpoint stops the run (PLAT-CDC-003)
  - compressed transactions and partial JSON updates are refused
- **Conformance tests:**
  - `apps/pipeline-cli/tests/cdc_mysql_sqlserver.rs::mysql_changes_are_replicated_in_commit_order`
  - `crates/connectors/src/change_rows.rs::transactions_stay_whole_and_stop_once_enough_is_read`

## `nats`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | JSON object messages only; the offset is the platform's checkpoint (last stream sequence), the consumer acknowledges nothing; built with --features nats |
| write | yes | — | one JSON message per row; every message is acknowledged by the stream before the run completes; at least once: a rerun repeats messages unless `message_id` names a key column and the stream's duplicate window covers the rerun; built with --features nats |

- **Configuration schema:** `nats/v1`; secret references: `url`, `token`.
- **State:** messages are in the stream once acknowledged; a run that stops midway leaves the messages already published.
- **Retries:** caller-managed; a failed publish stops the run.
- **Limitations:**
  - messages published before a failure are not withdrawn
- **Conformance tests:**
  - `apps/pipeline-cli/tests/nats_sink.rs::a_source_reads_each_message_once_across_runs`
  - `apps/pipeline-cli/tests/nats_sink.rs::every_row_is_a_message_and_a_key_makes_a_rerun_idempotent`

## `odbc`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | — |
| write | yes | — | append or replace only; no upsert |
| incremental_read | yes | cursor=monotonic | source column must be monotonic |
| predicate_pushdown | no | — | filters run in the executor |

- **Configuration schema:** `odbc/v1`; secret references: `url`.
- **State:** incremental cursor is committed after durable sink effect.
- **Retries:** no automatic retry; a failed run rolls back and reruns from the last checkpoint.
- **Limitations:**
  - built only with the odbc feature (needs a driver manager)
  - TLS is configured in the driver; known plaintext switches are refused
  - no upsert
- **Conformance tests:**
  - `apps/pipeline-cli/tests/contract.rs::contract_odbc`
  - `apps/pipeline-cli/tests/odbc.rs::odbc_source_and_sink`
  - `crates/connectors/src/odbc_io.rs::type_maps`

## `parquet`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | — |
| write | yes | — | one file per run, renamed into place at commit |
| projection_pushdown | yes | — | — |
| partitioned_read | no | — | files are read one after another |

- **Configuration schema:** `parquet/v1`; secret references: none.
- **State:** the written file appears only when the run commits.
- **Retries:** caller-managed; local file reads are not retried.
- **Limitations:**
  - local files and glob patterns; object storage is not wired yet
- **Conformance tests:**
  - `crates/connectors/src/formats.rs::parquet_round_trip_atomic_commit_glob_and_archive`
  - `apps/pipeline-cli/tests/contract.rs::contract_postgresql`

## `postgresql`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | — |
| incremental_read | yes | cursor=configured column | cursor must increase monotonically |
| partitioned_read | yes | max_partitions=64, partition_key=integer column | integer partition column; one exported snapshot |
| write | yes | — | — |
| bulk_write | yes | max_batch_rows=1000000 | supported column types only |
| x-tls | yes | — | plaintext only to localhost |
| upsert | yes | key_columns=configured | requires unique key |
| transactions | yes | — | — |
| predicate_pushdown | yes | — | leading simple comparisons on number, bool, text, date and timestamp columns; the pipeline filter still runs; pushdown: false turns it off |
| projection_pushdown | yes | — | not with query, columns or a quality step |

- **Configuration schema:** `postgresql/v1`; secret references: `url`.
- **State:** sink effect is durable only after transaction commit.
- **Retries:** bounded caller-managed retry; transaction rollback on write failure.
- **Limitations:**
  - COPY writes bool, int, float, numeric, text, json(b), uuid, bytea, date and timestamp(tz) columns
  - partitioned reads need an integer column
- **Conformance tests:**
  - `apps/pipeline-cli/tests/contract.rs::contract_postgresql`
  - `apps/pipeline-cli/tests/postgres.rs::copy_sink_writes_every_supported_type_and_upserts_last_row_wins`
  - `apps/pipeline-cli/tests/postgres.rs::postgres_source_reads_partitioned_and_incremental`
  - `apps/pipeline-cli/tests/postgres.rs::tls_is_verified_for_remote_hosts`

## `postgresql_cdc`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | one table per pipeline; inserts, updates and deletes as rows with _op; no initial snapshot |
| cdc | yes | ordering=commit order | TRUNCATE and unsent TOASTed values fail the run; a changed column list ends the run before that transaction |
| write | no | — | a source only |

- **Configuration schema:** `postgresql_cdc/v1`; secret references: `url`.
- **State:** the slot advances only after the sink commit and the checkpoint; a crash in between re-delivers, which a keyed sink applies idempotently.
- **Retries:** caller-managed; an unacknowledged read is delivered again.
- **Limitations:**
  - needs wal_level=logical, a role with REPLICATION and a replication slot per pipeline
  - an unconsumed slot holds back WAL on the source
- **Conformance tests:**
  - `apps/pipeline-cli/tests/cdc.rs::changes_are_replicated_in_commit_order`
  - `crates/connectors/src/pg/cdc.rs::decodes_inserts_and_keeps_commits_whole`

## `sftp`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | csv, json, excel, parquet and fixed_width files, one directory per glob |
| write | yes | — | one Parquet file per run, renamed into place |

- **Configuration schema:** `sftp/v1`; secret references: `url`, `private_key`, `passphrase`.
- **State:** remote files are archived only after the run commits; uploads appear by rename.
- **Retries:** transfers reconnect and resume up to three times; a later run resumes a staged download.
- **Limitations:**
  - the host key must be pinned (host_key or known_hosts)
  - files are staged on local disk before they are read
  - private_key sign-in needs a Linux or macOS build; a plain Windows build refuses it (use a password in the url secret)
- **Conformance tests:**
  - `apps/pipeline-cli/tests/sftp.rs::sftp_feed_resumes_archives_and_uploads`
  - `crates/connectors/src/sftp_io.rs::host_keys_must_be_pinned`

## `snowflake`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | one query or table over the Snowflake SQL API, read page by page; integers, floating numbers and booleans typed; other values as text |
| write | yes | — | append or upsert on keys; the table must exist; rows are staged and moved in at commit in one statement; upsert keeps the run's rows in memory to keep the last row of each key |

- **Configuration schema:** `snowflake/v1`; secret references: `url`, `token`.
- **State:** the table changes only at commit, in one statement; a run that stops earlier leaves it untouched and drops its staging table.
- **Retries:** caller-managed; a running statement is asked about for up to two minutes.
- **Limitations:**
  - a bearer token (Snowflake programmatic access token or key-pair JWT, Databricks token, Google access token); tokens are not refreshed
  - tested against a local server that speaks each API's shape, not against the live services
- **Conformance tests:**
  - `apps/pipeline-cli/tests/warehouse_connectors.rs::each_warehouse_round_trips_through_its_api`
  - `crates/connectors/src/warehouse_io.rs::names_are_checked_and_quoted_per_warehouse`

## `sqlserver`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | — |
| write | yes | — | — |
| incremental_read | yes | cursor=monotonic | source column must be monotonic |
| predicate_pushdown | no | — | filters run in the executor |

- **Configuration schema:** `sqlserver/v1`; secret references: `url`.
- **State:** incremental cursor is committed after durable sink effect.
- **Retries:** no automatic retry; a failed run rolls back and reruns from the last checkpoint.
- **Limitations:**
  - MERGE upserts need a unique key on the target
  - explicit values for IDENTITY columns are not written
  - source queries cannot end in ORDER BY
- **Conformance tests:**
  - `apps/pipeline-cli/tests/contract.rs::contract_sqlserver`
  - `apps/pipeline-cli/tests/sqlserver.rs::sqlserver_types_incremental_upsert_and_replace`

## `sqlserver_cdc`

| Capability | Supported | Parameters | Limitations |
| --- | --- | --- | --- |
| read | yes | — | one table per pipeline; inserts, updates and deletes as rows with _op; reads what the capture holds, no initial snapshot |
| cdc | yes | ordering=commit order | reads SQL Server change tables (sys.sp_cdc_enable_table, run by SQL Server Agent); the captured column list is fixed when capture is enabled |
| write | no | — | a source only |

- **Configuration schema:** `sqlserver_cdc/v1`; secret references: `url`.
- **State:** the LSN is the checkpoint, saved after the sink commit; a crash in between re-delivers, which a keyed sink applies idempotently.
- **Retries:** caller-managed; a read whose checkpoint was not saved is delivered again.
- **Limitations:**
  - needs SQL Server Agent and capture enabled for the database and the table
  - changes removed by the capture cleanup before a run stop it (PLAT-CDC-003)
- **Conformance tests:**
  - `apps/pipeline-cli/tests/cdc_mysql_sqlserver.rs::sqlserver_changes_are_replicated_in_commit_order`
  - `crates/connectors/src/change_rows.rs::transactions_stay_whole_and_stop_once_enough_is_read`
