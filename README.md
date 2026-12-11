# Configurable Rust Data Platform — TRUE FULL v9

This is the corrected full deliverable package, created using the supplied source document as the terminology/framing baseline.

The source establishes that the platform is an engineering and operational contract for architecture review, implementation, testing, deployment and production support; is independent of customer engagements, migration projects and single vendors; serves heterogeneous workloads; and requires explicit configuration, validation, failure/recovery, observability, governance, testing and production-readiness behavior.

This package expands those principles into substantive multi-section documents, architecture specifications, configuration contracts, engineering roadmap, ADRs, connector/executor specifications, examples, diagrams and presentations.

**Architecture law: Pipeline definition describes WHAT. The planner decides HOW.**

## Quick start

```bash
cargo test --workspace
cargo run -p pipeline-cli -- validate configs/lean-csv-to-postgres.yaml

# The plan, the workload class, the executor choice (with rejected executors)
# and the policy checks
cargo run -p pipeline-cli -- explain configs/lean-csv-to-postgres.yaml          # text
cargo run -p pipeline-cli -- explain --json configs/lean-csv-to-postgres.yaml   # JSON with the plan hash

# End to end against the Compose PostgreSQL
docker compose up -d --wait postgres
export CDP_SECRET_LEAN_PG_URL=postgres://platform:platform@localhost:55432/platform_test
cargo run -p pipeline-cli -- run configs/lean-csv-to-postgres.yaml

# Upgrade an older document to platform/v2
cargo run -p pipeline-cli -- migrate old-pipeline.yaml > pipeline.yaml
```

Explain output and every run's evidence record the pipeline's **workload class** (E3-2), with the rule that decided it and the traits observed. The classes are `streaming`, `analytical`, `replication`, `incremental_sync`, `file_feed` and `bulk_load`; they come from the lifecycle, the execution mode, the source's capabilities and configuration, and the operators:

```text
Workload: incremental_sync (incremental cursor on a scheduled pipeline; postgresql supports incremental reads); traits: stateful_cursor, keyed_writes
```

Pipelines use the `platform/v2` contract (ADR-0010): `profile` (capability set), `lifecycle` (`one_time`, `scheduled`, `continuous`) and optional `execution` (`batch`, `incremental`, `streaming`, `hybrid`), or a `solution` template that fills them in. Credentials are never written inline. A config value can reference a secret instead:

| Reference | Source |
| --- | --- |
| `secret://<name>` | Environment variable `CDP_SECRET_<NAME>` |
| `secret://env/<VAR>` | Any environment variable |
| `secret://file/<name>` | A mounted file in `CDP_SECRET_DIR` (default `/run/secrets`, the Docker and Kubernetes layout) |
| `secret://vault/<mount>/<path>#<field>` | HashiCorp Vault or OpenBao KV v2 at `VAULT_ADDR`, with `VAULT_TOKEN` or `VAULT_TOKEN_FILE`, and optionally `VAULT_NAMESPACE` and `VAULT_CACERT` (https is required for remote hosts) |
| `secret://aws/<secret-id or ARN>[#field]` | AWS Secrets Manager in `AWS_REGION` (an ARN carries its own region), signed with the workload's IAM role (EKS web identity, ECS task role or EC2 instance profile) or `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` |
| `secret://azure/<vault>/<name>[/<version>][#field]` | Azure Key Vault `https://<vault>.vault.azure.net`, as the workload's managed identity or AKS workload identity, or with `AZURE_TENANT_ID`, `AZURE_CLIENT_ID` and `AZURE_CLIENT_SECRET` |
| `secret://gcp/<project>/<secret>[/<version>][#field]` | Google Cloud Secret Manager (version `latest` by default), as the workload identity from the metadata server, or with `gcloud auth application-default login` credentials. Service-account key files are refused. |

`#field` reads one field of a secret stored as JSON, such as `secret://aws/pilot/orders-db#url`.

Each organisation usually runs its own deployment against its own cloud. `CDP_SECRET_PROVIDERS` limits a deployment to the providers that organisation uses, for example `CDP_SECRET_PROVIDERS=azure,file`. A reference to any other provider then fails with `PLAT-SECRET-006`. [`docs/operations/SECRETS.md`](docs/operations/SECRETS.md) has the set-up and the IAM roles for each cloud.

Every resolved secret, including the password inside a connection URL, is scrubbed from diagnostics, explain output and evidence bundles. An automated audit seeds real passwords and searches every output for them. See `docs/TARGET_ARCHITECTURE.md` and `docs/IMPLEMENTATION_PLAN.md`.

Transformations can filter, derive and project with SQL-like expressions; see `docs/reference/expressions.md`. Analysts can write a step as one `SELECT` with `type: sql`; see `docs/reference/sql.md`. A mapping workbook can generate pipelines: see `docs/migration/MAPPING.md`. Continuous polling pipelines run with `pipeline-cli run-continuous`; see `docs/operations/CONTINUOUS.md`.

Joins, lookups, aggregates, windows, normalize (columns to rows) and denormalize (rows to columns) run on the DataFusion executor. It needs a build with `--features datafusion` (the container image is one) and the `standard`, `analytical` or `enterprise` profile. The planner picks the executor and records why in `explain`; the `lean` profile refuses these operators before reading. See [`docs/reference/transformations.md`](docs/reference/transformations.md) and ADR-0012. A conformance suite checks that the native and DataFusion executors give the same rows, in the same order, on every operator both run.

### Running from Airflow, Dagster or cron

`pipeline-cli run --json` prints one JSON report and exits with a stable code:
- 0: succeeded.
- 3: invalid pipeline; don't retry.
- 4: source or target unavailable; retry later.
- 5: data rejected.
- 6: already running.

`integrations/python` provides an Airflow operator (`CdpRunOperator`) and a Dagster resource (`CdpResource`) that map these codes to each scheduler's retry behaviour. See [docs/operations/ORCHESTRATORS.md](docs/operations/ORCHESTRATORS.md).

### Memory policy

Each profile sets how much memory a run may use (E1-6):

| Profile | Batch size | Batches in flight per reader | Memory budget | DataFusion pool |
| --- | --- | --- | --- | --- |
| `lean` | 8,192 | 2 | 512 MiB | 256 MiB |
| `standard` | 8,192 | 4 | 2 GiB | 1 GiB |
| `analytical`, `enterprise` | 32,768 | 8 | 8 GiB | 4 GiB |

- **Batches:** a source's own `batch_size` or `in_flight` wins over its profile's.
- **Backpressure:** database readers wait once their in-flight batches are queued, so a slow sink holds them back instead of buffering.
- **Spilling:** DataFusion sorts, joins and aggregates spill to disk beyond the pool.
- **Budget check:** the evidence records the policy and the peak memory. A run whose peak exceeds the budget is flagged with `PLAT-MEM-001`.
- **Overrides:** `CDP_MEMORY_LIMIT_MB` and `CDP_DATAFUSION_MEMORY_MB` change the budget and the pool for a deployment, for example to match a container's limit.
- **Tested:** the 10M-row performance test checks that a Lean run stays inside its budget.

### Starting from a solution template

```sh
pipeline-cli init --solution scheduled-elt --name orders-nightly --out pipelines/orders-nightly.yaml
```

| Solution | What the template does |
| --- | --- |
| `one-time-ingestion` | CSV files into a table once, with quarantine for bad records |
| `scheduled-elt` | Nightly incremental copy by an `updated_at` cursor, upserted, with schema evolution |
| `bi-data-product` | Completed orders aggregated by region and day, quality-gated, into a partitioned dataset |
| `cdc-realtime` | Changes polled every minute and upserted (log-based CDC follows in E11) |
| `aiml-data-product` | Per-customer features from windows and aggregates, written as Parquet |
| `data-marketplace` | Partner files collected over SFTP every 15 minutes, checked and published |

The templates are in `templates/`. Each one validates and plans as shipped, and a test dry-runs each one on sample orders. Replace the `secret://` names and paths with your own.

### Editor support

`schemas/platform-v2.schema.json` is the JSON Schema of pipeline documents. `pipeline-cli schema` prints the same schema.

With the YAML extension (`redhat.vscode-yaml`), VS Code checks pipelines as you type:
- it flags misspelled keys, unknown connectors and transformation types, and invalid values;
- it completes every connector's and transformation's options, with descriptions.

The repository's `.vscode/settings.json` applies the schema to `configs/`, `pipelines/` and `*.pipeline.yaml` files. Any other file can opt in with a first line:

```yaml
# yaml-language-server: $schema=https://raw.githubusercontent.com/NgenSaaS/cdp_v9/main/schemas/platform-v2.schema.json
```

### File sources

`csv` and `json` sources stream Arrow record batches (ADR-0009), so memory is bounded by `batch_size` (default 8192) rather than the file size. A sort holds all rows, and deduplication keeps its seen keys.

| Option | Sources | Meaning |
| --- | --- | --- |
| `path` | both | Input file |
| `delimiter`, `has_headers` | csv | One ASCII character (default `,`); without headers, columns are `column_1..N`. CSV columns are text, so use a `cast` to type them |
| `fields`, `max_bytes` | json | Keep only these keys; refuse inputs larger than this. JSON Lines stream; a JSON array is read whole |
| `batch_size` | both | Records per batch, 1 to 1,000,000 |
| `on_malformed` | both | `fail` (default), `skip`, or `quarantine` |
| `quarantine_path` | both | Required with `quarantine`: JSON Lines of `{line, reason, raw}` for each rejected record |

Diagnostics name the line and the reason, never the record's values. In JSON, the first batch fixes the schema: a key missing later becomes NULL, and a new key fails with `PLAT-SRC-004`.

### Excel, Parquet, fixed-width and file feeds

```yaml
source:
  connector: csv                      # also json, excel, parquet, fixed_width
  config:
    path: /data/inbox/orders-*.csv    # wildcards: matching files are loaded in name order
    archive: { directory: /data/archive }   # moved only after the run commits
---
source: { connector: excel, config: { path: q1.xlsx, sheet: Orders, skip_rows: 1 } }
source:
  connector: fixed_width
  config:
    path: bank.txt
    skip_lines: 1
    columns: [{ name: account, width: 10 }, { name: amount, start: 11, length: 12 }]
sink: { connector: parquet, config: { path: lake/orders-{run_id}.parquet, compression: zstd } }
```

- **Columns:** Excel and fixed-width columns arrive as text, like CSV; type them with `cast`. Parquet keeps its own types.
- **Wildcards:** the first file of a pattern fixes the columns. A later file with different columns fails the run, and the message names that file.
- **No matching files:** the run fails with `PLAT-SRC-005`.
- **Archiving:** files move to the archive only after the sink and the checkpoint have committed, and the evidence bundle lists them.
- **Parquet sink:** writes a temporary file and renames it into place on commit, so readers never see a half-written file.

### Partitioned Parquet datasets

```yaml
sink:
  connector: parquet
  config:
    path: s3://lake/orders          # a folder, local or object storage
    partition_by: [region, order_date]
    max_file_rows: 1000000          # default; also max_file_mb (256) and max_open_files (32)
```

This writes `region=North/order_date=2026-12-05/part-<run>-00000.parquet` files plus a manifest per run, `_manifests/<run>.json`.
- **Layout:** Spark, Trino and DataFusion read the folders as Hive partitions. The partition columns live in the path, not in the files.
- **No partial files:**
  - Files are written under `_staging/`, which query engines ignore.
  - At commit, each file moves into place whole, and the manifest goes last. Readers that follow manifests see a run entirely or not at all.
  - A run that stops before its manifest is cleaned up by the next run. The evidence records this as `PLAT-SINK-002`.
- **Writes are appends:**
  - Each run adds its files.
  - Nothing is overwritten, so a backfill into a dataset adds a second copy of its range. Delete the affected partitions first.
  - A dataset should have one writing pipeline.

### Object storage: S3, MinIO, Azure and GCS

Every file connector, and the Parquet sink, also takes an object URL as its `path`. A pipeline that runs on local disk runs unchanged on object storage.

```yaml
source:
  connector: csv
  config:
    path: s3://landing/orders/orders-*.csv      # gs://bucket/.., az://container/.., abfss://container@account.dfs.core.windows.net/..
    archive: { directory: s3://landing/archive }
    storage:                                    # optional: otherwise the environment or instance identity
      aws_region: ap-south-1
      aws_endpoint: https://minio.internal:9000   # MinIO and other S3-compatible stores
      aws_access_key_id: secret://landing-key
      aws_secret_access_key: secret://landing-secret
sink: { connector: parquet, config: { path: "s3://lake/orders/{run_id}.parquet" } }
```

- **Credentials:**
  - They come from the standard environment variables (`AWS_*`, `AZURE_STORAGE_*`, `GOOGLE_*`) or from workload identity.
  - Alternatively, give them in `storage` with the store's own setting names, as `secret://` references. Inline keys are refused.
- **Reading:**
  - Wildcards match within one level of the key, and objects load in key order.
  - Each object is staged on local disk (`CDP_OBJECT_STAGING`, default the temporary directory), then removed after the run.
  - Archiving moves objects within the same bucket after the commit.
- **Writing:** the Parquet sink uploads the finished file at commit in one multipart upload. Readers never see a partial object.
- **TLS:** an `http://` endpoint is refused unless it is local (`PLAT-TLS-001`).
- **Build:** this needs `--features object-store`. The container image includes it.

### PostgreSQL

```yaml
source:
  connector: postgresql
  config:
    url: secret://source-db          # never inline credentials
    table: public.orders             # or query: "SELECT ... FROM ..."
    columns: [id, customer_id, amount, updated_at]   # optional
    incremental: { column: updated_at, after: "2024-06-30 23:59:59+00" }
    partition: { column: id, partitions: 4 }         # parallel, one consistent snapshot
sink:
  connector: postgresql
  config:
    url: secret://warehouse
    table: analytics.orders
    keys: [id]                       # upsert; omit for append
    tls_ca_file: /etc/cdp/ca.pem     # private CA, optional
```

- **Sink:** binary `COPY` in one transaction, about 40× faster than row inserts (1M rows in 4.4 s against 183 s; 10M rows in 40 s, at a 16 MiB peak).
  - With `keys`, rows go to a staging table and merge with `INSERT ... ON CONFLICT`. When a key repeats in the input, the last row wins.
  - Columns match the target by name.
  - A value the target type cannot take fails the run with `PLAT-PG-004`. The message names the column, never the value.
- **Source:**
  - Reads through a server-side cursor in `batch_size` rows.
  - `numeric(p,s)` arrives as an exact decimal; `numeric` without a precision, and types the connector does not decode, arrive as text.
  - Incremental reads run in cursor order, and the reader reports the largest cursor value for the next run.
- **TLS:**
  - Remote hosts always use TLS with certificate and host-name verification (`sslmode=verify-full` behaviour).
  - Plaintext is only for `localhost`, or with `CDP_ALLOW_INSECURE_TLS=1` in development.
  - `PLAT-TLS-001` refuses `sslmode=disable` for a remote host.

### MySQL and MariaDB

`connector: mysql` works as a source and as a sink, with the same settings as PostgreSQL:
- **Source:** `table` or `query`, `columns`, and `incremental: {column, after, lookback}`, where `lookback` is a number or text like `'10 minutes'`.
- **Sink:** `table`, `keys` (upsert with `ON DUPLICATE KEY UPDATE`; the last row for a key wins), and `mode: append | upsert | replace`. All writes commit in one transaction.
- **Types:**
  - `DECIMAL` and `BIGINT UNSIGNED` stay exact.
  - `DATETIME(6)` keeps microseconds.
  - `TIMESTAMP` is read and written in UTC.
  - Zero dates (`0000-00-00`) are read as null.
- **Sessions** run in UTC with strict SQL mode, so a bad value fails the run instead of being truncated. The error names the column, never the value.
- **TLS:** remote hosts need verified TLS, with an optional `tls_ca_file`.
- **Not yet:** partitioned parallel reads, since MySQL can't share a snapshot across connections.

### SQL Server

`connector: sqlserver` works as a source and as a sink, with the same settings as MySQL:
- **URL:** an ADO.NET string (`server=tcp:host,1433;database=sales;user=..;password=..`) or `sqlserver://user:password@host:1433/sales`, normally given as a `secret://` reference.
- **Source:** `table` (`table`, `schema.table` or `database.schema.table`) or `query`, `columns`, and `incremental: {column, after, lookback}`. The query is described first, so every batch has the declared types.
- **Sink:** `table`, `keys` (upsert through a session temp table and `MERGE`; the last row for a key wins), and `mode: append | upsert | replace`. All writes commit in one transaction.
- **Types:**
  - `DECIMAL`, `NUMERIC` and `MONEY` stay exact.
  - `DATETIME2` keeps microseconds; `DATETIMEOFFSET` is read as UTC.
  - `TIME` is read as text, and `geography`, `geometry` and `hierarchyid` as their text form.
- **Sessions** run with `ANSI_WARNINGS`, `ARITHABORT` and `XACT_ABORT` on, so a bad value fails the run instead of being truncated. The error names the column, never the value.
- **TLS:** remote hosts need encryption with a verified certificate, with an optional `tls_ca_file`. `PLAT-TLS-001` refuses `encrypt=false` or `TrustServerCertificate=true` for a remote host.
- **Not yet:** explicit values for `IDENTITY` columns, source queries that end in `ORDER BY`, and bulk copy (writes are parameterised multi-row inserts).

### PostgreSQL change data capture

`connector: postgresql_cdc` follows one table through logical replication and applies inserts, updates and deletes to a keyed PostgreSQL sink.

```yaml
spec:
  lifecycle: continuous
  execution: batch
  poll_interval: 5s
  state: { checkpoint: true }
  source:
    connector: postgresql_cdc
    config: { url: secret://crm, table: public.orders, slot: cdp_orders, publication: cdp_orders_pub }
  sink:
    connector: postgresql
    config: { url: secret://warehouse, table: orders, keys: [id], deletes: { column: _op, value: delete } }
```

- **Run it** with `pipeline-cli run-continuous`, or schedule it. Each run reads the committed transactions pending on the slot, in commit order, and never stops inside one.
- **Rows:** each change is a row of the table's columns plus `_op` (`insert`, `update`, `delete`). A delete carries the key (every column with `REPLICA IDENTITY FULL`); an update that changes the key becomes a delete and an insert. Within a run the last change of each key wins.
- **Delivery:** the slot advances only after the sink commit and the checkpoint. A crash in between re-delivers the same transactions, which the keyed sink applies again without changing the result.
- **Fails loudly:** a `TRUNCATE`, or a TOASTed value the server did not send (`ALTER TABLE ... REPLICA IDENTITY FULL` fixes it), stops the run with `PLAT-CDC-003`. A change to the column list ends the run before that transaction; the next run starts with the new columns.
- **Needs:** `wal_level=logical`, a role with `REPLICATION` (and ownership of the table if the publication is to be created), one slot per pipeline. An unused slot holds back WAL on the source: drop it with `pg_drop_replication_slot` when a pipeline is retired.
- **Not yet:** an initial snapshot (load the table with a normal `postgresql` pipeline first, then start CDC), and several tables per pipeline.

### SFTP

`connector: sftp` reads partner file drops and delivers Parquet back.

```yaml
source:
  connector: sftp
  config:
    url: secret://partner-sftp                 # sftp://user[:password]@host[:port]
    host_key: "ssh-ed25519 AAAAC3Nza..."       # or SHA256:..., a list, or known_hosts: <file>
    private_key: secret://file/partner-key     # optional; otherwise the URL's password
    path: /outgoing/sales_*.csv
    format: csv                                # csv, json, excel, parquet or fixed_width
    archive: { directory: /outgoing/done }     # remote move after the run commits
```

- **Host keys:** the server's host key is always checked. A connection with no `host_key` or `known_hosts` is refused (`PLAT-TLS-002`), and a mismatch names the key the server presented.
- **Downloads:**
  - Files are downloaded to `CDP_SFTP_STAGING` (or `staging`) before they are read.
  - A broken transfer resumes where it stopped, within the run or in the next run, if the remote file is unchanged. Transfers reconnect up to three times.
  - Remote files are archived only after the run commits.
- **Sink:** writes one Parquet file per run (`path` may contain `{run_id}`). It uploads to `<path>.part`, resuming after a dropped connection, and renames the file into place when it's complete.

### REST APIs

`connector: api` reads a SaaS feed or internal service that returns JSON records, page by page.

```yaml
source:
  connector: api
  config:
    url: https://api.example.com/v1/orders
    auth: { type: bearer, token: secret://orders-token }   # api_key, bearer, basic or oauth2
    records: data.items                                    # dot path to the array (default: the body)
    pagination: { type: cursor, param: cursor, next: meta.next, size_param: limit, size: 200 }
    incremental: { column: updated_at, param: updated_since }
    rate_limit: { requests_per_second: 5 }
```

- **Authentication:** `api_key` (`in: header|query`, `name`, `value`), `bearer` (`token`), `basic` (`username`, `password`) or `oauth2` client credentials (`token_url`, `client_id`, `client_secret`, `scope`; the token is fetched once and again after a 401). Every secret is a `secret://` reference. Credentials go only over https or to a loopback address (`PLAT-TLS-001`).
- **Paging:** `page` (`param`, `start`), `offset`, `cursor` (`next` names the response field) and `link` (a response field, or the `Link: rel="next"` header). A short or empty page ends page and offset paging. `max_pages` (default 10,000) stops a feed that never ends (`PLAT-API-005`).
- **Incremental:** the largest value of `column` is the cursor, committed after the sink like a database cursor. The next run sends it in `param`; `lookback` re-reads a window (a number, or `10 minutes` for RFC 3339 cursors). `backfill` uses `from` and `to_param`.
- **Limits and retries:** `rate_limit` spaces the calls. A 429 waits for `Retry-After`; 5xx and network errors back off, four retries by default (`retry.attempts`, `retry.max_wait_seconds`).
- **Errors:** `PLAT-API-002` unreachable or failing, `-003` a response that is not JSON records, `-004` credentials refused. Messages name the host and the status, never the query, the credentials or the body.
- **Staging:** pages are written to a local temporary file before the run reads them, so a failed call never leaves a partial load.

### Oracle, Db2, SAP HANA and other databases (ODBC)

`connector: odbc` reads from and writes to any database with an ODBC driver, in builds made with `--features odbc` (the container image is one):
- **URL:** the driver's connection string, such as `Driver={IBM DB2 ODBC DRIVER};Hostname=..;Security=SSL;..`, given as a `secret://` reference.
- **Source:**
  - Settings are the same as for the other databases, plus `column_types` to set a column's type and `max_text_bytes` for long text.
  - Decimals stay exact, and vendor types without a mapping are read as text.
- **Sink:** `append` or `replace`, in one transaction. It doesn't upsert.
- **TLS:** the driver's. For a remote host the connector refuses settings that turn TLS off.

[`docs/reference/odbc.md`](docs/reference/odbc.md) has the type map for Oracle, Db2 and HANA, the driver set-up and the TLS rules.

### NATS JetStream sink

`connector: nats` publishes one JSON message per row to a JetStream stream and waits for the stream to acknowledge every one. Build with `--features nats`.

```yaml
sink:
  connector: nats
  config:
    url: secret://nats-url        # nats://host:4222
    stream: ORDERS                # must capture the subject
    subject: orders.rows          # no wildcards
    message_id: order_id          # optional: a column used as the message id
    create_stream: false          # true creates the stream when missing
```

Delivery is at least once. Every message carries a `Nats-Msg-Id`; with `message_id` set to a key column the stream drops a repeat inside its duplicate window, so rerunning the same rows adds nothing. Without it the id is the run id and row number, which only protects a retried publish within one run. Messages published before a failure stay in the stream. 
### NATS JetStream source

`connector: nats` as a source reads the JSON objects of a stream, one row per message. Each run reads from the last stream sequence a completed run delivered, so a message is delivered to a completed run once. The offset is the platform's own checkpoint: the run's consumer is throwaway and acknowledges nothing, so a run that fails before its checkpoint reads the same messages again.

```yaml
source:
  connector: nats
  config:
    url: secret://nats-url
    stream: ORDERS
    subject: orders.>            # optional filter
    start: first                 # first run: from the start (default) or new
    max_messages: 10000          # per run
    include_metadata: false      # true adds _stream_sequence and _subject
```

A message that is not a JSON object stops the run (`PLAT-NATS-008`). If the stream's retention removed messages after the checkpoint, the run stops with `PLAT-NATS-007` instead of skipping them silently. Run it on a schedule or with `run-continuous`. Build with `--features nats`. `format: debezium` reads Debezium change events (see below).

### Kafka source and sink

`connector: kafka` reads or writes one partition of a topic. As a source it works like the JetStream source: the offset is the platform's checkpoint (the last offset a completed run delivered), no consumer group is used, and records removed by retention after the checkpoint stop the run with `PLAT-KAFKA-007`. As a sink it publishes one JSON record per row, with an optional `key` column as the record key, and waits for the broker's acknowledgement.

```yaml
source:
  connector: kafka
  config:
    url: secret://kafka-brokers     # host:9092[,host:9092]
    topic: orders
    partition: 0                    # one partition per pipeline
    start: first                    # first run: earliest (default) or new
    max_messages: 10000
---
sink:
  connector: kafka
  config: { url: secret://kafka-brokers, topic: orders-out, key: order_id, create_topic: true }
```

Security: a broker that is not on this machine is reached over TLS, verified against the system roots (or `tls_ca_file`, a PEM file of CAs). Plaintext to a remote broker is refused (`PLAT-TLS-001`) unless `tls: false` and `CDP_ALLOW_INSECURE_TLS=1` (development only), and SASL credentials are never sent over plaintext to a remote broker. Credentials are `secret://` references; inline ones are refused.

```yaml
config:
  url: secret://kafka-brokers          # broker.example.org:9093
  topic: orders
  tls_ca_file: /etc/cdp/kafka-ca.pem   # optional
  sasl:
    mechanism: scram-sha-512           # plain | scram-sha-256 | scram-sha-512
    username: secret://kafka-user
    password: secret://kafka-password
```

Limits: one partition per pipeline (run several pipelines for several partitions), no client-certificate (mutual TLS) or OAUTHBEARER sign-in, and publishing is at least once. SASL PLAIN over TLS is tested against a real broker in CI; SCRAM is implemented by the Kafka client library and is not tested against a live broker here. Build with `--features kafka`.

### Debezium change events

`format: debezium` on a `nats` or `kafka` source turns Debezium events into rows. A row holds the image after the change (before it, for a delete) plus `__op` (`c`, `u`, `d`, `r`) and `__ts_ms`. Events with or without the `schema`/`payload` wrapper are read; tombstones and truncates carry no row; anything else stops the run with `PLAT-DBZ-001`. A sink with `keys` applies `c`, `u` and `r` as upserts. The PostgreSQL sink also applies deletes: give it `mode: upsert`, `keys` and `deletes: { column: __op, value: d }`, and a delete removes its key (the last change to a key within a run decides). Other sinks (MySQL, SQL Server, files) have no `deletes`: they write a delete as an ordinary row with `__op: d`, so filter on `__op` or route deletes to a separate pipeline. The target table needs the `__op` and `__ts_ms` columns when the sink writes them, as in the PostgreSQL example above. Run the Debezium connector itself (MySQL, SQL Server, Oracle) as you already do; this platform reads what it publishes.

### Capabilities and limitations of every connector

[`docs/reference/connectors.md`](docs/reference/connectors.md) lists what each connector supports, its limitations and the tests that prove it. It is generated from the connector registry and checked by a test. Every database connector also passes the shared contract suite in `apps/pipeline-cli/tests/contract.rs`.

### Run state, incremental loads and reruns

- **One owner per pipeline:** a run takes the pipeline's lease first, and a second runner gets `PLAT-STATE-001`.
  - State lives in `CDP_STATE_URL` (a PostgreSQL database, schema `cdp_state`), or else in `CDP_STATE_DIR` (default `.cdp-state`) on a single machine.
  - A crashed run releases its lease automatically: the server drops its advisory lock, or the OS drops its file lock.
  - A fencing token that only grows stops a stale runner from committing (`PLAT-STATE-002`).
- **Incremental sources:** an `incremental` source without `after` resumes from the committed cursor. The checkpoint is saved only after the sink has committed.
  - If the process dies between the two, the next run re-reads from the previous cursor, and keyed upserts make that safe: nothing is lost or duplicated.
  - Use `lookback: '10 minutes'` to re-read a window before the cursor. This catches rows committed late with earlier values.
- **Sink modes:**
  - `upsert` (with `keys`) updates only rows whose values changed, so rerunning a completed run reports 0 rows affected.
  - `replace` stages the rows, then truncates and refills the target in the same transaction. An empty input empties the target.
  - `append` adds rows and is the only mode where a rerun duplicates.
- **Recovery suite:** `tests/recovery.rs` kills runs at every phase and checks that the rerun leaves each row exactly once. It runs in CI and nightly, five rounds on a release build.
  - **Phases:** after the first write, before and after the sink commit, after the checkpoint, and halfway through a dataset publish.
  - **Scenarios:** files into a keyed table, an incremental table, and a partitioned dataset.
  - **How it crashes:** the `CDP_TEST_CRASH_AT=<phase>` crash points abort the process the way a kill would. They are for tests only.
- **Schema drift:** every run checks its output columns against the last committed run's, before writing anything. Each checkpoint keeps the schema it wrote. The sink's `schema_drift` setting decides what happens:

  | `schema_drift` | New column | Removed column | Type change |
  | --- | --- | --- | --- |
  | `warn` (default) | written | not written | written |
  | `fail` | run fails (`PLAT-DRIFT-001`) | run fails | run fails |
  | `ignore_new` | dropped | not written | run fails |
  | `evolve` | added to the table as a nullable column (PostgreSQL, MySQL, SQL Server), then written | not written | run fails |

  Every change is recorded in the evidence. Files and datasets simply carry the new columns.
- **Backfill:** `pipeline-cli backfill pipeline.yaml --from 2026-11-01 --to 2026-12-01` reloads a range of an incremental source.
  - The range is `from` inclusive and `to` exclusive. Leave out `--to` to read up to the latest row.
  - The values are compared using the cursor column's own type.
  - The live cursor is neither read nor moved, and the backfill holds its own lease, so scheduled runs carry on.
  - The evidence bundle records the range.
  - A backfill is refused when it would lose or duplicate loaded rows (`PLAT-BKF-002`): a `replace` sink, or a database sink without `keys`.

### Quality rules, evidence and reconciliation

```yaml
transformations:
  - type: quality
    rules:
      - { name: email_valid, check: "email like '%@%'", on_fail: quarantine }
      - { name: one_row_per_id, unique: [id], on_fail: quarantine }
      - { name: amount_positive, check: "amount > 0", on_fail: warn }
      - { name: id_present, check: "id is not null", on_fail: fail }
    quarantine: { table: quality_rejects }   # or { path: rejects.jsonl }; default: the run's evidence folder
sink:
  connector: postgresql
  config:
    table: orders
    keys: [id]
    reconcile: { keys: [id], sums: [amount], hash: [status, updated_at], ranges: 10, on_mismatch: fail }
```

- **Quality rules** come in three kinds:
  - `warn` counts the failing rows and keeps them.
  - `quarantine` removes the rows and stores each one with the rules it broke as reason codes.
  - `fail` stops the run before anything is committed (`PLAT-QUAL-001`).
- **Evidence:** every run, successful or not, writes `evidence.json` and a readable `evidence.html` to `CDP_EVIDENCE_DIR/<pipeline>/<run id>/` (default `.cdp-evidence`). The bundle covers:
  - row counts, timings, rows per second and peak memory, the executor and plan hash, and the full explain;
  - quality results;
  - the checkpoint before and after, the sink mode and connection security;
  - reconciliation and diagnostics.

  Once the run is planned, the bundle also holds `plan.json`: the IR and physical plan the run executed, which hash to the recorded plan hash. A worker keeps it with the job, so `GET /v1/runs/{id}/artifacts/plan.json` shows what an earlier run did even after the pipeline has changed.

  It never contains row values or connection settings.
- **Performance acceptance:** a CI job loads 10 million CSV rows into PostgreSQL in a release build. It checks that peak memory stays flat when the input grows tenfold, and that the COPY sink is at least five times faster than row-by-row inserts. The figures are in the job summary and the `perf-report` artifact.
- **Reconciliation:** for a PostgreSQL source, after the commit the run compares the full source with the target. For each key range it checks row counts, column sums and an order-independent hash.
  - The result is the sign-off table in `evidence.html`.
  - With `on_mismatch: fail`, the run is marked failed (`PLAT-RECON-001`). The data stays committed and the bundle shows which ranges differ.

### Run parameters

A document can declare typed parameters and use them anywhere else in `spec` as `${name}`. This lets one file load any date range without being edited:

```yaml
spec:
  parameters:
    from: { type: date }                       # required: no default
    to: { type: date, default: '2099-01-01' }
    region: { default: north, env: CDP_REGION } # string; read from CDP_REGION if set
  source:
    connector: postgresql
    config:
      url: secret://warehouse
      query: "SELECT * FROM sales WHERE day >= '${from}' AND day < '${to}' AND region = '${region}'"
  sink: { connector: parquet, config: { path: 'exports/sales-${from}.parquet' } }
```

```sh
pipeline-cli run sales.yaml --param from=2026-11-01 --param to=2026-12-01
pipeline-cli run daily.yaml --as-of 2026-12-04        # ${run.date} is 2026-12-04
pipeline-cli trigger sales --param from=2026-11-01    # checked now, applied by the worker
```

- **Types:** `string` (the default), `integer`, `date` (`YYYY-MM-DD`) and `timestamp` (`YYYY-MM-DD HH:MM:SS`). A value that doesn't match its type is refused before anything runs.
- **Where values come from:** `--param name=value` (or the trigger), then the environment variable named by `env`, then `default`. A parameter with none of these is an error (`PLAT-PARAM-002`). So is a value for a parameter the document does not declare (`PLAT-PARAM-001`).
- **Built-ins:** `${run.date}` and `${run.timestamp}` give the run's as-of time in UTC. For a scheduled job, that is the job's fire time, not the clock, so a retried nightly run loads the same day. `--as-of` sets it from the command line.
- **Offsets:** dates and timestamps can be moved: `${run.date - 1d}`, `${window_end + 6h}` (units `d`, `h`, `m`; hours and minutes on timestamps only).
- **Integers:** a value that is exactly one integer placeholder, such as `batch_size: "${limit}"`, becomes a number.
- **Literal `${`:** write `$${`.
- **Safety:** string values may not contain quotes, semicolons, backslashes or line breaks, so a value cannot change the shape of a SQL statement. Parameters are not for secrets: their values are recorded in the plan and in the evidence's `parameters`. Use `secret://` for credentials.
- **Registered pipelines** need a default or `env` for every parameter, so scheduled runs can render. A trigger can override any of them; each job keeps the values it was given.

### Environments and promotion

Each environment (dev, test, prod) has its own control database. A pipeline is promoted between them as **the same document**, and each environment's **overlay** says where it reads and writes. Nothing is edited on the way, so what was tested is what runs.

```sh
# dev
pipeline-cli export orders --environment dev --out orders.bundle.json
# test, then prod
pipeline-cli import orders.bundle.json --overlay overlays/prod.yaml
pipeline-cli worker --overlay overlays/prod.yaml      # or CDP_OVERLAY=overlays/prod.yaml
```

```yaml
apiVersion: platform/v2
kind: Overlay
metadata: { name: prod }
spec:
  parameters: { minimum: 1000 }          # defaults for parameters the pipeline declares
  defaults:                              # patched into every pipeline
    sink: { config: { schema: prod } }
  pipelines:
    orders:
      source: { config: { path: /data/prod/orders.csv } }
```

- **What an overlay can change:** `source.config` and `sink.config` (a JSON merge patch: objects merge, `null` removes) and the defaults of declared parameters. It cannot touch transformations, lifecycle, schedule or connectors (`PLAT-ENV-001`), so the logic cannot drift between environments. Credentials stay `secret://` references, resolved by each environment's own secret provider.
- **Bundles:** `export` packs a version with its SHA-256. `import` refuses a bundle whose document no longer matches its hash (`PLAT-ENV-002`), checks the document with this environment's overlay, and registers it. Importing the same bundle again changes nothing, and each imported version records where it came from.
- **Same version everywhere:** the registry's hash for a promoted document is identical in every environment. Every run's evidence records `document_hash` (the version that ran), `environment` and `overlay_hash`, so a run can be tied to the version and the overlay that produced it.
- **Overlays on every command:** `--overlay` (or `CDP_OVERLAY`) works on `validate`, `explain`, `dry-run`, `run`, `backfill`, `register`, `import` and `worker`. A missing or invalid overlay file is an error, never a silent run against the wrong settings.

### Scheduling and workers

```yaml
spec:
  lifecycle: scheduled
  schedule:
    cron: "0 2 * * *"
    timezone: Asia/Kolkata
    misfire: run_once        # run_once (default) | catch_up | skip
    depends_on: [extract-orders]
    retries: 2               # default 2, at most 10
```

The control plane keeps its state in PostgreSQL (`CDP_CONTROL_URL`, schema `CDP_CONTROL_SCHEMA`, default `cdp_control`); the tables are created on first use.

```sh
pipeline-cli register pipeline.yaml   # new version when the document changes
pipeline-cli scheduler                # queue due runs; run several, one acts at a time
pipeline-cli worker --concurrency 4   # claim and run queued jobs
pipeline-cli trigger orders-daily     # run now
pipeline-cli jobs --pipeline orders-daily
pipeline-cli cancel 42                # queued jobs only
pipeline-cli pause orders-daily       # resume continues from the next fire time after now
```

- **Time zones:** cron runs in the schedule's IANA time zone, daylight saving included.
- **Missed fire times**, for example while the scheduler was down. A fire time counts as missed when it is more than five minutes late.
  - `run_once` queues the latest missed time only.
  - `catch_up` queues every missed time, up to 100.
  - `skip` queues none and waits for the next on-time fire.
- **One run per fire time:** each fire time is queued at most once, however many schedulers run.
- **One run per pipeline:** a pipeline never runs twice at the same time.
- **Dependencies:** a job waits until each upstream pipeline has succeeded for the same or a later fire time.
- **Leases:** a worker holds a job under a lease (`--lease`, default 60 s) and renews it while the run lasts. If the worker dies, the job is queued again once the lease expires.
- **Retries:** a failed run is retried with backoff starting at 30 s and doubling, up to an hour. When it runs out of attempts, the job is `failed` with its diagnostic code.
- **Versions:** every job records the pipeline version it ran.
- **Runs:** each job keeps its run id, row counts, timings and, when it succeeds, its evidence bundle (`evidence.json`, `evidence.html`, `plan.json`) in the control database.

### Catalog and lineage

Runs record the datasets they read and write, and which input columns each output column came from. Worker runs feed a catalog in the control database (`pipeline-cli catalog`, `GET /v1/datasets`). It covers owners, classification, schemas, run history and lineage. With `CDP_OPENLINEAGE_URL` set, runs also send OpenLineage events to Marquez or another backend. Owners and classification are declared under `catalog:` on an endpoint; see [docs/operations/CATALOG.md](docs/operations/CATALOG.md).

### Console

`pipeline-cli serve` also serves a web console at `/console`: runs with their evidence, pipelines with plans and versions, the dataset catalog with lineage, and run, cancel, pause and resume under the same roles as the API. See [docs/operations/CONSOLE.md](docs/operations/CONSOLE.md).

### Data products

`pipeline-cli publish-product pipeline.yaml --out product.json` runs a pipeline and writes a manifest (document, pinned input digests, output digest, quality result); `verify-product product.json` regenerates the dataset and proves it is identical. See [docs/operations/DATA_PRODUCTS.md](docs/operations/DATA_PRODUCTS.md).

### REST API

```sh
CDP_OIDC_ISSUER=https://login.example.com/realms/cdp pipeline-cli serve --listen 0.0.0.0:8080
```

Callers present OIDC access tokens. Their roles claim makes them viewer, operator, engineer or admin. Privileged actions and refused requests from the API and the CLI go to an append-only, hash-chained audit log (`pipeline-cli audit --verify`).

The API validates and plans documents, registers pipelines, queues and cancels runs, lists runs and serves their evidence. Its OpenAPI 3.1 description is at `/v1/openapi.json`. Its answers are the JSON documents the CLI prints with `--json` (`validate`, `explain`, `register`, `trigger`, `jobs`, `cancel`), so the CLI and the API agree. Failures carry the CLI's exit code; see [docs/operations/API.md](docs/operations/API.md).

### Migrating from Kettle

```sh
pipeline-cli assess-kettle /srv/kettle --out assessment/    # size the estate first
pipeline-cli convert-kettle /srv/kettle --out migrated/ --timezone Asia/Kolkata
```

`assess-kettle` inventories every file, scores its complexity and estimates the effort, writing `assessment.md`, `.json` and `.csv`. It reads files only, and never passwords.

This converts Kettle transformations and jobs into pipelines.
- It covers 24 Kettle step types, the most common ones.
- Job schedules and ordering become `spec.schedule` and `depends_on`.
- `conversion-report.md` lists what still needs a manual edit, and which steps block the most files.

The step-by-step mapping is in [docs/migration/KETTLE.md](docs/migration/KETTLE.md).

## Deployment

Docker Compose (Lean and Standard), a Helm chart, and an offline bundle for air-gapped sites. Every change installs each of them from scratch and smoke-tests it in CI. See [docs/operations/DEPLOYMENT.md](docs/operations/DEPLOYMENT.md).

## Operations

- **Logs:** structured logs (`CDP_LOG`, `CDP_LOG_FORMAT=json`).
- **Traces:** one OpenTelemetry trace per run, over OTLP/HTTP (`OTEL_EXPORTER_OTLP_ENDPOINT`). The trace id is the run's lineage id.
- **Metrics:** Prometheus metrics at the API's `/metrics`, readable with `CDP_METRICS_TOKEN`.
- **Alerts and dashboard:** alert rules and a Grafana dashboard live in `deploy/monitoring/`.

See [docs/operations/OBSERVABILITY.md](docs/operations/OBSERVABILITY.md). Each alert links to a runbook, and the on-call guide is [docs/runbooks/ON_CALL.md](docs/runbooks/ON_CALL.md).

## Releases

Releases are signed multi-arch images on `ghcr.io/ngensaas/cdp`, cut by pushing a `vX.Y.Z` tag. Each comes with an SBOM attestation, binaries and generated notes; see [docs/operations/RELEASING.md](docs/operations/RELEASING.md).

## Workspace layout

| Crate | Responsibility |
|---|---|
| `platform-core` | Identifiers, diagnostics, secrets |
| `pipeline-model` | `platform/v2` contract, migrations, validation |
| `transformation` | Expression AST, DSL, canonical IR |
| `data-batch` | Arrow version pin, type mapping, batch streams (ADR-0009) |
| `connectors` | Connector contract, registry, built-in connectors |
| `planner` | Capability-aware physical planning |
| `executor-api`, `executor-native` | Executor contract; Lean operators on Arrow |
| `state` | Checkpoints, CDC replay guards, streaming primitives |
| `governance` | Lineage, quality, metadata, observability, data products |
| `lakehouse` | Snapshot tables |
| `control-plane` | Registry, runs, audit, RBAC |
| `apps/pipeline-cli` | Runner library and the `pipeline` CLI |

`scripts/check-deps.py` enforces the allowed dependency direction in CI.

## Streaming on RisingWave

`pipeline-cli streaming <action> pipeline.yaml --risingwave <url>` runs a continuous
pipeline inside [RisingWave](https://risingwave.com) instead of the batch executors:
the platform compiles the document to a `CREATE SOURCE`, a `CREATE MATERIALIZED VIEW`
and optionally a `CREATE SINK`, and RisingWave keeps them current as messages arrive.

Actions: `explain` (print the SQL, connect to nothing), `deploy`, `status`, `pause`,
`resume`, `update --from old.yaml` (drop and redeploy; the view is rebuilt from the topic)
and `drop`. The address is `--risingwave` or `CDP_RISINGWAVE_URL`, and may be a
`secret://` reference.

```yaml
spec:
  lifecycle: continuous
  state: { checkpoint: true }
  execution: streaming
  source:
    connector: kafka
    config:
      url: broker:9092            # as RisingWave reaches it
      topic: orders
      columns: { id: bigint, status: varchar, amount: double precision }
  transformations:
    - type: aggregate
      group_by: [status]
      measures: [{ name: orders, function: count }]
  sink: { connector: kafka, config: { url: broker:9092, topic: order_counts } }
```

Objects are named `cdp_<pipeline>_src`, `_mv` and `_sink`. Errors: `PLAT-RW-001` (a name,
type or setting that cannot be used in SQL), `PLAT-RW-002` (not supported by this
executor), `PLAT-RW-003` (RisingWave unreachable or refused a statement).

Limits, stated plainly:

- Supported: a Kafka source with declared `columns`; `filter`, `project`, `derive`, `cast`
  and `aggregate` (count, sum, avg, min, max). No joins, windows or lookups; those stay on
  the DataFusion executor. A source or sink other than Kafka is refused, except that a
  `parquet` sink means "keep the view only".
- An aggregate is written to Kafka as an upsert keyed by `group_by`, so it needs one.
- `update` rebuilds the view's state from the topic; it does not migrate it.
- Tested against RisingWave v2.8.5 only in CI (`docker compose --profile it`), not locally,
  and not against other versions. The golden comparison with the native executor is below.

Conformance (E11-6): `apps/pipeline-cli/tests/risingwave.rs` replays the same eight
messages through the native executor and through RisingWave and compares the results for
five transformation lists: an aggregate (count, sum, avg, min, max), a filter then aggregate,
a filter then project with a derived expression, a derive then cast, and a derive then
aggregate. For the aggregate it then appends three more messages and checks that the view
catches up to a fresh native run over all eleven. Numbers are compared to six decimals. It
runs in CI only. It does not cover late or out-of-order events, deletes, joins or restarts
mid-stream.
