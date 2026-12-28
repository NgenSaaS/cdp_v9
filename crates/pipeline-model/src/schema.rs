//! JSON Schema of a `platform/v2` pipeline document (E2-5), for editor
//! validation and autocomplete. `pipeline-cli schema` prints it, and
//! `schemas/platform-v2.schema.json` is the committed copy (a test keeps it
//! current).
//!
//! The document structure is strict: an unknown key in `spec` is an error,
//! as it is for the parser. Connector `config` and transformation arguments
//! list and describe every known option, but they also accept unknown ones,
//! because the run-time checks own those rules.

use serde_json::{Map, Value, json};

fn props(pairs: &[(&str, Value)]) -> Value {
    Value::Object(
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect(),
    )
}

fn text(description: &str) -> Value {
    json!({ "type": "string", "description": description })
}

fn number(description: &str) -> Value {
    json!({ "type": "integer", "minimum": 1, "description": description })
}

fn names(description: &str) -> Value {
    json!({ "type": "array", "items": { "type": "string" }, "description": description })
}

fn choice(values: &[&str], description: &str) -> Value {
    json!({ "enum": values, "description": description })
}

fn secret(description: &str) -> Value {
    json!({
        "type": "string",
        "description": format!("{description} Use a secret:// reference; inline credentials are refused."),
    })
}

fn storage() -> Value {
    json!({
        "type": "object",
        "description": "Object storage settings (aws_region, aws_endpoint, aws_access_key_id, azure_storage_account_name, google_service_account, ...). Credentials as secret:// references.",
        "additionalProperties": { "type": ["string", "boolean", "number"] }
    })
}

fn archive() -> Value {
    json!({
        "type": "object",
        "description": "Move the files read into this directory after the run commits.",
        "properties": { "directory": text("Archive directory or object URL.") },
        "required": ["directory"]
    })
}

fn incremental() -> Value {
    json!({
        "type": "object",
        "description": "Read only rows past the committed cursor.",
        "properties": {
            "column": text("Cursor column, ordered and increasing."),
            "after": { "description": "Start after this value instead of the committed cursor." },
            "lookback": { "description": "Re-read a window before the cursor: a number, or text such as '10 minutes'." },
            "from": { "description": "Backfill range start (inclusive); set by pipeline-cli backfill." },
            "to": { "description": "Backfill range end (exclusive); set by pipeline-cli backfill." }
        },
        "required": ["column"]
    })
}

fn file_source(extra: &[(&str, Value)]) -> Value {
    let mut pairs = vec![
        (
            "path",
            text("File, wildcard pattern or object URL (s3://, gs://, az://, abfss://)."),
        ),
        (
            "batch_size",
            number("Records per batch, 1 to 1,000,000 (default 8192)."),
        ),
        ("archive", archive()),
        ("storage", storage()),
        (
            "staging",
            text("Local folder for object-storage downloads."),
        ),
    ];
    pairs.extend_from_slice(extra);
    json!({ "type": "object", "properties": props(&pairs), "required": ["path"] })
}

fn malformed() -> [(&'static str, Value); 2] {
    [
        (
            "on_malformed",
            choice(
                &["fail", "skip", "quarantine"],
                "What a malformed record does (default fail).",
            ),
        ),
        (
            "quarantine_path",
            text("JSON Lines file for rejected records (with quarantine)."),
        ),
    ]
}

fn database_source(extra: &[(&str, Value)]) -> Value {
    let mut pairs = vec![
        ("url", secret("Connection URL.")),
        ("table", text("Table to read: table, schema.table.")),
        (
            "query",
            text("SELECT statement to read instead of a table."),
        ),
        ("columns", names("Columns to read (default all).")),
        ("incremental", incremental()),
        (
            "batch_size",
            number("Rows per batch (default from the profile's memory policy)."),
        ),
        (
            "in_flight",
            number("Batches queued ahead of the pipeline, 1 to 64 (default from the profile)."),
        ),
        (
            "pushdown",
            json!({ "type": "boolean", "description": "Set false to stop leading filters and column choices being pushed into the source query (PostgreSQL)." }),
        ),
        (
            "tls_ca_file",
            text("PEM file of a private certificate authority."),
        ),
    ];
    pairs.extend_from_slice(extra);
    json!({ "type": "object", "properties": props(&pairs), "required": ["url"] })
}

fn drift() -> Value {
    choice(
        &["warn", "fail", "ignore_new", "evolve"],
        "What a column change since the last run does (default warn).",
    )
}

fn deletes() -> Value {
    json!({
        "type": "object",
        "description": "With keys: a row whose column holds the value deletes its key (change data capture).",
        "properties": props(&[
            ("column", text("Column that marks the change (a CDC source's _op).")),
            ("value", text("Value that means delete.")),
        ]),
        "required": ["column", "value"]
    })
}

fn database_sink(modes: &[&str], extra: &[(&str, Value)]) -> Value {
    let mut pairs = vec![
        ("url", secret("Connection URL.")),
        ("table", text("Target table.")),
        ("keys", names("Key columns: rows upsert on them.")),
        (
            "mode",
            choice(modes, "append, upsert (with keys) or replace."),
        ),
        ("schema_drift", drift()),
        (
            "tls_ca_file",
            text("PEM file of a private certificate authority."),
        ),
    ];
    pairs.extend_from_slice(extra);
    json!({ "type": "object", "properties": props(&pairs), "required": ["url", "table"] })
}

fn api_source() -> Value {
    json!({ "type": "object", "properties": props(&[
        ("url", secret("Endpoint URL (https, or a loopback address).")),
        ("headers", json!({ "type": "object", "description": "Extra request headers.", "additionalProperties": { "type": "string" } })),
        ("params", json!({ "type": "object", "description": "Fixed query parameters." })),
        ("auth", json!({ "type": "object", "description": "api_key (in, name, value), bearer (token), basic (username, password) or oauth2 (token_url, client_id, client_secret, scope).",
            "properties": props(&[
                ("type", choice(&["api_key", "bearer", "basic", "oauth2"], "How to authenticate.")),
                ("in", choice(&["header", "query"], "Where an API key goes (default header).")),
                ("name", text("API key header or parameter name.")),
                ("value", secret("API key.")),
                ("token", secret("Bearer token.")),
                ("username", text("Basic auth user.")),
                ("password", secret("Basic auth password.")),
                ("token_url", text("OAuth2 token endpoint.")),
                ("client_id", text("OAuth2 client id.")),
                ("client_secret", secret("OAuth2 client secret.")),
                ("scope", text("OAuth2 scope.")),
            ]), "required": ["type"] })),
        ("records", text("Dot path to the array of records (default: the response itself).")),
        ("pagination", json!({ "type": "object", "description": "How to reach the next page.",
            "properties": props(&[
                ("type", choice(&["page", "offset", "cursor", "link"], "Paging style.")),
                ("param", text("Query parameter for the page number, offset or cursor.")),
                ("start", number("First page number (page paging, default 1).")),
                ("size_param", text("Query parameter for the page size.")),
                ("size", number("Records per page (default 100).")),
                ("next", text("Response field holding the next cursor or URL (cursor, link); link paging also follows a Link header.")),
            ]), "required": ["type"] })),
        ("incremental", json!({ "type": "object", "description": "Read only records past the committed cursor.",
            "properties": props(&[
                ("column", text("Record field that increases; its largest value is the cursor.")),
                ("param", text("Query parameter that takes the cursor.")),
                ("to_param", text("Query parameter that takes the end of a backfill range.")),
                ("after", json!({ "description": "Start after this value instead of the committed cursor." })),
                ("lookback", json!({ "description": "Re-read a window before the cursor: a number, or '10 minutes'." })),
                ("from", json!({ "description": "Backfill range start; set by pipeline-cli backfill." })),
                ("to", json!({ "description": "Backfill range end; set by pipeline-cli backfill." })),
            ]), "required": ["column", "param"] })),
        ("rate_limit", json!({ "type": "object", "properties": props(&[("requests_per_second", json!({ "type": "number", "exclusiveMinimum": 0 }))]) })),
        ("retry", json!({ "type": "object", "properties": props(&[("attempts", json!({ "type": "integer", "minimum": 0 })), ("max_wait_seconds", number("Longest wait between retries (default 60)."))]) })),
        ("max_pages", number("Stop with an error after this many pages (default 10000).")),
        ("timeout_seconds", number("Per-request timeout (default 30).")),
        ("batch_size", number("Records per batch (default 8192).")),
    ]), "required": ["url"] })
}

fn cdc_source() -> Value {
    json!({ "type": "object", "properties": props(&[
        ("url", secret("Connection URL (a role with REPLICATION).")),
        ("table", text("Table to follow: schema.table (default schema public).")),
        ("slot", text("Logical replication slot, one per pipeline.")),
        ("publication", text("Publication that contains the table.")),
        ("create", json!({ "type": "boolean", "description": "Create the slot and publication when missing (default true)." })),
        ("max_changes", number("Read at least this many changes, then stop at the next transaction boundary (default 10,000).")),
        ("batch_size", number("Changes per batch (default 8192).")),
    ]), "required": ["url", "table", "slot", "publication"] })
}

fn mysql_cdc_source() -> Value {
    json!({ "type": "object", "properties": props(&[
        ("url", secret("Connection URL (an account with REPLICATION SLAVE and REPLICATION CLIENT).")),
        ("table", text("Table to follow: database.table.")),
        ("server_id", number("Replica server id for the log reader, unique on the server (default derived from the table).")),
        ("max_changes", number("Read at least this many changes, then stop at the next transaction boundary (default 10,000).")),
        ("batch_size", number("Changes per batch (default 8192).")),
        ("tls_ca_file", text("CA certificate for the server's TLS certificate.")),
    ]), "required": ["url", "table"] })
}

fn sqlserver_cdc_source() -> Value {
    json!({ "type": "object", "properties": props(&[
        ("url", secret("Connection string.")),
        ("database", text("Database, when the connection string names none.")),
        ("table", text("Table to follow: schema.table (default schema dbo).")),
        ("capture_instance", text("Capture instance (default schema_table).")),
        ("create", json!({ "type": "boolean", "description": "Enable capture for the database and table when it is off (default true)." })),
        ("max_changes", number("Read at least this many changes, then stop at the next commit (default 10,000).")),
        ("batch_size", number("Changes per batch (default 8192).")),
    ]), "required": ["url", "table"] })
}

/// Snowflake, Databricks and `BigQuery` (E38-3): the same settings as a source and a sink.
fn warehouse(sink: bool) -> Value {
    let mut fields = vec![
        (
            "url",
            secret("The account or workspace address, https://..."),
        ),
        ("token", secret("Bearer token.")),
        ("table", text("Table: up to three names joined with dots.")),
        (
            "token_type",
            text("Snowflake: PROGRAMMATIC_ACCESS_TOKEN (default), KEYPAIR_JWT or OAUTH."),
        ),
        ("warehouse", text("Snowflake warehouse.")),
        ("role", text("Snowflake role.")),
        (
            "warehouse_id",
            text("Databricks SQL warehouse id (required for Databricks)."),
        ),
        ("catalog", text("Databricks default catalog.")),
        ("schema", text("Snowflake or Databricks default schema.")),
        ("project", text("BigQuery project (required for BigQuery).")),
        ("location", text("BigQuery location.")),
    ];
    if sink {
        fields.push((
            "mode",
            choice(&["append", "upsert"], "Append rows, or merge them on keys."),
        ));
        fields.push(("keys", names("Key columns for upsert.")));
        fields.push((
            "rows_per_statement",
            number("Rows per INSERT into the staging table (default 500)."),
        ));
    } else {
        fields.push(("query", text("One SQL statement to read; or give table.")));
        fields.push((
            "page_size",
            number("BigQuery rows per page (default 10,000)."),
        ));
        fields.push(("batch_size", number("Rows per batch (default 8192).")));
    }
    json!({ "type": "object", "properties": props(&fields), "required": ["url", "token"] })
}

/// Sources added with E38: change logs of `MySQL` and SQL Server, Iceberg tables, warehouses.
fn later_sources(out: &mut Map<String, Value>) {
    out.insert("mysql_cdc".into(), mysql_cdc_source());
    out.insert("sqlserver_cdc".into(), sqlserver_cdc_source());
    out.insert("iceberg".into(), iceberg_source());
    for name in ["snowflake", "databricks", "bigquery"] {
        out.insert(name.into(), warehouse(false));
    }
}

fn iceberg_source() -> Value {
    json!({ "type": "object", "properties": props(&[
        ("url", secret("Catalog URI: an HTTP(S) REST endpoint, or postgres://... for a sql catalog.")),
        ("token", secret("Bearer token for a REST catalog.")),
        ("table", text("namespace.table")),
        ("catalog", json!({ "type": "object", "description": "type (rest or sql), name, warehouse, properties." })),
        ("snapshot_id", json!({ "type": "integer", "description": "Read this snapshot." })),
        ("as_of", text("Read the table as it was at this time (RFC 3339).")),
        ("columns", names("Only these columns.")),
        ("batch_size", number("Rows per batch (default 8192).")),
    ]), "required": ["url", "table"] })
}

fn sources() -> Map<String, Value> {
    let [on_malformed, quarantine] = malformed();
    let csv = file_source(&[
        ("delimiter", text("One ASCII character (default ,).")),
        (
            "has_headers",
            json!({ "type": "boolean", "description": "First line holds column names (default true)." }),
        ),
        on_malformed.clone(),
        quarantine.clone(),
    ]);
    let sftp = json!({
        "type": "object",
        "properties": props(&[
            ("url", secret("sftp://user[:password]@host[:port].")),
            ("host_key", json!({ "description": "Pinned host key line, SHA256: fingerprint, or a list of them." })),
            ("known_hosts", text("known_hosts file to pin the host key from.")),
            ("private_key", secret("Private key.")),
            ("passphrase", secret("Private key passphrase.")),
            ("path", text("Remote file or pattern.")),
            ("format", choice(&["csv", "json", "excel", "parquet", "fixed_width"], "File format.")),
            ("archive", archive()),
            ("staging", text("Local folder for downloads.")),
        ]),
        "required": ["url", "path", "format"]
    });
    let mut out = Map::new();
    out.insert("csv".into(), csv);
    out.insert(
        "json".into(),
        file_source(&[
            ("fields", names("Keep only these keys.")),
            ("max_bytes", number("Refuse inputs larger than this.")),
            on_malformed,
            quarantine,
        ]),
    );
    out.insert(
        "excel".into(),
        file_source(&[
            ("sheet", text("Sheet name (default the first).")),
            ("skip_rows", json!({ "type": "integer", "minimum": 0, "description": "Rows before the header." })),
        ]),
    );
    out.insert(
        "parquet".into(),
        file_source(&[("columns", names("Columns to read."))]),
    );
    out.insert(
        "delta".into(),
        file_source(&[("columns", names("Columns to read."))]),
    );
    out.insert(
        "fixed_width".into(),
        file_source(&[
            ("skip_lines", json!({ "type": "integer", "minimum": 0, "description": "Lines to skip first." })),
            ("columns", json!({
                "type": "array",
                "description": "Columns as { name, width } or { name, start, length } (1-based).",
                "items": { "type": "object", "properties": props(&[
                    ("name", text("Column name.")),
                    ("width", number("Characters, following the previous column.")),
                    ("start", number("First character, 1-based.")),
                    ("length", number("Characters.")),
                ]), "required": ["name"] }
            })),
        ]),
    );
    out.insert(
        "postgresql".into(),
        database_source(&[(
            "partition",
            json!({ "type": "object", "description": "Parallel read from one snapshot.", "properties": props(&[
                ("column", text("Numeric column to split on.")),
                ("partitions", number("Parallel readers.")),
            ]) }),
        )]),
    );
    out.insert("mysql".into(), database_source(&[]));
    out.insert("sqlserver".into(), database_source(&[]));
    out.insert(
        "odbc".into(),
        database_source(&[
            (
                "column_types",
                json!({ "type": "object", "description": "Override a column's type, by name." }),
            ),
            (
                "max_text_bytes",
                number("Largest text value (default 65536)."),
            ),
        ]),
    );
    out.insert("sftp".into(), sftp);
    out.insert("api".into(), api_source());
    out.insert("postgresql_cdc".into(), cdc_source());
    later_sources(&mut out);
    out.insert("nats".into(), nats_source());
    out.insert("kafka".into(), kafka_source());
    out
}

fn nats_source() -> Value {
    json!({ "type": "object", "properties": props(&[
            ("url", secret("The server, nats://host:4222.")),
            ("token", secret("Authentication token.")),
            ("stream", text("The JetStream stream to read.")),
            ("subject", text("Only messages on this subject; wildcards allowed.")),
            ("start", choice(&["first", "new"], "On a first run: from the start of the stream (default), or only what arrives later.")),
            ("max_messages", json!({ "type": "integer", "minimum": 1, "description": "Most messages per run. Default 10000." })),
            ("batch_size", json!({ "type": "integer", "minimum": 1, "description": "Rows per batch. Default 8192." })),
            ("wait_ms", json!({ "type": "integer", "minimum": 0, "description": "How long to wait for messages that are not there yet. Default 2000." })),
            ("include_metadata", json!({ "type": "boolean", "description": "Add _stream_sequence and _subject columns." })),
            ("format", choice(&["json", "debezium"], "json: one object per message (default). debezium: change events, with __op and __ts_ms columns.")),
        ]), "required": ["url", "stream"] })
}

fn kafka_source() -> Value {
    json!({ "type": "object", "properties": props(&[
        ("url", secret("The brokers, host:9092 (comma separated).")),
        ("topic", text("The topic to read.")),
        ("partition", json!({ "type": "integer", "minimum": 0, "description": "The partition (default 0). One partition per pipeline." })),
        ("start", choice(&["first", "new"], "On a first run: from the earliest record (default), or only what arrives later.")),
        ("max_messages", json!({ "type": "integer", "minimum": 1, "description": "Most records per run. Default 10000." })),
        ("batch_size", json!({ "type": "integer", "minimum": 1, "description": "Rows per batch. Default 8192." })),
        ("wait_ms", json!({ "type": "integer", "minimum": 0, "description": "Longest broker wait per fetch. Default 1000." })),
        ("include_metadata", json!({ "type": "boolean", "description": "Add _offset and _partition columns." })),
        ("format", choice(&["json", "debezium"], "json: one object per record (default). debezium: change events, with __op and __ts_ms columns.")),
        ("tls", json!({ "type": "boolean", "description": "Use TLS. Default: yes for any broker not on this machine; plaintext to a remote broker also needs CDP_ALLOW_INSECURE_TLS=1." })),
        ("tls_ca_file", text("A PEM file of CA certificates to trust instead of the system roots.")),
        ("sasl", kafka_sasl()),
    ]), "required": ["url", "topic"] })
}

fn kafka_sasl() -> Value {
    json!({
        "type": "object",
        "description": "SASL credentials. Give username and password as secret:// references.",
        "properties": props(&[
            ("mechanism", choice(&["plain", "scram-sha-256", "scram-sha-512"], "The SASL mechanism.")),
            ("username", secret("The user.")),
            ("password", secret("The password.")),
        ]),
        "required": ["mechanism", "username", "password"]
    })
}

#[allow(clippy::too_many_lines)] // one table of sink settings
fn sinks() -> Map<String, Value> {
    let mut out = Map::new();
    let reconcile = json!({
        "type": "object",
        "description": "Compare source and target after the commit (PostgreSQL source).",
        "properties": props(&[
            ("keys", names("Keys that split the comparison into ranges.")),
            ("sums", names("Columns to total per range.")),
            ("hash", names("Columns in an order-independent hash.")),
            ("ranges", number("Number of key ranges.")),
            ("on_mismatch", choice(&["warn", "fail"], "Mark the run failed on a mismatch.")),
        ])
    });
    out.insert(
        "postgresql".into(),
        database_sink(
            &["append", "upsert", "replace"],
            &[("reconcile", reconcile), ("deletes", deletes())],
        ),
    );
    out.insert(
        "mysql".into(),
        database_sink(
            &["append", "upsert", "replace", "update"],
            &[(
                "create_table",
                json!({ "type": "boolean", "description": "Make the table from the first batch's columns when it is absent (keys become the primary key). Default false." }),
            )],
        ),
    );
    out.insert(
        "sqlserver".into(),
        database_sink(&["append", "upsert", "replace"], &[]),
    );
    out.insert("odbc".into(), database_sink(&["append", "replace"], &[]));
    out.insert(
        "parquet".into(),
        json!({ "type": "object", "properties": props(&[
            ("path", text("File (may contain {run_id}), or a dataset folder with partition_by; local or object URL.")),
            ("compression", choice(&["zstd", "snappy", "gzip", "none"], "Default zstd.")),
            ("partition_by", names("Write a Hive-partitioned dataset on these columns.")),
            ("max_file_rows", number("Dataset file size limit in rows (default 1,000,000).")),
            ("max_file_mb", number("Dataset file size limit in MiB (default 256).")),
            ("max_open_files", number("Partitions open at once (default 32).")),
            ("schema_drift", drift()),
            ("storage", storage()),
            ("staging", text("Local folder for object-storage uploads.")),
        ]), "required": ["path"] }),
    );
    out.insert(
        "csv".into(),
        json!({ "type": "object", "properties": props(&[
            ("path", text("Local file; may contain {run_id}. Written whole at the end of the run.")),
            ("delimiter", text("One character (default a comma); \\t is a tab.")),
            ("header", json!({ "type": "boolean", "description": "Write the column names first (default true)." })),
        ]), "required": ["path"] }),
    );
    out.insert(
        "sftp".into(),
        json!({ "type": "object", "properties": props(&[
            ("url", secret("sftp://user[:password]@host[:port].")),
            ("host_key", json!({ "description": "Pinned host key line, SHA256: fingerprint, or a list of them." })),
            ("known_hosts", text("known_hosts file to pin the host key from.")),
            ("private_key", secret("Private key.")),
            ("passphrase", secret("Private key passphrase.")),
            ("path", text("Remote file; may contain {run_id}.")),
            ("format", choice(&["parquet"], "The SFTP sink writes Parquet.")),
            ("compression", choice(&["zstd", "snappy", "gzip", "none"], "Default zstd.")),
        ]), "required": ["url", "path"] }),
    );
    out.insert(
        "iceberg".into(),
        json!({ "type": "object", "properties": props(&[
            ("url", secret("The catalog's URI: a REST endpoint, or a postgres:// URL for a sql catalog.")),
            ("token", secret("Bearer token for a REST catalog.")),
            ("table", text("namespace.table; the namespace is created and the table made from the first run's columns.")),
            ("mode", choice(&["append"], "Only append; a run's rows arrive in one snapshot.")),
            ("catalog", json!({ "type": "object", "description": "Catalog settings.", "properties": props(&[
                ("type", choice(&["rest", "sql"], "Default rest.")),
                ("name", text("Catalog name (default cdp); part of the dataset's lineage name.")),
                ("warehouse", text("Warehouse location: file:///path, or s3://bucket/path.")),
                ("properties", json!({ "type": "object", "description": "Other catalog and storage properties, e.g. s3.endpoint, s3.region, s3.access-key-id." })),
            ]) })),
        ]), "required": ["url", "table"] }),
    );
    out.insert(
        "kafka".into(),
        json!({ "type": "object", "properties": props(&[
            ("url", secret("The brokers, host:9092 (comma separated).")),
            ("topic", text("The topic to publish to.")),
            ("partition", json!({ "type": "integer", "minimum": 0, "description": "The partition (default 0)." })),
            ("key", text("A column whose value is the record key.")),
            ("create_topic", json!({ "type": "boolean", "description": "Create the topic when it does not exist. Default false." })),
            ("format", choice(&["json"], "One JSON object per row.")),
            ("tls", json!({ "type": "boolean", "description": "Use TLS. Default: yes for any broker not on this machine; plaintext to a remote broker also needs CDP_ALLOW_INSECURE_TLS=1." })),
            ("tls_ca_file", text("A PEM file of CA certificates to trust instead of the system roots.")),
            ("sasl", kafka_sasl()),
        ]), "required": ["url", "topic"] }),
    );
    out.insert(
        "nats".into(),
        json!({ "type": "object", "properties": props(&[
            ("url", secret("The server, nats://host:4222.")),
            ("token", secret("Authentication token.")),
            ("subject", text("The subject to publish to; no wildcards.")),
            ("stream", text("The JetStream stream that captures the subject.")),
            ("create_stream", json!({ "type": "boolean", "description": "Create the stream when it does not exist. Default false." })),
            ("message_id", text("A column whose value is the message id; the stream then drops a repeat inside its duplicate window, so a rerun is idempotent. Default: run id and row number.")),
            ("format", choice(&["json"], "One JSON object per row.")),
        ]), "required": ["url", "subject", "stream"] }),
    );
    for name in ["snowflake", "databricks", "bigquery"] {
        out.insert(name.into(), warehouse(true));
    }
    out
}

fn endpoint(connectors: &Map<String, Value>, role: &str) -> Value {
    let names: Vec<&String> = connectors.keys().collect();
    let cases: Vec<Value> = connectors
        .iter()
        .map(|(name, config)| {
            json!({
                "if": { "properties": { "connector": { "const": name } }, "required": ["connector"] },
                "then": { "properties": { "config": config } }
            })
        })
        .collect();
    json!({
        "type": "object",
        "description": format!("The {role}: a connector and its settings."),
        "properties": {
            "connector": { "enum": names, "description": format!("{role} connector.") },
            "config": { "type": "object" },
            "secret": { "description": "Legacy secret reference; prefer secret:// values in config." },
            "catalog": catalog()
        },
        "required": ["connector"],
        "additionalProperties": false,
        "allOf": cases
    })
}

fn reference() -> Value {
    json!({
        "type": "object",
        "description": "Another dataset, as { connector, config } like a source.",
        "properties": {
            "connector": { "type": "string" },
            "config": { "type": "object" },
            "catalog": catalog()
        },
        "required": ["connector"]
    })
}

fn catalog() -> Value {
    json!({
        "type": "object",
        "description": "How the dataset appears in the catalog and in lineage.",
        "properties": {
            "namespace": { "type": "string", "description": "Overrides the derived namespace, e.g. postgres://warehouse:5432." },
            "name": { "type": "string", "description": "Overrides the derived name, e.g. sales.public.orders." },
            "owner": { "type": "string" },
            "description": { "type": "string" },
            "tags": { "type": "array", "items": { "type": "string" } },
            "classification": {
                "type": "object",
                "description": "Column to classifications, e.g. { email: [pii] }.",
                "additionalProperties": { "type": "array", "items": { "type": "string" } }
            }
        },
        "additionalProperties": false
    })
}

fn pairs(description: &str) -> Value {
    json!({
        "description": description,
        "oneOf": [
            { "type": "array", "items": { "type": "string" } },
            { "type": "object", "additionalProperties": { "type": "string" } },
            { "type": "string" }
        ]
    })
}

fn order() -> Value {
    json!({
        "type": "array",
        "items": { "oneOf": [
            { "type": "string" },
            { "type": "object", "properties": {
                "field": { "type": "string" },
                "order": { "enum": ["asc", "desc"] }
            }, "required": ["field"] }
        ] }
    })
}

/// Transformation types, their arguments and what they do.
#[allow(clippy::too_many_lines)] // a declarative table, one entry per type
fn transformations() -> Vec<(&'static str, &'static str, Value)> {
    let measure = json!({ "type": "object", "properties": props(&[
        ("name", text("Output column.")),
        ("function", choice(&["count", "count_distinct", "sum", "avg", "min", "max", "first", "last"], "Aggregate.")),
        ("field", text("Input column (count without it counts rows).")),
    ]), "required": ["function"] });
    let window_column = json!({ "type": "object", "properties": props(&[
        ("function", choice(&["row_number", "rank", "dense_rank", "lag", "lead", "sum", "avg", "min", "max", "count", "first_value", "last_value"], "Window function.")),
        ("field", text("Input column.")),
        ("offset", number("Rows back or ahead (lag, lead).")),
        ("default", json!({ "description": "Value where lag or lead has no row." })),
    ]), "required": ["function"] });
    vec![
        (
            "filter",
            "Keep rows where the expression is true.",
            props(&[
                (
                    "expression",
                    text("Condition, e.g. \"status = 'ACTIVE' and amount > 0\"."),
                ),
                ("field", text("Older form: column to compare.")),
                (
                    "predicate",
                    json!({ "type": "object", "description": "Older form: { field, operator, value }." }),
                ),
            ]),
        ),
        (
            "project",
            "Choose and rename the output columns.",
            props(&[
                (
                    "mapping",
                    json!({ "type": "object", "description": "Output column → input column or { expression }." }),
                ),
                (
                    "keep_input",
                    json!({ "type": "boolean", "description": "Also keep the unlisted columns." }),
                ),
            ]),
        ),
        (
            "derive",
            "Add or replace columns from expressions.",
            props(&[(
                "fields",
                json!({ "type": "object", "description": "Column → expression.", "additionalProperties": { "type": "string" } }),
            )]),
        ),
        (
            "cast",
            "Convert one column's type.",
            props(&[
                ("field", text("Column.")),
                (
                    "to",
                    choice(
                        &["string", "integer", "float", "boolean", "date"],
                        "Target type.",
                    ),
                ),
            ]),
        ),
        (
            "deduplicate",
            "Keep the first row per key.",
            props(&[("keys", names("Key columns."))]),
        ),
        (
            "sort",
            "Order rows (stable).",
            props(&[
                ("field", text("Column.")),
                ("order", choice(&["asc", "desc"], "Default asc.")),
                ("by", order()),
            ]),
        ),
        (
            "quality",
            "Check rules: warn, quarantine or fail.",
            props(&[
                (
                    "rules",
                    json!({ "type": "array", "items": { "type": "object", "properties": props(&[
                ("name", text("Rule name, used as the reason code.")),
                ("check", text("Expression that must hold.")),
                ("unique", names("Columns that must be unique together.")),
                ("on_fail", choice(&["warn", "quarantine", "fail"], "What a failing row does.")),
            ]) } }),
                ),
                (
                    "quarantine",
                    json!({ "type": "object", "description": "{ table } or { path } for quarantined rows." }),
                ),
            ]),
        ),
        (
            "join",
            "Join another dataset (DataFusion executor).",
            props(&[
                ("with", reference()),
                (
                    "on",
                    pairs("Join columns, or { left: right } when names differ."),
                ),
                (
                    "how",
                    choice(
                        &["inner", "left", "right", "full", "semi", "anti"],
                        "Default inner.",
                    ),
                ),
                (
                    "prefix",
                    text("Prefix for clashing right-hand columns (default right_)."),
                ),
            ]),
        ),
        (
            "sql",
            "A SELECT statement, rewritten into the equivalent steps.",
            props(&[
                (
                    "query",
                    text("One SELECT: WHERE, GROUP BY, HAVING, ORDER BY, JOIN."),
                ),
                (
                    "tables",
                    json!({ "type": "object", "description": "Joined tables by name, each { connector, config }.", "additionalProperties": reference() }),
                ),
            ]),
        ),
        (
            "lookup",
            "Add fields by a key unique in another dataset.",
            props(&[
                ("with", reference()),
                ("key", pairs("Key column, or { stream: reference }.")),
                ("fields", pairs("Fields to add, or { new_name: field }.")),
                (
                    "on_missing",
                    choice(
                        &["keep", "drop", "fail"],
                        "Rows without a match (default keep).",
                    ),
                ),
            ]),
        ),
        (
            "aggregate",
            "Group and aggregate.",
            props(&[
                ("group_by", names("Group columns.")),
                (
                    "measures",
                    json!({ "description": "List of measures, or a map of name → measure.", "oneOf": [
                { "type": "array", "items": measure },
                { "type": "object", "additionalProperties": measure }
            ] }),
                ),
            ]),
        ),
        (
            "window",
            "Window functions over partitions.",
            props(&[
                ("partition_by", names("Partition columns.")),
                ("order_by", order()),
                (
                    "columns",
                    json!({ "type": "object", "description": "Output column → window function.", "additionalProperties": window_column }),
                ),
            ]),
        ),
        (
            "normalize",
            "Columns to rows.",
            props(&[
                ("columns", names("Columns to turn into rows.")),
                (
                    "name",
                    text("Output column for the column name (default name)."),
                ),
                (
                    "value",
                    text("Output column for the value (default value)."),
                ),
                ("keep", names("Columns to carry onto every row.")),
                (
                    "keep_nulls",
                    json!({ "type": "boolean", "description": "Keep rows whose value is null." }),
                ),
            ]),
        ),
        (
            "denormalize",
            "Rows to columns.",
            props(&[
                ("group_by", names("Group columns.")),
                ("name", text("Column whose values become columns.")),
                ("value", text("Column of the values.")),
                ("columns", names("Columns to create.")),
                (
                    "function",
                    choice(
                        &["first", "last", "sum", "avg", "min", "max", "count"],
                        "Default first.",
                    ),
                ),
            ]),
        ),
    ]
}

fn transformation() -> Value {
    let list = transformations();
    let kinds: Vec<&str> = list.iter().map(|(k, ..)| *k).collect();
    let cases: Vec<Value> = list
        .iter()
        .map(|(kind, description, properties)| {
            json!({
                "if": { "properties": { "type": { "const": kind } }, "required": ["type"] },
                "then": { "description": description, "properties": properties }
            })
        })
        .collect();
    json!({
        "type": "object",
        "properties": { "type": { "enum": kinds, "description": "Transformation type." } },
        "required": ["type"],
        "allOf": cases
    })
}

/// The JSON Schema (draft-07, which editors support most widely).
#[must_use]
#[allow(clippy::too_many_lines)] // the document's shape, declared in one place
pub fn json_schema() -> Value {
    let spec = props(&[
        (
            "solution",
            choice(
                &[
                    "one-time-ingestion",
                    "scheduled-elt",
                    "bi-data-product",
                    "cdc-realtime",
                    "aiml-data-product",
                    "data-marketplace",
                ],
                "Solution template: fills spec defaults.",
            ),
        ),
        (
            "parameters",
            json!({
                "type": "object",
                "description": "Run parameters, used elsewhere in spec as ${name}; built-ins ${run.date} and ${run.timestamp} (UTC), with offsets such as ${run.date - 1d}.",
                "propertyNames": { "pattern": "^[A-Za-z_][A-Za-z0-9_]*$" },
                "additionalProperties": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": props(&[
                        ("type", choice(&["string", "integer", "date", "timestamp"], "Value type (default string).")),
                        ("default", json!({ "type": ["string", "integer"], "description": "Used when neither the run nor env gives a value." })),
                        ("env", text("Environment variable to read the value from; not for secrets.")),
                        ("description", text("What the parameter is for.")),
                    ]),
                }
            }),
        ),
        (
            "profile",
            choice(
                &["lean", "standard", "analytical", "enterprise"],
                "Deployment profile (default lean); standard enables DataFusion.",
            ),
        ),
        (
            "lifecycle",
            choice(
                &["one_time", "scheduled", "continuous"],
                "When the pipeline runs.",
            ),
        ),
        (
            "execution",
            choice(
                &["batch", "incremental", "streaming", "hybrid"],
                "How it moves data; inferred when absent.",
            ),
        ),
        (
            "schedule",
            json!({
                "type": "object",
                "additionalProperties": false,
                "properties": props(&[
                    ("cron", text("Five-field cron, e.g. '0 2 * * *'.")),
                    ("timezone", text("IANA time zone (default UTC), e.g. Asia/Kolkata.")),
                    ("misfire", choice(&["run_once", "catch_up", "skip"], "Missed fire times (default run_once).")),
                    ("depends_on", names("Pipelines that must succeed first.")),
                    ("retries", json!({ "type": "integer", "minimum": 0, "maximum": 10, "description": "Retries of a failed run (default 2)." })),
                ]),
                "required": ["cron"]
            }),
        ),
        (
            "poll_interval",
            json!({ "type": "string", "pattern": "^[0-9]+(s|m|h)$", "description": "Polling interval for continuous batch, e.g. 30s, 5m, 1h." }),
        ),
        (
            "timeout",
            json!({ "type": "string", "pattern": "^[0-9]+(s|m|h)$", "description": "The longest one run may take, e.g. 30m or 6h; a run past it is stopped before its sink commits." }),
        ),
        (
            "state",
            json!({ "type": "object", "additionalProperties": false, "properties": props(&[
            ("checkpoint", json!({ "type": "boolean" })),
            ("store", text("State store.")),
        ]) }),
        ),
        (
            "quality",
            json!({ "type": "object", "additionalProperties": false, "properties": props(&[
            ("level", choice(&["standard", "high"], "Quality level (default standard).")),
        ]) }),
        ),
        ("source", endpoint(&sources(), "source")),
        (
            "transformations",
            json!({ "type": "array", "items": transformation() }),
        ),
        ("sink", endpoint(&sinks(), "sink")),
    ]);
    json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "$id": "https://raw.githubusercontent.com/NgenSaaS/cdp_v9/main/schemas/platform-v2.schema.json",
        "title": "CDP pipeline (platform/v2)",
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "apiVersion": { "const": "platform/v2" },
            "kind": { "const": "Pipeline" },
            "metadata": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "name": { "type": "string", "pattern": "^[A-Za-z0-9._-]+$", "description": "Pipeline name: letters, digits, '-', '_' or '.'." },
                    "labels": { "type": "object", "additionalProperties": { "type": "string" } }
                },
                "required": ["name"]
            },
            "spec": {
                "type": "object",
                "additionalProperties": false,
                "properties": spec,
                "required": ["source", "sink"],
                "anyOf": [
                    { "required": ["lifecycle"] },
                    { "required": ["solution"], "description": "A solution template supplies the lifecycle." }
                ]
            }
        },
        "required": ["apiVersion", "kind", "metadata", "spec"]
    })
}
