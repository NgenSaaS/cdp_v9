//! Testing and reading the schema of a registered source (E18-2, E18-3).
//!
//! A test runs named checks in order and stops at the first failure, so the
//! answer says what to fix: `secrets` (every `secret://` reference
//! resolves), `connect` (reachable and authenticated, under the TLS policy)
//! and `read` (the account can read). Each failure carries a stable code and
//! a remediation; nothing a secret resolved to is ever returned.
//!
//! `PostgreSQL`, `MySQL`, SQL Server and SFTP sources are tested and discovered (SFTP
//! lists the files and reads the first one's header); local file sources are checked
//! for their path; Kafka, NATS and REST sources are read once (E35-3). Other connectors answer `PLAT-DSRC-100` until theirs is
//! written.
use connectors::secrets::PlatformSecrets;
use control::sources::Source;
use platform_core::{Diagnostic, SecretProvider, SecretReference};
use serde_json::{Map, Value, json};
use std::time::Instant;

/// The most tables a schema listing returns.
const MAX_TABLES: usize = 500;

/// A customer's source may only name that customer's secrets (E36-3), whoever asks to read it;
/// while the guard lives, they are read with the customer's own store token (E37-10).
fn in_scope(source: &Source) -> Result<connectors::secrets::ClientScope, Diagnostic> {
    crate::secret_scope::check(
        &source.workspace,
        &source.config.to_string(),
        &std::collections::BTreeMap::new(),
    )?;
    Ok(connectors::secrets::client_scope(Some(&source.workspace)))
}

fn check(name: &str, outcome: Result<String, Diagnostic>) -> (Value, bool) {
    match outcome {
        Ok(note) => (json!({ "name": name, "ok": true, "note": note }), true),
        Err(d) => (
            json!({
                "name": name,
                "ok": false,
                "code": d.code,
                "message": platform_core::redact(&d.message),
                "remediation": d.remediation,
            }),
            false,
        ),
    }
}

fn failure(code: &str, message: impl Into<String>, remediation: &str) -> Diagnostic {
    Diagnostic::invalid("source", message)
        .with_code(code)
        .with_remediation(remediation)
}

/// Resolves `key` of the configuration: a `secret://` reference through the
/// deployment's providers, anything else as written.
fn config_text(config: &Value, key: &str, secrets: &PlatformSecrets) -> Result<String, Diagnostic> {
    let raw = config.get(key).and_then(Value::as_str).ok_or_else(|| {
        failure(
            "PLAT-DSRC-101",
            format!("config.{key} is missing"),
            "add it to the source's configuration",
        )
    })?;
    match SecretReference::parse_uri(raw) {
        Some(reference) => secrets
            .resolve(&reference?)
            .map(|v| v.expose_for_connector().to_owned()),
        None => Ok(raw.to_owned()),
    }
}

/// Every `secret://` reference in the configuration must resolve.
fn resolve_all(config: &Value, secrets: &PlatformSecrets) -> Result<String, Diagnostic> {
    let mut count = 0;
    if let Some(map) = config.as_object() {
        for (key, value) in map {
            let Some(text) = value.as_str() else { continue };
            if let Some(reference) = SecretReference::parse_uri(text) {
                secrets.resolve(&reference?).map_err(|d| {
                    failure(
                        "PLAT-DSRC-102",
                        format!("config.{key}: {}", d.message),
                        "create the secret, or fix the reference and the provider settings",
                    )
                })?;
                count += 1;
            }
        }
    }
    Ok(format!("{count} secret reference(s) resolved"))
}

/// Records one named check of a connection test.
type Run<'a> = &'a mut dyn FnMut(&str, Result<String, Diagnostic>);

fn mysql_checks(source: &Source, secrets: &PlatformSecrets, run: Run<'_>) {
    let mut conn = None;
    run(
        "connect",
        config_text(&source.config, "url", secrets).and_then(|url| {
            conn = Some(connectors::mysql_io::connect(&url, &source.config)?);
            Ok("connected".to_owned())
        }),
    );
    run(
        "read",
        match conn.as_mut() {
            Some(c) => connectors::mysql_io::read_check(
                c,
                source.config.get("table").and_then(Value::as_str),
            ),
            None => Ok(String::new()),
        },
    );
}

fn sqlserver_checks(source: &Source, secrets: &PlatformSecrets, run: Run<'_>) {
    let mut conn = None;
    run(
        "connect",
        config_text(&source.config, "url", secrets).and_then(|url| {
            conn = Some(connectors::sqlserver_io::connect(&url, &source.config)?);
            Ok("connected".to_owned())
        }),
    );
    run(
        "read",
        match conn.as_mut() {
            Some(c) => c.read_check(source.config.get("table").and_then(Value::as_str)),
            None => Ok(String::new()),
        },
    );
}

fn sftp_checks(source: &Source, secrets: &PlatformSecrets, run: Run<'_>) {
    let mut conn = None;
    run(
        "connect",
        config_text(&source.config, "url", secrets).and_then(|url| {
            conn = Some(connectors::sftp_io::connect(&url, &source.config)?);
            Ok("connected, host key verified".to_owned())
        }),
    );
    run(
        "read",
        match conn.as_ref() {
            Some(c) => config_text(&source.config, "path", secrets)
                .and_then(|path| c.list(&path))
                .map(|files| format!("{} file(s) match", files.len())),
            None => Ok(String::new()),
        },
    );
}

/// Reads the least a Kafka topic, a NATS stream or a REST endpoint can be asked for, to show that
/// it is reachable, the credentials are accepted and the data can be read (E35-3).
fn probe_stream(connector: &str, config: &Value) -> Result<String, Diagnostic> {
    let mut config = config.clone();
    let Some(object) = config.as_object_mut() else {
        return Err(failure(
            "PLAT-DSRC-101",
            "the source's config is not an object",
            "register it again as a JSON object",
        ));
    };
    match connector {
        #[cfg(feature = "kafka")]
        "kafka" => {
            object.insert("start".into(), json!("new"));
            object.insert("max_messages".into(), json!(1));
            let fetched = connectors::kafka_io::fetch_rows(&config)?;
            Ok(format!(
                "topic readable; the newest offset is {}",
                fetched.end - 1
            ))
        }
        #[cfg(feature = "nats")]
        "nats" => {
            object.insert("start".into(), json!("new"));
            object.insert("max_messages".into(), json!(1));
            let fetched = connectors::nats_io::fetch_rows(&config)?;
            Ok(format!(
                "stream readable; its last sequence is {}",
                fetched.end
            ))
        }
        "api" => {
            // One page is enough: a second one is not asked for.
            object.insert("max_pages".into(), json!(1));
            match connectors::api_io::fetch(&config) {
                Ok(staged) => {
                    let note = format!(
                        "{} record(s) in {} request(s)",
                        staged.rows, staged.requests
                    );
                    let _ = std::fs::remove_file(&staged.path);
                    Ok(note)
                }
                // More pages exist than the one asked for: the endpoint answered.
                Err(e) if e.code == "PLAT-API-005" => {
                    Ok("the first page was read; more pages follow".into())
                }
                Err(e) => Err(e),
            }
        }
        other => Err(failure(
            "PLAT-DSRC-100",
            format!("this build has no {other} support for a connection test"),
            "build pipeline-cli with the kafka and nats features (the container image has them)",
        )),
    }
}

/// Runs the connection test for `source`.
#[must_use]
pub fn test(source: &Source, secrets: &PlatformSecrets) -> Value {
    let started = Instant::now();
    let mut checks = Vec::new();
    let mut ok = true;
    let _client = match in_scope(source) {
        Ok(client) => client,
        Err(refused) => {
            let (doc, _) = check("secret scope", Err(refused));
            return json!({ "ok": false, "checks": [doc], "duration_ms": 0 });
        }
    };
    let mut run = |name: &str, outcome: Result<String, Diagnostic>| {
        if ok {
            let (doc, passed) = check(name, outcome);
            ok = passed;
            checks.push(doc);
        }
    };
    run("secrets", resolve_all(&source.config, secrets));
    match source.connector.as_str() {
        "postgresql" => {
            let mut client = None;
            run(
                "connect",
                config_text(&source.config, "url", secrets).and_then(|url| {
                    let (c, tls) = connectors::pg::connect(&url, &source.config)?;
                    client = Some(c);
                    Ok(format!("connected, TLS policy: {tls:?}"))
                }),
            );
            run(
                "read",
                match client.as_mut() {
                    Some(client) => read_check(client, &source.config),
                    None => Ok(String::new()),
                },
            );
        }
        "mysql" => mysql_checks(source, secrets, &mut run),
        "sqlserver" => sqlserver_checks(source, secrets, &mut run),
        "sftp" => sftp_checks(source, secrets, &mut run),
        "kafka" | "nats" | "api" => run(
            "read",
            crate::event_streams::resolve(&source.config, secrets)
                .and_then(|config| probe_stream(&source.connector, &config)),
        ),
        "csv" | "json" | "parquet" | "delta" => run(
            "read",
            config_text(&source.config, "path", secrets).and_then(|path| {
                // An object-store URL is read by the worker with its own credentials; this test
                // cannot list a bucket, so it says so instead of failing.
                if let Some((scheme, _)) = path.split_once("://") {
                    return Ok(format!(
                        "a {scheme}:// path is not read by this test; run the pipeline with --dry-run to check it"
                    ));
                }
                std::fs::metadata(&path)
                    .map(|m| format!("{} bytes", m.len()))
                    .map_err(|e| {
                        failure(
                            "PLAT-DSRC-103",
                            format!("cannot read the path: {}", e.kind()),
                            "check the path and the worker's permissions",
                        )
                    })
            }),
        ),
        other => run(
            "support",
            Err(failure(
                "PLAT-DSRC-100",
                format!("a connection test is not available for '{other}' yet"),
                "check it by running its pipeline with --dry-run",
            )),
        ),
    }
    json!({
        "at": chrono::Utc::now(),
        "ok": ok,
        "elapsed_ms": u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "checks": checks,
    })
}

fn read_check(client: &mut postgres::Client, config: &Value) -> Result<String, Diagnostic> {
    let denied = |e: &postgres::Error| {
        failure(
            "PLAT-DSRC-103",
            e.as_db_error()
                .map_or_else(|| e.to_string(), |d| d.message().to_owned()),
            "grant the account SELECT on what the source reads",
        )
    };
    client
        .query_one("SELECT count(*) FROM information_schema.tables", &[])
        .map_err(|e| denied(&e))?;
    let Some(table) = config.get("table").and_then(Value::as_str) else {
        return Ok("catalog readable (no table configured)".to_owned());
    };
    client
        .simple_query(&format!(
            "SELECT 1 FROM {} LIMIT 0",
            table
                .split('.')
                .map(connectors::pg::quote)
                .collect::<Vec<_>>()
                .join(".")
        ))
        .map_err(|e| denied(&e))?;
    Ok(format!("table {table} readable"))
}

/// Lists the tables and columns the source's account can see.
///
/// # Errors
/// `PLAT-DSRC-100` for a connector without discovery; the connection
/// diagnostics otherwise.
pub fn discover(
    source: &Source,
    schema: Option<&str>,
    secrets: &PlatformSecrets,
) -> Result<Value, Diagnostic> {
    discover_with(
        source,
        &Discovery {
            schema,
            ..Discovery::default()
        },
        secrets,
    )
}

/// Like [`discover`], with up to `max_tables` tables instead of the usual 500: the many-tables
/// migration plans a whole database in one request.
///
/// # Errors
/// As [`discover`].
pub fn discover_many(
    source: &Source,
    schema: Option<&str>,
    secrets: &PlatformSecrets,
    max_tables: usize,
) -> Result<Value, Diagnostic> {
    discover_with(
        source,
        &Discovery {
            schema,
            max_tables,
            ..Discovery::default()
        },
        secrets,
    )
}

/// What a discovery is asked for.
#[derive(Clone, Copy, Debug, Default)]
pub struct Discovery<'a> {
    /// Only this database schema.
    pub schema: Option<&'a str>,
    /// A table to give shape samples for (databases; a file source always has its one file).
    pub table: Option<&'a str>,
    /// How many sample rows to take, 0 for none, at most `MAX_SAMPLES`.
    pub samples: usize,
    /// The most tables to list; 0 for the usual `MAX_TABLES`.
    pub max_tables: usize,
}

/// The most sample values shown for a column.
pub const MAX_SAMPLES: usize = 5;

/// The shape of a value, never the value: letters become `a` or `A`, digits `9`, anything else
/// stays as it is, and at most 24 characters are kept. `Ada Lovelace` is `Aaa Aaaaaaaa`, a
/// date `9999-99-99`.
#[must_use]
pub fn shape(value: &str) -> String {
    value
        .chars()
        .take(24)
        .map(|c| match c {
            c if c.is_ascii_digit() => '9',
            c if c.is_alphabetic() && c.is_uppercase() => 'A',
            c if c.is_alphabetic() => 'a',
            c => c,
        })
        .collect()
}

/// Puts the shapes of `rows` (one cell per column) into the columns of the one table in `found`.
fn attach_samples(found: &mut Value, rows: &[Vec<Option<String>>]) {
    let Some(Value::Array(columns)) = found.pointer_mut("/tables/0/columns") else {
        return;
    };
    for (i, column) in columns.iter_mut().enumerate() {
        let shapes: Vec<String> = rows
            .iter()
            .filter_map(|r| r.get(i).cloned().flatten())
            .filter(|v| !v.is_empty())
            .map(|v| shape(&v))
            .collect();
        column["samples"] = json!(shapes);
    }
}

/// The table `name` (as written, `schema.table` or `table`) from a discovery answer, alone.
fn only_table(mut found: Value, name: &str) -> Result<Value, Diagnostic> {
    let (schema, table) = name.rsplit_once('.').map_or(("", name), |(s, t)| (s, t));
    let kept: Vec<Value> = found["tables"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| t["table"] == table && (schema.is_empty() || t["schema"] == schema))
        .take(1)
        .cloned()
        .collect();
    if kept.is_empty() {
        return Err(failure(
            "PLAT-DSRC-103",
            format!("the account cannot see a table named {name}"),
            "check the name, or grant the account access to it",
        ));
    }
    found["tables"] = json!(kept);
    Ok(found)
}

/// As [`discover`], and with a table and a number of samples, shapes of the first rows of the
/// table's columns (E18-3). A sample is the shape of a value, never the value, so the answer
/// holds nothing personal; for a file source the rows already read for the types are used.
///
/// # Errors
/// As [`discover`]; `PLAT-DSRC-103` when the table is not one the account can see.
pub fn discover_with(
    source: &Source,
    ask: &Discovery<'_>,
    secrets: &PlatformSecrets,
) -> Result<Value, Diagnostic> {
    let _client = in_scope(source)?;
    let samples = ask.samples.min(MAX_SAMPLES);
    let schema = ask.schema.unwrap_or("");
    let cap = if ask.max_tables == 0 {
        MAX_TABLES
    } else {
        ask.max_tables
    };
    let mut found = match source.connector.as_str() {
        "csv" => return discover_csv(source, secrets, samples),
        "sftp" => return discover_sftp(source, secrets, samples),
        "mysql" => {
            let url = config_text(&source.config, "url", secrets)?;
            tables_from(
                connectors::mysql_io::catalog(&url, &source.config, schema)?,
                cap,
            )
        }
        "sqlserver" => {
            let url = config_text(&source.config, "url", secrets)?;
            let mut conn = connectors::sqlserver_io::connect(&url, &source.config)?;
            tables_from(conn.catalog(schema)?, cap)
        }
        "postgresql" => discover_pg(source, schema, secrets, cap)?,
        other => {
            return Err(failure(
                "PLAT-DSRC-100",
                format!("schema discovery is not available for '{other}' yet"),
                "describe the schema in the pipeline's mapping instead",
            ));
        }
    };
    let (Some(table), true) = (ask.table, samples > 0) else {
        return Ok(found);
    };
    found = only_table(found, table)?;
    let names: Vec<String> = found["tables"][0]["columns"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| c["name"].as_str().map(str::to_owned))
        .collect();
    let url = config_text(&source.config, "url", secrets)?;
    let qualified = match found["tables"][0]["schema"].as_str() {
        Some(s) if !s.is_empty() => format!(
            "{s}.{table}",
            table = found["tables"][0]["table"].as_str().unwrap_or(table)
        ),
        _ => table.to_owned(),
    };
    let rows = match source.connector.as_str() {
        "mysql" => connectors::mysql_io::sample(&url, &source.config, &qualified, &names, samples)?,
        "sqlserver" => connectors::sqlserver_io::connect(&url, &source.config)?
            .sample(&qualified, &names, samples)?,
        _ => pg_sample(&url, &source.config, &qualified, &names, samples)?,
    };
    attach_samples(&mut found, &rows);
    Ok(found)
}

fn pg_sample(
    url: &str,
    config: &Value,
    table: &str,
    columns: &[String],
    limit: usize,
) -> Result<Vec<Vec<Option<String>>>, Diagnostic> {
    let (mut client, _) = connectors::pg::connect(url, config)?;
    let quoted = |name: &str| {
        name.split('.')
            .map(connectors::pg::quote)
            .collect::<Vec<_>>()
            .join(".")
    };
    let select: Vec<String> = columns
        .iter()
        .map(|c| format!("{}::text", connectors::pg::quote(c)))
        .collect();
    let rows = client
        .query(
            &format!(
                "SELECT {} FROM {} LIMIT {limit}",
                select.join(", "),
                quoted(table)
            ),
            &[],
        )
        .map_err(|e| {
            failure(
                "PLAT-DSRC-103",
                e.as_db_error()
                    .map_or_else(|| e.to_string(), |d| d.message().to_owned()),
                "grant the account SELECT on the table",
            )
        })?;
    Ok(rows
        .iter()
        .map(|r| {
            (0..columns.len())
                .map(|i| r.get::<_, Option<String>>(i))
                .collect()
        })
        .collect())
}

fn discover_pg(
    source: &Source,
    schema: &str,
    secrets: &PlatformSecrets,
    cap: usize,
) -> Result<Value, Diagnostic> {
    let url = config_text(&source.config, "url", secrets)?;
    let (mut client, _) = connectors::pg::connect(&url, &source.config)?;
    let rows = client
        .query(
            "SELECT c.table_schema, c.table_name, t.table_type, c.column_name, c.data_type, c.is_nullable,
                    EXISTS (SELECT 1 FROM information_schema.table_constraints tc
                            JOIN information_schema.key_column_usage k
                              ON k.constraint_schema = tc.constraint_schema AND k.constraint_name = tc.constraint_name
                            WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = c.table_schema
                              AND tc.table_name = c.table_name AND k.column_name = c.column_name)
             FROM information_schema.columns c
             JOIN information_schema.tables t
               ON t.table_schema = c.table_schema AND t.table_name = c.table_name
             WHERE c.table_schema NOT IN ('pg_catalog', 'information_schema')
               AND ($1 = '' OR c.table_schema = $1)
             ORDER BY c.table_schema, c.table_name, c.ordinal_position",
            &[&schema],
        )
        .map_err(|e| {
            failure(
                "PLAT-DSRC-103",
                e.as_db_error().map_or_else(|| e.to_string(), |d| d.message().to_owned()),
                "grant the account access to the catalog",
            )
        })?;
    Ok(tables_from(
        rows.iter().map(|row| connectors::mysql_io::CatalogColumn {
            schema: row.get(0),
            table: row.get(1),
            kind: row.get::<_, String>(2).to_lowercase(),
            column: row.get(3),
            data_type: row.get(4),
            nullable: row.get::<_, String>(5) == "YES",
            key: row.get(6),
        }),
        cap,
    ))
}

/// Groups catalog rows (in table order) into the `tables` answer: at most `cap` tables, with
/// `truncated` saying there were more.
fn tables_from(
    rows: impl IntoIterator<Item = connectors::mysql_io::CatalogColumn>,
    cap: usize,
) -> Value {
    let mut tables: Vec<Map<String, Value>> = Vec::new();
    let mut truncated = false;
    for row in rows {
        let fresh = tables
            .last()
            .is_none_or(|t| t["schema"] != row.schema || t["table"] != row.table);
        if fresh {
            if tables.len() == cap {
                truncated = true;
                break;
            }
            let mut t = Map::new();
            t.insert("schema".into(), json!(row.schema));
            t.insert("table".into(), json!(row.table));
            t.insert("type".into(), json!(row.kind));
            t.insert("columns".into(), json!([]));
            t.insert("primary_key".into(), json!([]));
            tables.push(t);
        }
        if row.key
            && let Some(Value::Array(key)) =
                tables.last_mut().and_then(|t| t.get_mut("primary_key"))
        {
            key.push(json!(row.column));
        }
        if let Some(Value::Array(columns)) = tables.last_mut().and_then(|t| t.get_mut("columns")) {
            columns.push(json!({
                "name": row.column,
                "type": row.data_type,
                "nullable": row.nullable,
            }));
        }
    }
    json!({ "tables": tables, "truncated": truncated })
}

/// The most bytes of a remote file read to find its columns.
const SFTP_HEAD_BYTES: usize = 1 << 20;
/// The most remote files a discovery names.
const SFTP_MAX_FILES: usize = 200;

/// The files an SFTP source's `path` (a file or a pattern) names, with the columns of the first
/// one read as CSV from its first megabyte. Only names, sizes, times and column names and types
/// come back; no cell value is returned.
fn discover_sftp(
    source: &Source,
    secrets: &PlatformSecrets,
    samples: usize,
) -> Result<Value, Diagnostic> {
    let url = config_text(&source.config, "url", secrets)?;
    let path = config_text(&source.config, "path", secrets)?;
    let connection = connectors::sftp_io::connect(&url, &source.config)?;
    let files = connection.list(&path)?;
    let listed: Vec<Value> = files
        .iter()
        .take(SFTP_MAX_FILES)
        .map(|f| json!({"path": f.path, "size": f.size, "modified": f.mtime}))
        .collect();
    let first = &files[0];
    let delimiter = source
        .config
        .get("delimiter")
        .and_then(Value::as_str)
        .and_then(|d| u8::try_from(d.chars().next()?).ok())
        .unwrap_or(b',');
    let (mut bytes, cut) = connection.head(&first.path, SFTP_HEAD_BYTES)?;
    if cut {
        // The last line is probably half a row.
        if let Some(end) = bytes.iter().rposition(|b| *b == b'\n') {
            bytes.truncate(end + 1);
        }
    }
    let reader = csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .flexible(true)
        .from_reader(bytes.as_slice());
    let (columns, rows) = csv_columns(reader, samples)?;
    let name = first.path.rsplit('/').next().unwrap_or(&first.path);
    Ok(json!({
        "tables": [{ "schema": "sftp", "table": name, "type": "file", "columns": columns, "rows_read": rows, "size": first.size }],
        "files": listed,
        "columns_from": first.path,
        "truncated": files.len() > SFTP_MAX_FILES,
    }))
}

/// The most rows read to infer a CSV column's type.
const CSV_SAMPLE_ROWS: usize = 200;

/// Environment variable naming the one directory file sources may be read
/// from by discovery. Unset, file discovery is off: an API that returned the
/// header of any readable path would be a way to read files off the worker.
pub const FILE_ROOT_ENV: &str = "CDP_SOURCE_FILE_ROOT";

fn infer_type(values: &[&str]) -> &'static str {
    let seen: Vec<&str> = values.iter().copied().filter(|v| !v.is_empty()).collect();
    if seen.is_empty() {
        "text"
    } else if seen.iter().all(|v| v.parse::<i64>().is_ok()) {
        "integer"
    } else if seen.iter().all(|v| v.parse::<f64>().is_ok()) {
        "number"
    } else if seen
        .iter()
        .all(|v| matches!(v.to_ascii_lowercase().as_str(), "true" | "false"))
    {
        "boolean"
    } else if seen
        .iter()
        .all(|v| chrono::DateTime::parse_from_rfc3339(v).is_ok())
    {
        "timestamp"
    } else if seen
        .iter()
        .all(|v| chrono::NaiveDate::parse_from_str(v, "%Y-%m-%d").is_ok())
    {
        "date"
    } else {
        "text"
    }
}

fn under_file_root(root: &std::path::Path, path: &str) -> Result<std::path::PathBuf, Diagnostic> {
    std::fs::canonicalize(path)
        .ok()
        .filter(|f| f.starts_with(root))
        .ok_or_else(|| {
            failure(
                "PLAT-DSRC-103",
                "the file is not readable or is outside the allowed directory",
                "put the file under the directory named by the file root setting",
            )
        })
}

/// The canonical path of a file source's file, when it is under `CDP_SOURCE_FILE_ROOT`: what an
/// ingestion pipeline may read (E19-1). Nothing is read from the file.
///
/// # Errors
/// `PLAT-DSRC-100` when the root is not set; `PLAT-DSRC-103` when the file is missing or outside it.
pub fn allowed_file(path: &str) -> Result<String, Diagnostic> {
    let root = std::env::var(FILE_ROOT_ENV)
        .ok()
        .and_then(|r| std::fs::canonicalize(r).ok())
        .ok_or_else(|| {
            failure(
                "PLAT-DSRC-100",
                format!("file ingestion is off: {FILE_ROOT_ENV} is not set to a directory"),
                "set it to the directory that holds the files sources may read",
            )
        })?;
    Ok(under_file_root(&root, path)?.to_string_lossy().into_owned())
}

fn csv_unreadable(e: &csv::Error) -> Diagnostic {
    failure(
        "PLAT-DSRC-103",
        format!("not readable as CSV: {e}"),
        "check the file's delimiter and quoting",
    )
}

/// The columns of a CSV read from `reader`: names from the header, types from the first rows,
/// and how many rows that was. No cell value is returned.
fn csv_columns<R: std::io::Read>(
    mut reader: csv::Reader<R>,
    samples: usize,
) -> Result<(Vec<Value>, usize), Diagnostic> {
    let names: Vec<String> = reader
        .headers()
        .map_err(|e| csv_unreadable(&e))?
        .iter()
        .map(str::to_owned)
        .collect();
    let mut cells: Vec<Vec<String>> = vec![Vec::new(); names.len()];
    let mut rows = 0_usize;
    for record in reader.records().take(CSV_SAMPLE_ROWS) {
        let record = record.map_err(|e| csv_unreadable(&e))?;
        for (i, column) in cells.iter_mut().enumerate() {
            column.push(record.get(i).unwrap_or("").to_owned());
        }
        rows += 1;
    }
    let columns = names
        .iter()
        .zip(&cells)
        .map(|(name, values)| {
            let refs: Vec<&str> = values.iter().map(String::as_str).collect();
            let mut column = json!({
                "name": name,
                "type": infer_type(&refs),
                "nullable": values.iter().any(String::is_empty),
            });
            if samples > 0 {
                let shapes: Vec<String> = values
                    .iter()
                    .filter(|v| !v.is_empty())
                    .take(samples)
                    .map(|v| shape(v))
                    .collect();
                column["samples"] = json!(shapes);
            }
            column
        })
        .collect();
    Ok((columns, rows))
}

/// The columns of a CSV source's file: names from the header, types read
/// from its first rows. No cell value is returned. Only files under
/// `CDP_SOURCE_FILE_ROOT` are read.
fn discover_csv(
    source: &Source,
    secrets: &PlatformSecrets,
    samples: usize,
) -> Result<Value, Diagnostic> {
    let root = std::env::var(FILE_ROOT_ENV)
        .ok()
        .and_then(|r| std::fs::canonicalize(r).ok())
        .ok_or_else(|| {
            failure(
                "PLAT-DSRC-100",
                format!("file discovery is off: {FILE_ROOT_ENV} is not set to a directory"),
                "set it to the directory that holds the files sources may read",
            )
        })?;
    let path = config_text(&source.config, "path", secrets)?;
    let file = under_file_root(&root, &path)?;
    let delimiter = source
        .config
        .get("delimiter")
        .and_then(Value::as_str)
        .and_then(|d| u8::try_from(d.chars().next()?).ok())
        .unwrap_or(b',');
    let reader = csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .flexible(true)
        .from_path(&file)
        .map_err(|e| csv_unreadable(&e))?;
    let (columns, rows) = csv_columns(reader, samples)?;
    let table = file
        .file_name()
        .map_or_else(String::new, |n| n.to_string_lossy().into_owned());
    Ok(json!({
        "tables": [{ "schema": "file", "table": table, "type": "file", "columns": columns, "rows_read": rows }],
        "truncated": false,
    }))
}

/// The most values read from each column for suggestions.
const SAMPLE_VALUES: i64 = 20;

fn plain(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The columns of a `PostgreSQL` source's table with a few of each one's
/// values as text, for mapping suggestions (E20-3). Values are read, scored
/// and dropped; they are never stored or returned.
///
/// # Errors
/// `PLAT-DSRC-100` for a connector without it or a source with no table;
/// the connection diagnostics otherwise.
pub fn sample_columns(
    source: &Source,
    secrets: &PlatformSecrets,
) -> Result<Vec<control::suggest::Column>, Diagnostic> {
    let _client = in_scope(source)?;
    let table = source.config.get("table").and_then(Value::as_str);
    let (true, Some(table)) = (source.connector == "postgresql", table) else {
        return Err(failure(
            "PLAT-DSRC-100",
            "suggestions need a PostgreSQL source with a configured table",
            "set config.table to a table name, or schema.table",
        ));
    };
    let (schema, name) = table
        .split_once('.')
        .map_or(("public", table), |(s, t)| (s, t));
    if !plain(schema) || !plain(name) {
        return Err(failure(
            "PLAT-DSRC-101",
            "config.table: use letters, digits and underscores",
            "name the table plainly, or schema.table",
        ));
    }
    let url = config_text(&source.config, "url", secrets)?;
    let (mut client, _) = connectors::pg::connect(&url, &source.config)?;
    let db = |e: postgres::Error| {
        failure(
            "PLAT-DSRC-103",
            e.as_db_error()
                .map_or_else(|| e.to_string(), |d| d.message().to_owned()),
            "grant the account read access to the table",
        )
    };
    let columns = client
        .query(
            "SELECT column_name, data_type FROM information_schema.columns
             WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
            &[&schema, &name],
        )
        .map_err(db)?;
    if columns.is_empty() {
        return Err(failure(
            "PLAT-DSRC-103",
            format!("table '{table}' has no readable columns"),
            "check the table name and the account's access",
        ));
    }
    let mut out = Vec::new();
    for c in &columns {
        let (column, data_type): (String, String) = (c.get(0), c.get(1));
        let mut samples = Vec::new();
        if plain(&column) {
            let rows = client
                .query(
                    &format!(
                        "SELECT \"{column}\"::text FROM \"{schema}\".\"{name}\" \
                         WHERE \"{column}\" IS NOT NULL LIMIT {SAMPLE_VALUES}"
                    ),
                    &[],
                )
                .map_err(db)?;
            samples = rows
                .iter()
                .filter_map(|r| r.get::<_, Option<String>>(0))
                .collect();
        }
        out.push(control::suggest::Column {
            name: column,
            data_type,
            samples,
        });
    }
    Ok(out)
}

/// One source row as the mapping would read it: the profile id and each
/// mapped attribute's value as text.
pub type PreviewRow = (Option<String>, Map<String, Value>);

/// The first `limit` rows of a `PostgreSQL` source's table, read through a
/// mapping (E20-4). The mapping must already have passed
/// `control::ingest::check_mapping`, so every name is a plain identifier.
///
/// # Errors
/// As for [`sample_columns`].
pub fn preview_rows(
    source: &Source,
    id_column: &str,
    mapping: &Map<String, Value>,
    limit: usize,
    secrets: &PlatformSecrets,
) -> Result<Vec<PreviewRow>, Diagnostic> {
    read_rows(
        source,
        id_column,
        mapping,
        &Selection::First(limit),
        secrets,
    )
}

/// The rows of a source's table with these ids, read through a mapping (E22-6): what a failed
/// record looks like at the source now, so a fix made there is picked up.
///
/// # Errors
/// As for [`sample_columns`].
pub fn reread_rows(
    source: &Source,
    id_column: &str,
    mapping: &Map<String, Value>,
    ids: &[String],
    secrets: &PlatformSecrets,
) -> Result<Vec<PreviewRow>, Diagnostic> {
    read_rows(source, id_column, mapping, &Selection::Ids(ids), secrets)
}

enum Selection<'a> {
    First(usize),
    Ids(&'a [String]),
}

/// Every named column must exist in the table; all the misses are listed at once.
fn check_columns(
    client: &mut postgres::Client,
    (schema, name): (&str, &str),
    table: &str,
    id_column: &str,
    columns: &[String],
) -> Result<(), Diagnostic> {
    let present: Vec<String> = client
        .query(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2",
            &[&schema, &name],
        )
        .map_err(|e| {
            failure(
                "PLAT-DSRC-103",
                e.as_db_error()
                    .map_or_else(|| e.to_string(), |d| d.message().to_owned()),
                "grant the account access to the catalog",
            )
        })?
        .iter()
        .map(|r| r.get::<_, String>(0))
        .collect();
    if !present.is_empty() {
        let mut missing: Vec<String> = Vec::new();
        for c in std::iter::once(id_column).chain(columns.iter().map(String::as_str)) {
            if !present.iter().any(|p| p == c) && !missing.iter().any(|m| m == c) {
                missing.push(c.to_owned());
            }
        }
        if !missing.is_empty() {
            return Err(failure(
                "PLAT-DSRC-104",
                format!(
                    "{table} has no column {} (it has: {})",
                    missing.join(", "),
                    present.join(", ")
                ),
                "map to columns the table has, or fix the table name",
            ));
        }
    }
    Ok(())
}

fn read_rows(
    source: &Source,
    id_column: &str,
    mapping: &Map<String, Value>,
    selection: &Selection<'_>,
    secrets: &PlatformSecrets,
) -> Result<Vec<PreviewRow>, Diagnostic> {
    let _client = in_scope(source)?;
    let table = source.config.get("table").and_then(Value::as_str);
    let (true, Some(table)) = (source.connector == "postgresql", table) else {
        return Err(failure(
            "PLAT-DSRC-100",
            "a preview needs a PostgreSQL source with a configured table",
            "set config.table to a table name, or schema.table",
        ));
    };
    let (schema, name) = table
        .split_once('.')
        .map_or(("public", table), |(s, t)| (s, t));
    // Each attribute is a column or a transform over columns (E20-2); the columns they read are
    // fetched once each and the transforms run here, as the pipeline's would.
    let entries: Vec<(&String, control::transforms::Expr)> = mapping
        .iter()
        .filter_map(|(a, c)| {
            c.as_str()
                .and_then(|c| control::transforms::parse(c).ok())
                .map(|e| (a, e))
        })
        .collect();
    let mut columns: Vec<String> = Vec::new();
    for (_, e) in &entries {
        for c in e.columns() {
            if !columns.contains(&c) {
                columns.push(c);
            }
        }
    }
    if !plain(schema) || !plain(name) || !plain(id_column) || columns.iter().any(|c| !plain(c)) {
        return Err(failure(
            "PLAT-DSRC-101",
            "table and column names: use letters, digits and underscores",
            "name them plainly",
        ));
    }
    let list = columns
        .iter()
        .map(|c| format!(", \"{c}\"::text"))
        .collect::<Vec<_>>()
        .concat();
    let url = config_text(&source.config, "url", secrets)?;
    let (mut client, _) = connectors::pg::connect(&url, &source.config)?;
    check_columns(&mut client, (schema, name), table, id_column, &columns)?;
    let outcome = match selection {
        Selection::First(limit) => client.query(
            &format!(
                "SELECT \"{id_column}\"::text{list} FROM \"{schema}\".\"{name}\" LIMIT {limit}"
            ),
            &[],
        ),
        Selection::Ids(ids) => client.query(
            &format!(
                "SELECT \"{id_column}\"::text{list} FROM \"{schema}\".\"{name}\" WHERE \"{id_column}\"::text = ANY($1)"
            ),
            &[&ids],
        ),
    };
    let rows = outcome.map_err(|e| {
        failure(
            "PLAT-DSRC-103",
            e.as_db_error()
                .map_or_else(|| e.to_string(), |d| d.message().to_owned()),
            "check the column names and the account's read access",
        )
    })?;
    Ok(rows
        .iter()
        .map(|r| {
            let cells: Vec<Option<String>> = (0..columns.len()).map(|i| r.get(i + 1)).collect();
            let get = |name: &str| {
                columns
                    .iter()
                    .position(|c| c == name)
                    .and_then(|i| cells[i].clone())
            };
            let mut values = Map::new();
            for (attribute, entry) in &entries {
                if let Some(v) = entry.eval(&get) {
                    values.insert((*attribute).clone(), Value::String(v));
                }
            }
            (r.get::<_, Option<String>>(0), values)
        })
        .collect())
}
