//! Testing and reading the schema of a registered source (E18-2, E18-3).
//!
//! A test runs named checks in order and stops at the first failure, so the
//! answer says what to fix: `secrets` (every `secret://` reference
//! resolves), `connect` (reachable and authenticated, under the TLS policy)
//! and `read` (the account can read). Each failure carries a stable code and
//! a remediation; nothing a secret resolved to is ever returned.
//!
//! `PostgreSQL` sources are tested and discovered; file sources are checked
//! for their path. Other connectors answer `PLAT-DSRC-100` until theirs is
//! written.
use connectors::secrets::PlatformSecrets;
use control::sources::Source;
use platform_core::{Diagnostic, SecretProvider, SecretReference};
use serde_json::{Map, Value, json};
use std::time::Instant;

/// The most tables a schema listing returns.
const MAX_TABLES: usize = 500;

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

/// Runs the connection test for `source`.
#[must_use]
pub fn test(source: &Source, secrets: &PlatformSecrets) -> Value {
    let started = Instant::now();
    let mut checks = Vec::new();
    let mut ok = true;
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
        "csv" | "json" | "parquet" => run(
            "read",
            config_text(&source.config, "path", secrets).and_then(|path| {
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
    if source.connector == "csv" {
        return discover_csv(source, secrets);
    }
    if source.connector != "postgresql" {
        return Err(failure(
            "PLAT-DSRC-100",
            format!(
                "schema discovery is not available for '{}' yet",
                source.connector
            ),
            "describe the schema in the pipeline's mapping instead",
        ));
    }
    let url = config_text(&source.config, "url", secrets)?;
    let (mut client, _) = connectors::pg::connect(&url, &source.config)?;
    let filter = schema.unwrap_or("");
    let rows = client
        .query(
            "SELECT c.table_schema, c.table_name, t.table_type, c.column_name, c.data_type, c.is_nullable
             FROM information_schema.columns c
             JOIN information_schema.tables t
               ON t.table_schema = c.table_schema AND t.table_name = c.table_name
             WHERE c.table_schema NOT IN ('pg_catalog', 'information_schema')
               AND ($1 = '' OR c.table_schema = $1)
             ORDER BY c.table_schema, c.table_name, c.ordinal_position",
            &[&filter],
        )
        .map_err(|e| {
            failure(
                "PLAT-DSRC-103",
                e.as_db_error().map_or_else(|| e.to_string(), |d| d.message().to_owned()),
                "grant the account access to the catalog",
            )
        })?;
    let mut tables: Vec<Map<String, Value>> = Vec::new();
    let mut truncated = false;
    for row in &rows {
        let (schema, table): (String, String) = (row.get(0), row.get(1));
        let fresh = tables
            .last()
            .is_none_or(|t| t["schema"] != schema || t["table"] != table);
        if fresh {
            if tables.len() == MAX_TABLES {
                truncated = true;
                break;
            }
            let kind: String = row.get(2);
            let mut t = Map::new();
            t.insert("schema".into(), json!(schema));
            t.insert("table".into(), json!(table));
            t.insert("type".into(), json!(kind.to_lowercase()));
            t.insert("columns".into(), json!([]));
            tables.push(t);
        }
        let nullable: String = row.get(5);
        if let Some(Value::Array(columns)) = tables.last_mut().and_then(|t| t.get_mut("columns")) {
            columns.push(json!({
                "name": row.get::<_, String>(3),
                "type": row.get::<_, String>(4),
                "nullable": nullable == "YES",
            }));
        }
    }
    Ok(json!({ "tables": tables, "truncated": truncated }))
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

/// The columns of a CSV source's file: names from the header, types read
/// from its first rows. No cell value is returned. Only files under
/// `CDP_SOURCE_FILE_ROOT` are read.
fn discover_csv(source: &Source, secrets: &PlatformSecrets) -> Result<Value, Diagnostic> {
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
    let bad = |e: &csv::Error| {
        failure(
            "PLAT-DSRC-103",
            format!("not readable as CSV: {e}"),
            "check the file's delimiter and quoting",
        )
    };
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .flexible(true)
        .from_path(&file)
        .map_err(|e| bad(&e))?;
    let names: Vec<String> = reader
        .headers()
        .map_err(|e| bad(&e))?
        .iter()
        .map(str::to_owned)
        .collect();
    let mut cells: Vec<Vec<String>> = vec![Vec::new(); names.len()];
    let mut rows = 0_usize;
    for record in reader.records().take(CSV_SAMPLE_ROWS) {
        let record = record.map_err(|e| bad(&e))?;
        for (i, column) in cells.iter_mut().enumerate() {
            column.push(record.get(i).unwrap_or("").to_owned());
        }
        rows += 1;
    }
    let columns: Vec<Value> = names
        .iter()
        .zip(&cells)
        .map(|(name, values)| {
            let refs: Vec<&str> = values.iter().map(String::as_str).collect();
            json!({
                "name": name,
                "type": infer_type(&refs),
                "nullable": values.iter().any(String::is_empty),
            })
        })
        .collect();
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
