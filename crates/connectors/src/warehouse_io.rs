//! Snowflake, Databricks and `BigQuery` as pipeline sources and sinks (E38-3), over their HTTPS
//! SQL APIs with a bearer token: the Snowflake SQL API (`/api/v2/statements`), the Databricks SQL
//! Statement Execution API (`/api/2.0/sql/statements`) and `BigQuery`'s `jobs.query`.
//!
//! **Source.** `query` (or `table`, read whole) runs once; its result is read page by page
//! (Snowflake partitions, Databricks chunks, `BigQuery` pages), so only one page is held at a
//! time. Columns are typed from the result's own metadata: integers as 64-bit integers, floating
//! numbers as numbers, booleans as booleans, everything else (decimals, dates, times, text,
//! nested values) as text. Snowflake dates and times and `BigQuery` timestamps, which the APIs
//! send as numbers, are written out as dates and times.
//!
//! **Sink.** The table must exist. A run's rows go to a staging table made like it
//! (`<table>__cdp_<run>`), many rows per statement with every value a bound parameter; at commit
//! one statement moves them into the table (`INSERT ... SELECT` for `append`, `MERGE` on `keys`
//! for `upsert`) and the staging table is dropped. So the table changes once, at commit, and a
//! failed run leaves it as it was. In `upsert` the last row of a key in the run wins.
//!
//! Statements still running when the first answer comes are asked about until they end (at most
//! two minutes each). Only the warehouse's own message is shown on failure, redacted.

use data_batch::arrow::array::{
    Array, ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, RecordBatch, StringBuilder,
};
use data_batch::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use data_batch::arrow::util::display::array_value_to_string;
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

const SETTINGS: &str = "PLAT-WH-001";
const REMOTE: &str = "PLAT-WH-002";
const DATA: &str = "PLAT-WH-003";

/// The longest one statement is waited for.
const STATEMENT_LIMIT: Duration = Duration::from_secs(120);

/// Which warehouse.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Snowflake,
    Databricks,
    BigQuery,
}

impl Kind {
    /// The kind for a connector name.
    #[must_use]
    pub fn of(connector: &str) -> Option<Self> {
        match connector {
            "snowflake" => Some(Self::Snowflake),
            "databricks" => Some(Self::Databricks),
            "bigquery" => Some(Self::BigQuery),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Snowflake => "Snowflake",
            Self::Databricks => "Databricks",
            Self::BigQuery => "BigQuery",
        }
    }
}

fn invalid(side: &str, key: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(format!("spec.{side}.config.{key}"), message).with_code(SETTINGS)
}

fn remote(message: impl Into<String>) -> Diagnostic {
    Diagnostic {
        kind: platform_core::DiagnosticKind::Connector,
        severity: platform_core::DiagnosticSeverity::Error,
        code: REMOTE.into(),
        message: platform_core::redact(&message.into()),
        path: None,
        remediation: None,
    }
}

/// A column type, as the warehouse names it, in the platform's terms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cell {
    Int,
    Float,
    Bool,
    Text,
    /// Snowflake: days since 1970-01-01.
    EpochDays,
    /// Snowflake and `BigQuery`: seconds since 1970 (a fraction allowed, Snowflake may add an offset).
    EpochSeconds,
}

impl Cell {
    fn arrow(self) -> DataType {
        match self {
            Self::Int => DataType::Int64,
            Self::Float => DataType::Float64,
            Self::Bool => DataType::Boolean,
            _ => DataType::Utf8,
        }
    }
}

fn cell_of(kind: Kind, type_name: &str, scale: i64) -> Cell {
    let t = type_name.to_ascii_uppercase();
    match kind {
        Kind::Snowflake => match t.as_str() {
            "FIXED" if scale == 0 => Cell::Int,
            "REAL" => Cell::Float,
            "BOOLEAN" => Cell::Bool,
            "DATE" => Cell::EpochDays,
            "TIMESTAMP_NTZ" | "TIMESTAMP_LTZ" | "TIMESTAMP_TZ" => Cell::EpochSeconds,
            _ => Cell::Text,
        },
        Kind::Databricks => match t.as_str() {
            "LONG" | "INT" | "SHORT" | "BYTE" => Cell::Int,
            "DOUBLE" | "FLOAT" => Cell::Float,
            "BOOLEAN" => Cell::Bool,
            _ => Cell::Text,
        },
        Kind::BigQuery => match t.as_str() {
            "INTEGER" | "INT64" => Cell::Int,
            "FLOAT" | "FLOAT64" => Cell::Float,
            "BOOLEAN" | "BOOL" => Cell::Bool,
            "TIMESTAMP" => Cell::EpochSeconds,
            _ => Cell::Text,
        },
    }
}

/// A civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

/// A value as the batches hold it, as text.
fn shown(cell: Cell, raw: &str) -> Option<String> {
    match cell {
        Cell::EpochDays => {
            let (y, m, d) = civil(raw.trim().parse().ok()?);
            Some(format!("{y:04}-{m:02}-{d:02}"))
        }
        Cell::EpochSeconds => {
            // "1700000000.123456789", "1.7E9" (BigQuery) or "1700000000.123 1440" (Snowflake TZ).
            let first = raw.split_whitespace().next()?;
            let (whole, micros) = if first.contains(['e', 'E']) {
                let seconds: f64 = first.parse().ok()?;
                #[allow(clippy::cast_possible_truncation)]
                let micros = (seconds * 1_000_000.0).round() as i64;
                (micros.div_euclid(1_000_000), micros.rem_euclid(1_000_000))
            } else {
                let (w, f) = first.split_once('.').unwrap_or((first, ""));
                let digits: String = f.chars().chain(std::iter::repeat('0')).take(6).collect();
                (w.parse().ok()?, digits.parse().ok()?)
            };
            let (y, m, d) = civil(whole.div_euclid(86_400));
            let rest = whole.rem_euclid(86_400);
            Some(format!(
                "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{micros:06}",
                rest / 3600,
                rest % 3600 / 60,
                rest % 60
            ))
        }
        _ => Some(raw.to_owned()),
    }
}

/// The connection: address, token and the warehouse's own settings.
struct Api {
    kind: Kind,
    agent: ureq::Agent,
    base: String,
    token: String,
    config: Value,
}

impl Api {
    fn open(kind: Kind, side: &str, config: &Value) -> Result<Self, Diagnostic> {
        let base = config
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim_end_matches('/')
            .to_owned();
        let local = base.starts_with("http://127.0.0.1") || base.starts_with("http://localhost");
        if !(base.starts_with("https://") || local) {
            return Err(invalid(
                side,
                "url",
                "the warehouse address must start with https:// (http:// only for this machine)",
            ));
        }
        let token = config
            .get("token")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        if token.is_empty() {
            return Err(invalid(side, "token", "required (a secret reference)"));
        }
        match kind {
            Kind::Databricks if config.get("warehouse_id").and_then(Value::as_str).is_none() => {
                return Err(invalid(side, "warehouse_id", "required for Databricks"));
            }
            Kind::BigQuery if project(config).is_none() => {
                return Err(invalid(
                    side,
                    "project",
                    "required for BigQuery: letters, digits, - and _",
                ));
            }
            _ => {}
        }
        Ok(Self {
            kind,
            agent: ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(60))
                .redirects(0)
                .build(),
            base,
            token,
            config: config.clone(),
        })
    }

    fn request(&self, method: &str, url: &str, body: Option<&Value>) -> Result<Value, Diagnostic> {
        let mut request = self
            .agent
            .request(method, url)
            .set("Authorization", &format!("Bearer {}", self.token))
            .set("Accept", "application/json")
            .set("User-Agent", "cdp-pipeline");
        if self.kind == Kind::Snowflake {
            let token_type = self
                .config
                .get("token_type")
                .and_then(Value::as_str)
                .unwrap_or("PROGRAMMATIC_ACCESS_TOKEN");
            request = request.set("X-Snowflake-Authorization-Token-Type", token_type);
        }
        let response = match body {
            Some(b) => request
                .set("Content-Type", "application/json")
                .send_string(&b.to_string()),
            None => request.call(),
        };
        let response = response.map_err(|e| match e {
            ureq::Error::Status(code, r) => {
                let said: Value = serde_json::from_str(&r.into_string().unwrap_or_default())
                    .unwrap_or(Value::Null);
                let message = said["message"]
                    .as_str()
                    .or_else(|| said["error"]["message"].as_str())
                    .unwrap_or_default();
                remote(format!(
                    "{} answered {code}{}{message}",
                    self.kind.name(),
                    if message.is_empty() { "" } else { ": " }
                ))
            }
            ureq::Error::Transport(t) => remote(format!(
                "{} could not be reached ({:?})",
                self.kind.name(),
                t.kind()
            )),
        })?;
        let status = response.status();
        let mut value: Value = serde_json::from_str(&response.into_string().unwrap_or_default())
            .unwrap_or(Value::Null);
        if let Some(object) = value.as_object_mut() {
            object.insert("http_status".into(), json!(status));
        }
        Ok(value)
    }

    /// The address and body that start a statement with typed parameters.
    fn start(&self, sql: &str, params: &[Param]) -> (String, Value) {
        match self.kind {
            Kind::Snowflake => {
                let bindings: serde_json::Map<String, Value> = params
                    .iter()
                    .enumerate()
                    .map(|(i, p)| {
                        let kind = match p.cell {
                            Cell::Int => "FIXED",
                            Cell::Float => "REAL",
                            Cell::Bool => "BOOLEAN",
                            _ => "TEXT",
                        };
                        ((i + 1).to_string(), json!({"type": kind, "value": p.value}))
                    })
                    .collect();
                let mut body = json!({"statement": sql, "timeout": 60});
                if !bindings.is_empty() {
                    body["bindings"] = Value::Object(bindings);
                }
                for key in ["warehouse", "role", "database", "schema"] {
                    if let Some(v) = self.config.get(key).and_then(Value::as_str) {
                        body[key] = json!(v);
                    }
                }
                (format!("{}/api/v2/statements", self.base), body)
            }
            Kind::Databricks => {
                let parameters: Vec<Value> = params
                    .iter()
                    .enumerate()
                    .map(|(i, p)| {
                        let kind = match p.cell {
                            Cell::Int => "BIGINT",
                            Cell::Float => "DOUBLE",
                            Cell::Bool => "BOOLEAN",
                            _ => "STRING",
                        };
                        let mut one = json!({"name": format!("p{i}"), "type": kind});
                        if let Some(v) = &p.value {
                            one["value"] = json!(v);
                        }
                        one
                    })
                    .collect();
                let mut body = json!({
                    "warehouse_id": self.config["warehouse_id"],
                    "statement": sql,
                    "parameters": parameters,
                    "wait_timeout": "30s",
                    "on_wait_timeout": "CONTINUE",
                    "disposition": "INLINE",
                    "format": "JSON_ARRAY",
                });
                for key in ["catalog", "schema"] {
                    if let Some(v) = self.config.get(key).and_then(Value::as_str) {
                        body[key] = json!(v);
                    }
                }
                (format!("{}/api/2.0/sql/statements/", self.base), body)
            }
            Kind::BigQuery => {
                let parameters: Vec<Value> = params
                    .iter()
                    .enumerate()
                    .map(|(i, p)| {
                        let kind = match p.cell {
                            Cell::Int => "INT64",
                            Cell::Float => "FLOAT64",
                            Cell::Bool => "BOOL",
                            _ => "STRING",
                        };
                        let value = p.value.as_ref().map_or_else(|| json!({}), |v| json!({"value": v}));
                        json!({"name": format!("p{i}"), "parameterType": {"type": kind}, "parameterValue": value})
                    })
                    .collect();
                let mut body = json!({
                    "query": sql,
                    "useLegacySql": false,
                    "parameterMode": "NAMED",
                    "queryParameters": parameters,
                    "timeoutMs": 30_000,
                    "maxResults": self.config.get("page_size").and_then(Value::as_u64).unwrap_or(10_000),
                });
                if let Some(l) = self.config.get("location").and_then(Value::as_str) {
                    body["location"] = json!(l);
                }
                (
                    format!(
                        "{}/bigquery/v2/projects/{}/queries",
                        self.base,
                        project(&self.config).unwrap_or_default()
                    ),
                    body,
                )
            }
        }
    }

    /// Runs a statement and waits until it ends; returns its final answer (with the first page).
    fn run(&self, sql: &str, params: &[Param]) -> Result<Value, Diagnostic> {
        let (url, body) = self.start(sql, params);
        let started = Instant::now();
        let mut answer = self.request("POST", &url, Some(&body))?;
        loop {
            let next = match self.kind {
                Kind::Snowflake => {
                    if answer["http_status"] == 200 {
                        return Ok(answer);
                    }
                    let handle = answer["statementHandle"]
                        .as_str()
                        .ok_or_else(|| remote("Snowflake gave no statement handle"))?;
                    format!("{}/api/v2/statements/{handle}", self.base)
                }
                Kind::Databricks => {
                    match answer["status"]["state"].as_str().unwrap_or_default() {
                        "SUCCEEDED" => return Ok(answer),
                        "FAILED" | "CANCELED" | "CLOSED" => {
                            let said = answer["status"]["error"]["message"]
                                .as_str()
                                .unwrap_or("no reason given");
                            return Err(remote(format!("Databricks ended the statement: {said}")));
                        }
                        _ => {}
                    }
                    let id = answer["statement_id"]
                        .as_str()
                        .ok_or_else(|| remote("Databricks gave no statement id"))?;
                    format!("{}/api/2.0/sql/statements/{id}", self.base)
                }
                Kind::BigQuery => {
                    if answer["jobComplete"] == true {
                        if let Some(first) = answer["errors"].as_array().and_then(|e| e.first()) {
                            let said = first["message"].as_str().unwrap_or("no reason given");
                            return Err(remote(format!("BigQuery ended the query: {said}")));
                        }
                        return Ok(answer);
                    }
                    self.bigquery_page(&answer, None)?
                }
            };
            if started.elapsed() > STATEMENT_LIMIT {
                return Err(remote(format!(
                    "the {} statement did not finish in time",
                    self.kind.name()
                )));
            }
            std::thread::sleep(Duration::from_millis(500));
            answer = self.request("GET", &next, None)?;
        }
    }

    /// The address of a `BigQuery` job's results (a page of them when a token is given).
    fn bigquery_page(&self, answer: &Value, token: Option<&str>) -> Result<String, Diagnostic> {
        let id = answer["jobReference"]["jobId"]
            .as_str()
            .filter(|id| {
                id.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            })
            .ok_or_else(|| remote("BigQuery gave no job id"))?;
        let mut url = format!(
            "{}/bigquery/v2/projects/{}/queries/{id}?timeoutMs=10000",
            self.base,
            project(&self.config).unwrap_or_default()
        );
        if let Some(l) = answer["jobReference"]["location"]
            .as_str()
            .filter(|l| l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'))
        {
            url = format!("{url}&location={l}");
        }
        if let Some(token) = token {
            let encoded: String = token
                .bytes()
                .map(|b| {
                    if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
                        char::from(b).to_string()
                    } else {
                        format!("%{b:02X}")
                    }
                })
                .collect();
            url = format!("{url}&pageToken={encoded}");
        }
        Ok(url)
    }
}

fn project(config: &Value) -> Option<&str> {
    config.get("project").and_then(Value::as_str).filter(|p| {
        !p.is_empty()
            && p.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    })
}

/// A bound parameter.
#[derive(Clone, Debug, PartialEq)]
struct Param {
    cell: Cell,
    value: Option<String>,
}

/// A plain identifier: letters, digits and `_`, not starting with a digit.
fn plain(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// A column name for a statement.
fn column(kind: Kind, name: &str) -> String {
    match kind {
        // Unquoted: Snowflake folds plain names to upper case, as tables created without quotes
        // are stored.
        Kind::Snowflake => name.to_owned(),
        Kind::Databricks | Kind::BigQuery => format!("`{name}`"),
    }
}

/// A checked table path, ready for a statement.
fn table_path(kind: Kind, side: &str, name: &str) -> Result<String, Diagnostic> {
    let parts: Vec<&str> = name.split('.').collect();
    let fits = |p: &&str| match kind {
        // A BigQuery project id may hold '-'; the whole path is quoted.
        Kind::BigQuery => {
            !p.is_empty()
                && p.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        }
        _ => plain(p),
    };
    if parts.is_empty() || parts.len() > 3 || !parts.iter().all(fits) {
        return Err(invalid(
            side,
            "table",
            "a table is up to three plain names joined with dots (letters, digits and _)",
        ));
    }
    Ok(match kind {
        Kind::Snowflake => name.to_owned(),
        Kind::Databricks => parts
            .iter()
            .map(|p| format!("`{p}`"))
            .collect::<Vec<_>>()
            .join("."),
        Kind::BigQuery => format!("`{name}`"),
    })
}

/// Runs one statement that returns no rows the caller needs (DDL for set-up, tests and
/// operations), with the source's settings (E38-3, E39-4).
///
/// # Errors
/// `PLAT-WH-001` for settings, `PLAT-WH-002` for what the warehouse answered.
pub fn execute(kind: Kind, config: &Value, sql: &str) -> Result<(), Diagnostic> {
    Api::open(kind, "source", config)?.run(sql, &[]).map(|_| ())
}

/// The pages of a query's result, read one at a time.
pub struct WarehouseReader {
    api: Api,
    schema: SchemaRef,
    cells: Vec<Cell>,
    first: Value,
    /// What to read next: Snowflake partition numbers, a Databricks chunk link, a `BigQuery` token.
    next: Option<String>,
    partitions: VecDeque<usize>,
    pending: VecDeque<Vec<Option<String>>>,
    batch_size: usize,
    rows: u64,
    started: bool,
}

impl WarehouseReader {
    /// Runs the source's query.
    ///
    /// # Errors
    /// `PLAT-WH-001` for settings, `PLAT-WH-002` for what the warehouse answered.
    pub fn open(kind: Kind, config: &Value) -> Result<Self, Diagnostic> {
        let api = Api::open(kind, "source", config)?;
        let sql = match (
            config.get("query").and_then(Value::as_str),
            config.get("table").and_then(Value::as_str),
        ) {
            (Some(q), None) if !q.trim().trim_end_matches(';').contains(';') => {
                q.trim().trim_end_matches(';').to_owned()
            }
            (Some(_), None) => return Err(invalid("source", "query", "must be one statement")),
            (None, Some(t)) => format!("SELECT * FROM {}", table_path(kind, "source", t)?),
            _ => {
                return Err(invalid(
                    "source",
                    "table",
                    "give exactly one of table or query",
                ));
            }
        };
        let answer = api.run(&sql, &[])?;
        let columns: Vec<(String, Cell)> = match kind {
            Kind::Snowflake => answer["resultSetMetaData"]["rowType"]
                .as_array()
                .map(|r| {
                    r.iter()
                        .map(|c| {
                            (
                                c["name"].as_str().unwrap_or_default().to_owned(),
                                cell_of(
                                    kind,
                                    c["type"].as_str().unwrap_or_default(),
                                    c["scale"].as_i64().unwrap_or(0),
                                ),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default(),
            Kind::Databricks => answer["manifest"]["schema"]["columns"]
                .as_array()
                .map(|r| {
                    r.iter()
                        .map(|c| {
                            (
                                c["name"].as_str().unwrap_or_default().to_owned(),
                                cell_of(kind, c["type_name"].as_str().unwrap_or_default(), 0),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default(),
            Kind::BigQuery => answer["schema"]["fields"]
                .as_array()
                .map(|r| {
                    r.iter()
                        .map(|c| {
                            let repeated = c["mode"] == "REPEATED";
                            let cell = if repeated {
                                Cell::Text
                            } else {
                                cell_of(kind, c["type"].as_str().unwrap_or_default(), 0)
                            };
                            (c["name"].as_str().unwrap_or_default().to_owned(), cell)
                        })
                        .collect()
                })
                .unwrap_or_default(),
        };
        if columns.is_empty() {
            return Err(remote(format!(
                "{} returned no columns for the query",
                kind.name()
            )));
        }
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(n, c)| Field::new(n, c.arrow(), true))
                .collect::<Vec<_>>(),
        ));
        let partitions = if kind == Kind::Snowflake {
            let count = answer["resultSetMetaData"]["partitionInfo"]
                .as_array()
                .map_or(1, Vec::len);
            (1..count).collect()
        } else {
            VecDeque::new()
        };
        Ok(Self {
            api,
            schema,
            cells: columns.into_iter().map(|(_, c)| c).collect(),
            first: answer,
            next: None,
            partitions,
            pending: VecDeque::new(),
            batch_size: crate::files::batch_size(config)?,
            rows: 0,
            started: false,
        })
    }

    #[must_use]
    pub fn rows_read(&self) -> u64 {
        self.rows
    }

    /// Takes the rows of one answer page; notes where the next page is.
    fn take(&mut self, page: &Value) {
        let width = self.cells.len();
        let text = |v: &Value| match v {
            Value::Null => None,
            Value::String(s) => Some(s.clone()),
            other => Some(other.to_string()),
        };
        match self.api.kind {
            Kind::Snowflake => {
                for row in page["data"].as_array().into_iter().flatten() {
                    let cells = row
                        .as_array()
                        .map(|r| r.iter().map(text).collect())
                        .unwrap_or_default();
                    self.pending.push_back(cells);
                }
            }
            Kind::Databricks => {
                let result = if page.get("result").is_some() {
                    &page["result"]
                } else {
                    page
                };
                for row in result["data_array"].as_array().into_iter().flatten() {
                    let cells = row
                        .as_array()
                        .map(|r| r.iter().map(text).collect())
                        .unwrap_or_default();
                    self.pending.push_back(cells);
                }
                self.next = result["next_chunk_internal_link"]
                    .as_str()
                    .filter(|l| l.starts_with("/api/2.0/sql/statements/"))
                    .map(str::to_owned);
            }
            Kind::BigQuery => {
                for row in page["rows"].as_array().into_iter().flatten() {
                    let cells = row["f"]
                        .as_array()
                        .map(|r| r.iter().map(|c| text(&c["v"])).collect())
                        .unwrap_or_default();
                    self.pending.push_back(cells);
                }
                self.next = page["pageToken"].as_str().map(str::to_owned);
            }
        }
        // Short rows are padded so a malformed page cannot shift columns.
        for row in &mut self.pending {
            row.resize(width, None);
        }
    }

    /// Fetches the next page, if there is one.
    fn fetch(&mut self) -> Result<bool, Diagnostic> {
        if !self.started {
            self.started = true;
            let first = std::mem::take(&mut self.first);
            self.take(&first);
            self.first = first;
            return Ok(true);
        }
        let url = match self.api.kind {
            Kind::Snowflake => {
                let Some(partition) = self.partitions.pop_front() else {
                    return Ok(false);
                };
                let handle = self.first["statementHandle"]
                    .as_str()
                    .ok_or_else(|| remote("Snowflake gave no statement handle"))?;
                format!(
                    "{}/api/v2/statements/{handle}?partition={partition}",
                    self.api.base
                )
            }
            Kind::Databricks => match self.next.take() {
                Some(link) => format!("{}{link}", self.api.base),
                None => return Ok(false),
            },
            Kind::BigQuery => match self.next.take() {
                Some(token) => self.api.bigquery_page(&self.first, Some(&token))?,
                None => return Ok(false),
            },
        };
        let page = self.api.request("GET", &url, None)?;
        self.take(&page);
        Ok(true)
    }

    fn batch(&mut self) -> Result<Option<RecordBatch>, Diagnostic> {
        while self.pending.len() < self.batch_size {
            if !self.fetch()? {
                break;
            }
        }
        if self.pending.is_empty() {
            return Ok(None);
        }
        let n = self.batch_size.min(self.pending.len());
        let rows: Vec<Vec<Option<String>>> = self.pending.drain(..n).collect();
        let mut arrays: Vec<ArrayRef> = Vec::new();
        for (i, cell) in self.cells.iter().enumerate() {
            let name = self.schema.field(i).name().clone();
            let bad = |what: &str| {
                Diagnostic::invalid(
                    "spec.source.config",
                    format!("column {name} holds a value that is not {what}"),
                )
                .with_code(DATA)
            };
            let values = rows.iter().map(|r| r[i].as_deref());
            let array: ArrayRef = match cell {
                Cell::Int => {
                    let mut b = Int64Builder::new();
                    for v in values {
                        match v {
                            None => b.append_null(),
                            Some(t) => {
                                b.append_value(t.parse().map_err(|_| bad("a 64-bit integer"))?)
                            }
                        }
                    }
                    Arc::new(b.finish())
                }
                Cell::Float => {
                    let mut b = Float64Builder::new();
                    for v in values {
                        match v {
                            None => b.append_null(),
                            Some(t) => b.append_value(t.parse().map_err(|_| bad("a number"))?),
                        }
                    }
                    Arc::new(b.finish())
                }
                Cell::Bool => {
                    let mut b = BooleanBuilder::new();
                    for v in values {
                        match v.map(str::to_ascii_lowercase).as_deref() {
                            None => b.append_null(),
                            Some("true" | "1") => b.append_value(true),
                            Some("false" | "0") => b.append_value(false),
                            Some(_) => return Err(bad("a boolean")),
                        }
                    }
                    Arc::new(b.finish())
                }
                _ => {
                    let mut b = StringBuilder::new();
                    for v in values {
                        b.append_option(v.and_then(|t| shown(*cell, t)));
                    }
                    Arc::new(b.finish())
                }
            };
            arrays.push(array);
        }
        self.rows += rows.len() as u64;
        RecordBatch::try_new(self.schema.clone(), arrays)
            .map(Some)
            .map_err(|e| Diagnostic::invalid("spec.source.config", e.to_string()).with_code(DATA))
    }
}

impl Iterator for WarehouseReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        self.batch().transpose()
    }
}

/// Writes a run's rows to a staging table, and into the table at commit.
pub struct WarehouseSink {
    api: Api,
    table: String,
    staging: String,
    upsert: Option<Vec<String>>,
    per_statement: usize,
    columns: Option<Vec<(String, Cell)>>,
    /// Upsert: the run's last row per key, in first-seen order.
    keyed: Vec<Vec<Param>>,
    index: HashMap<Vec<Option<String>>, usize>,
    staged: bool,
    rows: u64,
}

impl WarehouseSink {
    /// Checks the settings; nothing is sent until the first rows.
    ///
    /// # Errors
    /// `PLAT-WH-001` for settings.
    pub fn new(kind: Kind, config: &Value, run_id: &str) -> Result<Self, Diagnostic> {
        let api = Api::open(kind, "sink", config)?;
        let name = config
            .get("table")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("sink", "table", "required"))?;
        let table = table_path(kind, "sink", name)?;
        let suffix: String = run_id
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect();
        let staging = table_path(kind, "sink", &format!("{name}__cdp_{suffix}"))?;
        let upsert = match config
            .get("mode")
            .and_then(Value::as_str)
            .unwrap_or("append")
        {
            "append" => None,
            "upsert" => {
                let keys: Vec<String> = config
                    .get("keys")
                    .and_then(Value::as_array)
                    .map(|k| {
                        k.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_owned)
                            .collect()
                    })
                    .unwrap_or_default();
                if keys.is_empty() || !keys.iter().all(|k| plain(k)) {
                    return Err(invalid(
                        "sink",
                        "keys",
                        "upsert needs keys: plain column names",
                    ));
                }
                Some(keys)
            }
            _ => return Err(invalid("sink", "mode", "append or upsert")),
        };
        let per_statement = config
            .get("rows_per_statement")
            .and_then(Value::as_u64)
            .map_or(500, |n| usize::try_from(n).unwrap_or(500))
            .clamp(1, 5_000);
        Ok(Self {
            api,
            table,
            staging,
            upsert,
            per_statement,
            columns: None,
            keyed: Vec::new(),
            index: HashMap::new(),
            staged: false,
            rows: 0,
        })
    }

    fn params(
        columns: &[(String, Cell)],
        batch: &RecordBatch,
    ) -> Result<Vec<Vec<Param>>, Diagnostic> {
        let arrays: Vec<&ArrayRef> = columns
            .iter()
            .map(|(name, _)| {
                batch.column_by_name(name).ok_or_else(|| {
                    invalid("sink", "table", format!("the run has no column {name}"))
                })
            })
            .collect::<Result<_, _>>()?;
        (0..batch.num_rows())
            .map(|row| {
                columns
                    .iter()
                    .zip(&arrays)
                    .map(|((_, cell), array)| {
                        let value = if array.is_null(row) {
                            None
                        } else {
                            Some(array_value_to_string(array, row).map_err(|e| {
                                Diagnostic::invalid("spec.sink.config", e.to_string())
                                    .with_code(DATA)
                            })?)
                        };
                        Ok(Param { cell: *cell, value })
                    })
                    .collect()
            })
            .collect()
    }

    fn insert(&mut self, rows: &[Vec<Param>]) -> Result<(), Diagnostic> {
        let Some(columns) = &self.columns else {
            return Ok(());
        };
        let kind = self.api.kind;
        if !self.staged {
            self.api.run(
                &format!(
                    "CREATE TABLE {} AS SELECT * FROM {} WHERE 1 = 0",
                    self.staging, self.table
                ),
                &[],
            )?;
            self.staged = true;
        }
        let names = columns
            .iter()
            .map(|(n, _)| column(kind, n))
            .collect::<Vec<_>>()
            .join(", ");
        for chunk in rows.chunks(self.per_statement) {
            let mut params = Vec::new();
            let mut groups = Vec::new();
            for row in chunk {
                let mut marks = Vec::new();
                for p in row {
                    marks.push(match kind {
                        Kind::Snowflake => "?".to_owned(),
                        Kind::Databricks => format!(":p{}", params.len()),
                        Kind::BigQuery => format!("@p{}", params.len()),
                    });
                    params.push(p.clone());
                }
                groups.push(format!("({})", marks.join(", ")));
            }
            self.api.run(
                &format!(
                    "INSERT INTO {} ({names}) VALUES {}",
                    self.staging,
                    groups.join(", ")
                ),
                &params,
            )?;
        }
        Ok(())
    }

    /// Stages a batch (in `upsert`, keeps it until commit to drop earlier rows of a key).
    ///
    /// # Errors
    /// `PLAT-WH-001` for a column that is not a plain name, `PLAT-WH-002` for the warehouse.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if self.columns.is_none() {
            let mut columns = Vec::new();
            for field in batch.schema().fields() {
                if !plain(field.name()) {
                    return Err(invalid(
                        "sink",
                        "table",
                        format!(
                            "column {} is not a plain name (letters, digits and _)",
                            field.name()
                        ),
                    ));
                }
                let cell = match field.data_type() {
                    DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32 => Cell::Int,
                    DataType::Float16 | DataType::Float32 | DataType::Float64 => Cell::Float,
                    DataType::Boolean => Cell::Bool,
                    _ => Cell::Text,
                };
                columns.push((field.name().clone(), cell));
            }
            if let Some(keys) = &self.upsert
                && let Some(missing) = keys.iter().find(|k| !columns.iter().any(|(n, _)| n == *k))
            {
                return Err(invalid(
                    "sink",
                    "keys",
                    format!("the run has no key column {missing}"),
                ));
            }
            self.columns = Some(columns);
        }
        let columns = self.columns.clone().unwrap_or_default();
        let rows = Self::params(&columns, batch)?;
        self.rows += rows.len() as u64;
        match &self.upsert {
            None => self.insert(&rows),
            Some(keys) => {
                let at: Vec<usize> = keys
                    .iter()
                    .filter_map(|k| columns.iter().position(|(n, _)| n == k))
                    .collect();
                for row in rows {
                    let key: Vec<Option<String>> =
                        at.iter().map(|&i| row[i].value.clone()).collect();
                    if let Some(&i) = self.index.get(&key) {
                        self.keyed[i] = row;
                    } else {
                        self.index.insert(key, self.keyed.len());
                        self.keyed.push(row);
                    }
                }
                Ok(())
            }
        }
    }

    /// Moves the staged rows into the table in one statement and drops the staging table.
    ///
    /// # Errors
    /// `PLAT-WH-002` for the warehouse; the table is unchanged unless the last statement ran.
    pub fn commit(mut self) -> Result<crate::pg::SinkReport, Diagnostic> {
        let keyed = std::mem::take(&mut self.keyed);
        if !keyed.is_empty() {
            self.insert(&keyed)?;
        }
        let affected = if self.upsert.is_some() {
            keyed.len() as u64
        } else {
            self.rows
        };
        if let (true, Some(columns)) = (self.staged, &self.columns) {
            let kind = self.api.kind;
            let names: Vec<String> = columns.iter().map(|(n, _)| column(kind, n)).collect();
            let sql = match &self.upsert {
                None => format!(
                    "INSERT INTO {} ({}) SELECT {} FROM {}",
                    self.table,
                    names.join(", "),
                    names.join(", "),
                    self.staging
                ),
                Some(keys) => {
                    let on = keys
                        .iter()
                        .map(|k| format!("t.{c} = s.{c}", c = column(kind, k)))
                        .collect::<Vec<_>>()
                        .join(" AND ");
                    let set = columns
                        .iter()
                        .filter(|(n, _)| !keys.contains(n))
                        .map(|(n, _)| format!("{c} = s.{c}", c = column(kind, n)))
                        .collect::<Vec<_>>();
                    let update = if set.is_empty() {
                        String::new()
                    } else {
                        format!(" WHEN MATCHED THEN UPDATE SET {}", set.join(", "))
                    };
                    let values = names
                        .iter()
                        .map(|n| format!("s.{n}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!(
                        "MERGE INTO {} AS t USING {} AS s ON {on}{update} WHEN NOT MATCHED THEN INSERT ({}) VALUES ({values})",
                        self.table,
                        self.staging,
                        names.join(", ")
                    )
                }
            };
            self.api.run(&sql, &[])?;
            self.drop_staging();
        }
        Ok(crate::pg::SinkReport {
            rows_copied: self.rows,
            rows_affected: affected,
            mode: if self.upsert.is_some() {
                "upsert"
            } else {
                "append"
            }
            .into(),
            tls: Some(
                if self.api.base.starts_with("https://") {
                    "verified"
                } else {
                    "local"
                }
                .into(),
            ),
        })
    }

    fn drop_staging(&mut self) {
        if self.staged {
            // Best effort: a staging table left behind holds only this run's rows.
            let _ = self
                .api
                .run(&format!("DROP TABLE IF EXISTS {}", self.staging), &[]);
            self.staged = false;
        }
    }
}

impl Drop for WarehouseSink {
    fn drop(&mut self) {
        // A run that stopped before its commit leaves the table as it was.
        self.drop_staging();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_and_times_from_epoch_numbers() {
        assert_eq!(
            shown(Cell::EpochDays, "19723").as_deref(),
            Some("2024-01-01")
        );
        assert_eq!(
            shown(Cell::EpochSeconds, "1704067200.5").as_deref(),
            Some("2024-01-01 00:00:00.500000")
        );
        assert_eq!(
            shown(Cell::EpochSeconds, "1.7040672E9").as_deref(),
            Some("2024-01-01 00:00:00.000000")
        );
        assert_eq!(
            shown(Cell::EpochSeconds, "1704067200.000000000 1440").as_deref(),
            Some("2024-01-01 00:00:00.000000")
        );
    }

    #[test]
    fn names_are_checked_and_quoted_per_warehouse() {
        assert_eq!(
            table_path(Kind::Snowflake, "sink", "DB.PUBLIC.T").unwrap(),
            "DB.PUBLIC.T"
        );
        assert_eq!(
            table_path(Kind::Databricks, "sink", "main.s.t").unwrap(),
            "`main`.`s`.`t`"
        );
        assert_eq!(
            table_path(Kind::BigQuery, "sink", "my-proj.ds.t").unwrap(),
            "`my-proj.ds.t`"
        );
        assert!(table_path(Kind::Snowflake, "sink", "t; DROP TABLE x").is_err());
        assert!(table_path(Kind::Databricks, "sink", "a.b.c.d").is_err());
        assert!(table_path(Kind::BigQuery, "sink", "a.`b`").is_err());
        assert!(plain("order_id") && !plain("1x") && !plain("a-b") && !plain(""));
    }

    #[test]
    fn types_follow_each_warehouses_names() {
        assert_eq!(cell_of(Kind::Snowflake, "fixed", 0), Cell::Int);
        assert_eq!(cell_of(Kind::Snowflake, "fixed", 2), Cell::Text);
        assert_eq!(cell_of(Kind::Databricks, "LONG", 0), Cell::Int);
        assert_eq!(cell_of(Kind::Databricks, "DECIMAL", 0), Cell::Text);
        assert_eq!(cell_of(Kind::BigQuery, "FLOAT64", 0), Cell::Float);
        assert_eq!(cell_of(Kind::BigQuery, "TIMESTAMP", 0), Cell::EpochSeconds);
    }

    #[test]
    fn settings_are_checked_before_anything_is_sent() {
        let ok = json!({"url": "https://x.example", "token": "t", "table": "a.b"});
        assert!(WarehouseSink::new(Kind::Snowflake, &ok, "r1").is_ok());
        let plain_http = json!({"url": "http://x.example", "token": "t", "table": "a.b"});
        assert_eq!(
            WarehouseSink::new(Kind::Snowflake, &plain_http, "r")
                .err()
                .unwrap()
                .code,
            SETTINGS
        );
        assert!(
            WarehouseSink::new(Kind::Databricks, &ok, "r").is_err(),
            "no warehouse_id"
        );
        assert!(
            WarehouseSink::new(Kind::BigQuery, &ok, "r").is_err(),
            "no project"
        );
        let upsert =
            json!({"url": "https://x.example", "token": "t", "table": "a.b", "mode": "upsert"});
        assert!(
            WarehouseSink::new(Kind::Snowflake, &upsert, "r").is_err(),
            "no keys"
        );
    }
}
