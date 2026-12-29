//! ODBC source and sink (E5-4) for databases without a native connector:
//! Oracle, Db2 and SAP HANA, and any other database with an ODBC driver.
//!
//! * The connection string is the driver's own (`Driver={..};Server=..;..`),
//!   normally a `secret://` reference; its password is registered for
//!   redaction.
//! * TLS is the driver's: the connector refuses, for a remote host, the
//!   settings known to turn it off (`sslmode=disable`, `Encrypt=no`,
//!   `TrustServerCertificate=yes`, ...), and asks Db2 for `Security=SSL`,
//!   HANA for `encrypt=true` and `PostgreSQL` for a verifying `sslmode`.
//! * The source describes the query first and maps ODBC types to platform
//!   types ([`platform_type`]): decimals exact (fetched as text), integers as
//!   64-bit, timestamps in microseconds, `TIME` and vendor types (Oracle
//!   `TIMESTAMP WITH TIME ZONE`, Db2 `DECFLOAT`, ...) as text. `column_types`
//!   overrides the map per column. Incremental reads bind the cursor with the
//!   column's SQL type, and lookback is applied here, so no dialect SQL is
//!   needed.
//! * The sink appends (array-bound inserts) or replaces, in one transaction.
//!   Upserts need a native connector, or a `MERGE` run by the database.
use crate::pg::SinkReport;
use arrow_odbc::odbc_api::{
    self, ColumnDescription, Connection, ConnectionOptions, DataType as Odbc, OwnedCursor,
    ResultSetMetadata, parameter::WithDataType,
};
use arrow_odbc::{OdbcReaderBuilder, OdbcWriter};
use chrono::{NaiveDate, NaiveDateTime, TimeDelta};
use data_batch::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use data_batch::arrow::datatypes::{
    DataType as Arrow, Date32Type, Field, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
};
use platform_core::Diagnostic;
use serde_json::Value;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

/// The database behind the driver, from `SQLGetInfo(SQL_DBMS_NAME)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    Oracle,
    Db2,
    Hana,
    SqlServer,
    PostgreSql,
    MySql,
    Other,
}

impl Dialect {
    #[must_use]
    pub fn of(dbms_name: &str) -> Self {
        let name = dbms_name.to_ascii_lowercase();
        if name.contains("oracle") {
            Self::Oracle
        } else if name.starts_with("db2") || name.contains("ibm") {
            Self::Db2
        } else if name == "hdb" || name.contains("hana") {
            Self::Hana
        } else if name.contains("sql server") {
            Self::SqlServer
        } else if name.contains("postgres") {
            Self::PostgreSql
        } else if name.contains("mysql") || name.contains("mariadb") {
            Self::MySql
        } else {
            Self::Other
        }
    }
}

/// The platform type of an ODBC column.
#[must_use]
pub fn platform_type(dialect: Dialect, data_type: Odbc) -> Arrow {
    match data_type {
        Odbc::TinyInt | Odbc::SmallInt | Odbc::Integer | Odbc::BigInt => Arrow::Int64,
        Odbc::Bit => Arrow::Boolean,
        Odbc::Real | Odbc::Float { .. } | Odbc::Double => Arrow::Float64,
        Odbc::Numeric { precision, scale } | Odbc::Decimal { precision, scale } => {
            decimal(dialect, precision, scale)
        }
        Odbc::Date => Arrow::Date32,
        Odbc::Timestamp { .. } => Arrow::Timestamp(TimeUnit::Microsecond, None),
        Odbc::Binary { .. } | Odbc::Varbinary { .. } | Odbc::LongVarbinary { .. } => Arrow::Binary,
        // TIME, character types, time-zoned timestamps (Oracle, SQL Server),
        // DECFLOAT and XML (Db2), GUIDs, intervals and anything unknown.
        _ => Arrow::Utf8,
    }
}

fn decimal(dialect: Dialect, precision: usize, scale: i16) -> Arrow {
    match (precision, scale) {
        // Oracle reports an unconstrained NUMBER with no precision, or with
        // a scale outside 0..=precision: keep every digit as text.
        (0, _) => Arrow::Utf8,
        // NUMBER(5,-2) holds whole numbers.
        (p, s) if s < 0 && p + usize::from(s.unsigned_abs()) <= 38 => Arrow::Decimal128(38, 0),
        (_, s) if dialect == Dialect::Oracle && !(0..=38).contains(&s) => Arrow::Utf8,
        (p, s) if p <= 38 && (0..=38).contains(&s) => {
            Arrow::Decimal128(38, i8::try_from(s).unwrap_or(0))
        }
        // DECFLOAT, HANA floating DECIMAL and NUMERIC wider than 38 digits.
        _ => Arrow::Utf8,
    }
}

/// A `column_types` override: `text`, `int`, `float`, `bool`, `date`,
/// `timestamp`, `timestamptz` (a UTC wall time), `binary` or `decimal(p,s)`.
fn override_type(name: &str, value: &str) -> Result<Arrow, Diagnostic> {
    let text = value.trim().to_ascii_lowercase();
    Ok(match text.as_str() {
        "text" | "string" => Arrow::Utf8,
        "int" | "integer" | "bigint" => Arrow::Int64,
        "float" | "double" => Arrow::Float64,
        "bool" | "boolean" => Arrow::Boolean,
        "date" => Arrow::Date32,
        "timestamp" => Arrow::Timestamp(TimeUnit::Microsecond, None),
        "timestamptz" => {
            Arrow::Timestamp(TimeUnit::Microsecond, Some(platform_core::UTC_ZONE.into()))
        }
        "binary" => Arrow::Binary,
        other => {
            let scale = other
                .strip_prefix("decimal(")
                .and_then(|r| r.strip_suffix(')'))
                .and_then(|r| r.split_once(','))
                .and_then(|(p, s)| {
                    let p: u8 = p.trim().parse().ok()?;
                    let s: i8 = s.trim().parse().ok()?;
                    ((1..=38).contains(&p) && (0..=38).contains(&s)).then_some(s)
                });
            match scale {
                Some(s) => Arrow::Decimal128(38, s),
                None => {
                    return Err(invalid(
                        &format!("column_types.{name}"),
                        "use text, int, float, bool, date, timestamp, timestamptz, binary or decimal(p,s)",
                    ));
                }
            }
        }
    })
}

fn connector_error(code: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic {
        kind: platform_core::DiagnosticKind::Connector,
        severity: platform_core::DiagnosticSeverity::Error,
        code: code.into(),
        message: message.into(),
        path: None,
        remediation: None,
    }
}

fn invalid(path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(format!("spec.source.config.{path}"), message).with_code("PLAT-SRC-001")
}

/// A driver error without any value: data exceptions (SQLSTATE class 22)
/// and constraint violations (class 23) quote the offending value.
fn odbc_error(code: &str, error: &odbc_api::Error) -> Diagnostic {
    let message = match error {
        odbc_api::Error::Diagnostics { record, .. } => {
            let state = record.state.as_str().to_owned();
            match state.get(..2) {
                Some("22") => format!("ODBC error (SQLSTATE {state}): a value cannot be stored"),
                Some("23") => {
                    format!("ODBC error (SQLSTATE {state}): a row violates a constraint")
                }
                _ => format!(
                    "ODBC error (SQLSTATE {state}, native {}): {}",
                    record.native_error,
                    platform_core::redact(&record.to_string())
                ),
            }
        }
        other => platform_core::redact(&other.to_string()),
    };
    connector_error(code, message)
}

fn writer_error(error: &arrow_odbc::WriterError) -> Diagnostic {
    use arrow_odbc::WriterError as W;
    match error {
        W::ExecuteStatment(e) | W::BindParameterBuffers(e) | W::RebindBuffer(e) => {
            odbc_error("PLAT-ODBC-004", e)
        }
        W::PreparingInsertStatement { source, .. } => odbc_error("PLAT-ODBC-004", source),
        other => connector_error("PLAT-ODBC-004", platform_core::redact(&other.to_string())),
    }
}

/// The settings of an ODBC connection string, keys lower-cased.
fn settings(connection: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    let mut rest = connection;
    while !rest.trim().is_empty() {
        let Some((key, after)) = rest.split_once('=') else {
            break;
        };
        let after = after.trim_start();
        let (value, next) = if let Some(braced) = after.strip_prefix('{') {
            // {..} may hold ';' and doubles '}' to escape it.
            let mut value = String::new();
            let mut chars = braced.char_indices().peekable();
            let mut end = braced.len();
            while let Some((i, c)) = chars.next() {
                if c == '}' {
                    if chars.peek().map(|(_, n)| *n) == Some('}') {
                        value.push('}');
                        chars.next();
                        continue;
                    }
                    end = i + 1;
                    break;
                }
                value.push(c);
            }
            let next = braced[end..].split_once(';').map_or("", |(_, n)| n);
            (value, next)
        } else {
            let (value, next) = after.split_once(';').unwrap_or((after, ""));
            (value.trim().to_owned(), next)
        };
        out.insert(key.trim().to_ascii_lowercase(), value);
        rest = next;
    }
    out
}

/// The host named by a connection string, if any.
fn host(settings: &HashMap<String, String>) -> Option<String> {
    let raw = [
        "server",
        "host",
        "hostname",
        "servername",
        "servernode",
        "dbq",
        "address",
    ]
    .iter()
    .find_map(|k| settings.get(*k))?;
    let raw = raw
        .trim()
        .trim_start_matches("tcp:")
        .trim_start_matches("//");
    let host = if raw.starts_with('[') {
        raw.split(']').next().map(|h| h.trim_start_matches('['))
    } else {
        raw.split([',', ':', '/', ';']).next()
    }?;
    Some(host.trim().to_ascii_lowercase())
}

/// Refuses, for a remote host, connection settings that turn TLS off.
fn tls_policy(settings: &HashMap<String, String>) -> Result<&'static str, Diagnostic> {
    let local = host(settings)
        .is_some_and(|h| matches!(h.as_str(), "localhost" | "127.0.0.1" | "::1" | "."));
    if local {
        return Ok("local");
    }
    let get = |k: &str| settings.get(k).map(|v| v.to_ascii_lowercase());
    let driver = get("driver").unwrap_or_default();
    let is = |k: &str, values: &[&str]| get(k).is_some_and(|v| values.contains(&v.as_str()));
    let refused = if is(
        "sslmode",
        &["disable", "allow", "prefer", "disabled", "preferred"],
    ) || is("encrypt", &["no", "false", "optional"])
        || is("trustservercertificate", &["yes", "true"])
        || is("sslverify", &["0", "false"])
    {
        Some("the connection string turns TLS or certificate checks off")
    } else if driver.contains("postgres") && !is("sslmode", &["verify-full", "verify-ca"]) {
        Some("PostgreSQL needs sslmode=verify-full")
    } else if (driver.contains("db2") || driver.contains("ibm")) && !is("security", &["ssl"]) {
        Some("Db2 needs Security=SSL")
    } else if (driver.contains("hana") || driver.contains("hdbodbc"))
        && !is("encrypt", &["true", "yes"])
    {
        Some("SAP HANA needs encrypt=true")
    } else {
        None
    };
    let insecure = std::env::var("CDP_ALLOW_INSECURE_TLS").as_deref() == Ok("1");
    match refused {
        Some(reason) if !insecure => Err(connector_error(
            "PLAT-TLS-001",
            format!("TLS is required for a remote ODBC host: {reason}"),
        )
        .with_path("config.url")
        .with_remediation("enable and verify TLS in the connection string or the DSN")),
        Some(_) => Ok("insecure"),
        None => Ok("driver"),
    }
}

/// Opens a connection under the TLS policy.
///
/// # Errors
/// `PLAT-TLS-001` for a remote host without TLS, `PLAT-ODBC-001` when the
/// driver cannot connect.
pub fn connect(url: &str) -> Result<(Connection<'static>, &'static str), Diagnostic> {
    let settings = settings(url);
    for key in ["pwd", "password"] {
        if let Some(secret) = settings.get(key).filter(|s| !s.is_empty()) {
            platform_core::register_secret(secret);
        }
    }
    let tls = tls_policy(&settings)?;
    let environment = odbc_api::environment().map_err(|e| odbc_error("PLAT-ODBC-001", &e))?;
    let connection = environment
        .connect_with_connection_string(url, ConnectionOptions::default())
        .map_err(|e| {
            odbc_error("PLAT-ODBC-001", &e)
                .with_path("config.url")
                .with_remediation("check the driver name, host, credentials and TLS settings")
        })?;
    Ok((connection, tls))
}

/// The incremental filter and order, appended to `sql`: its parameters and
/// the cursor column's index.
#[allow(clippy::type_complexity)]
fn incremental_clause(
    config: &Value,
    chosen: &[(String, Odbc)],
    quote: char,
    sql: &mut String,
) -> Result<
    (
        Vec<WithDataType<odbc_api::parameter::VarCharBox>>,
        Option<usize>,
    ),
    Diagnostic,
> {
    let mut bound = Vec::new();
    let Some(incremental) = config.get("incremental") else {
        return Ok((bound, None));
    };
    let column = incremental
        .get("column")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("incremental.column", "required"))?;
    let index = chosen
        .iter()
        .position(|(n, _)| n == column)
        .ok_or_else(|| invalid("incremental.column", "is not a selected column"))?;
    if let Some(after) = incremental.get("after").filter(|v| !v.is_null()) {
        let after = after
            .as_str()
            .map_or_else(|| after.to_string(), str::to_owned);
        let value = look_back(&after, incremental.get("lookback"))?;
        // The driver converts the text with the column's SQL type, in the
        // ODBC canonical format, whatever the session locale.
        // Narrow text on every platform (on Windows `into_parameter` gives wide text): the value
        // is ASCII, a timestamp or number in the ODBC canonical format.
        bound.push(WithDataType::new(
            odbc_api::parameter::VarCharBox::from_string(value),
            chosen[index].1,
        ));
        let _ = write!(sql, " WHERE {} > ?", quote_with(quote, column));
    }
    let (from, to) = crate::files::range(incremental)?;
    for (value, operator) in [(from, ">="), (to, "<")] {
        if let Some(value) = value {
            let joiner = if bound.is_empty() { " WHERE" } else { " AND" };
            bound.push(WithDataType::new(
                odbc_api::parameter::VarCharBox::from_string(value),
                chosen[index].1,
            ));
            let _ = write!(sql, "{joiner} {} {operator} ?", quote_with(quote, column));
        }
    }
    let _ = write!(sql, " ORDER BY {}", quote_with(quote, column));
    Ok((bound, Some(index)))
}

fn quote_with(quote: char, identifier: &str) -> String {
    let doubled = identifier.replace(quote, &format!("{quote}{quote}"));
    format!("{quote}{doubled}{quote}")
}

fn quote_char(connection: &Connection<'_>) -> char {
    connection
        .identifier_quote_char()
        .ok()
        .flatten()
        .filter(|c| *c != ' ')
        .unwrap_or('"')
}

fn quote_table(quote: char, name: &str, path: &str) -> Result<String, Diagnostic> {
    let parts: Vec<&str> = name.split('.').collect();
    if parts.len() > 3 || parts.iter().any(|p| p.is_empty()) {
        return Err(Diagnostic::invalid(
            path,
            "use table, schema.table or catalog.schema.table",
        ));
    }
    Ok(parts
        .iter()
        .map(|p| quote_with(quote, p))
        .collect::<Vec<_>>()
        .join("."))
}

/// A decimal text as an integer at `scale` digits.
fn scaled(text: &str, scale: usize) -> Option<i128> {
    let (negative, digits) = text.strip_prefix('-').map_or((false, text), |r| (true, r));
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    if fraction.len() > scale {
        return None;
    }
    let joined = format!("{whole}{fraction:0<scale$}");
    let value: i128 = joined.parse().ok()?;
    Some(if negative { -value } else { value })
}

fn unscaled(value: i128, scale: usize) -> String {
    let sign = if value < 0 { "-" } else { "" };
    let digits = format!("{:0>width$}", value.unsigned_abs(), width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    if scale == 0 {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}.{fraction}")
    }
}

const STAMP: &str = "%Y-%m-%d %H:%M:%S%.6f";

/// The cursor value minus the lookback, computed here so that no dialect
/// date or interval arithmetic is needed.
fn look_back(after: &str, lookback: Option<&Value>) -> Result<String, Diagnostic> {
    let path = "incremental.lookback";
    match lookback {
        None | Some(Value::Null) => Ok(after.to_owned()),
        Some(Value::Number(n)) => {
            let amount = n.to_string();
            let scale = [after, amount.as_str()]
                .iter()
                .map(|t| t.split_once('.').map_or(0, |(_, f)| f.len()))
                .max()
                .unwrap_or(0);
            match (scaled(after.trim(), scale), scaled(&amount, scale)) {
                (Some(a), Some(b)) => Ok(unscaled(a - b, scale)),
                _ => Err(invalid(path, "a number lookback needs a numeric cursor")),
            }
        }
        Some(Value::String(window)) => {
            let mut parts = window.split_whitespace();
            let amount = parts.next().and_then(|n| n.parse::<i64>().ok());
            let unit = parts
                .next()
                .map(|u| u.trim_end_matches('s').to_ascii_lowercase());
            let delta = match (amount, unit.as_deref()) {
                (Some(n), Some("second")) => TimeDelta::try_seconds(n),
                (Some(n), Some("minute")) => TimeDelta::try_minutes(n),
                (Some(n), Some("hour")) => TimeDelta::try_hours(n),
                (Some(n), Some("day")) => TimeDelta::try_days(n),
                _ => None,
            }
            .ok_or_else(|| invalid(path, "use a number, or '<n> seconds|minutes|hours|days'"))?;
            let text = after.trim();
            if let Ok(stamp) =
                NaiveDateTime::parse_from_str(&text.replace('T', " "), "%Y-%m-%d %H:%M:%S%.f")
            {
                return Ok((stamp - delta).format(STAMP).to_string());
            }
            if let Ok(date) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
                return Ok((date - delta).format("%Y-%m-%d").to_string());
            }
            Err(invalid(
                path,
                "an interval lookback needs a date or timestamp cursor",
            ))
        }
        Some(_) => Err(invalid(path, "use a number or an interval text")),
    }
}

/// The last value of a column, as cursor text.
fn last_text(array: &ArrayRef) -> Option<String> {
    let row = array.len().checked_sub(1)?;
    if array.is_null(row) {
        return None;
    }
    match array.data_type() {
        Arrow::Timestamp(TimeUnit::Microsecond, _) => {
            let micros = array.as_primitive::<TimestampMicrosecondType>().value(row);
            Some(
                chrono::DateTime::from_timestamp_micros(micros)?
                    .naive_utc()
                    .format(STAMP)
                    .to_string(),
            )
        }
        Arrow::Date32 => {
            let days = array.as_primitive::<Date32Type>().value(row);
            Some(
                NaiveDate::from_num_days_from_ce_opt(days + 719_163)?
                    .format("%Y-%m-%d")
                    .to_string(),
            )
        }
        _ => data_batch::arrow::util::display::ArrayFormatter::try_new(
            array.as_ref(),
            &Default::default(),
        )
        .ok()
        .map(|f| f.value(row).to_string()),
    }
}

/// The platform schema of the chosen columns, with `column_types` applied.
fn platform_schema(
    dialect: Dialect,
    chosen: &[(String, Odbc)],
    overrides: Option<&serde_json::Map<String, Value>>,
) -> Result<SchemaRef, Diagnostic> {
    let mut fields = Vec::with_capacity(chosen.len());
    for (name, data_type) in chosen {
        let kind = match overrides.and_then(|o| o.get(name)) {
            Some(Value::String(t)) => override_type(name, t)?,
            Some(_) => return Err(invalid(&format!("column_types.{name}"), "must be text")),
            None => platform_type(dialect, *data_type),
        };
        fields.push(Field::new(name, kind, true));
    }
    if let Some(o) = overrides
        && let Some(unknown) = o.keys().find(|k| !chosen.iter().any(|(n, _)| n == *k))
    {
        return Err(invalid("column_types", format!("no column '{unknown}'")));
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// The schema with zoned timestamps as wall time: values stay UTC instants.
fn without_zones(schema: &Schema) -> SchemaRef {
    Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| match f.data_type() {
                Arrow::Timestamp(unit, Some(_)) => {
                    Field::new(f.name(), Arrow::Timestamp(*unit, None), true)
                }
                _ => f.as_ref().clone().with_nullable(true),
            })
            .collect::<Vec<_>>(),
    ))
}

type Batches = arrow_odbc::OdbcReader<OwnedCursor<Connection<'static>>>;

/// Streams an ODBC table or query as record batches.
pub struct OdbcSource {
    batches: Batches,
    schema: SchemaRef,
    cursor_index: Option<usize>,
    cursor: Option<String>,
    rows: u64,
    dialect: Dialect,
}

impl OdbcSource {
    /// Opens the source. Config: `table` or `query`, `columns`, `batch_size`,
    /// `column_types`, `max_text_bytes`, `incremental: {column, after, lookback}`.
    ///
    /// # Errors
    /// Returns configuration or connection diagnostics before any row is read.
    pub fn open(url: &str, config: &Value) -> Result<Self, Diagnostic> {
        let (connection, _) = connect(url)?;
        let dialect = Dialect::of(
            &connection
                .database_management_system_name()
                .unwrap_or_default(),
        );
        let quote = quote_char(&connection);
        let base = match (
            config.get("table").and_then(Value::as_str),
            config.get("query").and_then(Value::as_str),
        ) {
            (Some(table), None) => format!(
                "SELECT * FROM {}",
                quote_table(quote, table, "spec.source.config.table")?
            ),
            (None, Some(query)) if !query.trim().trim_end_matches(';').contains(';') => {
                query.trim().trim_end_matches(';').to_owned()
            }
            (None, Some(_)) => return Err(invalid("query", "must be a single statement")),
            _ => return Err(invalid("table", "give exactly one of table or query")),
        };
        // Oracle refuses AS before a table alias; every dialect accepts none.
        let from = format!("FROM ({base}) cdp_source");
        let described = describe(&connection, &format!("SELECT * {from}"))?;
        let overrides = config.get("column_types").and_then(Value::as_object);
        let chosen: Vec<(String, Odbc)> = match config.get("columns").and_then(Value::as_array) {
            Some(columns) => columns
                .iter()
                .map(|c| {
                    let name = c
                        .as_str()
                        .ok_or_else(|| invalid("columns", "must be names"))?;
                    described
                        .iter()
                        .find(|(n, _)| n == name)
                        .cloned()
                        .ok_or_else(|| invalid("columns", format!("no column '{name}'")))
                })
                .collect::<Result<_, _>>()?,
            None => described.clone(),
        };
        let schema = platform_schema(dialect, &chosen, overrides)?;
        let select = chosen
            .iter()
            .map(|(n, _)| quote_with(quote, n))
            .collect::<Vec<_>>()
            .join(", ");
        let mut sql = format!("SELECT {select} {from}");
        let (bound, cursor_index) = incremental_clause(config, &chosen, quote, &mut sql)?;
        let opened = if bound.is_empty() {
            connection.into_cursor(&sql, (), None)
        } else {
            connection.into_cursor(&sql, bound.as_slice(), None)
        };
        let cursor = opened
            .map_err(|e| odbc_error("PLAT-ODBC-005", &odbc_api::Error::from(e)))?
            .ok_or_else(|| invalid("query", "the statement returned no result set"))?;
        // Zoned columns are fetched as wall time and labelled UTC afterwards.
        let fetched = without_zones(&schema);
        let max_text = config
            .get("max_text_bytes")
            .and_then(Value::as_u64)
            .map_or(65_536, |n| usize::try_from(n).unwrap_or(65_536));
        let batches = OdbcReaderBuilder::new()
            .with_schema(fetched)
            .with_max_num_rows_per_batch(crate::files::batch_size(config)?)
            .with_max_text_size(max_text)
            .with_max_binary_size(max_text)
            .build(cursor)
            .map_err(|e| {
                connector_error("PLAT-ODBC-005", platform_core::redact(&e.to_string()))
                    .with_remediation("set column_types or max_text_bytes for this column")
            })?;
        Ok(Self {
            batches,
            schema,
            cursor_index,
            cursor: None,
            rows: 0,
            dialect,
        })
    }

    #[must_use]
    pub fn rows_read(&self) -> u64 {
        self.rows
    }

    /// The last incremental cursor value read (reads are ordered by it).
    #[must_use]
    pub fn cursor(&self) -> Option<String> {
        self.cursor.clone()
    }

    /// The database behind the driver.
    #[must_use]
    pub fn dialect(&self) -> Dialect {
        self.dialect
    }
}

fn describe(connection: &Connection<'_>, sql: &str) -> Result<Vec<(String, Odbc)>, Diagnostic> {
    let mut prepared = connection
        .prepare(sql)
        .map_err(|e| odbc_error("PLAT-ODBC-005", &e))?;
    let count = prepared
        .num_result_cols()
        .map_err(|e| odbc_error("PLAT-ODBC-005", &e))?;
    (1..=u16::try_from(count).unwrap_or(0))
        .map(|i| {
            let mut description = ColumnDescription::default();
            prepared
                .describe_col(i, &mut description)
                .map_err(|e| odbc_error("PLAT-ODBC-005", &e))?;
            let name = description
                .name_to_string()
                .map_err(|_| invalid("query", "a column name is not valid text"))?;
            Ok((name, description.data_type))
        })
        .collect()
}

impl Iterator for OdbcSource {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        let batch = match self.batches.next()? {
            Ok(batch) => batch,
            Err(e) => {
                return Some(Err(connector_error(
                    "PLAT-ODBC-005",
                    platform_core::redact(&e.to_string()),
                )));
            }
        };
        let columns: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .zip(self.schema.fields())
            .map(|(array, field)| match field.data_type() {
                Arrow::Timestamp(TimeUnit::Microsecond, Some(zone)) => Arc::new(
                    array
                        .as_primitive::<TimestampMicrosecondType>()
                        .clone()
                        .with_timezone(zone.clone()),
                )
                    as ArrayRef,
                _ => array.clone(),
            })
            .collect();
        if let Some(cursor) = self.cursor_index.and_then(|i| last_text(&columns[i])) {
            self.cursor = Some(cursor);
        }
        self.rows += batch.num_rows() as u64;
        Some(
            RecordBatch::try_new(self.schema.clone(), columns)
                .map_err(|e| data_batch::arrow_error("odbc source", &e)),
        )
    }
}

/// Appends or replaces rows through ODBC, in one transaction.
pub struct OdbcSink {
    url: String,
    table: String,
    mode: String,
    connection: Option<Connection<'static>>,
    report: SinkReport,
}

impl OdbcSink {
    /// Reads `table` and `mode` (`append` or `replace`).
    ///
    /// # Errors
    /// Returns a diagnostic for an invalid configuration, including upserts.
    pub fn new(url: String, config: &Value) -> Result<Self, Diagnostic> {
        let table = config
            .get("table")
            .and_then(Value::as_str)
            .ok_or_else(|| Diagnostic::invalid("spec.sink.config.table", "required"))?
            .to_owned();
        if config.get("keys").is_some()
            || config.get("mode").and_then(Value::as_str) == Some("upsert")
        {
            return Err(Diagnostic::invalid(
                "spec.sink.config.mode",
                "the odbc sink appends or replaces; upserts need the postgresql, mysql or sqlserver connector, or a MERGE run by the database after the load",
            )
            .with_code("PLAT-ODBC-002"));
        }
        let mode = match config.get("mode").and_then(Value::as_str) {
            None | Some("append") => "append",
            Some("replace") => "replace",
            Some(_) => {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.mode",
                    "use append or replace",
                ));
            }
        };
        Ok(Self {
            url,
            table,
            mode: mode.into(),
            connection: None,
            report: SinkReport {
                mode: mode.into(),
                ..SinkReport::default()
            },
        })
    }

    fn start(&mut self, autocommit: bool) -> Result<(), Diagnostic> {
        let (connection, tls) = connect(&self.url)?;
        self.report.tls = Some(tls.into());
        self.table = quote_table(
            quote_char(&connection),
            &self.table,
            "spec.sink.config.table",
        )?;
        connection
            .set_autocommit(autocommit)
            .map_err(|e| odbc_error("PLAT-ODBC-002", &e))?;
        if self.mode == "replace" {
            connection
                .execute(&format!("DELETE FROM {}", self.table), (), None)
                .map_err(|e| odbc_error("PLAT-ODBC-002", &e))?;
        }
        self.connection = Some(connection);
        Ok(())
    }

    /// Inserts one batch with array-bound parameters.
    ///
    /// # Errors
    /// Returns a value-free diagnostic; nothing commits.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if self.connection.is_none() {
            self.start(false)?;
        }
        // Zoned timestamps are UTC instants: write their UTC wall time.
        let schema = without_zones(&batch.schema());
        let columns: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(|a| match a.data_type() {
                Arrow::Timestamp(TimeUnit::Microsecond, Some(_)) => Arc::new(
                    a.as_primitive::<TimestampMicrosecondType>()
                        .clone()
                        .with_timezone_opt(None::<Arc<str>>),
                ) as ArrayRef,
                _ => a.clone(),
            })
            .collect();
        let batch = RecordBatch::try_new(schema.clone(), columns)
            .map_err(|e| data_batch::arrow_error("odbc sink", &e))?;
        let Some(connection) = self.connection.as_ref() else {
            return Ok(());
        };
        let mut writer =
            OdbcWriter::with_connection(connection, &schema, &self.table, batch.num_rows())
                .map_err(|e| writer_error(&e))?;
        writer.write_batch(&batch).map_err(|e| writer_error(&e))?;
        writer.flush().map_err(|e| writer_error(&e))?;
        let rows = batch.num_rows() as u64;
        self.report.rows_copied += rows;
        self.report.rows_affected += rows;
        Ok(())
    }

    /// Commits the transaction.
    ///
    /// # Errors
    /// Returns a database diagnostic; the transaction is rolled back.
    pub fn commit(mut self) -> Result<SinkReport, Diagnostic> {
        if self.connection.is_none() && self.mode == "replace" {
            // No rows: replacing still empties the target.
            self.start(true)?;
            self.connection = None;
            return Ok(std::mem::take(&mut self.report));
        }
        if let Some(connection) = self.connection.take() {
            connection
                .commit()
                .map_err(|e| odbc_error("PLAT-ODBC-002", &e))?;
        }
        Ok(std::mem::take(&mut self.report))
    }
}

impl Drop for OdbcSink {
    fn drop(&mut self) {
        // An uncommitted load leaves nothing behind.
        if let Some(connection) = self.connection.take() {
            let _ = connection.rollback();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroUsize;

    #[test]
    #[allow(clippy::too_many_lines)] // one table of cases
    fn type_maps() {
        use Dialect::{Db2, Hana, Oracle, PostgreSql};
        let text = NonZeroUsize::new(40);
        let cases = [
            (
                Oracle,
                Odbc::Decimal {
                    precision: 12,
                    scale: 2,
                },
                Arrow::Decimal128(38, 2),
            ),
            // NUMBER without precision, and NUMBER(5,-2).
            (
                Oracle,
                Odbc::Decimal {
                    precision: 0,
                    scale: 0,
                },
                Arrow::Utf8,
            ),
            (
                Oracle,
                Odbc::Decimal {
                    precision: 38,
                    scale: -127,
                },
                Arrow::Utf8,
            ),
            (
                Oracle,
                Odbc::Decimal {
                    precision: 5,
                    scale: -2,
                },
                Arrow::Decimal128(38, 0),
            ),
            // DATE carries a time of day.
            (
                Oracle,
                Odbc::Timestamp { precision: 0 },
                Arrow::Timestamp(TimeUnit::Microsecond, None),
            ),
            (Oracle, Odbc::Float { precision: 126 }, Arrow::Float64),
            (
                Db2,
                Odbc::Decimal {
                    precision: 31,
                    scale: 5,
                },
                Arrow::Decimal128(38, 5),
            ),
            (
                Db2,
                Odbc::Other {
                    data_type: odbc_api::sys::SqlDataType(-360),
                    column_size: None,
                    decimal_digits: 0,
                },
                Arrow::Utf8,
            ),
            (Db2, Odbc::SmallInt, Arrow::Int64),
            (
                Hana,
                Odbc::Decimal {
                    precision: 34,
                    scale: 0,
                },
                Arrow::Decimal128(38, 0),
            ),
            (
                Hana,
                Odbc::Decimal {
                    precision: 39,
                    scale: 0,
                },
                Arrow::Utf8,
            ),
            (Hana, Odbc::TinyInt, Arrow::Int64),
            (Hana, Odbc::Time { precision: 0 }, Arrow::Utf8),
            (PostgreSql, Odbc::Bit, Arrow::Boolean),
            (PostgreSql, Odbc::WVarchar { length: text }, Arrow::Utf8),
            (
                PostgreSql,
                Odbc::LongVarbinary { length: None },
                Arrow::Binary,
            ),
            (PostgreSql, Odbc::Date, Arrow::Date32),
        ];
        for (dialect, odbc, expected) in cases {
            assert_eq!(
                platform_type(dialect, odbc),
                expected,
                "{dialect:?} {odbc:?}"
            );
        }
        assert_eq!(Dialect::of("Oracle"), Oracle);
        assert_eq!(Dialect::of("DB2/LINUXX8664"), Db2);
        assert_eq!(Dialect::of("HDB"), Hana);
        assert_eq!(
            override_type("x", "decimal(20, 4)").unwrap(),
            Arrow::Decimal128(38, 4)
        );
        assert!(override_type("x", "decimal(40,1)").is_err());
    }

    #[test]
    fn connection_strings_and_tls() {
        let s = settings(
            "Driver={Oracle 19 ODBC driver};Dbq=//db.example.com:1521/ORCL;Uid=u;Pwd={p;w}}d};",
        );
        assert_eq!(s.get("pwd").map(String::as_str), Some("p;w}d"));
        assert_eq!(host(&s).as_deref(), Some("db.example.com"));
        assert_eq!(tls_policy(&s).unwrap(), "driver");
        let refused = |c: &str| tls_policy(&settings(c)).err().map(|e| e.code);
        assert_eq!(
            refused("Driver={PostgreSQL Unicode};Server=db.example.com;sslmode=prefer").as_deref(),
            Some("PLAT-TLS-001")
        );
        assert_eq!(
            refused("Driver={PostgreSQL Unicode};Server=db.example.com").as_deref(),
            Some("PLAT-TLS-001")
        );
        assert_eq!(
            refused("Driver={IBM DB2 ODBC DRIVER};Hostname=db2.example.com;Port=50000").as_deref(),
            Some("PLAT-TLS-001")
        );
        assert_eq!(
            refused("Driver={HDBODBC};ServerNode=hana.example.com:30015").as_deref(),
            Some("PLAT-TLS-001")
        );
        assert_eq!(
            refused("Driver={IBM DB2 ODBC DRIVER};Hostname=db2.example.com;Security=SSL"),
            None
        );
        assert_eq!(
            tls_policy(&settings(
                "Driver={PostgreSQL Unicode};Server=localhost;sslmode=disable"
            ))
            .unwrap(),
            "local"
        );
    }

    #[test]
    fn lookback_is_computed_here() {
        let lb = |after: &str, v: Value| look_back(after, Some(&v)).unwrap();
        assert_eq!(
            lb("2024-03-01 11:00:00.000000", Value::from("90 minutes")),
            "2024-03-01 09:30:00.000000"
        );
        assert_eq!(lb("2024-03-01", Value::from("2 days")), "2024-02-28");
        assert_eq!(lb("100", Value::from(5)), "95");
        assert_eq!(lb("10.5", Value::from(0.75)), "9.75");
        assert_eq!(lb("-1.20", Value::from(1)), "-2.20");
        assert!(look_back("abc", Some(&Value::from("1 day"))).is_err());
        assert_eq!(quote_table('`', "db.t`x", "t").unwrap(), "`db`.`t``x`");
    }
}
