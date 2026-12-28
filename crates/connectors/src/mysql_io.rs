//! `MySQL` and `MariaDB` source and sink (E5-2).
//!
//! * TLS follows the `PostgreSQL` policy: remote hosts need verified TLS
//!   (system roots or `tls_ca_file`); plaintext only to localhost or with
//!   `CDP_ALLOW_INSECURE_TLS=1`.
//! * Sessions run in UTC with strict SQL mode, so bad values fail instead of
//!   being truncated. Server messages that quote a value are rewritten to
//!   name only the column.
//! * The source streams rows (binary protocol) on a background thread, with
//!   `incremental: {column, after, lookback}` like `PostgreSQL`. `DECIMAL`
//!   arrives exact, `TIMESTAMP` as UTC, `DATETIME` without a zone, zero dates
//!   as null, `TIME` as text.
//! * The sink inserts multi-row batches in one transaction; with `keys` it
//!   upserts (`ON DUPLICATE KEY UPDATE`, matched by the table's primary or
//!   unique key; the last row for a key wins); `replace` deletes then inserts
//!   in the same transaction.
#![allow(clippy::many_single_char_names)] // date parts: y, m, d, h, s

use crate::pg::SinkReport;
use data_batch::arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, Date32Builder, Decimal128Builder, Float64Builder,
    Int64Builder, RecordBatch, StringBuilder, TimestampMicrosecondBuilder,
};
use data_batch::arrow::datatypes::{DataType as Arrow, Field, Schema, SchemaRef, TimeUnit};
use mysql::consts::{ColumnFlags, ColumnType};
use mysql::prelude::Queryable;
use mysql::{Conn, OptsBuilder, SslOpts, Value as My};
use platform_core::Diagnostic;
use serde_json::Value;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::mpsc::{Receiver, sync_channel};
use std::sync::{Arc, Mutex};

const SESSION: [&str; 2] = [
    "SET SESSION time_zone = '+00:00'",
    "SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION'",
];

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

/// A server error without any quoted value.
fn my_error(code: &str, error: &mysql::Error) -> Diagnostic {
    let message = match error {
        mysql::Error::MySqlError(e) => {
            let column = e
                .message
                .split("column '")
                .nth(1)
                .and_then(|rest| rest.split('\'').next());
            match (e.code, column) {
                // Data errors quote the offending value; keep only the column.
                (1264 | 1265 | 1292 | 1366 | 1406 | 1048, Some(column)) => {
                    format!(
                        "MySQL error {}: a value for column {column} cannot be stored (state {})",
                        e.code, e.state
                    )
                }
                (1264 | 1265 | 1292 | 1366 | 1406, None) => {
                    format!(
                        "MySQL error {}: a value cannot be stored (state {})",
                        e.code, e.state
                    )
                }
                _ => format!("MySQL error {}: {}", e.code, e.message),
            }
        }
        other => other.to_string(),
    };
    connector_error(code, message)
}

/// Opens a connection under the TLS policy, in UTC and strict mode.
///
/// # Errors
/// `PLAT-TLS-001` for remote plaintext, `PLAT-MY-001` when the server cannot be reached.
pub fn connect(url: &str, config: &Value) -> Result<Conn, Diagnostic> {
    let disabled = ["ssl-mode=DISABLED", "sslmode=disable"]
        .iter()
        .any(|p| url.contains(p));
    let cleaned = [
        "?ssl-mode=DISABLED&",
        "&ssl-mode=DISABLED",
        "?ssl-mode=DISABLED",
        "?sslmode=disable&",
        "&sslmode=disable",
        "?sslmode=disable",
    ]
    .iter()
    .fold(url.to_owned(), |u, p| {
        u.replace(p, if p.ends_with('&') { "?" } else { "" })
    });
    let url = cleaned.as_str();
    let opts = mysql::Opts::from_url(url).map_err(|e| {
        connector_error("PLAT-MY-001", format!("invalid connection URL: {e}"))
            .with_path("config.url")
    })?;
    let host = opts.get_ip_or_hostname().into_owned();
    let local = matches!(host.as_str(), "localhost" | "127.0.0.1" | "::1");
    let ca = config.get("tls_ca_file").and_then(Value::as_str);
    let insecure = std::env::var("CDP_ALLOW_INSECURE_TLS").as_deref() == Ok("1");
    let ssl = match (local, disabled) {
        (false, true) if !insecure => {
            return Err(connector_error(
                "PLAT-TLS-001",
                "TLS cannot be disabled for a remote MySQL host",
            )
            .with_remediation("remove the ssl-mode setting (TLS is verified by default)"));
        }
        (false, true) => None,
        (false, false) => Some(ca.map_or_else(SslOpts::default, |ca| {
            SslOpts::default().with_root_cert_path(Some(std::path::PathBuf::from(ca)))
        })),
        (true, _) => {
            ca.map(|ca| SslOpts::default().with_root_cert_path(Some(std::path::PathBuf::from(ca))))
        }
    };
    let builder = OptsBuilder::from_opts(opts)
        .ssl_opts(ssl)
        .init(SESSION.to_vec());
    Conn::new(builder).map_err(|e| {
        my_error("PLAT-MY-001", &e)
            .with_path("config.url")
            .with_remediation("check the host, credentials and certificate")
    })
}

/// One column of a table or view the account can see (schema discovery, E18-3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogColumn {
    pub schema: String,
    pub table: String,
    /// `base table`, `view` and so on, in lower case.
    pub kind: String,
    pub column: String,
    pub data_type: String,
    pub nullable: bool,
    /// Part of the table's primary key.
    pub key: bool,
}

/// The most catalog rows one discovery reads.
pub const CATALOG_LIMIT: usize = 20_000;

/// The tables, views and columns the account can see, system schemas left out. `schema` (a `MySQL`
/// database) narrows it, `""` is all of them. No row of any table is read.
///
/// # Errors
/// The connection diagnostics, or `PLAT-MY-002` when the catalog cannot be read.
pub fn catalog(url: &str, config: &Value, schema: &str) -> Result<Vec<CatalogColumn>, Diagnostic> {
    let mut conn = connect(url, config)?;
    let rows: Vec<(String, String, String, String, String, String, String)> = conn
        .exec(
            format!(
                "SELECT c.table_schema, c.table_name, t.table_type, c.column_name, c.data_type, c.is_nullable, c.column_key \
                 FROM information_schema.columns c \
                 JOIN information_schema.tables t ON t.table_schema = c.table_schema AND t.table_name = c.table_name \
                 WHERE c.table_schema NOT IN ('mysql', 'information_schema', 'performance_schema', 'sys') \
                   AND (? = '' OR c.table_schema = ?) \
                 ORDER BY c.table_schema, c.table_name, c.ordinal_position LIMIT {CATALOG_LIMIT}"
            ),
            (schema, schema),
        )
        .map_err(|e| {
            my_error("PLAT-MY-002", &e).with_remediation("grant the account access to information_schema")
        })?;
    Ok(rows
        .into_iter()
        .map(
            |(schema, table, kind, column, data_type, nullable, key)| CatalogColumn {
                schema,
                table,
                kind: kind.to_lowercase(),
                column,
                data_type,
                nullable: nullable == "YES",
                key: key == "PRI",
            },
        )
        .collect())
}

/// Up to `limit` rows of the named columns of `table`, every cell as text (`None` for NULL), for
/// the shape samples of schema discovery (E18-3).
///
/// # Errors
/// `PLAT-MY-002` with the server's message.
pub fn sample(
    url: &str,
    config: &Value,
    table: &str,
    columns: &[String],
    limit: usize,
) -> Result<Vec<Vec<Option<String>>>, Diagnostic> {
    let mut conn = connect(url, config)?;
    let select: Vec<String> = columns
        .iter()
        .map(|c| format!("CAST({} AS CHAR)", quote(c)))
        .collect();
    let rows: Vec<mysql::Row> = conn
        .query(format!(
            "SELECT {} FROM {} LIMIT {limit}",
            select.join(", "),
            quote_table(table)?
        ))
        .map_err(|e| {
            my_error("PLAT-MY-002", &e).with_remediation("grant the account SELECT on the table")
        })?;
    Ok(rows
        .into_iter()
        .map(|row| {
            (0..columns.len())
                .map(|i| {
                    row.get_opt::<Option<String>, usize>(i)
                        .and_then(Result::ok)
                        .flatten()
                })
                .collect()
        })
        .collect())
}

/// What a connection test checks after it has connected: the catalog can be read and, when a
/// table is named, that the account can select from it. Nothing is returned from the table.
///
/// # Errors
/// `PLAT-MY-002` with the server's message.
pub fn read_check(conn: &mut Conn, table: Option<&str>) -> Result<String, Diagnostic> {
    let fail = |e: &mysql::Error| {
        my_error("PLAT-MY-002", e)
            .with_remediation("grant the account SELECT on what the source reads")
    };
    conn.query_drop("SELECT COUNT(*) FROM information_schema.tables")
        .map_err(|e| fail(&e))?;
    let Some(table) = table else {
        return Ok("catalog readable (no table configured)".to_owned());
    };
    conn.query_drop(format!("SELECT 1 FROM {} LIMIT 0", quote_table(table)?))
        .map_err(|e| fail(&e))?;
    Ok(format!("table {table} readable"))
}

/// Backtick-quotes an identifier.
#[must_use]
pub fn quote(identifier: &str) -> String {
    format!("`{}`", identifier.replace('`', "``"))
}

fn quote_table(name: &str) -> Result<String, Diagnostic> {
    let parts: Vec<&str> = name.split('.').collect();
    if parts.is_empty() || parts.len() > 2 || parts.iter().any(|p| p.is_empty()) {
        return Err(Diagnostic::invalid(
            "config.table",
            "use table or database.table",
        ));
    }
    Ok(parts.iter().map(|p| quote(p)).collect::<Vec<_>>().join("."))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MyType {
    Int,
    /// BIGINT UNSIGNED: exact as decimal(20,0).
    UInt64,
    Float,
    Decimal(i8),
    Text,
    Json,
    Binary,
    Date,
    DateTime,
    Timestamp,
}

impl MyType {
    fn of(column: &mysql::Column) -> Self {
        use ColumnType as T;
        let unsigned = column.flags().contains(ColumnFlags::UNSIGNED_FLAG);
        let binary = column.character_set() == 63;
        match column.column_type() {
            T::MYSQL_TYPE_LONGLONG if unsigned => Self::UInt64,
            T::MYSQL_TYPE_TINY
            | T::MYSQL_TYPE_LONGLONG
            | T::MYSQL_TYPE_SHORT
            | T::MYSQL_TYPE_INT24
            | T::MYSQL_TYPE_LONG
            | T::MYSQL_TYPE_YEAR
            | T::MYSQL_TYPE_BIT => Self::Int,
            T::MYSQL_TYPE_FLOAT | T::MYSQL_TYPE_DOUBLE => Self::Float,
            T::MYSQL_TYPE_DECIMAL | T::MYSQL_TYPE_NEWDECIMAL => {
                Self::Decimal(i8::try_from(column.decimals()).unwrap_or(0).min(38))
            }
            T::MYSQL_TYPE_DATE | T::MYSQL_TYPE_NEWDATE => Self::Date,
            T::MYSQL_TYPE_DATETIME | T::MYSQL_TYPE_DATETIME2 => Self::DateTime,
            T::MYSQL_TYPE_TIMESTAMP | T::MYSQL_TYPE_TIMESTAMP2 => Self::Timestamp,
            T::MYSQL_TYPE_JSON => Self::Json,
            T::MYSQL_TYPE_GEOMETRY => Self::Binary,
            T::MYSQL_TYPE_TINY_BLOB
            | T::MYSQL_TYPE_MEDIUM_BLOB
            | T::MYSQL_TYPE_LONG_BLOB
            | T::MYSQL_TYPE_BLOB
            | T::MYSQL_TYPE_VAR_STRING
            | T::MYSQL_TYPE_STRING
            | T::MYSQL_TYPE_VARCHAR
                if binary =>
            {
                Self::Binary
            }
            _ => Self::Text,
        }
    }

    fn arrow(self) -> Arrow {
        match self {
            Self::Int => Arrow::Int64,
            Self::UInt64 => Arrow::Decimal128(20, 0),
            Self::Float => Arrow::Float64,
            Self::Decimal(scale) => Arrow::Decimal128(38, scale),
            Self::Binary => Arrow::Binary,
            Self::Date => Arrow::Date32,
            Self::DateTime => Arrow::Timestamp(TimeUnit::Microsecond, None),
            Self::Timestamp => {
                Arrow::Timestamp(TimeUnit::Microsecond, Some(platform_core::UTC_ZONE.into()))
            }
            Self::Text | Self::Json => Arrow::Utf8,
        }
    }
}

enum Builder {
    Int(Int64Builder),
    Decimal(Decimal128Builder, i8),
    Float(Float64Builder),
    Text(StringBuilder),
    Binary(BinaryBuilder),
    Date(Date32Builder),
    Ts(TimestampMicrosecondBuilder),
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    // Howard Hinnant's algorithm: days since 1970-01-01.
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

pub(crate) fn text(value: &My) -> Option<String> {
    match value {
        My::NULL => None,
        My::Bytes(b) => Some(String::from_utf8_lossy(b).into_owned()),
        My::Int(i) => Some(i.to_string()),
        My::UInt(u) => Some(u.to_string()),
        My::Float(f) => Some(f.to_string()),
        My::Double(f) => Some(f.to_string()),
        My::Date(y, m, d, h, mi, s, us) => Some(format!(
            "{y:04}-{m:02}-{d:02} {h:02}:{mi:02}:{s:02}.{us:06}"
        )),
        My::Time(neg, days, h, mi, s, us) => Some(format!(
            "{}{:02}:{mi:02}:{s:02}.{us:06}",
            if *neg { "-" } else { "" },
            u32::from(*h) + days * 24
        )),
    }
}

fn decimal_at(text: &str, scale: i8) -> Option<i128> {
    let (negative, digits) = text.strip_prefix('-').map_or((false, text), |r| (true, r));
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let scale = usize::try_from(scale).ok()?;
    let mut fraction: String = fraction.chars().take(scale).collect();
    while fraction.len() < scale {
        fraction.push('0');
    }
    let joined = format!("{whole}{fraction}");
    let value: i128 = if joined.trim_start_matches('0').is_empty() {
        0
    } else {
        joined.trim_start_matches('0').parse().ok()?
    };
    Some(if negative { -value } else { value })
}

impl Builder {
    fn new(kind: MyType) -> Self {
        match kind {
            MyType::Int => Self::Int(Int64Builder::new()),
            MyType::UInt64 => Self::Decimal(
                Decimal128Builder::new()
                    .with_precision_and_scale(20, 0)
                    .unwrap_or_default(),
                0,
            ),
            MyType::Decimal(s) => Self::Decimal(
                Decimal128Builder::new()
                    .with_precision_and_scale(38, s)
                    .unwrap_or_default(),
                s,
            ),
            MyType::Float => Self::Float(Float64Builder::new()),
            MyType::Binary => Self::Binary(BinaryBuilder::new()),
            MyType::Date => Self::Date(Date32Builder::new()),
            MyType::DateTime => Self::Ts(TimestampMicrosecondBuilder::new()),
            MyType::Timestamp => {
                Self::Ts(TimestampMicrosecondBuilder::new().with_timezone(platform_core::UTC_ZONE))
            }
            MyType::Text | MyType::Json => Self::Text(StringBuilder::new()),
        }
    }

    fn push(&mut self, value: &My, column: &str) -> Result<(), Diagnostic> {
        let bad = || {
            Diagnostic::invalid(
                format!("column {column}"),
                "the server sent a value this connector cannot decode",
            )
            .with_code("PLAT-MY-005")
        };
        match (self, value) {
            (Self::Int(b), My::NULL) => b.append_null(),
            (Self::Decimal(b, _), My::NULL) => b.append_null(),
            (Self::Float(b), My::NULL) => b.append_null(),
            (Self::Text(b), My::NULL) => b.append_null(),
            (Self::Binary(b), My::NULL) => b.append_null(),
            (Self::Date(b), My::NULL | My::Date(0, ..)) => b.append_null(),
            (Self::Ts(b), My::NULL | My::Date(0, ..)) => b.append_null(),
            (Self::Int(b), My::Int(i)) => b.append_value(*i),
            (Self::Int(b), My::UInt(u)) => b.append_value(i64::try_from(*u).map_err(|_| bad())?),
            (Self::Int(b), My::Bytes(bits)) if bits.len() <= 8 => b.append_value(
                bits.iter()
                    .fold(0_i64, |acc, byte| (acc << 8) | i64::from(*byte)),
            ),
            (Self::Decimal(b, scale), v) => b.append_value(
                text(v)
                    .as_deref()
                    .and_then(|t| decimal_at(t, *scale))
                    .ok_or_else(bad)?,
            ),
            (Self::Float(b), My::Float(f)) => b.append_value(f64::from(*f)),
            (Self::Float(b), My::Double(f)) => b.append_value(*f),
            (Self::Binary(b), My::Bytes(bytes)) => b.append_value(bytes),
            (Self::Text(b), v) => b.append_option(text(v)),
            (Self::Date(b), My::Date(y, m, d, ..)) => b.append_value(
                i32::try_from(days_from_civil(i64::from(*y), i64::from(*m), i64::from(*d)))
                    .map_err(|_| bad())?,
            ),
            (Self::Ts(b), My::Date(y, m, d, h, mi, s, us)) => {
                let days = days_from_civil(i64::from(*y), i64::from(*m), i64::from(*d));
                let seconds =
                    days * 86_400 + i64::from(*h) * 3600 + i64::from(*mi) * 60 + i64::from(*s);
                b.append_value(seconds * 1_000_000 + i64::from(*us));
            }
            _ => return Err(bad()),
        }
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Int(mut b) => Arc::new(b.finish()),
            Self::Decimal(mut b, _) => Arc::new(b.finish()),
            Self::Float(mut b) => Arc::new(b.finish()),
            Self::Text(mut b) => Arc::new(b.finish()),
            Self::Binary(mut b) => Arc::new(b.finish()),
            Self::Date(mut b) => Arc::new(b.finish()),
            Self::Ts(mut b) => Arc::new(b.finish()),
        }
    }
}

#[derive(Default)]
struct Shared {
    rows: u64,
    cursor: Option<String>,
    schema: Option<SchemaRef>,
}

/// Streams a `MySQL` table or query as record batches.
pub struct MySqlReader {
    receiver: Receiver<Result<RecordBatch, Diagnostic>>,
    worker: Option<std::thread::JoinHandle<()>>,
    shared: Arc<Mutex<Shared>>,
    /// To stop the query on the server when the run stops (E37-7): `KILL QUERY` from another
    /// connection made the same way.
    url: String,
    config: Value,
    connection_id: u32,
}

fn invalid(path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(format!("spec.source.config.{path}"), message).with_code("PLAT-SRC-001")
}

/// Adds the incremental filter and ordering; returns the cursor column.
fn incremental_clause(
    config: &Value,
    sql: &mut String,
    params: &mut Vec<My>,
) -> Result<Option<String>, Diagnostic> {
    if let Some(incremental) = config.get("incremental") {
        let column = incremental
            .get("column")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("incremental.column", "required"))?;
        if let Some(after) = incremental.get("after").filter(|v| !v.is_null()) {
            let after = after
                .as_str()
                .map_or_else(|| after.to_string(), str::to_owned);
            params.push(My::from(after));
            match incremental.get("lookback") {
                None | Some(Value::Null) => {
                    let _ = write!(sql, " WHERE {} > ?", quote(column));
                }
                // Numeric cursors subtract units.
                Some(Value::Number(n)) => {
                    let _ = write!(sql, " WHERE {} > ? - ?", quote(column));
                    params.push(My::from(n.as_f64().unwrap_or(0.0)));
                }
                // Date-time cursors subtract an interval such as "10 minutes".
                Some(Value::String(window)) => {
                    let mut parts = window.split_whitespace();
                    let amount = parts.next().and_then(|n| n.parse::<u32>().ok());
                    let unit = parts
                        .next()
                        .map(|u| u.trim_end_matches('s').to_ascii_uppercase());
                    let (Some(amount), Some(unit)) = (
                        amount,
                        unit.filter(|u| ["SECOND", "MINUTE", "HOUR", "DAY"].contains(&u.as_str())),
                    ) else {
                        return Err(invalid(
                            "incremental.lookback",
                            "use a number, or '<n> seconds|minutes|hours|days'",
                        ));
                    };
                    let _ = write!(
                        sql,
                        " WHERE {} > ? - INTERVAL {amount} {unit}",
                        quote(column)
                    );
                }
                Some(_) => {
                    return Err(invalid(
                        "incremental.lookback",
                        "use a number or an interval text",
                    ));
                }
            }
        }
        let mut joiner = if incremental.get("after").is_some_and(|v| !v.is_null()) {
            " AND"
        } else {
            " WHERE"
        };
        let (from, to) = crate::files::range(incremental)?;
        for (bound, operator) in [(from, ">="), (to, "<")] {
            if let Some(value) = bound {
                params.push(My::from(value));
                let _ = write!(sql, "{joiner} {} {operator} ?", quote(column));
                joiner = " AND";
            }
        }
        let _ = write!(sql, " ORDER BY {}", quote(column));
        return Ok(Some(column.to_owned()));
    }
    Ok(None)
}

/// Streams a prepared query into batches on the reader thread.
fn stream_rows(
    conn: &mut Conn,
    sql: &str,
    params: Vec<My>,
    cursor_column: Option<&str>,
    batch_size: usize,
    sender: &std::sync::mpsc::SyncSender<Result<RecordBatch, Diagnostic>>,
    shared: &Mutex<Shared>,
) -> Result<(), Diagnostic> {
    let mut rows = conn
        .exec_iter(sql, params)
        .map_err(|e| my_error("PLAT-MY-005", &e))?;
    let columns = rows.columns();
    let columns = columns.as_ref();
    let kinds: Vec<MyType> = columns.iter().map(MyType::of).collect();
    let names: Vec<String> = columns.iter().map(|c| c.name_str().into_owned()).collect();
    let cursor_index = cursor_column
        .as_ref()
        .and_then(|c| names.iter().position(|n| n == c));
    let schema = Arc::new(Schema::new(
        names
            .iter()
            .zip(&kinds)
            .map(|(n, k)| {
                let field = Field::new(n, k.arrow(), true);
                if *k == MyType::Json {
                    field.with_metadata(HashMap::from([("cdp.semantic".into(), "json".into())]))
                } else {
                    field
                }
            })
            .collect::<Vec<_>>(),
    ));
    if let Ok(mut s) = shared.lock() {
        s.schema = Some(schema.clone());
    }
    let mut builders: Vec<Builder> = kinds.iter().map(|k| Builder::new(*k)).collect();
    let mut count = 0;
    let mut last_cursor = None;
    let flush = |builders: &mut Vec<Builder>, count: &mut usize| -> Result<bool, Diagnostic> {
        let arrays = std::mem::replace(builders, kinds.iter().map(|k| Builder::new(*k)).collect())
            .into_iter()
            .map(Builder::finish)
            .collect();
        let batch = RecordBatch::try_new(schema.clone(), arrays)
            .map_err(|e| data_batch::arrow_error("mysql source", &e))?;
        if let Ok(mut s) = shared.lock() {
            s.rows += *count as u64;
        }
        *count = 0;
        Ok(sender.send(Ok(batch)).is_ok())
    };
    for row in rows.by_ref() {
        let row = row.map_err(|e| my_error("PLAT-MY-005", &e))?;
        for (i, builder) in builders.iter_mut().enumerate() {
            builder.push(row.as_ref(i).unwrap_or(&My::NULL), &names[i])?;
        }
        if let Some(i) = cursor_index {
            last_cursor = row.as_ref(i).and_then(text);
        }
        count += 1;
        if count == batch_size && !flush(&mut builders, &mut count)? {
            return Ok(());
        }
    }
    if count > 0 {
        flush(&mut builders, &mut count)?;
    }
    if let (Some(cursor), Ok(mut s)) = (last_cursor, shared.lock()) {
        s.cursor = Some(cursor);
    }
    Ok(())
}

impl MySqlReader {
    /// Opens the source. Config: `table` or `query`, `columns`, `batch_size`,
    /// `incremental: {column, after, lookback}` (`lookback` is a number for
    /// numeric cursors or `'<n> minutes'` style text for date-times), TLS options.
    ///
    /// # Errors
    /// Returns configuration or connection diagnostics before any row is read.
    pub fn open(url: &str, config: &Value) -> Result<Self, Diagnostic> {
        let mut conn = connect(url, config)?;
        let base = match (
            config.get("table").and_then(Value::as_str),
            config.get("query").and_then(Value::as_str),
        ) {
            (Some(table), None) => format!("SELECT * FROM {}", quote_table(table)?),
            (None, Some(query)) if !query.trim().trim_end_matches(';').contains(';') => {
                query.trim().trim_end_matches(';').to_owned()
            }
            (None, Some(_)) => return Err(invalid("query", "must be a single statement")),
            _ => return Err(invalid("table", "give exactly one of table or query")),
        };
        let select = match config.get("columns").and_then(Value::as_array) {
            Some(columns) => columns
                .iter()
                .map(|c| {
                    c.as_str()
                        .map(quote)
                        .ok_or_else(|| invalid("columns", "must be names"))
                })
                .collect::<Result<Vec<_>, _>>()?
                .join(", "),
            None => "*".into(),
        };
        let batch_size = crate::files::batch_size(config)?;
        let mut sql = format!("SELECT {select} FROM ({base}) AS cdp_source");
        let mut params: Vec<My> = Vec::new();
        let cursor_column = incremental_clause(config, &mut sql, &mut params)?;
        let (sender, receiver) = sync_channel(crate::files::in_flight(config));
        let shared = Arc::new(Mutex::new(Shared::default()));
        let connection_id = conn.connection_id();
        let worker = {
            let shared = shared.clone();
            std::thread::spawn(move || {
                let result = stream_rows(
                    &mut conn,
                    &sql,
                    params,
                    cursor_column.as_deref(),
                    batch_size,
                    &sender,
                    &shared,
                );
                if let Err(error) = result {
                    let _ = sender.send(Err(error));
                }
            })
        };
        Ok(Self {
            receiver,
            worker: Some(worker),
            shared,
            url: url.to_owned(),
            config: config.clone(),
            connection_id,
        })
    }

    #[must_use]
    pub fn rows_read(&self) -> u64 {
        self.shared.lock().map_or(0, |s| s.rows)
    }

    /// The last incremental cursor value read (reads are ordered by it).
    #[must_use]
    pub fn cursor(&self) -> Option<String> {
        self.shared.lock().ok()?.cursor.clone()
    }
}

impl Iterator for MySqlReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        match platform_core::cancel::recv(&self.receiver) {
            Ok(item) => return Some(item),
            Err(platform_core::cancel::Waited::Stopped) => {
                // The run stopped: stop the query on the server as well (E37-7). Best effort.
                if let Ok(mut other) = connect(&self.url, &self.config) {
                    let _ = other.query_drop(format!("KILL QUERY {}", self.connection_id));
                }
                self.worker = None;
                return Some(Err(platform_core::cancel::stopped("mysql source")));
            }
            Err(platform_core::cancel::Waited::Done) => {}
        }
        let worker = self.worker.take()?;
        worker.join().err().map(|_| {
            Err(Diagnostic::invalid(
                "mysql source",
                "the reader stopped unexpectedly",
            ))
        })
    }
}

/// One cell as a `MySQL` parameter.
fn param(array: &ArrayRef, row: usize) -> My {
    if array.is_null(row) {
        return My::NULL;
    }
    match array.data_type() {
        Arrow::Boolean => My::Int(i64::from(array.as_boolean().value(row))),
        Arrow::Int64 => My::Int(
            array
                .as_primitive::<data_batch::arrow::datatypes::Int64Type>()
                .value(row),
        ),
        Arrow::Float64 => My::Double(
            array
                .as_primitive::<data_batch::arrow::datatypes::Float64Type>()
                .value(row),
        ),
        Arrow::Utf8 => My::Bytes(array.as_string::<i32>().value(row).as_bytes().to_vec()),
        Arrow::Binary => My::Bytes(array.as_binary::<i32>().value(row).to_vec()),
        Arrow::Timestamp(TimeUnit::Microsecond, _) => {
            let micros = array
                .as_primitive::<data_batch::arrow::datatypes::TimestampMicrosecondType>()
                .value(row);
            let seconds = micros.div_euclid(1_000_000);
            let naive = data_batch::arrow::temporal_conversions::timestamp_s_to_datetime(seconds);
            naive.map_or(My::NULL, |t| {
                My::Bytes(
                    format!(
                        "{}.{:06}",
                        t.format("%Y-%m-%d %H:%M:%S"),
                        micros.rem_euclid(1_000_000)
                    )
                    .into_bytes(),
                )
            })
        }
        _ => {
            let text = data_batch::arrow::util::display::ArrayFormatter::try_new(
                array.as_ref(),
                &Default::default(),
            )
            .map(|f| f.value(row).to_string())
            .unwrap_or_default();
            My::Bytes(text.into_bytes())
        }
    }
}

/// Writes batches to a `MySQL` table in one transaction.
pub struct MySqlSink {
    url: String,
    config: Value,
    table: String,
    keys: Vec<String>,
    mode: String,
    create_table: bool,
    conn: Option<Conn>,
    columns: Vec<String>,
    report: SinkReport,
}

/// The column type a new table gets for an Arrow type.
fn create_type(data_type: &Arrow, key: bool) -> Result<String, Diagnostic> {
    Ok(match data_type {
        Arrow::Boolean => "TINYINT(1)".into(),
        Arrow::Int8 | Arrow::Int16 | Arrow::Int32 | Arrow::Int64 => "BIGINT".into(),
        Arrow::UInt8 | Arrow::UInt16 | Arrow::UInt32 | Arrow::UInt64 => "BIGINT UNSIGNED".into(),
        Arrow::Float16 | Arrow::Float32 | Arrow::Float64 => "DOUBLE".into(),
        Arrow::Decimal128(p, s) if *s >= 0 && *p <= 65 => format!("DECIMAL({p},{s})"),
        Arrow::Utf8 | Arrow::LargeUtf8 if key => "VARCHAR(191)".into(),
        Arrow::Utf8 | Arrow::LargeUtf8 => "LONGTEXT".into(),
        Arrow::Date32 | Arrow::Date64 => "DATE".into(),
        Arrow::Timestamp(_, _) => "DATETIME(6)".into(),
        Arrow::Binary | Arrow::LargeBinary if !key => "LONGBLOB".into(),
        other => {
            return Err(Diagnostic::invalid(
                "spec.sink.config.create_table",
                format!("no MySQL column type is chosen for {other}; create the table by hand"),
            ));
        }
    })
}

impl MySqlSink {
    /// Reads `table`, `keys`, `mode` (`append`, `upsert`, `replace`, `update`)
    /// and `create_table` (make the table from the first batch when absent).
    ///
    /// # Errors
    /// Returns a diagnostic for an invalid configuration.
    pub fn new(url: String, config: &Value) -> Result<Self, Diagnostic> {
        let table = quote_table(
            config
                .get("table")
                .and_then(Value::as_str)
                .ok_or_else(|| Diagnostic::invalid("spec.sink.config.table", "required"))?,
        )?;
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
        let mode = match (config.get("mode").and_then(Value::as_str), keys.is_empty()) {
            (None | Some("append"), true) => "append",
            (None | Some("upsert"), false) => "upsert",
            (Some("replace"), true) => "replace",
            (Some("update"), false) => "update",
            (Some("update" | "upsert"), true) => {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.keys",
                    "upsert and update need key columns",
                ));
            }
            _ => {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.mode",
                    "use append, upsert or update (with keys) or replace",
                ));
            }
        };
        Ok(Self {
            url,
            config: config.clone(),
            table,
            keys,
            mode: mode.into(),
            create_table: config
                .get("create_table")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            conn: None,
            columns: Vec::new(),
            report: SinkReport {
                mode: mode.into(),
                ..SinkReport::default()
            },
        })
    }

    fn start(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        let mut conn = connect(&self.url, &self.config)?;
        self.report.tls = Some(
            if self.url.contains("localhost") || self.url.contains("127.0.0.1") {
                "local".into()
            } else {
                "verified".into()
            },
        );
        self.columns = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        for key in &self.keys {
            if !self.columns.contains(key) {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.keys",
                    format!("key '{key}' is not in the input"),
                ));
            }
        }
        if self.create_table {
            let mut defs = Vec::new();
            for field in batch.schema().fields() {
                let key = self.keys.contains(field.name());
                defs.push(format!(
                    "{} {}{}",
                    quote(field.name()),
                    create_type(field.data_type(), key)?,
                    if key { " NOT NULL" } else { " NULL" }
                ));
            }
            if !self.keys.is_empty() {
                defs.push(format!(
                    "PRIMARY KEY ({})",
                    self.keys
                        .iter()
                        .map(|k| quote(k))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            // DDL commits on its own in MySQL, so the table is made before the transaction.
            conn.query_drop(format!(
                "CREATE TABLE IF NOT EXISTS {} ({})",
                self.table,
                defs.join(", ")
            ))
            .map_err(|e| my_error("PLAT-MY-002", &e))?;
        }
        conn.query_drop("START TRANSACTION")
            .map_err(|e| my_error("PLAT-MY-002", &e))?;
        if self.mode == "replace" {
            conn.query_drop(format!("DELETE FROM {}", self.table))
                .map_err(|e| my_error("PLAT-MY-002", &e))?;
        }
        self.conn = Some(conn);
        Ok(())
    }

    /// Inserts one batch (in chunks of up to 1000 rows).
    ///
    /// # Errors
    /// Returns a diagnostic naming the column on bad values; nothing commits.
    #[allow(clippy::too_many_lines)] // one batch, read top to bottom
    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if self.conn.is_none() {
            self.start(batch)?;
        }
        let names: Vec<String> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        if names != self.columns {
            return Err(Diagnostic::invalid(
                "sink schema",
                "every batch must have the same columns",
            ));
        }
        let list = self
            .columns
            .iter()
            .map(|c| quote(c))
            .collect::<Vec<_>>()
            .join(", ");
        let row_marks = format!("({})", vec!["?"; self.columns.len()].join(", "));
        let update = if self.mode == "upsert" {
            let set: Vec<String> = self
                .columns
                .iter()
                .filter(|c| !self.keys.contains(c))
                .map(|c| format!("{0} = VALUES({0})", quote(c)))
                .collect();
            if set.is_empty() {
                format!(" ON DUPLICATE KEY UPDATE {0} = {0}", quote(&self.keys[0]))
            } else {
                format!(" ON DUPLICATE KEY UPDATE {}", set.join(", "))
            }
        } else {
            String::new()
        };
        let Some(conn) = self.conn.as_mut() else {
            return Ok(());
        };
        if self.mode == "update" {
            // Only rows already in the table change; a row whose key is absent is skipped.
            let set: Vec<String> = self
                .columns
                .iter()
                .filter(|c| !self.keys.contains(c))
                .map(|c| format!("{} = ?", quote(c)))
                .collect();
            if set.is_empty() {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.mode",
                    "update needs at least one column that is not a key",
                ));
            }
            let wh: Vec<String> = self
                .keys
                .iter()
                .map(|k| format!("{} <=> ?", quote(k)))
                .collect();
            let sql = format!(
                "UPDATE {} SET {} WHERE {}",
                self.table,
                set.join(", "),
                wh.join(" AND ")
            );
            let at = |c: &String| self.columns.iter().position(|x| x == c);
            for row in 0..batch.num_rows() {
                let params: Vec<My> = self
                    .columns
                    .iter()
                    .filter(|c| !self.keys.contains(c))
                    .chain(self.keys.iter())
                    .filter_map(at)
                    .map(|i| param(batch.column(i), row))
                    .collect();
                conn.exec_drop(&sql, params)
                    .map_err(|e| my_error("PLAT-MY-004", &e))?;
                self.report.rows_copied += 1;
                self.report.rows_affected += conn.affected_rows();
            }
            return Ok(());
        }
        let chunk = (60_000 / self.columns.len().max(1)).clamp(1, 1000);
        let mut start = 0;
        while start < batch.num_rows() {
            let end = (start + chunk).min(batch.num_rows());
            let sql = format!(
                "INSERT INTO {} ({list}) VALUES {}{update}",
                self.table,
                vec![row_marks.as_str(); end - start].join(", ")
            );
            let params: Vec<My> = (start..end)
                .flat_map(|row| batch.columns().iter().map(move |a| param(a, row)))
                .collect();
            conn.exec_drop(&sql, params)
                .map_err(|e| my_error("PLAT-MY-004", &e))?;
            let rows = (end - start) as u64;
            self.report.rows_copied += rows;
            self.report.rows_affected += if self.mode == "upsert" {
                // MySQL counts an insert as 1, a changed row as 2 and an
                // unchanged one as 0; "Duplicates" in the info string counts
                // rows that met an existing key.
                let affected = conn.affected_rows();
                let duplicates: u64 = conn
                    .info_str()
                    .split("Duplicates: ")
                    .nth(1)
                    .and_then(|r| r.split_whitespace().next())
                    .and_then(|d| d.parse().ok())
                    .unwrap_or(0);
                let inserted = rows.saturating_sub(duplicates);
                inserted + affected.saturating_sub(inserted) / 2
            } else {
                conn.affected_rows()
            };
            start = end;
        }
        Ok(())
    }

    /// Commits the transaction.
    ///
    /// # Errors
    /// Returns a database diagnostic; the transaction is rolled back.
    pub fn commit(mut self) -> Result<SinkReport, Diagnostic> {
        if self.conn.is_none() && self.mode == "replace" {
            // No rows: replacing still empties the target.
            let mut conn = connect(&self.url, &self.config)?;
            conn.query_drop(format!("DELETE FROM {}", self.table))
                .map_err(|e| my_error("PLAT-MY-002", &e))?;
            return Ok(self.report);
        }
        if let Some(mut conn) = self.conn.take() {
            conn.query_drop("COMMIT")
                .map_err(|e| my_error("PLAT-MY-002", &e))?;
        }
        Ok(self.report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn helpers() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(2024, 2, 29), 19_782);
        assert_eq!(decimal_at("-12.3", 2), Some(-1230));
        assert_eq!(quote_table("db.t`x").unwrap(), "`db`.`t``x`");
        assert!(quote_table("a.b.c").is_err());
        let refused = connect(
            "mysql://u:p@db.example.com/x?ssl-mode=DISABLED",
            &Value::Null,
        )
        .err()
        .unwrap();
        assert_eq!(refused.code, "PLAT-TLS-001");
    }
}
