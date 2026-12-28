//! `SQL Server` source and sink (E5-3), over TDS with `tiberius`.
//!
//! * TLS follows the `PostgreSQL` policy: remote hosts need encryption with a
//!   verified certificate (system roots or `tls_ca_file`); `encrypt=false` or
//!   `TrustServerCertificate=true` only to localhost or with
//!   `CDP_ALLOW_INSECURE_TLS=1`.
//! * Sessions run with `ANSI_WARNINGS`, `ARITHABORT` and `XACT_ABORT` on, so
//!   bad values fail instead of being truncated, and any error rolls the
//!   transaction back. Server messages that quote a value are rewritten to
//!   name only the column.
//! * The source describes the query first (`sp_describe_first_result_set`),
//!   so every batch has the declared types: `DECIMAL`/`NUMERIC` exact,
//!   `MONEY` as decimal(19,4), `DATETIME2`/`DATETIME` without a zone,
//!   `DATETIMEOFFSET` converted to UTC, `TIME` as text, CLR types
//!   (`geography`, `hierarchyid`) as their text form. Rows stream on a
//!   background thread with `incremental: {column, after, lookback}`.
//! * The sink inserts parameterised multi-row batches in one transaction;
//!   with `keys` it upserts through a session temp table and `MERGE` (the last
//!   row for a key wins); `replace` deletes then inserts in the same
//!   transaction.
use crate::pg::SinkReport;
use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime};
use data_batch::arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
    Float64Builder, Int64Builder, RecordBatch, StringBuilder, TimestampMicrosecondBuilder,
};
use data_batch::arrow::datatypes::{DataType as Arrow, Field, Schema, SchemaRef, TimeUnit};
use futures::TryStreamExt;
use platform_core::Diagnostic;
use serde_json::Value;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::mpsc::{Receiver, sync_channel};
use std::sync::{Arc, Mutex};
use tiberius::numeric::Numeric;
use tiberius::{AuthMethod, Client, ColumnData, Config, EncryptionLevel, FromSql, Query};
use tokio::net::TcpStream;
use tokio::runtime::Runtime;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

type MsClient = Client<Compat<TcpStream>>;

const SESSION: &str = "SET ANSI_WARNINGS ON; SET ANSI_NULLS ON; SET ANSI_PADDING ON; \
    SET ARITHABORT ON; SET CONCAT_NULL_YIELDS_NULL ON; SET QUOTED_IDENTIFIER ON; \
    SET NUMERIC_ROUNDABORT OFF; SET XACT_ABORT ON";

/// Unix epoch as days from 0001-01-01 (chrono's day 1).
const EPOCH_FROM_CE: i32 = 719_163;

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

fn between<'a>(text: &'a str, start: &str, end: char) -> Option<&'a str> {
    text.split(start)
        .nth(1)
        .and_then(|rest| rest.split(end).next())
}

/// A server error without any quoted value.
fn ms_error(code: &str, error: &tiberius::error::Error) -> Diagnostic {
    let message = match error {
        tiberius::error::Error::Server(e) => {
            let column = between(e.message(), "column '", '\'');
            match (e.code(), column) {
                // Conversion, overflow and truncation errors quote the value.
                (220 | 232 | 241 | 242 | 245 | 248 | 295 | 8114 | 8115 | 2628 | 8152, Some(c)) => {
                    format!(
                        "SQL Server error {}: a value for column {c} cannot be stored (state {})",
                        e.code(),
                        e.state()
                    )
                }
                (220 | 232 | 241 | 242 | 245 | 248 | 295 | 8114 | 8115 | 2628 | 8152, None) => {
                    format!(
                        "SQL Server error {}: a value cannot be stored (state {})",
                        e.code(),
                        e.state()
                    )
                }
                // Key violations quote the duplicate key.
                (2601 | 2627, _) => format!(
                    "SQL Server error {}: a row repeats an existing key (state {})",
                    e.code(),
                    e.state()
                ),
                _ => format!(
                    "SQL Server error {}: {}",
                    e.code(),
                    platform_core::redact(e.message())
                ),
            }
        }
        other => platform_core::redact(&other.to_string()),
    };
    connector_error(code, message)
}

fn is_true(value: &str) -> bool {
    matches!(value.to_ascii_lowercase().as_str(), "true" | "yes")
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| char::from(b).to_digit(16);
        if bytes[i] == b'%'
            && let (Some(h), Some(l)) = (
                bytes.get(i + 1).and_then(|b| hex(*b)),
                bytes.get(i + 2).and_then(|b| hex(*b)),
            )
        {
            out.push(u8::try_from(h * 16 + l).unwrap_or(b'?'));
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Parses an ADO.NET string (`server=tcp:host,1433;user=..;password=..`) or a
/// `sqlserver://user:password@host:port/database?encrypt=..` URL. Returns the
/// configuration and the lower-cased settings that the TLS policy reads.
fn parse(url: &str) -> Result<(Config, HashMap<String, String>), Diagnostic> {
    let bad = |message: &str| {
        connector_error(
            "PLAT-MS-001",
            format!("invalid connection string: {message}"),
        )
        .with_path("config.url")
    };
    let Some(rest) = url
        .strip_prefix("sqlserver://")
        .or_else(|| url.strip_prefix("mssql://"))
    else {
        let settings = url
            .split(';')
            .filter_map(|pair| pair.split_once('='))
            .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
            .collect();
        let config = Config::from_ado_string(url).map_err(|e| bad(&e.to_string()))?;
        return Ok((config, settings));
    };
    let (address, query) = rest.split_once('?').unwrap_or((rest, ""));
    let (credentials, location) = address
        .rsplit_once('@')
        .ok_or_else(|| bad("expected user:password@host"))?;
    let (user, password) = credentials.split_once(':').unwrap_or((credentials, ""));
    let (hostport, database) = location.split_once('/').unwrap_or((location, ""));
    let (host, port) = match hostport.rsplit_once(':') {
        Some((h, p)) if !h.ends_with(']') || hostport.starts_with('[') => (
            h,
            Some(
                p.parse::<u16>()
                    .map_err(|_| bad("the port is not a number"))?,
            ),
        ),
        _ => (hostport, None),
    };
    let mut config = Config::new();
    config.host(host.trim_matches(['[', ']']));
    if let Some(port) = port {
        config.port(port);
    }
    if !database.is_empty() {
        config.database(percent_decode(database));
    }
    config.authentication(AuthMethod::sql_server(
        percent_decode(user),
        percent_decode(password),
    ));
    let settings: HashMap<String, String> = query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(k, v)| (k.to_ascii_lowercase(), percent_decode(v)))
        .collect();
    match settings.get("encrypt").map(|v| v.to_ascii_lowercase()) {
        Some(v) if v == "false" || v == "no" => config.encryption(EncryptionLevel::Off),
        Some(v) if v == "danger_plaintext" => config.encryption(EncryptionLevel::NotSupported),
        _ => config.encryption(EncryptionLevel::Required),
    }
    if settings
        .get("trustservercertificate")
        .is_some_and(|v| is_true(v))
    {
        config.trust_cert();
    }
    if let Some(name) = settings.get("applicationname") {
        config.application_name(name);
    }
    Ok((config, settings))
}

/// Applies the TLS policy; returns the configuration and the TLS label.
fn secure(url: &str, options: &Value) -> Result<(Config, &'static str), Diagnostic> {
    let (mut config, settings) = parse(url)?;
    let address = config.get_addr();
    let host = address
        .rsplit_once(':')
        .map_or(address.as_str(), |(h, _)| h)
        .trim_matches(['[', ']'])
        .to_ascii_lowercase();
    let local = matches!(host.as_str(), "localhost" | "127.0.0.1" | "::1" | ".");
    let plaintext = settings.get("encrypt").is_some_and(|v| {
        matches!(
            v.to_ascii_lowercase().as_str(),
            "false" | "no" | "danger_plaintext"
        )
    });
    let trusted = settings
        .get("trustservercertificate")
        .is_some_and(|v| is_true(v));
    let insecure = std::env::var("CDP_ALLOW_INSECURE_TLS").as_deref() == Ok("1");
    let ca = options.get("tls_ca_file").and_then(Value::as_str);
    if !local && !insecure && (plaintext || trusted) {
        return Err(connector_error(
            "PLAT-TLS-001",
            if plaintext {
                "TLS cannot be disabled for a remote SQL Server host"
            } else {
                "the certificate of a remote SQL Server host must be verified"
            },
        )
        .with_path("config.url")
        .with_remediation(
            "remove encrypt=false and TrustServerCertificate, and give tls_ca_file for a private CA",
        ));
    }
    if let Some(ca) = ca {
        if trusted {
            return Err(Diagnostic::invalid(
                "config.tls_ca_file",
                "do not combine tls_ca_file with TrustServerCertificate",
            ));
        }
        config.trust_cert_ca(ca);
    } else if local && !settings.contains_key("encrypt") && !trusted {
        // Local development servers use self-signed certificates.
        config.trust_cert();
    }
    let label = match (local, plaintext || trusted) {
        (true, _) => "local",
        (false, true) => "insecure",
        (false, false) => "verified",
    };
    Ok((config, label))
}

async fn open_client(config: Config) -> tiberius::Result<MsClient> {
    let tcp = TcpStream::connect(config.get_addr()).await?;
    tcp.set_nodelay(true)?;
    match Client::connect(config.clone(), tcp.compat_write()).await {
        // Azure SQL redirects the session to the database's own node.
        Err(tiberius::error::Error::Routing { host, port }) => {
            let mut config = config;
            config.host(&host);
            config.port(port);
            let tcp = TcpStream::connect(config.get_addr()).await?;
            tcp.set_nodelay(true)?;
            Client::connect(config, tcp.compat_write()).await
        }
        other => other,
    }
}

/// One session: its own single-threaded runtime and client.
pub struct Connection {
    runtime: Runtime,
    client: MsClient,
    tls: &'static str,
}

/// Opens a session under the TLS policy, with strict ANSI settings.
///
/// # Errors
/// `PLAT-TLS-001` for remote plaintext or unverified certificates,
/// `PLAT-MS-001` when the server cannot be reached.
pub fn connect(url: &str, options: &Value) -> Result<Connection, Diagnostic> {
    let (config, tls) = secure(url, options)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| connector_error("PLAT-MS-001", format!("cannot start the client: {e}")))?;
    let client = runtime.block_on(open_client(config)).map_err(|e| {
        ms_error("PLAT-MS-001", &e)
            .with_path("config.url")
            .with_remediation("check the host, credentials and certificate")
    })?;
    let mut conn = Connection {
        runtime,
        client,
        tls,
    };
    conn.batch(SESSION).map_err(|e| Diagnostic {
        code: "PLAT-MS-001".into(),
        ..e
    })?;
    Ok(conn)
}

impl Connection {
    /// Runs statements as a plain batch in the session's own scope, so `SET`
    /// options, transactions and `#temp` tables outlive the call (an RPC
    /// through `sp_executesql` would undo them when it returns).
    fn batch(&mut self, sql: &str) -> Result<(), Diagnostic> {
        let client = &mut self.client;
        self.runtime
            .block_on(async { client.simple_query(sql).await?.into_results().await })
            .map(drop)
            .map_err(|e| ms_error("PLAT-MS-002", &e))
    }

    /// Runs statements without parameters; returns the rows affected.
    ///
    /// # Errors
    /// Returns a value-free server diagnostic.
    pub fn execute(&mut self, sql: &str) -> Result<u64, Diagnostic> {
        let client = &mut self.client;
        self.runtime
            .block_on(async { client.execute(sql, &[]).await })
            .map(tiberius::ExecuteResult::total)
            .map_err(|e| ms_error("PLAT-MS-002", &e))
    }

    /// Runs a query and returns its first result as text cells.
    ///
    /// # Errors
    /// Returns a value-free server diagnostic.
    pub fn query_text(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>, Diagnostic> {
        let client = &mut self.client;
        let rows = self
            .runtime
            .block_on(async { client.simple_query(sql).await?.into_first_result().await })
            .map_err(|e| ms_error("PLAT-MS-002", &e))?;
        Ok(rows
            .into_iter()
            .map(|row| row.into_iter().map(|cell| plain_text(&cell)).collect())
            .collect())
    }

    /// The declared result columns of a query: name, type name, scale.
    fn describe(&mut self, sql: &str) -> Result<Vec<(String, String, u8)>, Diagnostic> {
        let client = &mut self.client;
        let rows = self
            .runtime
            .block_on(async {
                client
                    .query(
                        "SELECT name, system_type_name, CAST(scale AS int), error_message \
                         FROM sys.dm_exec_describe_first_result_set(@P1, NULL, 0) \
                         WHERE is_hidden = 0 OR is_hidden IS NULL ORDER BY column_ordinal",
                        &[&sql],
                    )
                    .await?
                    .into_first_result()
                    .await
            })
            .map_err(|e| ms_error("PLAT-MS-005", &e))?;
        rows.into_iter()
            .map(|row| {
                let name: Option<&str> = row.get(0);
                let kind: Option<&str> = row.get(1);
                let scale: Option<i32> = row.get(2);
                match (name, kind) {
                    (Some(name), Some(kind)) => Ok((
                        name.to_owned(),
                        kind.to_owned(),
                        u8::try_from(scale.unwrap_or(0)).unwrap_or(0),
                    )),
                    _ => Err(connector_error(
                        "PLAT-MS-005",
                        format!(
                            "cannot describe the source query: {}",
                            platform_core::redact(row.get::<&str, _>(3).unwrap_or("no columns"))
                        ),
                    )
                    .with_path("spec.source.config")),
                }
            })
            .collect()
    }
}

/// Bracket-quotes an identifier.
#[must_use]
pub fn quote(identifier: &str) -> String {
    format!("[{}]", identifier.replace(']', "]]"))
}

fn quote_table(name: &str, path: &str) -> Result<String, Diagnostic> {
    let parts: Vec<&str> = name.split('.').collect();
    if parts.len() > 3 || parts.iter().any(|p| p.is_empty()) {
        return Err(Diagnostic::invalid(
            path,
            "use table, schema.table or database.schema.table",
        ));
    }
    Ok(parts.iter().map(|p| quote(p)).collect::<Vec<_>>().join("."))
}

/// The most catalog rows one discovery reads.
pub const CATALOG_LIMIT: usize = 20_000;

/// A schema name for a catalog filter: letters, digits and a few separators, so it can sit in
/// a quoted literal without a parameter (the batch protocol used here takes none).
fn plain_schema(name: &str) -> bool {
    name.len() <= 128
        && name
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '$' | '-' | ' '))
}

impl Connection {
    /// The tables, views and columns the account can see, system schemas left out, as
    /// `(schema, table, kind, column, type, nullable)`. `schema` narrows it, `""` is all of
    /// them. No row of any table is read.
    ///
    /// # Errors
    /// `PLAT-MS-002` with the server's message; `PLAT-MS-001` for a schema name with other
    /// characters than letters, digits, `_`, `$`, `-` and space.
    pub fn catalog(
        &mut self,
        schema: &str,
    ) -> Result<Vec<crate::mysql_io::CatalogColumn>, Diagnostic> {
        if !plain_schema(schema) {
            return Err(connector_error(
                "PLAT-MS-001",
                "schema: letters, digits, '_', '$', '-' and spaces only",
            ));
        }
        let rows = self.query_text(&format!(
            "SELECT TOP {CATALOG_LIMIT} c.TABLE_SCHEMA, c.TABLE_NAME, t.TABLE_TYPE, c.COLUMN_NAME, c.DATA_TYPE, c.IS_NULLABLE, \
             CASE WHEN EXISTS (SELECT 1 FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc \
               JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE k ON k.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA AND k.CONSTRAINT_NAME = tc.CONSTRAINT_NAME \
               WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY' AND tc.TABLE_SCHEMA = c.TABLE_SCHEMA AND tc.TABLE_NAME = c.TABLE_NAME AND k.COLUMN_NAME = c.COLUMN_NAME) \
             THEN 'YES' ELSE 'NO' END \
             FROM INFORMATION_SCHEMA.COLUMNS c \
             JOIN INFORMATION_SCHEMA.TABLES t ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME \
             WHERE c.TABLE_SCHEMA NOT IN ('sys', 'INFORMATION_SCHEMA') AND ('{schema}' = '' OR c.TABLE_SCHEMA = '{schema}') \
             ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION"
        ))?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let cell = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
                crate::mysql_io::CatalogColumn {
                    schema: cell(0),
                    table: cell(1),
                    kind: cell(2).to_lowercase(),
                    column: cell(3),
                    data_type: cell(4),
                    nullable: cell(5) == "YES",
                    key: cell(6) == "YES",
                }
            })
            .collect())
    }

    /// Up to `limit` rows of the named columns of `table`, every cell as text, for the shape
    /// samples of schema discovery (E18-3).
    ///
    /// # Errors
    /// `PLAT-MS-002` with the server's message.
    pub fn sample(
        &mut self,
        table: &str,
        columns: &[String],
        limit: usize,
    ) -> Result<Vec<Vec<Option<String>>>, Diagnostic> {
        let select: Vec<String> = columns
            .iter()
            .map(|c| format!("CAST({} AS NVARCHAR(4000))", quote(c)))
            .collect();
        self.query_text(&format!(
            "SELECT TOP {limit} {} FROM {}",
            select.join(", "),
            quote_table(table, "config.table")?
        ))
        .map_err(|d| d.with_remediation("grant the account SELECT on the table"))
    }

    /// What a connection test checks after it has connected: the catalog can be read and, when
    /// a table is named, that the account can select from it. Nothing is returned from it.
    ///
    /// # Errors
    /// `PLAT-MS-002` with the server's message.
    pub fn read_check(&mut self, table: Option<&str>) -> Result<String, Diagnostic> {
        self.query_text("SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES")
            .map_err(|d| d.with_remediation("grant the account access to the catalog"))?;
        let Some(table) = table else {
            return Ok("catalog readable (no table configured)".to_owned());
        };
        self.query_text(&format!(
            "SELECT TOP 0 * FROM {}",
            quote_table(table, "config.table")?
        ))
        .map_err(|d| d.with_remediation("grant the account SELECT on what the source reads"))?;
        Ok(format!("table {table} readable"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MsType {
    Int,
    Bool,
    Float,
    Decimal(i8),
    /// MONEY, read through decimal(19,4).
    Money,
    Text,
    /// CLR types (`geography`, `geometry`, `hierarchyid`), read as text.
    Clr,
    Variant,
    Binary,
    Date,
    Time,
    DateTime,
    /// DATETIMEOFFSET, read as UTC.
    Utc,
}

impl MsType {
    fn of(type_name: &str, scale: u8) -> Self {
        let base = type_name
            .split('(')
            .next()
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        match base.as_str() {
            "tinyint" | "smallint" | "int" | "bigint" => Self::Int,
            "bit" => Self::Bool,
            "real" | "float" => Self::Float,
            "decimal" | "numeric" => Self::Decimal(i8::try_from(scale).unwrap_or(0).min(38)),
            "money" | "smallmoney" => Self::Money,
            "binary" | "varbinary" | "image" | "timestamp" | "rowversion" => Self::Binary,
            "date" => Self::Date,
            "time" => Self::Time,
            "datetime" | "smalldatetime" | "datetime2" => Self::DateTime,
            "datetimeoffset" => Self::Utc,
            "geography" | "geometry" | "hierarchyid" => Self::Clr,
            "sql_variant" => Self::Variant,
            _ => Self::Text,
        }
    }

    fn arrow(self) -> Arrow {
        match self {
            Self::Int => Arrow::Int64,
            Self::Bool => Arrow::Boolean,
            Self::Float => Arrow::Float64,
            Self::Decimal(scale) => Arrow::Decimal128(38, scale),
            Self::Money => Arrow::Decimal128(19, 4),
            Self::Binary => Arrow::Binary,
            Self::Date => Arrow::Date32,
            Self::DateTime => Arrow::Timestamp(TimeUnit::Microsecond, None),
            Self::Utc => {
                Arrow::Timestamp(TimeUnit::Microsecond, Some(platform_core::UTC_ZONE.into()))
            }
            Self::Text | Self::Clr | Self::Variant | Self::Time => Arrow::Utf8,
        }
    }

    /// The select expression that reads the column in this form.
    fn select(self, column: &str) -> String {
        let q = quote(column);
        match self {
            Self::Money => format!("CAST({q} AS decimal(19,4)) AS {q}"),
            Self::Utc => format!("CAST(SWITCHOFFSET({q}, '+00:00') AS datetime2(7)) AS {q}"),
            Self::Clr => format!("{q}.ToString() AS {q}"),
            Self::Variant => format!("CAST({q} AS nvarchar(4000)) AS {q}"),
            _ => q,
        }
    }

    /// The type a cursor text is cast to before it is compared.
    fn cursor_cast(self, type_name: &str) -> String {
        match self {
            Self::DateTime => "datetime2(7)".into(),
            Self::Utc => "datetimeoffset(7)".into(),
            Self::Money => "decimal(19,4)".into(),
            Self::Text | Self::Clr | Self::Variant => "nvarchar(4000)".into(),
            _ => type_name.to_owned(),
        }
    }
}

fn is_null(value: &ColumnData<'static>) -> bool {
    use ColumnData as C;
    matches!(
        value,
        C::U8(None)
            | C::I16(None)
            | C::I32(None)
            | C::I64(None)
            | C::F32(None)
            | C::F64(None)
            | C::Bit(None)
            | C::String(None)
            | C::Guid(None)
            | C::Binary(None)
            | C::Numeric(None)
            | C::Xml(None)
            | C::DateTime(None)
            | C::SmallDateTime(None)
            | C::Time(None)
            | C::Date(None)
            | C::DateTime2(None)
            | C::DateTimeOffset(None)
    )
}

fn integer(value: &ColumnData<'static>) -> Option<i64> {
    match value {
        ColumnData::U8(Some(v)) => Some(i64::from(*v)),
        ColumnData::I16(Some(v)) => Some(i64::from(*v)),
        ColumnData::I32(Some(v)) => Some(i64::from(*v)),
        ColumnData::I64(Some(v)) => Some(*v),
        _ => None,
    }
}

/// An exact decimal at the given scale.
fn rescale(numeric: Numeric, scale: i8) -> Option<i128> {
    let from = i32::from(numeric.scale());
    let to = i32::from(scale);
    let value = numeric.value();
    if to >= from {
        value.checked_mul(10_i128.checked_pow(u32::try_from(to - from).ok()?)?)
    } else {
        let divisor = 10_i128.checked_pow(u32::try_from(from - to).ok()?)?;
        (value % divisor == 0).then_some(value / divisor)
    }
}

fn decimal_text(value: i128, scale: i8) -> String {
    let scale = usize::try_from(scale).unwrap_or(0);
    let digits = value.unsigned_abs().to_string();
    let sign = if value < 0 { "-" } else { "" };
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    format!("{sign}{whole}.{fraction}")
}

fn naive(value: &ColumnData<'static>) -> Option<NaiveDateTime> {
    NaiveDateTime::from_sql(value).ok().flatten()
}

fn micros(value: NaiveDateTime) -> i64 {
    value.and_utc().timestamp_micros()
}

/// Any value as text, for test helpers and fallbacks.
fn plain_text(value: &ColumnData<'static>) -> Option<String> {
    if is_null(value) {
        return None;
    }
    if let Some(i) = integer(value) {
        return Some(i.to_string());
    }
    Some(match value {
        ColumnData::F32(Some(f)) => f.to_string(),
        ColumnData::F64(Some(f)) => f.to_string(),
        ColumnData::Bit(Some(b)) => b.to_string(),
        ColumnData::String(Some(s)) => s.to_string(),
        ColumnData::Guid(Some(g)) => g.to_string(),
        ColumnData::Binary(Some(b)) => b.iter().fold(String::new(), |mut out, byte| {
            let _ = write!(out, "{byte:02X}");
            out
        }),
        ColumnData::Numeric(Some(n)) => {
            decimal_text(n.value(), i8::try_from(n.scale()).unwrap_or(0))
        }
        ColumnData::Xml(Some(x)) => x.to_string(),
        ColumnData::Date(_) => NaiveDate::from_sql(value).ok()??.to_string(),
        ColumnData::Time(_) => NaiveTime::from_sql(value)
            .ok()??
            .format("%H:%M:%S%.6f")
            .to_string(),
        _ => naive(value)?.format("%Y-%m-%d %H:%M:%S%.6f").to_string(),
    })
}

enum Builder {
    Int(Int64Builder),
    Bool(BooleanBuilder),
    Decimal(Decimal128Builder, i8),
    Float(Float64Builder),
    Text(StringBuilder),
    Binary(BinaryBuilder),
    Date(Date32Builder),
    Ts(TimestampMicrosecondBuilder),
}

impl Builder {
    fn new(kind: MsType) -> Self {
        let decimal = |precision, scale| {
            Self::Decimal(
                Decimal128Builder::new()
                    .with_precision_and_scale(precision, scale)
                    .unwrap_or_default(),
                scale,
            )
        };
        match kind {
            MsType::Int => Self::Int(Int64Builder::new()),
            MsType::Bool => Self::Bool(BooleanBuilder::new()),
            MsType::Decimal(s) => decimal(38, s),
            MsType::Money => decimal(19, 4),
            MsType::Float => Self::Float(Float64Builder::new()),
            MsType::Binary => Self::Binary(BinaryBuilder::new()),
            MsType::Date => Self::Date(Date32Builder::new()),
            MsType::DateTime => Self::Ts(TimestampMicrosecondBuilder::new()),
            MsType::Utc => {
                Self::Ts(TimestampMicrosecondBuilder::new().with_timezone(platform_core::UTC_ZONE))
            }
            MsType::Text | MsType::Clr | MsType::Variant | MsType::Time => {
                Self::Text(StringBuilder::new())
            }
        }
    }

    fn push(&mut self, value: &ColumnData<'static>, column: &str) -> Result<(), Diagnostic> {
        let bad = || {
            Diagnostic::invalid(
                format!("column {column}"),
                "the server sent a value this connector cannot decode",
            )
            .with_code("PLAT-MS-005")
        };
        if is_null(value) {
            match self {
                Self::Int(b) => b.append_null(),
                Self::Bool(b) => b.append_null(),
                Self::Decimal(b, _) => b.append_null(),
                Self::Float(b) => b.append_null(),
                Self::Text(b) => b.append_null(),
                Self::Binary(b) => b.append_null(),
                Self::Date(b) => b.append_null(),
                Self::Ts(b) => b.append_null(),
            }
            return Ok(());
        }
        match (self, value) {
            (Self::Int(b), v) => b.append_value(integer(v).ok_or_else(bad)?),
            (Self::Bool(b), ColumnData::Bit(Some(v))) => b.append_value(*v),
            (Self::Decimal(b, scale), ColumnData::Numeric(Some(n))) => {
                b.append_value(rescale(*n, *scale).ok_or_else(bad)?);
            }
            (Self::Decimal(b, scale), v) => {
                let whole = integer(v).ok_or_else(bad)?;
                b.append_value(
                    rescale(Numeric::new_with_scale(i128::from(whole), 0), *scale)
                        .ok_or_else(bad)?,
                );
            }
            (Self::Float(b), ColumnData::F32(Some(f))) => b.append_value(f64::from(*f)),
            (Self::Float(b), ColumnData::F64(Some(f))) => b.append_value(*f),
            (Self::Binary(b), ColumnData::Binary(Some(bytes))) => b.append_value(bytes),
            (Self::Text(b), v) => b.append_option(plain_text(v)),
            (Self::Date(b), v) => {
                let date = NaiveDate::from_sql(v).ok().flatten().ok_or_else(bad)?;
                b.append_value(date.num_days_from_ce() - EPOCH_FROM_CE);
            }
            (Self::Ts(b), v) => b.append_value(micros(naive(v).ok_or_else(bad)?)),
            _ => return Err(bad()),
        }
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Int(mut b) => Arc::new(b.finish()),
            Self::Bool(mut b) => Arc::new(b.finish()),
            Self::Decimal(mut b, _) => Arc::new(b.finish()),
            Self::Float(mut b) => Arc::new(b.finish()),
            Self::Text(mut b) => Arc::new(b.finish()),
            Self::Binary(mut b) => Arc::new(b.finish()),
            Self::Date(mut b) => Arc::new(b.finish()),
            Self::Ts(mut b) => Arc::new(b.finish()),
        }
    }
}

/// The cursor text of a value, in a form `CAST(.. AS <type>)` reads back.
fn cursor_text(kind: MsType, value: &ColumnData<'static>) -> Option<String> {
    match (kind, value) {
        (MsType::Decimal(scale), ColumnData::Numeric(Some(n))) => {
            Some(decimal_text(rescale(*n, scale)?, scale))
        }
        (MsType::Utc, v) => Some(format!(
            "{} +00:00",
            naive(v)?.format("%Y-%m-%d %H:%M:%S%.6f")
        )),
        (_, v) => plain_text(v),
    }
}

#[derive(Default)]
struct Shared {
    rows: u64,
    cursor: Option<String>,
}

enum Param {
    Text(String),
    Float(f64),
}

struct Plan {
    sql: String,
    params: Vec<Param>,
    kinds: Vec<MsType>,
    schema: SchemaRef,
    cursor_index: Option<usize>,
    batch_size: usize,
}

/// Streams a `SQL Server` table or query as record batches.
pub struct SqlServerReader {
    receiver: Receiver<Result<RecordBatch, Diagnostic>>,
    worker: Option<std::thread::JoinHandle<()>>,
    shared: Arc<Mutex<Shared>>,
    /// Set when the run stops (E37-7): the reader drops its query and its connection, and the
    /// server ends the request when the connection goes.
    abort: Arc<std::sync::atomic::AtomicBool>,
}

fn invalid(path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(format!("spec.source.config.{path}"), message).with_code("PLAT-SRC-001")
}

/// Adds the incremental filter and ordering; returns the cursor column.
fn incremental_clause(
    config: &Value,
    described: &[(String, String, MsType)],
    sql: &mut String,
    params: &mut Vec<Param>,
) -> Result<Option<String>, Diagnostic> {
    let Some(incremental) = config.get("incremental") else {
        return Ok(None);
    };
    let column = incremental
        .get("column")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("incremental.column", "required"))?;
    let (_, type_name, kind) = described
        .iter()
        .find(|(name, ..)| name == column)
        .ok_or_else(|| invalid("incremental.column", "is not a column of the source"))?;
    let cast = kind.cursor_cast(type_name);
    let q = quote(column);
    if let Some(after) = incremental.get("after").filter(|v| !v.is_null()) {
        let after = after
            .as_str()
            .map_or_else(|| after.to_string(), str::to_owned);
        params.push(Param::Text(after));
        match incremental.get("lookback") {
            None | Some(Value::Null) => {
                let _ = write!(sql, " WHERE {q} > CAST(@P1 AS {cast})");
            }
            Some(Value::Number(n)) => {
                let _ = write!(sql, " WHERE {q} > CAST(@P1 AS {cast}) - @P2");
                params.push(Param::Float(n.as_f64().unwrap_or(0.0)));
            }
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
                    " WHERE {q} > DATEADD({unit}, -{amount}, CAST(@P1 AS {cast}))"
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
            params.push(Param::Text(value));
            let _ = write!(
                sql,
                "{joiner} {q} {operator} CAST(@P{} AS {cast})",
                params.len()
            );
            joiner = " AND";
        }
    }
    let _ = write!(sql, " ORDER BY {q}");
    Ok(Some(column.to_owned()))
}

async fn stream_rows(
    client: &mut MsClient,
    plan: Plan,
    sender: &std::sync::mpsc::SyncSender<Result<RecordBatch, Diagnostic>>,
    shared: &Mutex<Shared>,
) -> Result<(), Diagnostic> {
    let Plan {
        sql,
        params,
        kinds,
        schema,
        cursor_index,
        batch_size,
    } = plan;
    let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    let mut query = Query::new(sql);
    for param in params {
        match param {
            Param::Text(text) => query.bind(text),
            Param::Float(number) => query.bind(number),
        }
    }
    let mut rows = query
        .query(client)
        .await
        .map_err(|e| ms_error("PLAT-MS-005", &e))?
        .into_row_stream();
    let fresh = || kinds.iter().map(|k| Builder::new(*k)).collect::<Vec<_>>();
    let mut builders = fresh();
    let mut count = 0;
    let mut last_cursor = None;
    let flush = |builders: &mut Vec<Builder>, count: &mut usize| -> Result<bool, Diagnostic> {
        let arrays = std::mem::replace(builders, fresh())
            .into_iter()
            .map(Builder::finish)
            .collect();
        let batch = RecordBatch::try_new(schema.clone(), arrays)
            .map_err(|e| data_batch::arrow_error("sqlserver source", &e))?;
        if let Ok(mut s) = shared.lock() {
            s.rows += *count as u64;
        }
        *count = 0;
        Ok(sender.send(Ok(batch)).is_ok())
    };
    while let Some(row) = rows
        .try_next()
        .await
        .map_err(|e| ms_error("PLAT-MS-005", &e))?
    {
        for (i, cell) in row.into_iter().enumerate() {
            if let Some(builder) = builders.get_mut(i) {
                builder.push(&cell, &names[i])?;
            }
            if Some(i) == cursor_index {
                last_cursor = cursor_text(kinds[i], &cell);
            }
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

impl SqlServerReader {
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
            (Some(table), None) => format!(
                "SELECT * FROM {}",
                quote_table(table, "spec.source.config.table")?
            ),
            (None, Some(query)) if !query.trim().trim_end_matches(';').contains(';') => {
                query.trim().trim_end_matches(';').to_owned()
            }
            (None, Some(_)) => return Err(invalid("query", "must be a single statement")),
            _ => return Err(invalid("table", "give exactly one of table or query")),
        };
        let described: Vec<(String, String, MsType)> = conn
            .describe(&format!("SELECT * FROM ({base}) AS cdp_source"))?
            .into_iter()
            .map(|(name, type_name, scale)| {
                let kind = MsType::of(&type_name, scale);
                (name, type_name, kind)
            })
            .collect();
        let chosen: Vec<&(String, String, MsType)> =
            match config.get("columns").and_then(Value::as_array) {
                Some(columns) => columns
                    .iter()
                    .map(|c| {
                        let name = c
                            .as_str()
                            .ok_or_else(|| invalid("columns", "must be names"))?;
                        described
                            .iter()
                            .find(|(n, ..)| n == name)
                            .ok_or_else(|| invalid("columns", format!("no column '{name}'")))
                    })
                    .collect::<Result<_, _>>()?,
                None => described.iter().collect(),
            };
        let select = chosen
            .iter()
            .map(|(name, _, kind)| kind.select(name))
            .collect::<Vec<_>>()
            .join(", ");
        let batch_size = crate::files::batch_size(config)?;
        let mut sql = format!("SELECT {select} FROM ({base}) AS cdp_source");
        let mut params = Vec::new();
        let cursor_column = incremental_clause(config, &described, &mut sql, &mut params)?;
        let cursor_index = match &cursor_column {
            Some(column) => Some(
                chosen
                    .iter()
                    .position(|(name, ..)| name == column)
                    .ok_or_else(|| {
                        invalid("columns", "must include the incremental cursor column")
                    })?,
            ),
            None => None,
        };
        let schema = Arc::new(Schema::new(
            chosen
                .iter()
                .map(|(name, _, kind)| Field::new(name, kind.arrow(), true))
                .collect::<Vec<_>>(),
        ));
        let plan = Plan {
            sql,
            params,
            kinds: chosen.iter().map(|(.., kind)| *kind).collect(),
            schema,
            cursor_index,
            batch_size,
        };
        let (sender, receiver) = sync_channel(crate::files::in_flight(config));
        let shared = Arc::new(Mutex::new(Shared::default()));
        let abort = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let worker = spawn_reader(conn, plan, sender, shared.clone(), abort.clone());
        Ok(Self {
            receiver,
            worker: Some(worker),
            shared,
            abort,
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

/// Reads on its own thread until done, or until `abort` is set (E37-7): the query and its
/// connection are then dropped, and the server ends the request when the connection goes.
fn spawn_reader(
    conn: Connection,
    plan: Plan,
    sender: std::sync::mpsc::SyncSender<Result<RecordBatch, Diagnostic>>,
    shared: Arc<Mutex<Shared>>,
    abort: Arc<std::sync::atomic::AtomicBool>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let Connection {
            runtime,
            mut client,
            ..
        } = conn;
        let result = runtime.block_on(async {
            let read = std::pin::pin!(stream_rows(&mut client, plan, &sender, &shared));
            let stopped = std::pin::pin!(async {
                while !abort.load(std::sync::atomic::Ordering::Relaxed) {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
            });
            match futures::future::select(read, stopped).await {
                futures::future::Either::Left((result, _)) => result,
                futures::future::Either::Right(((), _)) => Ok(()),
            }
        });
        drop(client);
        if let Err(error) = result {
            let _ = sender.send(Err(error));
        }
    })
}

impl Iterator for SqlServerReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        match platform_core::cancel::recv(&self.receiver) {
            Ok(item) => return Some(item),
            Err(platform_core::cancel::Waited::Stopped) => {
                self.abort.store(true, std::sync::atomic::Ordering::Relaxed);
                self.worker = None;
                return Some(Err(platform_core::cancel::stopped("sqlserver source")));
            }
            Err(platform_core::cancel::Waited::Done) => {}
        }
        let worker = self.worker.take()?;
        worker.join().err().map(|_| {
            Err(Diagnostic::invalid(
                "sqlserver source",
                "the reader stopped unexpectedly",
            ))
        })
    }
}

/// One cell as a typed parameter; nulls keep the column's type so the server
/// never has to convert, say, an `nvarchar` null into `varbinary`.
enum Cell {
    Int(Option<i64>),
    Bool(Option<bool>),
    Float(Option<f64>),
    Text(Option<String>),
    Bytes(Option<Vec<u8>>),
    Decimal(Option<Numeric>),
    Stamp(Option<NaiveDateTime>),
    Date(Option<NaiveDate>),
}

impl Cell {
    fn bind(self, query: &mut Query<'_>) {
        match self {
            Self::Int(v) => query.bind(v),
            Self::Bool(v) => query.bind(v),
            Self::Float(v) => query.bind(v),
            Self::Text(v) => query.bind(v),
            Self::Bytes(v) => query.bind(v),
            Self::Decimal(v) => query.bind(v),
            Self::Stamp(v) => query.bind(v),
            Self::Date(v) => query.bind(v),
        }
    }
}

fn cell(array: &ArrayRef, row: usize) -> Cell {
    use data_batch::arrow::datatypes::{
        Date32Type, Decimal128Type, Float64Type, Int64Type, TimestampMicrosecondType,
    };
    let null = array.is_null(row);
    match array.data_type() {
        Arrow::Boolean => Cell::Bool((!null).then(|| array.as_boolean().value(row))),
        Arrow::Int64 => Cell::Int((!null).then(|| array.as_primitive::<Int64Type>().value(row))),
        Arrow::Float64 => {
            Cell::Float((!null).then(|| array.as_primitive::<Float64Type>().value(row)))
        }
        Arrow::Binary => Cell::Bytes((!null).then(|| array.as_binary::<i32>().value(row).to_vec())),
        Arrow::Decimal128(_, scale) if (0..=38).contains(scale) => {
            Cell::Decimal((!null).then(|| {
                Numeric::new_with_scale(
                    array.as_primitive::<Decimal128Type>().value(row),
                    u8::try_from(*scale).unwrap_or(0),
                )
            }))
        }
        Arrow::Date32 => Cell::Date((!null).then_some(()).and_then(|()| {
            NaiveDate::from_num_days_from_ce_opt(
                array.as_primitive::<Date32Type>().value(row) + EPOCH_FROM_CE,
            )
        })),
        // Zoned timestamps are UTC instants; they arrive as UTC wall time.
        Arrow::Timestamp(TimeUnit::Microsecond, _) => {
            Cell::Stamp((!null).then_some(()).and_then(|()| {
                chrono::DateTime::from_timestamp_micros(
                    array.as_primitive::<TimestampMicrosecondType>().value(row),
                )
                .map(|t| t.naive_utc())
            }))
        }
        _ => Cell::Text((!null).then(|| {
            data_batch::arrow::util::display::ArrayFormatter::try_new(
                array.as_ref(),
                &Default::default(),
            )
            .map(|f| f.value(row).to_string())
            .unwrap_or_default()
        })),
    }
}

/// A key cell as comparable text, to keep the last row for each key.
fn key_text(array: &ArrayRef, row: usize) -> String {
    if array.is_null(row) {
        return "\u{0}".into();
    }
    data_batch::arrow::util::display::ArrayFormatter::try_new(array.as_ref(), &Default::default())
        .map(|f| f.value(row).to_string())
        .unwrap_or_default()
}

const STAGE: &str = "#cdp_stage";

/// Writes batches to a `SQL Server` table in one transaction.
pub struct SqlServerSink {
    url: String,
    config: Value,
    table: String,
    keys: Vec<String>,
    mode: String,
    conn: Option<Connection>,
    columns: Vec<String>,
    report: SinkReport,
}

impl SqlServerSink {
    /// Reads `table`, `keys`, `mode` (`append`, `upsert`, `replace`).
    ///
    /// # Errors
    /// Returns a diagnostic for an invalid configuration.
    pub fn new(url: String, config: &Value) -> Result<Self, Diagnostic> {
        let table = quote_table(
            config
                .get("table")
                .and_then(Value::as_str)
                .ok_or_else(|| Diagnostic::invalid("spec.sink.config.table", "required"))?,
            "spec.sink.config.table",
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
            (Some("upsert"), true) => {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.keys",
                    "upsert needs key columns",
                ));
            }
            _ => {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.mode",
                    "use append, upsert (with keys) or replace",
                ));
            }
        };
        Ok(Self {
            url,
            config: config.clone(),
            table,
            keys,
            mode: mode.into(),
            conn: None,
            columns: Vec::new(),
            report: SinkReport {
                mode: mode.into(),
                ..SinkReport::default()
            },
        })
    }

    fn list(&self, prefix: &str) -> String {
        self.columns
            .iter()
            .map(|c| format!("{prefix}{}", quote(c)))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn start(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        let mut conn = connect(&self.url, &self.config)?;
        self.report.tls = Some(conn.tls.into());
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
        conn.batch("BEGIN TRANSACTION")?;
        if self.mode == "replace" {
            conn.execute(&format!("DELETE FROM {}", self.table))?;
        }
        if self.mode == "upsert" {
            // UNION ALL drops any IDENTITY property, so key values can be staged.
            let list = self.list("");
            conn.batch(&format!(
                "SELECT TOP 0 {list} INTO {STAGE} FROM {0} UNION ALL SELECT TOP 0 {list} FROM {0}",
                self.table
            ))?;
        }
        self.conn = Some(conn);
        Ok(())
    }

    fn insert(
        &mut self,
        target: &str,
        batch: &RecordBatch,
        rows: &[usize],
    ) -> Result<u64, Diagnostic> {
        let list = self.list("");
        let width = self.columns.len().max(1);
        // At most 2100 parameters and 1000 rows per statement.
        let chunk = (2_000 / width).clamp(1, 1000);
        let Some(conn) = self.conn.as_mut() else {
            return Ok(0);
        };
        let mut affected = 0;
        for part in rows.chunks(chunk) {
            let mut values = String::new();
            for (r, _) in part.iter().enumerate() {
                let marks: Vec<String> = (0..width)
                    .map(|c| format!("@P{}", r * width + c + 1))
                    .collect();
                let _ = write!(
                    values,
                    "{}({})",
                    if r == 0 { "" } else { ", " },
                    marks.join(", ")
                );
            }
            let mut query = Query::new(format!("INSERT INTO {target} ({list}) VALUES {values}"));
            for &row in part {
                for array in batch.columns() {
                    cell(array, row).bind(&mut query);
                }
            }
            let client = &mut conn.client;
            let result = conn
                .runtime
                .block_on(async { query.execute(client).await })
                .map_err(|e| ms_error("PLAT-MS-004", &e))?;
            affected += result.total();
        }
        Ok(affected)
    }

    /// Writes one batch.
    ///
    /// # Errors
    /// Returns a diagnostic naming the column on bad values; nothing commits.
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
        self.report.rows_copied += batch.num_rows() as u64;
        if self.mode != "upsert" {
            let rows: Vec<usize> = (0..batch.num_rows()).collect();
            let table = self.table.clone();
            self.report.rows_affected += self.insert(&table, batch, &rows)?;
            return Ok(());
        }
        // Keep the last row for each key, in input order.
        let key_arrays: Vec<&ArrayRef> = self
            .keys
            .iter()
            .filter_map(|k| names.iter().position(|n| n == k))
            .map(|i| batch.column(i))
            .collect();
        let mut last: HashMap<Vec<String>, usize> = HashMap::new();
        for row in 0..batch.num_rows() {
            last.insert(key_arrays.iter().map(|a| key_text(a, row)).collect(), row);
        }
        let mut rows: Vec<usize> = last.into_values().collect();
        rows.sort_unstable();
        self.insert(STAGE, batch, &rows)?;
        let on = self
            .keys
            .iter()
            .map(|k| format!("t.{0} = s.{0}", quote(k)))
            .collect::<Vec<_>>()
            .join(" AND ");
        let set: Vec<String> = self
            .columns
            .iter()
            .filter(|c| !self.keys.contains(c))
            .map(|c| format!("t.{0} = s.{0}", quote(c)))
            .collect();
        let matched = if set.is_empty() {
            String::new()
        } else {
            format!(" WHEN MATCHED THEN UPDATE SET {}", set.join(", "))
        };
        let merge = format!(
            "MERGE INTO {} WITH (HOLDLOCK) AS t USING {STAGE} AS s ON {on}{matched} \
             WHEN NOT MATCHED THEN INSERT ({}) VALUES ({});",
            self.table,
            self.list(""),
            self.list("s.")
        );
        if let Some(conn) = self.conn.as_mut() {
            self.report.rows_affected += conn.execute(&merge).map_err(|e| Diagnostic {
                code: "PLAT-MS-004".into(),
                ..e
            })?;
            conn.execute(&format!("DELETE FROM {STAGE}"))?;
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
            self.report.tls = Some(conn.tls.into());
            conn.execute(&format!("DELETE FROM {}", self.table))?;
            return Ok(self.report);
        }
        if let Some(mut conn) = self.conn.take() {
            conn.batch("COMMIT TRANSACTION")?;
        }
        Ok(self.report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn helpers() {
        assert_eq!(decimal_text(-1230, 2), "-12.30");
        assert_eq!(decimal_text(5, 3), "0.005");
        assert_eq!(decimal_text(42, 0), "42");
        assert_eq!(rescale(Numeric::new_with_scale(1234, 2), 4), Some(123_400));
        assert_eq!(rescale(Numeric::new_with_scale(1200, 2), 0), Some(12));
        assert_eq!(rescale(Numeric::new_with_scale(1234, 2), 0), None);
        assert_eq!(quote_table("db.dbo.t]x", "t").unwrap(), "[db].[dbo].[t]]x]");
        assert!(quote_table("a.b.c.d", "t").is_err());
        assert_eq!(MsType::of("decimal(12,2)", 2), MsType::Decimal(2));
        assert_eq!(MsType::of("datetimeoffset(7)", 7), MsType::Utc);
        assert_eq!(MsType::of("nvarchar(40)", 0), MsType::Text);
        assert_eq!(MsType::DateTime.cursor_cast("datetime"), "datetime2(7)");
        assert_eq!(percent_decode("p%40ss%3Bword"), "p@ss;word");
    }

    #[test]
    fn tls_policy() {
        let options = Value::Null;
        let refused = |url: &str| secure(url, &options).err().map(|e| e.code);
        assert_eq!(
            refused("server=tcp:db.example.com,1433;user=u;password=p;encrypt=false").as_deref(),
            Some("PLAT-TLS-001")
        );
        assert_eq!(
            refused("sqlserver://u:p@db.example.com:1433/x?TrustServerCertificate=true").as_deref(),
            Some("PLAT-TLS-001")
        );
        let (_, label) = secure("sqlserver://u:p@db.example.com/x", &options).expect("verified");
        assert_eq!(label, "verified");
        let (config, label) =
            secure("sqlserver://u:p%40x@localhost:51433/platform", &options).expect("local");
        assert_eq!(
            (config.get_addr().as_str(), label),
            ("localhost:51433", "local")
        );
    }
}
