//! Sending an audience's changes to its push destination (E26-3).
//!
//! The control plane queues one delivery per sync (`control::audience_delivery`); this module is
//! the part that talks to the destination: a file under `CDP_AUDIENCE_FILE_ROOT`, an SFTP server,
//! a `PostgreSQL` table, a Kafka topic or a REST endpoint. The scheduler takes due deliveries; an
//! engineer can also run one at once. A delivery that fails waits and is tried again, and ends
//! `failed` when its attempts are used.
//!
//! Every way of sending can be repeated without harm: a file or an SFTP upload is replaced, a
//! table is changed by "add if absent" and "remove", a REST batch carries the same
//! `Idempotency-Key`, and a Kafka message carries the sync and delivery so a reader can drop a
//! repeat. The plan and the lineage of a sync are made from the same facts as its evidence.
mod warehouse;
use crate::event_streams::resolve;
use connectors::secrets::PlatformSecrets;
use control::Control;
use control::audience_delivery::{Change, Delivery, Sent};
#[cfg(feature = "kafka")]
use data_batch::rows::Row;
use platform_core::Diagnostic;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// How an output tells the delivery loop what an endpoint's `Retry-After` asked for.
const RETRY_AFTER_HINT: &str = "retry_after_seconds=";

/// The wait a `Retry-After` header asks for: whole seconds, or an HTTP date (a date in the past
/// is no wait). Anything else is ignored.
fn retry_after_seconds(value: &str, now: chrono::DateTime<chrono::Utc>) -> Option<i64> {
    let value = value.trim();
    if let Ok(seconds) = value.parse::<i64>() {
        return (seconds >= 0).then_some(seconds);
    }
    chrono::DateTime::parse_from_rfc2822(value)
        .ok()
        .map(|at| (at.with_timezone(&chrono::Utc) - now).num_seconds().max(0))
}

fn failure(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("audience.destination", message).with_code("PLAT-AUD-010")
}

/// What the writer of a delivery knows about it.
struct Context {
    audience: String,
    delivery: i64,
    sync: Option<i64>,
    /// When the delivery started; Kafka messages carry it.
    #[cfg_attr(not(feature = "kafka"), allow(dead_code))]
    at: String,
}

/// A destination being written to. `send` takes one batch; `finish` completes the delivery and
/// says where the data went.
trait Output {
    fn send(&mut self, batch: u32, changes: &[Change]) -> Result<u64, Diagnostic>;
    fn finish(self: Box<Self>) -> Result<String, Diagnostic>;
}

fn word(change: &Change) -> &'static str {
    if change.add { "add" } else { "remove" }
}

/// A local file written line by line and put in place on `finish`.
struct LocalWriter {
    writer: std::io::BufWriter<std::fs::File>,
    temporary: PathBuf,
    csv: bool,
    bytes: u64,
}

impl LocalWriter {
    fn create(temporary: PathBuf, csv: bool) -> Result<Self, Diagnostic> {
        let file = std::fs::File::create(&temporary)
            .map_err(|e| failure(format!("cannot write the delivery file: {}", e.kind())))?;
        let mut me = Self {
            writer: std::io::BufWriter::new(file),
            temporary,
            csv,
            bytes: 0,
        };
        if csv {
            me.put("audience,change,id,sync_id\n")?;
        }
        Ok(me)
    }

    fn put(&mut self, text: &str) -> Result<(), Diagnostic> {
        self.bytes += text.len() as u64;
        self.writer
            .write_all(text.as_bytes())
            .map_err(|e| failure(format!("cannot write the delivery file: {}", e.kind())))
    }

    fn write(&mut self, context: &Context, changes: &[Change]) -> Result<u64, Diagnostic> {
        let before = self.bytes;
        for change in changes {
            let line = if self.csv {
                format!(
                    "{},{},{},{}\n",
                    csv_field(&context.audience),
                    word(change),
                    csv_field(&change.id),
                    context.sync.map_or_else(String::new, |s| s.to_string())
                )
            } else {
                format!(
                    "{}\n",
                    json!({"audience": context.audience, "change": word(change), "id": change.id, "sync_id": context.sync})
                )
            };
            self.put(&line)?;
        }
        Ok(self.bytes - before)
    }

    fn close(mut self) -> Result<PathBuf, Diagnostic> {
        self.writer
            .flush()
            .and_then(|()| self.writer.get_ref().sync_all())
            .map_err(|e| failure(format!("cannot write the delivery file: {}", e.kind())))?;
        Ok(self.temporary)
    }
}

fn csv_field(text: &str) -> String {
    // A leading =, +, - or @ would be read as a formula by a spreadsheet.
    let guarded = if text.starts_with(['=', '+', '-', '@']) {
        format!("'{text}")
    } else {
        text.to_owned()
    };
    if guarded.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", guarded.replace('"', "\"\""))
    } else {
        guarded
    }
}

fn file_name(context: &Context, csv: bool) -> String {
    let ext = if csv { "csv" } else { "ndjson" };
    match context.sync {
        Some(sync) => format!("{}-{sync}.{ext}", context.audience),
        None => format!("{}-erasure-{}.{ext}", context.audience, context.delivery),
    }
}

struct FileOutput {
    local: LocalWriter,
    target: PathBuf,
    shown: String,
    context: Context,
}

impl FileOutput {
    fn open(config: &Value, context: Context) -> Result<Self, Diagnostic> {
        let root = std::env::var("CDP_AUDIENCE_FILE_ROOT")
            .ok()
            .filter(|r| !r.is_empty())
            .ok_or_else(|| {
                failure("file destinations are off: set CDP_AUDIENCE_FILE_ROOT to the folder deliveries may write under")
            })?;
        std::fs::create_dir_all(&root).map_err(|e| {
            failure(format!(
                "cannot create CDP_AUDIENCE_FILE_ROOT: {}",
                e.kind()
            ))
        })?;
        let root = std::fs::canonicalize(&root)
            .map_err(|_| failure("CDP_AUDIENCE_FILE_ROOT is not a folder that exists"))?;
        let directory = config["directory"].as_str().unwrap_or_default();
        let dir = root.join(directory);
        std::fs::create_dir_all(&dir)
            .map_err(|e| failure(format!("cannot create the delivery folder: {}", e.kind())))?;
        let dir = std::fs::canonicalize(&dir)
            .map_err(|_| failure("the delivery folder cannot be resolved"))?;
        if !dir.starts_with(&root) {
            return Err(failure("the delivery folder leaves CDP_AUDIENCE_FILE_ROOT"));
        }
        let csv = config["format"].as_str() == Some("csv");
        let name = file_name(&context, csv);
        let local = LocalWriter::create(dir.join(format!(".{name}.part")), csv)?;
        Ok(Self {
            local,
            target: dir.join(&name),
            shown: format!("{directory}/{name}"),
            context,
        })
    }
}

impl Output for FileOutput {
    fn send(&mut self, _: u32, changes: &[Change]) -> Result<u64, Diagnostic> {
        self.local.write(&self.context, changes)
    }

    fn finish(self: Box<Self>) -> Result<String, Diagnostic> {
        let Self {
            local,
            target,
            shown,
            ..
        } = *self;
        let temporary = local.close()?;
        std::fs::rename(&temporary, &target).map_err(|e| {
            failure(format!(
                "cannot put the delivery file in place: {}",
                e.kind()
            ))
        })?;
        Ok(shown)
    }
}

struct SftpOutput {
    local: LocalWriter,
    connection: connectors::sftp_io::Connection,
    remote: String,
    context: Context,
}

impl SftpOutput {
    fn open(config: &Value, context: Context) -> Result<Self, Diagnostic> {
        let url = config["url"].as_str().unwrap_or_default().to_owned();
        let connection = connectors::sftp_io::connect(&url, config)?;
        let csv = config["format"].as_str() == Some("csv");
        let directory = config["directory"].as_str().unwrap_or("/").to_owned();
        connection.mkdir_all(&directory);
        let name = file_name(&context, csv);
        let remote = format!("{}/{name}", directory.trim_end_matches('/'));
        let temporary = std::env::temp_dir().join(format!(
            "cdp-audience-{}-{}.part",
            std::process::id(),
            context.delivery
        ));
        Ok(Self {
            local: LocalWriter::create(temporary, csv)?,
            connection,
            remote,
            context,
        })
    }
}

impl Output for SftpOutput {
    fn send(&mut self, _: u32, changes: &[Change]) -> Result<u64, Diagnostic> {
        self.local.write(&self.context, changes)
    }

    fn finish(self: Box<Self>) -> Result<String, Diagnostic> {
        let Self {
            local,
            connection,
            remote,
            ..
        } = *self;
        let temporary = local.close()?;
        let sent = connection.put_file(&remote, &temporary);
        let _ = std::fs::remove_file(&temporary);
        sent?;
        Ok(remote)
    }
}

fn quoted(name: &str) -> String {
    format!("\"{name}\"")
}

struct PgOutput {
    client: postgres::Client,
    table: String,
    id: String,
    audience_column: Option<String>,
    audience: String,
    shown: String,
}

impl PgOutput {
    fn open(config: &Value, context: &Context) -> Result<Self, Diagnostic> {
        let url = config["url"].as_str().unwrap_or_default();
        let (client, _) = connectors::pg::connect(url, config)?;
        let table = config["table"].as_str().unwrap_or_default();
        Ok(Self {
            client,
            table: table.split('.').map(quoted).collect::<Vec<_>>().join("."),
            id: quoted(config["id_column"].as_str().unwrap_or("profile_id")),
            audience_column: config["audience_column"].as_str().map(quoted),
            audience: context.audience.clone(),
            shown: table.to_owned(),
        })
    }
}

impl Output for PgOutput {
    fn send(&mut self, _: u32, changes: &[Change]) -> Result<u64, Diagnostic> {
        let adds: Vec<&str> = changes
            .iter()
            .filter(|c| c.add)
            .map(|c| c.id.as_str())
            .collect();
        let removes: Vec<&str> = changes
            .iter()
            .filter(|c| !c.add)
            .map(|c| c.id.as_str())
            .collect();
        let (t, id) = (&self.table, &self.id);
        let db = |e: postgres::Error| {
            failure(platform_core::redact(&format!(
                "the destination table refused the change: {e}"
            )))
        };
        let mut tx = self.client.transaction().map_err(db)?;
        let mut touched = 0;
        // Adding what is absent and removing what is present are both safe to repeat.
        if !adds.is_empty() {
            touched += match &self.audience_column {
                Some(column) => tx.execute(
                    &format!("INSERT INTO {t} ({id}, {column}) SELECT x, $2 FROM unnest($1::text[]) x WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE {id} = x AND {column} = $2)"),
                    &[&adds, &self.audience],
                ),
                None => tx.execute(
                    &format!("INSERT INTO {t} ({id}) SELECT x FROM unnest($1::text[]) x WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE {id} = x)"),
                    &[&adds],
                ),
            }
            .map_err(db)?;
        }
        if !removes.is_empty() {
            touched += match &self.audience_column {
                Some(column) => tx.execute(
                    &format!("DELETE FROM {t} WHERE {id} = ANY($1) AND {column} = $2"),
                    &[&removes, &self.audience],
                ),
                None => tx.execute(
                    &format!("DELETE FROM {t} WHERE {id} = ANY($1)"),
                    &[&removes],
                ),
            }
            .map_err(db)?;
        }
        tx.commit().map_err(db)?;
        Ok(touched)
    }

    fn finish(self: Box<Self>) -> Result<String, Diagnostic> {
        Ok(self.shown)
    }
}

/// The same change as for `PostgreSQL`, through `MySQL` prepared statements: add what is absent,
/// remove what is present, all in one transaction, so a repeat changes nothing.
struct MysqlOutput {
    conn: mysql::Conn,
    table: String,
    id: String,
    audience_column: Option<String>,
    audience: String,
    shown: String,
}

fn backticked(name: &str) -> String {
    format!("`{name}`")
}

impl MysqlOutput {
    fn open(config: &Value, context: &Context) -> Result<Self, Diagnostic> {
        let url = config["url"].as_str().unwrap_or_default();
        let conn = connectors::mysql_io::connect(url, config)?;
        let table = config["table"].as_str().unwrap_or_default();
        Ok(Self {
            conn,
            table: table
                .split('.')
                .map(backticked)
                .collect::<Vec<_>>()
                .join("."),
            id: backticked(config["id_column"].as_str().unwrap_or("profile_id")),
            audience_column: config["audience_column"].as_str().map(backticked),
            audience: context.audience.clone(),
            shown: table.to_owned(),
        })
    }
}

impl Output for MysqlOutput {
    fn send(&mut self, _: u32, changes: &[Change]) -> Result<u64, Diagnostic> {
        use mysql::prelude::Queryable;
        let db = |e: mysql::Error| {
            failure(platform_core::redact(&format!(
                "the destination table refused the change: {e}"
            )))
        };
        let (t, id) = (&self.table, &self.id);
        let mut tx = self
            .conn
            .start_transaction(mysql::TxOpts::default())
            .map_err(db)?;
        let mut touched = 0;
        for change in changes {
            let statement = match (&self.audience_column, change.add) {
                (Some(column), true) => format!(
                    "INSERT INTO {t} ({id}, {column}) SELECT ?, ? FROM DUAL WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE {id} = ? AND {column} = ?)"
                ),
                (None, true) => format!(
                    "INSERT INTO {t} ({id}) SELECT ? FROM DUAL WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE {id} = ?)"
                ),
                (Some(column), false) => {
                    format!("DELETE FROM {t} WHERE {id} = ? AND {column} = ?")
                }
                (None, false) => format!("DELETE FROM {t} WHERE {id} = ?"),
            };
            let params: Vec<&str> = match (self.audience_column.is_some(), change.add) {
                (true, true) => vec![&change.id, &self.audience, &change.id, &self.audience],
                (false, true) => vec![&change.id, &change.id],
                (true, false) => vec![&change.id, &self.audience],
                (false, false) => vec![&change.id],
            };
            tx.exec_drop(statement, params).map_err(db)?;
            touched += tx.affected_rows();
        }
        tx.commit().map_err(db)?;
        Ok(touched)
    }

    fn finish(self: Box<Self>) -> Result<String, Diagnostic> {
        Ok(self.shown)
    }
}

/// SQL Server takes no parameters on the connection used here, so values are written as
/// Unicode literals with every quote doubled; the table and column names were checked as plain
/// identifiers when the destination was saved and are bracket-quoted.
struct SqlServerOutput {
    connection: connectors::sqlserver_io::Connection,
    table: String,
    id: String,
    audience_column: Option<String>,
    audience: String,
    shown: String,
}

fn literal(text: &str) -> String {
    format!("N'{}'", text.replace('\'', "''"))
}

impl SqlServerOutput {
    fn open(config: &Value, context: &Context) -> Result<Self, Diagnostic> {
        use connectors::sqlserver_io::quote;
        let url = config["url"].as_str().unwrap_or_default();
        let connection = connectors::sqlserver_io::connect(url, config)?;
        let table = config["table"].as_str().unwrap_or_default();
        Ok(Self {
            connection,
            table: table.split('.').map(quote).collect::<Vec<_>>().join("."),
            id: quote(config["id_column"].as_str().unwrap_or("profile_id")),
            audience_column: config["audience_column"].as_str().map(quote),
            audience: context.audience.clone(),
            shown: table.to_owned(),
        })
    }
}

impl Output for SqlServerOutput {
    fn send(&mut self, _: u32, changes: &[Change]) -> Result<u64, Diagnostic> {
        let (t, id) = (&self.table, &self.id);
        let audience = literal(&self.audience);
        let mut sql = String::from("SET XACT_ABORT ON; BEGIN TRANSACTION; ");
        for change in changes {
            let who = literal(&change.id);
            let statement = match (&self.audience_column, change.add) {
                (Some(column), true) => format!(
                    "INSERT INTO {t} ({id}, {column}) SELECT {who}, {audience} WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE {id} = {who} AND {column} = {audience}); "
                ),
                (None, true) => format!(
                    "INSERT INTO {t} ({id}) SELECT {who} WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE {id} = {who}); "
                ),
                (Some(column), false) => {
                    format!("DELETE FROM {t} WHERE {id} = {who} AND {column} = {audience}; ")
                }
                (None, false) => format!("DELETE FROM {t} WHERE {id} = {who}; "),
            };
            sql.push_str(&statement);
        }
        sql.push_str("COMMIT TRANSACTION;");
        self.connection.execute(&sql).map_err(|e| {
            failure(platform_core::redact(&format!(
                "the destination table refused the change: {}",
                e.message
            )))
        })
    }

    fn finish(self: Box<Self>) -> Result<String, Diagnostic> {
        Ok(self.shown)
    }
}

struct RestOutput {
    agent: ureq::Agent,
    url: String,
    headers: Vec<(String, String)>,
    /// The shape of one change, when the destination sets one (E28-6).
    item_template: Option<Value>,
    /// The key the body is signed with, when the destination sets one.
    signing_key: Option<String>,
    context: Context,
}

/// Puts the values in place of the `{{name}}` placeholders in the text values of a template.
/// Only text values are touched, so the result keeps the template's shape whatever the values
/// hold.
fn fill_template(template: &Value, values: &[(&str, String)]) -> Value {
    match template {
        Value::String(text) => {
            let mut out = text.clone();
            for (name, value) in values {
                for form in [format!("{{{{{name}}}}}"), format!("{{{{ {name} }}}}")] {
                    out = out.replace(&form, value);
                }
            }
            Value::String(out)
        }
        Value::Array(items) => {
            Value::Array(items.iter().map(|i| fill_template(i, values)).collect())
        }
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), fill_template(v, values)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The signature of a body at a time: HMAC-SHA256 over `time.body`, in hex.
fn sign_body(key: &str, time: i64, body: &str) -> String {
    use hmac::{Hmac, KeyInit, Mac};
    use std::fmt::Write;
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(key.as_bytes()).expect("any key length");
    mac.update(format!("{time}.{body}").as_bytes());
    let mut hex = String::new();
    for b in mac.finalize().into_bytes() {
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

impl RestOutput {
    fn open(config: &Value, context: Context) -> Result<Self, Diagnostic> {
        let url = config["url"].as_str().unwrap_or_default().to_owned();
        if !(url.starts_with("https://") || url.starts_with("http://")) {
            return Err(failure(
                "the REST address must start with https:// or http://",
            ));
        }
        let headers = config["headers"]
            .as_object()
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_owned())))
                    .collect()
            })
            .unwrap_or_default();
        Ok(Self {
            agent: connectors::http::builder()
                .timeout(Duration::from_secs(30))
                .redirects(0)
                .build(),
            url,
            headers,
            item_template: config
                .get("item_template")
                .filter(|t| t.is_object())
                .cloned(),
            signing_key: config["signing_secret"].as_str().map(str::to_owned),
            context,
        })
    }
}

impl Output for RestOutput {
    fn send(&mut self, batch: u32, changes: &[Change]) -> Result<u64, Diagnostic> {
        let item = |c: &Change| match &self.item_template {
            Some(t) => fill_template(
                t,
                &[
                    ("id", c.id.clone()),
                    ("change", word(c).to_owned()),
                    ("audience", self.context.audience.clone()),
                    (
                        "sync_id",
                        self.context
                            .sync
                            .map_or_else(String::new, |n| n.to_string()),
                    ),
                    ("delivery_id", self.context.delivery.to_string()),
                    ("batch", batch.to_string()),
                ],
            ),
            None => json!({"id": c.id, "change": word(c)}),
        };
        let body = json!({
            "audience": self.context.audience,
            "sync_id": self.context.sync,
            "delivery_id": self.context.delivery,
            "batch": batch,
            "changes": changes.iter().map(item).collect::<Vec<_>>(),
        })
        .to_string();
        let mut request = self
            .agent
            .post(&self.url)
            .set("Content-Type", "application/json")
            .set(
                "Idempotency-Key",
                &format!("cdp-audience-{}-{batch}", self.context.delivery),
            );
        for (name, value) in &self.headers {
            request = request.set(name, value);
        }
        if let Some(key) = &self.signing_key {
            let time = chrono::Utc::now().timestamp();
            request = request.set("X-CDP-Timestamp", &time.to_string()).set(
                "X-CDP-Signature",
                &format!("sha256={}", sign_body(key, time, &body)),
            );
        }
        request.send_string(&body).map_err(|e| match e {
            ureq::Error::Status(code, response) => {
                let error = failure(format!("the endpoint answered {code}"));
                // A throttled or busy endpoint may say how long to wait; the delivery honours it.
                let wait = (code == 429 || code == 503)
                    .then(|| {
                        response
                            .header("Retry-After")
                            .and_then(|v| retry_after_seconds(v, chrono::Utc::now()))
                    })
                    .flatten();
                match wait {
                    Some(seconds) => error.with_remediation(format!("{RETRY_AFTER_HINT}{seconds}")),
                    None => error,
                }
            }
            ureq::Error::Transport(t) => failure(format!(
                "the endpoint could not be reached ({:?})",
                t.kind()
            )),
        })?;
        Ok(body.len() as u64)
    }

    fn finish(self: Box<Self>) -> Result<String, Diagnostic> {
        Ok("REST endpoint".to_owned())
    }
}

#[cfg(feature = "kafka")]
struct KafkaOutput {
    sink: connectors::kafka_io::KafkaSink,
    context: Context,
    topic: String,
}

#[cfg(feature = "kafka")]
impl KafkaOutput {
    fn open(config: &Value, context: Context) -> Result<Self, Diagnostic> {
        let mut settings = config.clone();
        if let Some(object) = settings.as_object_mut() {
            object.remove("kind");
            object.remove("max_attempts");
            object.remove("batch_size");
            object.insert("key".into(), json!("id"));
        }
        Ok(Self {
            sink: connectors::kafka_io::KafkaSink::new(&settings)?,
            topic: config["topic"].as_str().unwrap_or_default().to_owned(),
            context,
        })
    }
}

#[cfg(feature = "kafka")]
impl Output for KafkaOutput {
    fn send(&mut self, _: u32, changes: &[Change]) -> Result<u64, Diagnostic> {
        let rows: Vec<Row> = changes
            .iter()
            .map(|c| {
                [
                    ("audience".to_owned(), json!(self.context.audience)),
                    ("change".to_owned(), json!(word(c))),
                    ("id".to_owned(), json!(c.id)),
                    ("sync_id".to_owned(), json!(self.context.sync)),
                    ("delivery_id".to_owned(), json!(self.context.delivery)),
                    ("at".to_owned(), json!(self.context.at)),
                ]
                .into_iter()
                .collect()
            })
            .collect();
        let bytes = rows.iter().map(|r| json!(r).to_string().len() as u64).sum();
        self.sink.write(&data_batch::rows::rows_to_batch(&rows)?)?;
        Ok(bytes)
    }

    fn finish(self: Box<Self>) -> Result<String, Diagnostic> {
        let Self { sink, topic, .. } = *self;
        sink.commit()?;
        Ok(topic)
    }
}

fn open(delivery: &Delivery, secrets: &PlatformSecrets) -> Result<Box<dyn Output>, Diagnostic> {
    crate::secret_scope::check(
        &delivery.workspace,
        &delivery.destination.to_string(),
        &std::collections::BTreeMap::new(),
    )?;
    let _client = connectors::secrets::client_scope(Some(&delivery.workspace));
    let config = resolve(&delivery.destination, secrets)?;
    let context = Context {
        audience: delivery.audience.clone(),
        delivery: delivery.id,
        sync: delivery.sync_id,
        at: chrono::Utc::now().to_rfc3339(),
    };
    Ok(match config["kind"].as_str().unwrap_or_default() {
        "file" => Box::new(FileOutput::open(&config, context)?),
        "sftp" => Box::new(SftpOutput::open(&config, context)?),
        "postgresql" => Box::new(PgOutput::open(&config, &context)?),
        "mysql" => Box::new(MysqlOutput::open(&config, &context)?),
        "sqlserver" => Box::new(SqlServerOutput::open(&config, &context)?),
        "snowflake" => Box::new(warehouse::WarehouseOutput::open(
            warehouse::Kind::Snowflake,
            &config,
            &context,
        )?),
        "databricks" => Box::new(warehouse::WarehouseOutput::open(
            warehouse::Kind::Databricks,
            &config,
            &context,
        )?),
        "bigquery" => Box::new(warehouse::WarehouseOutput::open(
            warehouse::Kind::BigQuery,
            &config,
            &context,
        )?),
        "rest" => Box::new(RestOutput::open(&config, context)?),
        #[cfg(feature = "kafka")]
        "kafka" => Box::new(KafkaOutput::open(&config, context)?),
        #[cfg(not(feature = "kafka"))]
        "kafka" => {
            return Err(failure(
                "this build has no Kafka support; build pipeline-cli with --features kafka (the container image has it)",
            ));
        }
        other => {
            return Err(failure(format!(
                "destination kind '{other}' cannot be delivered to"
            )));
        }
    })
}

fn batch_size(destination: &Value) -> i64 {
    let default = if destination["kind"] == "rest" {
        500
    } else {
        1000
    };
    destination["batch_size"].as_i64().unwrap_or(default)
}

/// Sends everything a delivery has to send.
fn send_all(
    control: &mut Control,
    delivery: &Delivery,
    secrets: &PlatformSecrets,
) -> Result<Sent, Diagnostic> {
    let size = batch_size(&delivery.destination);
    // A destination can limit how fast batches are sent (E28-7): the gap is kept between starts.
    let gap = delivery.destination["max_batches_per_minute"]
        .as_u64()
        .filter(|n| *n > 0)
        .map(|n| Duration::from_millis(60_000 / n.min(6000)));
    let mut last_batch: Option<Instant> = None;
    let mut output: Option<Box<dyn Output>> = None;
    let mut sent = Sent::default();
    let mut hasher = Sha256::new();
    let mut after: Option<String> = None;
    loop {
        let page = control.delivery_page(delivery, after.as_deref(), size)?;
        sent.withheld += page.withheld;
        sent.suppressed += page.suppressed;
        if !page.changes.is_empty() {
            if output.is_none() {
                output = Some(open(delivery, secrets)?);
            }
            if let (Some(gap), Some(at)) = (gap, last_batch) {
                std::thread::sleep(gap.saturating_sub(at.elapsed()));
            }
            last_batch = Some(Instant::now());
            if let Some(out) = output.as_mut() {
                sent.batches += 1;
                sent.bytes += out.send(sent.batches, &page.changes)?;
            }
            for change in &page.changes {
                Sent::line(&mut hasher, change);
                if change.add {
                    sent.adds += 1;
                } else {
                    sent.removes += 1;
                }
            }
        }
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    sent.target = match output {
        Some(out) => out.finish()?,
        None => "nothing to send".to_owned(),
    };
    sent.checksum = hasher.finalize().iter().fold(String::new(), |mut hex, b| {
        use std::fmt::Write as _;
        let _ = write!(hex, "{b:02x}");
        hex
    });
    Ok(sent)
}

/// Sends one claimed delivery and records how it went; returns the error text on failure.
pub fn run_one(
    control: &mut Control,
    delivery: &Delivery,
    secrets: &PlatformSecrets,
) -> Result<Sent, String> {
    match send_all(control, delivery, secrets) {
        Ok(sent) => {
            control
                .finish_delivery(delivery, &sent)
                .map_err(|e| e.message)?;
            Ok(sent)
        }
        Err(error) => {
            let wait = error
                .remediation
                .as_deref()
                .and_then(|r| r.strip_prefix(RETRY_AFTER_HINT))
                .and_then(|n| n.parse::<i64>().ok());
            let state = control
                .fail_delivery_after(delivery, &error.message, wait)
                .unwrap_or_else(|_| "unknown".into());
            Err(format!("{} (now {state})", error.message))
        }
    }
}

/// One pass over the deliveries that are due; at most 50, so a large backlog cannot starve the
/// rest of the scheduler.
pub fn deliver_all(control: &mut Control, secrets: &PlatformSecrets) {
    for _ in 0..50 {
        let delivery = match control.claim_delivery() {
            Ok(Some(d)) => d,
            Ok(None) => return,
            Err(error) => {
                eprintln!("warning: could not take an audience delivery: {error}");
                return;
            }
        };
        let name = format!("{}/{}", delivery.workspace, delivery.audience);
        match run_one(control, &delivery, secrets) {
            Ok(sent) => eprintln!(
                "audience delivery {name}: {} added, {} removed, {} withheld, to {}",
                sent.adds, sent.removes, sent.withheld, sent.target
            ),
            Err(reason) => eprintln!("warning: audience delivery {name} failed: {reason}"),
        }
    }
}

/// Runs one sync's delivery now; returns the delivery as the API shows it.
///
/// # Errors
/// The reason there is nothing to run, or a database diagnostic. A failed send is in the
/// delivery's `status` and `last_error`, not an error here.
pub fn deliver_now(
    control: &mut Control,
    workspace: &str,
    audience: &str,
    sync_id: i64,
    secrets: &PlatformSecrets,
) -> Result<Value, Diagnostic> {
    let delivery = control.claim_delivery_of(workspace, audience, sync_id)?;
    let _ = run_one(control, &delivery, secrets);
    control
        .sync_delivery(workspace, audience, sync_id)?
        .ok_or_else(|| failure("the delivery disappeared"))
}

fn expected_target(facts: &Value) -> String {
    let destination = &facts["destination"];
    let audience = facts["audience"].as_str().unwrap_or_default();
    let sync = facts["sync_id"].as_i64().unwrap_or_default();
    let ext = if destination["format"] == "csv" {
        "csv"
    } else {
        "ndjson"
    };
    match destination["kind"].as_str().unwrap_or_default() {
        "file" | "sftp" => format!(
            "{}/{audience}-{sync}.{ext}",
            destination["directory"]
                .as_str()
                .unwrap_or("")
                .trim_end_matches('/')
        ),
        "postgresql" | "mysql" | "sqlserver" | "snowflake" | "databricks" | "bigquery" => {
            destination["table"].as_str().unwrap_or_default().to_owned()
        }
        "kafka" => destination["topic"].as_str().unwrap_or_default().to_owned(),
        "rest" => "REST endpoint".to_owned(),
        _ => "read through the API".to_owned(),
    }
}

/// The plan of a sync: what was decided, what will be sent where, and why sending it again is
/// safe. It reads the same facts the evidence does, so it can be shown before the delivery runs.
#[must_use]
pub fn plan(facts: &Value) -> Value {
    let destination = &facts["destination"];
    let kind = destination["kind"].as_str().unwrap_or("pull");
    let n = |key: &str| facts[key].as_i64().unwrap_or(0);
    let changes = n("added") + n("removed");
    let size = batch_size(destination).max(1);
    let safe = match kind {
        "file" | "sftp" => {
            "the file is written under a temporary name and renamed into place; a repeat replaces it"
        }
        "postgresql" | "mysql" | "sqlserver" | "snowflake" | "databricks" | "bigquery" => {
            "additions insert only rows that are absent and removals delete; a repeat changes nothing"
        }
        "kafka" => {
            "each message carries sync_id and delivery_id with the member id as its key; a reader can drop a repeat"
        }
        "rest" => {
            "each batch carries an Idempotency-Key made from the delivery and the batch; a repeat is the same request"
        }
        _ => "the destination reads the changes through the API and reports back how many it holds",
    };
    json!({
        "audience": facts["audience"],
        "sync_id": facts["sync_id"],
        "version": facts["version"],
        "segment": facts["segment"],
        "purpose": facts["purpose"],
        "destination": destination,
        "steps": [
            {"step": "evaluate", "detail": format!("segment {} was evaluated at {}: {} members", facts["segment"].as_str().unwrap_or(""), facts["segment_evaluated_at"].as_str().unwrap_or("?"), n("in_segment"))},
            {"step": "consent", "detail": format!("only customers who granted {} stay: {} eligible, {} left out", facts["purpose"].as_str().unwrap_or(""), n("eligible"), n("excluded_no_consent"))},
            {"step": "difference", "detail": format!("{} to add and {} to remove against the {} the destination holds", n("added"), n("removed"), n("held"))},
            {"step": "send", "detail": format!("{} change(s) in {} batch(es) of {} to {} ({})", changes, (changes + size - 1) / size, size, kind, expected_target(facts))},
            {"step": "recheck", "detail": "when sending, an addition needs the person to be a member and to still have granted the purpose, and a removal is held back for a person who is a member again"},
        ],
        "repeat_safety": safe,
        "expected": {"adds": n("added"), "removes": n("removed"), "batches": (changes + size - 1) / size, "target": expected_target(facts)},
        "delivery_status": facts["delivery"]["status"],
    })
}

/// The lineage of a sync as an `OpenLineage` run event: the segment it read, the destination it
/// wrote and what was sent.
#[must_use]
pub fn lineage(facts: &Value) -> Value {
    let namespace = std::env::var("CDP_OPENLINEAGE_NAMESPACE").unwrap_or_else(|_| "cdp".to_owned());
    let audience = facts["audience"].as_str().unwrap_or_default();
    let sync = facts["sync_id"].as_i64().unwrap_or_default();
    let delivery = &facts["delivery"];
    let (event, time) = match delivery["status"].as_str() {
        Some("delivered") => ("COMPLETE", delivery["delivered_at"].clone()),
        Some("failed") => ("FAIL", delivery["next_attempt_at"].clone()),
        Some(_) => ("START", delivery["queued_at"].clone()),
        None => ("COMPLETE", facts["finished_at"].clone()),
    };
    let kind = facts["destination"]["kind"].as_str().unwrap_or("pull");
    let target = delivery["evidence"]["target"]
        .as_str()
        .map_or_else(|| expected_target(facts), str::to_owned);
    let mut output = json!({
        "namespace": format!("{namespace}.destination.{kind}"),
        "name": target,
    });
    if delivery["status"] == "delivered" {
        output["outputFacets"] = json!({"outputStatistics": {
            "rowCount": delivery["adds_sent"].as_i64().unwrap_or(0) + delivery["removes_sent"].as_i64().unwrap_or(0),
            "size": delivery["bytes"],
        }});
    }
    json!({
        "eventType": event,
        "eventTime": time,
        "producer": "https://github.com/NgenSaaS/cdp_v9",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
        "run": {
            "runId": crate::openlineage::run_uuid(&format!("audience:{audience}:{sync}")),
            "facets": {"audienceSync": {
                "syncId": sync, "version": facts["version"], "purpose": facts["purpose"],
                "inSegment": facts["in_segment"], "eligible": facts["eligible"],
                "excludedNoConsent": facts["excluded_no_consent"],
                "added": facts["added"], "removed": facts["removed"],
                "checksumSha256": delivery["checksum"],
            }},
        },
        "job": {"namespace": namespace, "name": format!("audience.{audience}")},
        "inputs": [{"namespace": namespace, "name": format!("segment.{}", facts["segment"].as_str().unwrap_or(""))}],
        "outputs": [output],
    })
}

/// Where a file delivery would land, for tests and tooling.
#[must_use]
pub fn delivery_file(
    root: &Path,
    directory: &str,
    audience: &str,
    sync: i64,
    csv: bool,
) -> PathBuf {
    root.join(directory).join(format!(
        "{audience}-{sync}.{}",
        if csv { "csv" } else { "ndjson" }
    ))
}

#[cfg(test)]
mod tests {
    use super::retry_after_seconds;
    use chrono::TimeZone;

    #[test]
    fn retry_after_is_seconds_or_a_date_and_nothing_else() {
        let now = chrono::Utc
            .with_ymd_and_hms(2026, 12, 22, 12, 0, 0)
            .unwrap();
        assert_eq!(retry_after_seconds("120", now), Some(120));
        assert_eq!(retry_after_seconds(" 0 ", now), Some(0));
        assert_eq!(retry_after_seconds("-5", now), None);
        assert_eq!(
            retry_after_seconds("Tue, 22 Dec 2026 12:05:00 GMT", now),
            Some(300)
        );
        assert_eq!(
            retry_after_seconds("Tue, 22 Dec 2026 11:00:00 GMT", now),
            Some(0),
            "a date in the past is no wait"
        );
        assert_eq!(retry_after_seconds("soon", now), None);
        assert_eq!(retry_after_seconds("", now), None);
    }
}
