//! Pushing an audience to a destination (E26-3).
//!
//! A sync works out who to add and who to remove (see `audiences`). When the audience's
//! destination is a push destination, that sync queues a delivery: the changes are sent to a
//! file, an SFTP server, a `PostgreSQL`, `MySQL` or SQL Server table, a Kafka topic or a REST endpoint by the scheduler
//! process, with retries and a growing wait between them. What is sent is checked again at the
//! moment of sending: someone who withdrew consent since the sync is not added, and someone who
//! is a member again is not removed. The evidence of a delivery is counts, a checksum, the
//! attempts and where the data went; it never holds a customer id.
//!
//! Erasing a customer who is in a push audience queues a delivery that removes them from the
//! destination. The erased id is kept in `audience_removals` only until that is done.
use crate::audiences::bad;
use crate::customers::valid_workspace;
use crate::sources::valid_name;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// The kinds of push destination.
pub const PUSH_KINDS: [&str; 10] = [
    "file",
    "sftp",
    "postgresql",
    "mysql",
    "sqlserver",
    "snowflake",
    "databricks",
    "bigquery",
    "kafka",
    "rest",
];
const MAX_PAGE: i64 = 5000;

/// The names a REST item template may use between `{{` and `}}`.
pub const TEMPLATE_NAMES: [&str; 6] = [
    "id",
    "change",
    "audience",
    "sync_id",
    "delivery_id",
    "batch",
];

/// Checks the template of one change (E28-6): JSON whose text values may hold `{{name}}`
/// placeholders. Values are substituted as text inside the values, so the result is always valid
/// JSON and a customer id can never alter the shape of the body.
fn check_template(template: &Value) -> Result<(), Diagnostic> {
    fn walk(v: &Value, depth: usize) -> Result<(), Diagnostic> {
        if depth > 6 {
            return Err(bad("destination.item_template: nested at most 6 deep"));
        }
        match v {
            Value::String(text) => {
                let mut rest = text.as_str();
                while let Some(at) = rest.find("{{") {
                    let after = &rest[at + 2..];
                    let end = after
                        .find("}}")
                        .ok_or_else(|| bad("destination.item_template: an unclosed {{"))?;
                    let name = after[..end].trim();
                    if !TEMPLATE_NAMES.contains(&name) {
                        return Err(bad(format!(
                            "destination.item_template: {{{{{name}}}}} is not one of {}",
                            TEMPLATE_NAMES.join(", ")
                        )));
                    }
                    rest = &after[end + 2..];
                }
                Ok(())
            }
            Value::Array(items) => items.iter().try_for_each(|i| walk(i, depth + 1)),
            Value::Object(map) => map.values().try_for_each(|i| walk(i, depth + 1)),
            _ => Ok(()),
        }
    }
    if !template.is_object() || template.to_string().len() > 4096 {
        return Err(bad(
            "destination.item_template: a JSON object of at most 4 KB",
        ));
    }
    walk(template, 0)
}

fn valid_identifier(text: &str) -> bool {
    let mut chars = text.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && text.len() <= 63
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn valid_directory(text: &str, absolute_ok: bool) -> bool {
    !text.is_empty()
        && text.len() <= 200
        && (absolute_ok || !text.starts_with('/'))
        && !text.split('/').any(|part| part == "..")
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'/'))
}

/// Checks and normalises a push destination.
///
/// # Errors
/// `PLAT-QRY-001` for an unknown setting, a missing one, or a connection setting that is not a
/// `secret://` reference.
#[allow(clippy::too_many_lines)] // one rule per kind, read top to bottom
pub fn clean_push_destination(destination: &Value) -> Result<Value, Diagnostic> {
    let object = destination
        .as_object()
        .ok_or_else(|| bad("destination: expected an object"))?;
    let kind = object.get("kind").and_then(Value::as_str).unwrap_or("");
    let allowed: &[&str] = match kind {
        "file" => &[
            "kind",
            "directory",
            "format",
            "max_attempts",
            "retry_base_seconds",
            "retry_max_seconds",
            "max_batches_per_minute",
            "suppress_segments",
            "frequency_cap",
            "sync_after_segment",
            "batch_size",
        ],
        "sftp" => &[
            "kind",
            "url",
            "directory",
            "format",
            "host_key",
            "max_attempts",
            "retry_base_seconds",
            "retry_max_seconds",
            "max_batches_per_minute",
            "suppress_segments",
            "frequency_cap",
            "sync_after_segment",
            "batch_size",
        ],
        "postgresql" | "mysql" | "sqlserver" => &[
            "kind",
            "url",
            "table",
            "id_column",
            "audience_column",
            "max_attempts",
            "retry_base_seconds",
            "retry_max_seconds",
            "max_batches_per_minute",
            "suppress_segments",
            "frequency_cap",
            "sync_after_segment",
            "batch_size",
        ],
        "kafka" => &[
            "kind",
            "url",
            "topic",
            "partition",
            "create_topic",
            "tls",
            "tls_ca_file",
            "sasl",
            "max_attempts",
            "retry_base_seconds",
            "retry_max_seconds",
            "max_batches_per_minute",
            "suppress_segments",
            "frequency_cap",
            "sync_after_segment",
            "batch_size",
        ],
        "snowflake" => &[
            "kind",
            "url",
            "token",
            "table",
            "id_column",
            "audience_column",
            "warehouse",
            "role",
            "token_type",
            "max_attempts",
            "retry_base_seconds",
            "retry_max_seconds",
            "max_batches_per_minute",
            "suppress_segments",
            "frequency_cap",
            "sync_after_segment",
            "batch_size",
        ],
        "databricks" => &[
            "kind",
            "url",
            "token",
            "table",
            "id_column",
            "audience_column",
            "warehouse_id",
            "max_attempts",
            "retry_base_seconds",
            "retry_max_seconds",
            "max_batches_per_minute",
            "suppress_segments",
            "frequency_cap",
            "sync_after_segment",
            "batch_size",
        ],
        "bigquery" => &[
            "kind",
            "url",
            "token",
            "table",
            "id_column",
            "audience_column",
            "location",
            "max_attempts",
            "retry_base_seconds",
            "retry_max_seconds",
            "max_batches_per_minute",
            "suppress_segments",
            "frequency_cap",
            "sync_after_segment",
            "batch_size",
        ],
        "rest" => &[
            "kind",
            "url",
            "headers",
            "item_template",
            "signing_secret",
            "max_attempts",
            "retry_base_seconds",
            "retry_max_seconds",
            "max_batches_per_minute",
            "suppress_segments",
            "frequency_cap",
            "sync_after_segment",
            "batch_size",
        ],
        _ => return Err(bad("destination: needs a kind")),
    };
    if let Some(key) = object.keys().find(|k| !allowed.contains(&k.as_str())) {
        return Err(bad(format!(
            "destination.{key}: not a setting of a {kind} destination"
        )));
    }
    if kind != "file"
        && !object
            .get("url")
            .and_then(Value::as_str)
            .is_some_and(|u| u.starts_with("secret://"))
    {
        return Err(bad(
            "destination.url: a secret:// reference, so the address and its credentials stay out of the audience",
        ));
    }
    if let Some(problem) =
        pipeline_model::validation::validate_config_secrets(destination, "destination")
            .into_iter()
            .next()
    {
        return Err(bad(problem.message));
    }
    let text = |key: &str| object.get(key).and_then(Value::as_str);
    let format = text("format").unwrap_or("ndjson");
    if matches!(kind, "file" | "sftp") && !matches!(format, "ndjson" | "csv") {
        return Err(bad("destination.format: ndjson or csv"));
    }
    match kind {
        "file" | "sftp" => {
            let directory =
                text("directory").ok_or_else(|| bad("destination.directory: required"))?;
            if !valid_directory(directory, kind == "sftp") {
                return Err(bad(
                    "destination.directory: letters, digits, '.', '_', '-' and '/', no '..'; a file destination's is relative to the delivery root",
                ));
            }
        }
        "postgresql" | "mysql" | "sqlserver" => {
            let table = text("table").ok_or_else(|| bad("destination.table: required"))?;
            let parts: Vec<&str> = table.split('.').collect();
            if parts.len() > 2 || !parts.iter().all(|p| valid_identifier(p)) {
                return Err(bad("destination.table: table or schema.table"));
            }
            for key in ["id_column", "audience_column"] {
                if text(key).is_some_and(|c| !valid_identifier(c)) {
                    return Err(bad(format!("destination.{key}: a column name")));
                }
            }
        }
        "snowflake" | "databricks" => {
            // A warehouse is reached over HTTPS with a token; both come from secrets.
            if !object
                .get("token")
                .and_then(Value::as_str)
                .is_some_and(|t| t.starts_with("secret://"))
            {
                return Err(bad("destination.token: a secret:// reference"));
            }
            let table = text("table").ok_or_else(|| bad("destination.table: required"))?;
            let parts: Vec<&str> = table.split('.').collect();
            if parts.len() != 3 || !parts.iter().all(|p| valid_identifier(p)) {
                return Err(bad(
                    "destination.table: database.schema.table (catalog.schema.table for Databricks)",
                ));
            }
            for key in ["id_column", "audience_column", "warehouse", "role"] {
                if text(key).is_some_and(|c| !valid_identifier(c)) {
                    return Err(bad(format!("destination.{key}: a plain name")));
                }
            }
            if kind == "databricks"
                && text("warehouse_id").is_none_or(|w| {
                    w.is_empty() || !w.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
            {
                return Err(bad(
                    "destination.warehouse_id: required, letters, digits and '-'",
                ));
            }
        }
        "bigquery" => {
            // Reached over HTTPS with an OAuth access token; the address and token are secrets.
            if !object
                .get("token")
                .and_then(Value::as_str)
                .is_some_and(|t| t.starts_with("secret://"))
            {
                return Err(bad("destination.token: a secret:// reference"));
            }
            let table = text("table").ok_or_else(|| bad("destination.table: required"))?;
            let parts: Vec<&str> = table.split('.').collect();
            let project_ok = |p: &str| {
                !p.is_empty()
                    && p.len() <= 30
                    && p.bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            };
            if parts.len() != 3
                || !project_ok(parts[0])
                || !parts[1..].iter().all(|p| valid_identifier(p))
            {
                return Err(bad("destination.table: project.dataset.table"));
            }
            for key in ["id_column", "audience_column"] {
                if text(key).is_some_and(|c| !valid_identifier(c)) {
                    return Err(bad(format!("destination.{key}: a plain name")));
                }
            }
            if text("location").is_some_and(|l| {
                l.is_empty() || !l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            }) {
                return Err(bad("destination.location: letters, digits and '-'"));
            }
        }
        "kafka" => {
            if text("topic").is_none_or(str::is_empty) {
                return Err(bad("destination.topic: required"));
            }
        }
        _ => {
            if let Some(secret) = object.get("signing_secret")
                && !secret.as_str().is_some_and(|t| t.starts_with("secret://"))
            {
                return Err(bad("destination.signing_secret: a secret:// reference"));
            }
            if let Some(template) = object.get("item_template") {
                check_template(template)?;
            }
            if let Some(headers) = object.get("headers") {
                let map = headers
                    .as_object()
                    .filter(|m| m.len() <= 16 && m.values().all(Value::is_string))
                    .ok_or_else(|| bad("destination.headers: up to 16 text headers"))?;
                for (name, value) in map {
                    let lower = name.to_ascii_lowercase();
                    let sensitive = ["auth", "token", "key", "secret", "password", "cookie"]
                        .iter()
                        .any(|w| lower.contains(w));
                    let plain = !value.as_str().unwrap_or("").starts_with("secret://");
                    if name.is_empty()
                        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                        || (sensitive && plain)
                    {
                        return Err(bad(format!(
                            "destination.headers.{name}: a header name, and a secret:// reference when it carries a credential"
                        )));
                    }
                }
            }
        }
    }
    for (key, low, high) in [
        ("max_attempts", 1, 10),
        ("batch_size", 1, MAX_PAGE),
        ("retry_base_seconds", 1, 3600),
        ("retry_max_seconds", 1, 86_400),
        ("max_batches_per_minute", 1, 6000),
    ] {
        if let Some(v) = object.get(key)
            && !v.as_i64().is_some_and(|n| (low..=high).contains(&n))
        {
            return Err(bad(format!("destination.{key}: {low} to {high}")));
        }
    }
    if object
        .get("sync_after_segment")
        .is_some_and(|v| !v.is_boolean())
    {
        return Err(bad("destination.sync_after_segment: true or false"));
    }
    if let Some(list) = object.get("suppress_segments") {
        let ok = list.as_array().is_some_and(|a| {
            a.len() <= 5
                && a.iter().all(|n| {
                    n.as_str().is_some_and(|n| {
                        !n.is_empty()
                            && n.len() <= 63
                            && n.bytes().all(|b| {
                                b.is_ascii_lowercase()
                                    || b.is_ascii_digit()
                                    || b == b'-'
                                    || b == b'_'
                            })
                    })
                })
        });
        if !ok {
            return Err(bad("destination.suppress_segments: up to 5 segment names"));
        }
    }
    if let Some(cap) = object.get("frequency_cap") {
        let get = |k: &str| cap.get(k).and_then(Value::as_i64);
        let ok = cap
            .as_object()
            .is_some_and(|m| m.keys().all(|k| k == "max_adds" || k == "per_hours"))
            && get("max_adds").is_some_and(|n| (1..=1000).contains(&n))
            && get("per_hours").is_some_and(|n| (1..=8760).contains(&n));
        if !ok {
            return Err(bad(
                "destination.frequency_cap: {max_adds: 1 to 1000, per_hours: 1 to 8760}",
            ));
        }
    }
    let base = object
        .get("retry_base_seconds")
        .and_then(Value::as_i64)
        .unwrap_or(30);
    let ceiling = object
        .get("retry_max_seconds")
        .and_then(Value::as_i64)
        .unwrap_or(3600);
    if ceiling < base {
        return Err(bad(
            "destination.retry_max_seconds: not less than retry_base_seconds",
        ));
    }
    Ok(destination.clone())
}

/// Seconds a delivery waits before its next attempt (E28-7): the destination's base wait
/// (30 by default) doubling with each attempt, up to its ceiling (an hour by default).
#[must_use]
pub fn retry_delay(destination: &Value, attempts: i32) -> i64 {
    let base = destination["retry_base_seconds"]
        .as_i64()
        .unwrap_or(30)
        .clamp(1, 3600);
    let ceiling = destination["retry_max_seconds"]
        .as_i64()
        .unwrap_or(3600)
        .clamp(base, 86_400);
    let doublings = u32::try_from((attempts - 1).clamp(0, 30)).unwrap_or(0);
    base.saturating_mul(1_i64 << doublings).min(ceiling)
}

/// What a delivery job needs.
#[derive(Clone, Debug)]
pub struct Delivery {
    pub id: i64,
    pub workspace: String,
    pub audience: String,
    pub sync_id: Option<i64>,
    pub reason: String,
    pub destination: Value,
    pub purpose: String,
    pub attempts: i32,
}

/// One change to send.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub id: String,
    pub add: bool,
}

/// One page of what to send.
#[derive(Clone, Debug, Default)]
pub struct Page {
    pub changes: Vec<Change>,
    /// Changes in this page that are not sent any more.
    pub withheld: u64,
    /// Additions held back by the destination's suppression or frequency rules (E28-8).
    pub suppressed: u64,
    /// Where the next page starts, when there is one.
    pub next: Option<String>,
}

/// What a finished delivery sent.
#[derive(Clone, Debug, Default)]
pub struct Sent {
    pub adds: u64,
    pub removes: u64,
    pub withheld: u64,
    pub suppressed: u64,
    pub batches: u32,
    pub bytes: u64,
    /// SHA-256 over `add\t<id>` / `remove\t<id>` lines in the order sent, so the destination's
    /// copy can be checked against what was sent.
    pub checksum: String,
    /// Where it went: a file name, a table, a topic, an endpoint.
    pub target: String,
}

impl Sent {
    /// Adds one change to the checksum input.
    pub fn line(hasher: &mut Sha256, change: &Change) {
        hasher.update(if change.add { "add\t" } else { "remove\t" });
        hasher.update(change.id.as_bytes());
        hasher.update(b"\n");
    }
}

fn at(t: Option<DateTime<Utc>>) -> Option<String> {
    t.map(|t| t.to_rfc3339())
}

const COLUMNS: &str = "id, sync_id, reason, status, attempts, max_attempts, queued_at, next_attempt_at, delivered_at, adds_sent, removes_sent, withheld, batches, bytes, checksum, last_error, evidence, destination, audience";

fn view(r: &postgres::Row) -> Value {
    json!({
        "id": r.get::<_, i64>(0),
        "sync_id": r.get::<_, Option<i64>>(1),
        "reason": r.get::<_, String>(2),
        "status": r.get::<_, String>(3),
        "attempts": r.get::<_, i32>(4),
        "max_attempts": r.get::<_, i32>(5),
        "queued_at": at(r.get(6)),
        "next_attempt_at": at(r.get(7)),
        "delivered_at": at(r.get(8)),
        "adds_sent": r.get::<_, Option<i64>>(9),
        "removes_sent": r.get::<_, Option<i64>>(10),
        "withheld_no_consent": r.get::<_, Option<i64>>(11),
        "batches": r.get::<_, Option<i32>>(12),
        "bytes": r.get::<_, Option<i64>>(13),
        "checksum": r.get::<_, Option<String>>(14),
        "last_error": r.get::<_, Option<String>>(15),
        "evidence": r.get::<_, Value>(16),
        "destination": r.get::<_, Value>(17),
        "audience": r.get::<_, String>(18),
    })
}

fn claimed(r: &postgres::Row) -> Delivery {
    Delivery {
        id: r.get(0),
        workspace: r.get(1),
        audience: r.get(2),
        sync_id: r.get(3),
        reason: r.get(4),
        destination: r.get(5),
        purpose: r.get(6),
        attempts: r.get(7),
    }
}

const CLAIM_RETURNING: &str =
    "id, workspace, audience, sync_id, reason, destination, purpose, attempts";

/// Queues the delivery of a sync inside the sync's transaction when the audience's destination
/// is a push destination. A sync that changed nothing is delivered at once, with nothing sent.
pub(crate) fn queue(
    tx: &mut postgres::Transaction<'_>,
    s: &str,
    workspace: &str,
    audience: &str,
    sync_id: i64,
    purpose: &str,
    nothing: bool,
) -> Result<(), postgres::Error> {
    let destination: Value = tx
        .query_one(
            &format!("SELECT destination FROM {s}.audiences WHERE workspace = $1 AND name = $2"),
            &[&workspace, &audience],
        )?
        .get(0);
    if destination["kind"] == "pull" {
        return Ok(());
    }
    let max_attempts =
        i32::try_from(destination["max_attempts"].as_i64().unwrap_or(5)).unwrap_or(5);
    tx.execute(
        &format!(
            "INSERT INTO {s}.audience_deliveries
               (workspace, audience, sync_id, destination, purpose, status, max_attempts, delivered_at,
                adds_sent, removes_sent, withheld, batches, bytes, evidence)
             VALUES ($1, $2, $3, $4, $5, CASE WHEN $6 THEN 'delivered' ELSE 'queued' END, $7,
                     CASE WHEN $6 THEN now() END,
                     CASE WHEN $6 THEN 0 END, CASE WHEN $6 THEN 0 END, CASE WHEN $6 THEN 0 END,
                     CASE WHEN $6 THEN 0 END, CASE WHEN $6 THEN 0 END,
                     CASE WHEN $6 THEN '{{\"nothing_to_send\": true}}'::jsonb ELSE '{{}}'::jsonb END)"
        ),
        &[&workspace, &audience, &sync_id, &destination, &purpose, &nothing, &max_attempts],
    )
    .map(|_| ())
}

impl Control {
    /// Takes the next delivery that is due, for the scheduler process: queued ones, ones waiting
    /// to be retried, and ones a crashed process left claimed for over 15 minutes.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn claim_delivery(&mut self) -> Result<Option<Delivery>, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(|e| db_error("scheduler scope", &e))?;
        let row = self.client.query_opt(
            &format!(
                "UPDATE {s}.audience_deliveries SET status = 'sending', attempts = attempts + 1, claimed_at = now()
                 WHERE id = (SELECT id FROM {s}.audience_deliveries
                             WHERE (status IN ('queued', 'retrying') AND next_attempt_at <= now())
                                OR (status = 'sending' AND claimed_at < now() - interval '15 minutes')
                             ORDER BY next_attempt_at, id LIMIT 1 FOR UPDATE SKIP LOCKED)
                 RETURNING {CLAIM_RETURNING}"
            ),
            &[],
        );
        let _ = self
            .client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[]);
        Ok(row
            .map_err(|e| db_error("claim delivery", &e))?
            .map(|r| claimed(&r)))
    }

    /// Takes one sync's delivery now, whatever its wait: the one an engineer asks to run. A
    /// failed delivery starts again with its attempts counted from zero.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when there is no such delivery; `PLAT-QRY-001` when it is delivered or
    /// being sent; a database diagnostic.
    pub fn claim_delivery_of(
        &mut self,
        workspace: &str,
        audience: &str,
        sync_id: i64,
    ) -> Result<Delivery, Diagnostic> {
        let s = self.delivery_scope(workspace, audience)?;
        let state: Option<String> = self
            .client
            .query_opt(
                &format!("SELECT status FROM {s}.audience_deliveries WHERE workspace = $1 AND audience = $2 AND sync_id = $3"),
                &[&workspace, &audience, &sync_id],
            )
            .map_err(|e| db_error("read delivery", &e))?
            .map(|r| r.get(0));
        match state.as_deref() {
            None => {
                return Err(Diagnostic::invalid(
                    "audience",
                    format!("sync {sync_id} of '{audience}' has no delivery (a pull destination has none)"),
                )
                .with_code("PLAT-CTL-003"));
            }
            Some("delivered") => return Err(bad("the delivery is done")),
            Some("sending") => return Err(bad("the delivery is being sent now")),
            Some(_) => {}
        }
        let row = self
            .client
            .query_one(
                &format!(
                    "UPDATE {s}.audience_deliveries
                     SET attempts = CASE WHEN status = 'failed' THEN 1 ELSE attempts + 1 END,
                         status = 'sending', claimed_at = now()
                     WHERE workspace = $1 AND audience = $2 AND sync_id = $3
                     RETURNING {CLAIM_RETURNING}"
                ),
                &[&workspace, &audience, &sync_id],
            )
            .map_err(|e| db_error("claim delivery", &e))?;
        Ok(claimed(&row))
    }

    fn delivery_scope(&mut self, workspace: &str, audience: &str) -> Result<String, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(audience) {
            return Err(bad(
                "workspace and name: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        Ok(self.s().to_owned())
    }

    /// One page of what a delivery sends, after `after` (a profile id). Additions are checked
    /// again: the person must still be a member and still have granted the purpose. A removal is
    /// held back when the person is a member again. The page is `limit` changes at most.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn delivery_page(
        &mut self,
        delivery: &Delivery,
        after: Option<&str>,
        limit: i64,
    ) -> Result<Page, Diagnostic> {
        let s = self.delivery_scope(&delivery.workspace, &delivery.audience)?;
        let limit = limit.clamp(1, MAX_PAGE);
        let after = after.unwrap_or("");
        let db = |e: postgres::Error| db_error("read delivery", &e);
        let suppress: Vec<String> = delivery.destination["suppress_segments"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|n| n.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        let cap_adds = delivery.destination["frequency_cap"]["max_adds"]
            .as_i64()
            .unwrap_or(0);
        let cap_hours = i32::try_from(
            delivery.destination["frequency_cap"]["per_hours"]
                .as_i64()
                .unwrap_or(1),
        )
        .unwrap_or(1);
        let rows = if delivery.reason == "erasure" {
            self.client
                .query(
                    &format!(
                        "SELECT profile_id, false, true, true FROM {s}.audience_removals
                         WHERE delivery_id = $1 AND profile_id > $2 ORDER BY profile_id LIMIT $3"
                    ),
                    &[&delivery.id, &after, &(limit + 1)],
                )
                .map_err(db)?
        } else {
            self.client
                .query(
                    &format!(
                        "SELECT c.profile_id, c.change = 'add',
                                CASE WHEN c.change = 'add'
                                     THEN EXISTS (SELECT 1 FROM {s}.audience_members a
                                                  WHERE a.workspace = c.workspace AND a.audience = c.audience AND a.profile_id = c.profile_id)
                                          AND EXISTS (SELECT 1 FROM {s}.consent_records k
                                                      WHERE k.workspace = c.workspace AND k.profile_id = c.profile_id
                                                        AND k.purpose = $4 AND k.status = 'granted')
                                     ELSE NOT EXISTS (SELECT 1 FROM {s}.audience_members a
                                                      WHERE a.workspace = c.workspace AND a.audience = c.audience AND a.profile_id = c.profile_id)
                                END,
                                -- the destination's own rules, which hold back additions only
                                (c.change <> 'add' OR (
                                  NOT EXISTS (SELECT 1 FROM {s}.segment_members m
                                              WHERE m.workspace = c.workspace AND m.profile_id = c.profile_id
                                                AND m.segment = ANY($6))
                                  AND ($7::bigint = 0 OR (
                                      SELECT count(*) FROM {s}.audience_changes c2
                                      JOIN {s}.audience_deliveries d ON d.sync_id = c2.sync_id AND d.workspace = c2.workspace
                                      WHERE c2.workspace = c.workspace AND c2.audience = c.audience
                                        AND c2.profile_id = c.profile_id AND c2.change = 'add'
                                        AND c2.sync_id <> c.sync_id AND d.status = 'delivered'
                                        AND d.delivered_at > now() - make_interval(hours => $8::int)) < $7)))
                         FROM {s}.audience_changes c
                         WHERE c.sync_id = $1 AND c.workspace = $5 AND c.profile_id > $2
                         ORDER BY c.profile_id LIMIT $3"
                    ),
                    &[
                        &delivery.sync_id,
                        &after,
                        &(limit + 1),
                        &delivery.purpose,
                        &delivery.workspace,
                        &suppress,
                        &cap_adds,
                        &cap_hours,
                    ],
                )
                .map_err(db)?
        };
        let more = i64::try_from(rows.len()).unwrap_or(0) > limit;
        let mut page = Page::default();
        for r in rows.iter().take(usize::try_from(limit).unwrap_or(0)) {
            let id: String = r.get(0);
            if more {
                page.next = Some(id.clone());
            }
            if !r.get::<_, bool>(2) {
                page.withheld += 1;
            } else if !r.get::<_, bool>(3) {
                page.suppressed += 1;
            } else {
                page.changes.push(Change { id, add: r.get(1) });
            }
        }
        if !more {
            page.next = None;
        }
        Ok(page)
    }

    /// What became of each member change of one sync, a page at a time (E28-10): sent (or still to
    /// be sent while the delivery is not done), withheld because the person changed after the
    /// sync, held back by a suppression segment, or held back by the frequency cap. Ids and
    /// reasons only. The rules are checked as they stand now, so a member who has since moved
    /// shows where they are now; once a delivery is done, `delivered` says what was actually sent.
    ///
    /// # Errors
    /// A database diagnostic. `Ok(None)` when the audience or sync does not exist.
    #[allow(clippy::too_many_lines)] // one statement that classifies each change, and its page
    pub fn sync_member_status(
        &mut self,
        workspace: &str,
        name: &str,
        sync_id: i64,
        after: Option<&str>,
        limit: i64,
    ) -> Result<Option<Value>, Diagnostic> {
        let s = self.delivery_scope(workspace, name)?;
        let limit = limit.clamp(1, 1000);
        let after = after.unwrap_or("");
        let db = |e: postgres::Error| db_error("read member status", &e);
        let known = self
            .client
            .query_opt(
                &format!("SELECT 1 FROM {s}.audience_syncs WHERE workspace = $1 AND audience = $2 AND id = $3"),
                &[&workspace, &name, &sync_id],
            )
            .map_err(db)?;
        if known.is_none() {
            return Ok(None);
        }
        let delivery = self
            .client
            .query_opt(
                &format!("SELECT status, destination, purpose FROM {s}.audience_deliveries WHERE workspace = $1 AND audience = $2 AND sync_id = $3"),
                &[&workspace, &name, &sync_id],
            )
            .map_err(db)?;
        let (status, destination, purpose): (Option<String>, Value, String) = if let Some(r) =
            delivery
        {
            (Some(r.get(0)), r.get(1), r.get(2))
        } else {
            let r = self
                    .client
                    .query_one(
                        &format!("SELECT destination, purpose FROM {s}.audiences WHERE workspace = $1 AND name = $2"),
                        &[&workspace, &name],
                    )
                    .map_err(db)?;
            (None, r.get(0), r.get(1))
        };
        let suppress: Vec<String> = destination["suppress_segments"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|n| n.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        let cap_adds = destination["frequency_cap"]["max_adds"]
            .as_i64()
            .unwrap_or(0);
        let cap_hours = i32::try_from(
            destination["frequency_cap"]["per_hours"]
                .as_i64()
                .unwrap_or(1),
        )
        .unwrap_or(1);
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT c.profile_id, c.change,
                            CASE
                              WHEN c.change = 'add' AND NOT (
                                   EXISTS (SELECT 1 FROM {s}.audience_members a
                                           WHERE a.workspace = c.workspace AND a.audience = c.audience AND a.profile_id = c.profile_id)
                                   AND EXISTS (SELECT 1 FROM {s}.consent_records k
                                               WHERE k.workspace = c.workspace AND k.profile_id = c.profile_id
                                                 AND k.purpose = $4 AND k.status = 'granted'))
                                THEN 'changed_since_sync'
                              WHEN c.change <> 'add' AND EXISTS (SELECT 1 FROM {s}.audience_members a
                                           WHERE a.workspace = c.workspace AND a.audience = c.audience AND a.profile_id = c.profile_id)
                                THEN 'changed_since_sync'
                              WHEN c.change = 'add' AND EXISTS (SELECT 1 FROM {s}.segment_members m
                                           WHERE m.workspace = c.workspace AND m.profile_id = c.profile_id AND m.segment = ANY($6))
                                THEN 'suppressed_by_segment'
                              WHEN c.change = 'add' AND $7::bigint > 0 AND (
                                   SELECT count(*) FROM {s}.audience_changes c2
                                   JOIN {s}.audience_deliveries d ON d.sync_id = c2.sync_id AND d.workspace = c2.workspace
                                   WHERE c2.workspace = c.workspace AND c2.audience = c.audience
                                     AND c2.profile_id = c.profile_id AND c2.change = 'add'
                                     AND c2.sync_id <> c.sync_id AND d.status = 'delivered'
                                     AND d.delivered_at > now() - make_interval(hours => $8::int)) >= $7
                                THEN 'frequency_capped'
                              ELSE 'ok'
                            END
                     FROM {s}.audience_changes c
                     WHERE c.sync_id = $1 AND c.workspace = $5 AND c.profile_id > $2
                     ORDER BY c.profile_id LIMIT $3"
                ),
                &[
                    &sync_id,
                    &after,
                    &(limit + 1),
                    &purpose,
                    &workspace,
                    &suppress,
                    &cap_adds,
                    &cap_hours,
                ],
            )
            .map_err(db)?;
        let more = i64::try_from(rows.len()).unwrap_or(0) > limit;
        let page: Vec<_> = rows
            .iter()
            .take(usize::try_from(limit).unwrap_or(0))
            .collect();
        let done = status.as_deref() == Some("delivered");
        let members: Vec<Value> = page
            .iter()
            .map(|r| {
                let state: String = r.get(2);
                let shown = if state == "ok" {
                    if status.is_none() { "available" } else if done { "sent" } else { "to_send" }
                } else {
                    state.as_str()
                };
                json!({"id": r.get::<_, String>(0), "change": r.get::<_, String>(1), "status": shown})
            })
            .collect();
        Ok(Some(json!({
            "sync_id": sync_id,
            "delivery": status,
            "members": members,
            "next": if more { page.last().map(|r| r.get::<_, String>(0)) } else { None },
        })))
    }

    /// Records a delivery as done, with what it sent. An erasure delivery drops the erased ids it
    /// was holding.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn finish_delivery(&mut self, delivery: &Delivery, sent: &Sent) -> Result<(), Diagnostic> {
        let s = self.delivery_scope(&delivery.workspace, &delivery.audience)?;
        let db = |e: postgres::Error| db_error("finish delivery", &e);
        let evidence = json!({
            "target": sent.target,
            "sent": { "add": sent.adds, "remove": sent.removes },
            "withheld_changed_since_sync": sent.withheld,
            "withheld_by_destination_rules": sent.suppressed,
            "batches": sent.batches,
            "bytes": sent.bytes,
            "checksum_sha256": sent.checksum,
            "checksum_of": "add<TAB>id / remove<TAB>id lines in the order sent",
        });
        let (adds, removes, withheld, batches, bytes) = (
            i64::try_from(sent.adds).unwrap_or(i64::MAX),
            i64::try_from(sent.removes).unwrap_or(i64::MAX),
            i64::try_from(sent.withheld).unwrap_or(i64::MAX),
            i32::try_from(sent.batches).unwrap_or(i32::MAX),
            i64::try_from(sent.bytes).unwrap_or(i64::MAX),
        );
        let mut tx = self.client.transaction().map_err(db)?;
        tx.execute(
            &format!(
                "UPDATE {s}.audience_deliveries
                 SET status = 'delivered', delivered_at = now(), claimed_at = NULL, last_error = NULL,
                     adds_sent = $2, removes_sent = $3, withheld = $4, batches = $5, bytes = $6, checksum = $7,
                     evidence = evidence || $8
                 WHERE id = $1"
            ),
            &[
                &delivery.id,
                &adds,
                &removes,
                &withheld,
                &batches,
                &bytes,
                &sent.checksum,
                &evidence,
            ],
        )
        .map_err(db)?;
        tx.execute(
            &format!("DELETE FROM {s}.audience_removals WHERE delivery_id = $1"),
            &[&delivery.id],
        )
        .map_err(db)?;
        tx.commit().map_err(db)
    }

    /// Records a failed attempt: the delivery waits (30 seconds, doubling, at most an hour, unless the destination sets its own `retry_base_seconds` and `retry_max_seconds`) and
    /// is tried again until its attempts are used, then it is failed and stays for an engineer.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn fail_delivery(
        &mut self,
        delivery: &Delivery,
        reason: &str,
    ) -> Result<String, Diagnostic> {
        self.fail_delivery_after(delivery, reason, None)
    }

    /// As [`Control::fail_delivery`], for a destination that said how long to wait (a
    /// `Retry-After` header, in seconds). The delivery waits the longer of that and its own
    /// backoff, at most a day.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn fail_delivery_after(
        &mut self,
        delivery: &Delivery,
        reason: &str,
        retry_after: Option<i64>,
    ) -> Result<String, Diagnostic> {
        let s = self.delivery_scope(&delivery.workspace, &delivery.audience)?;
        let reason: String = reason.chars().take(500).collect();
        let attempt = json!([{ "attempt": delivery.attempts, "at": Utc::now().to_rfc3339(), "error": reason }]);
        #[allow(clippy::cast_precision_loss)] // a few seconds, far below 2^53
        let delay = retry_delay(&delivery.destination, delivery.attempts)
            .max(retry_after.unwrap_or(0).clamp(0, 86_400)) as f64;
        let row = self
            .client
            .query_one(
                &format!(
                    "UPDATE {s}.audience_deliveries
                     SET status = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'retrying' END,
                         next_attempt_at = now() + make_interval(secs => $4::float8),
                         claimed_at = NULL, last_error = $2,
                         evidence = jsonb_set(evidence, '{{attempts}}', COALESCE(evidence -> 'attempts', '[]'::jsonb) || $3)
                     WHERE id = $1 RETURNING status"
                ),
                &[&delivery.id, &reason, &attempt, &delay],
            )
            .map_err(|e| db_error("record delivery failure", &e))?;
        Ok(row.get(0))
    }

    /// Deliveries of an audience, newest first.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn audience_deliveries(
        &mut self,
        workspace: &str,
        audience: &str,
        limit: i64,
    ) -> Result<Vec<Value>, Diagnostic> {
        let s = self.delivery_scope(workspace, audience)?;
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.audience_deliveries WHERE workspace = $1 AND audience = $2
                     ORDER BY id DESC LIMIT $3"
                ),
                &[&workspace, &audience, &limit.clamp(1, 200)],
            )
            .map_err(|e| db_error("list deliveries", &e))?;
        Ok(rows.iter().map(view).collect())
    }

    /// The delivery of one sync, with its evidence.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn sync_delivery(
        &mut self,
        workspace: &str,
        audience: &str,
        sync_id: i64,
    ) -> Result<Option<Value>, Diagnostic> {
        let s = self.delivery_scope(workspace, audience)?;
        Ok(self
            .client
            .query_opt(
                &format!("SELECT {COLUMNS} FROM {s}.audience_deliveries WHERE workspace = $1 AND audience = $2 AND sync_id = $3"),
                &[&workspace, &audience, &sync_id],
            )
            .map_err(|e| db_error("read delivery", &e))?
            .map(|r| view(&r)))
    }

    /// Everything the plan and the lineage of a sync are made from: the sync's counts, the
    /// audience as it was at that version, and the delivery if there is one.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn sync_facts(
        &mut self,
        workspace: &str,
        audience: &str,
        sync_id: i64,
    ) -> Result<Option<Value>, Diagnostic> {
        let s = self.delivery_scope(workspace, audience)?;
        let db = |e: postgres::Error| db_error("read sync", &e);
        let Some(sync) = self
            .client
            .query_opt(
                &format!(
                    "SELECT y.version, y.status, y.requested_by, y.started_at, y.finished_at, y.segment_evaluated_at,
                            y.in_segment, y.eligible, y.excluded_no_consent, y.added, y.removed, y.held,
                            v.segment, v.purpose, v.destination
                     FROM {s}.audience_syncs y
                     JOIN {s}.audience_versions v ON v.workspace = y.workspace AND v.name = y.audience AND v.version = y.version
                     WHERE y.workspace = $1 AND y.audience = $2 AND y.id = $3"
                ),
                &[&workspace, &audience, &sync_id],
            )
            .map_err(db)?
        else {
            return Ok(None);
        };
        let delivery = self.sync_delivery(workspace, audience, sync_id)?;
        Ok(Some(json!({
            "audience": audience,
            "sync_id": sync_id,
            "version": sync.get::<_, i32>(0),
            "status": sync.get::<_, String>(1),
            "requested_by": sync.get::<_, String>(2),
            "started_at": at(sync.get(3)),
            "finished_at": at(sync.get(4)),
            "segment_evaluated_at": at(sync.get(5)),
            "in_segment": sync.get::<_, Option<i64>>(6),
            "eligible": sync.get::<_, Option<i64>>(7),
            "excluded_no_consent": sync.get::<_, Option<i64>>(8),
            "added": sync.get::<_, Option<i64>>(9),
            "removed": sync.get::<_, Option<i64>>(10),
            "held": sync.get::<_, Option<i64>>(11),
            "segment": sync.get::<_, String>(12),
            "purpose": sync.get::<_, String>(13),
            "destination": sync.get::<_, Value>(14),
            "delivery": delivery,
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_destination_sets_its_own_retry_wait_and_pace() {
        let ok = |d: Value| clean_push_destination(&d).is_ok();
        let file = |extra: Value| {
            let mut d = json!({"kind": "file", "directory": "x"});
            for (k, v) in extra.as_object().unwrap() {
                d[k] = v.clone();
            }
            d
        };
        assert!(ok(file(
            json!({"retry_base_seconds": 5, "retry_max_seconds": 60, "max_batches_per_minute": 30})
        )));
        assert!(!ok(file(json!({"retry_base_seconds": 0}))));
        assert!(!ok(file(json!({"max_batches_per_minute": 0}))));
        assert!(!ok(file(json!({"max_batches_per_minute": 7000}))));
        assert!(
            !ok(file(
                json!({"retry_base_seconds": 600, "retry_max_seconds": 60})
            )),
            "ceiling below base"
        );
        let plain = json!({"kind": "file"});
        let set = json!({"retry_base_seconds": 5, "retry_max_seconds": 60});
        assert_eq!(
            [1, 2, 3, 4, 9, 40].map(|n| retry_delay(&plain, n)),
            [30, 60, 120, 240, 3600, 3600]
        );
        assert_eq!(
            [1, 2, 3, 4, 5, 40].map(|n| retry_delay(&set, n)),
            [5, 10, 20, 40, 60, 60]
        );
    }

    #[test]
    fn destinations_are_checked_per_kind() {
        let ok = |v: Value| clean_push_destination(&v).is_ok();
        assert!(ok(json!({"kind": "file", "directory": "audiences/acme"})));
        assert!(!ok(json!({"kind": "file", "directory": "/etc"})));
        assert!(!ok(json!({"kind": "file", "directory": "a/../b"})));
        assert!(!ok(
            json!({"kind": "file", "directory": "x", "format": "xml"})
        ));
        assert!(ok(
            json!({"kind": "sftp", "url": "secret://env/S", "directory": "/in", "host_key": "SHA256:abc"})
        ));
        assert!(!ok(
            json!({"kind": "sftp", "url": "sftp://u:p@h/in", "directory": "/in"})
        ));
        assert!(ok(
            json!({"kind": "postgresql", "url": "secret://env/P", "table": "public.members"})
        ));
        assert!(!ok(
            json!({"kind": "postgresql", "url": "secret://env/P", "table": "x; drop table y"})
        ));
        for kind in ["snowflake", "databricks"] {
            let mut base = json!({"kind": kind, "url": "secret://env/U", "token": "secret://env/T",
                "table": "db.schema.members", "audience_column": "audience"});
            if kind == "databricks" {
                base["warehouse_id"] = json!("abc-1");
            }
            assert!(ok(base.clone()), "{kind}");
            let mut inline = base.clone();
            inline["token"] = json!("dapi123456");
            assert!(!ok(inline), "{kind}: a token must be a secret reference");
            let mut two = base.clone();
            two["table"] = json!("schema.members");
            assert!(!ok(two), "{kind}: three names");
        }
        let bq = json!({"kind": "bigquery", "url": "secret://env/U", "token": "secret://env/T",
            "table": "my-project.audiences.members", "audience_column": "audience", "location": "EU"});
        assert!(ok(bq.clone()));
        let mut bad_table = bq.clone();
        bad_table["table"] = json!("my-project.audiences");
        assert!(!ok(bad_table), "bigquery: three names");
        let mut inline = bq.clone();
        inline["token"] = json!("ya29.abc");
        assert!(!ok(inline), "bigquery: token is a secret reference");
        assert!(
            !ok(
                json!({"kind": "databricks", "url": "secret://env/U", "token": "secret://env/T", "table": "a.b.c"})
            ),
            "a Databricks destination needs its warehouse id"
        );
        for kind in ["mysql", "sqlserver"] {
            assert!(ok(
                json!({"kind": kind, "url": "secret://env/P", "table": "dbo.members", "audience_column": "audience"})
            ));
            assert!(!ok(
                json!({"kind": kind, "url": "mysql://u:p@h/d", "table": "members"})
            ));
            assert!(!ok(
                json!({"kind": kind, "url": "secret://env/P", "table": "x; drop table y"})
            ));
            assert!(!ok(
                json!({"kind": kind, "url": "secret://env/P", "table": "t", "topic": "x"})
            ));
        }
        assert!(ok(
            json!({"kind": "kafka", "url": "secret://env/K", "topic": "aud", "sasl": {"mechanism": "plain", "username": "secret://env/U", "password": "secret://env/W"}})
        ));
        assert!(!ok(
            json!({"kind": "kafka", "url": "secret://env/K", "topic": "aud", "sasl": {"mechanism": "plain", "username": "u", "password": "hunter22"}})
        ));
        assert!(ok(
            json!({"kind": "rest", "url": "secret://env/R", "headers": {"Authorization": "secret://env/T", "X-Source": "cdp"}})
        ));
        assert!(!ok(
            json!({"kind": "rest", "url": "secret://env/R", "headers": {"Authorization": "Bearer abc"}})
        ));
        assert!(!ok(
            json!({"kind": "rest", "url": "secret://env/R", "batch_size": 0})
        ));
        assert!(!ok(
            json!({"kind": "rest", "url": "secret://env/R", "proxy": "x"})
        ));
        assert!(!ok(json!({"kind": "ftp"})));
    }
}
