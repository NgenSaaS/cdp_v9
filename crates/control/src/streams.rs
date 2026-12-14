//! Event streams (E19-4): a Kafka topic or NATS subject read continuously into the event store.
//!
//! A stream names where to read (connection settings with `secret://` references only), how a
//! message becomes an event (its mapping) and where it has got to (its checkpoint). The
//! scheduler polls every due stream; a poll reads what is new, maps each message, writes the
//! events and moves the checkpoint in one step, so a restart resumes where it stopped.
//!
//! Delivery is at least once and storage is idempotent: an event's id defaults to the stream
//! and the message's position and its time to the broker's time of the message, so a message
//! read twice is stored once. A message that cannot be mapped is rejected with a reason and its
//! position; the message itself is not kept. Replaying a stream sets its checkpoint back.
use crate::customers::valid_workspace;
use crate::events::{EventInput, MAX_BATCH, check};
use crate::sources::valid_name;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

/// The rejects kept per stream; older ones are dropped.
const KEEP_REJECTS: i64 = 200;

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("stream", message).with_code("PLAT-STRM-001")
}

/// A message as the readers hand it over.
pub type Message = BTreeMap<String, Value>;

/// One stream as the API shows it.
#[derive(Clone, Debug)]
pub struct EventStream {
    pub name: String,
    pub kind: String,
    pub config: Value,
    pub mapping: Value,
    pub checkpoint: Option<String>,
    pub paused: bool,
    pub state: String,
    pub lag: Option<i64>,
    pub consumed: i64,
    pub duplicates: i64,
    pub rejected: i64,
    pub last_error: Option<String>,
    pub last_polled_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

impl EventStream {
    /// The API document.
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({
            "name": self.name,
            "kind": self.kind,
            "config": self.config,
            "mapping": self.mapping,
            "checkpoint": self.checkpoint,
            "paused": self.paused,
            "state": self.state,
            "lag": self.lag,
            "consumed": self.consumed,
            "duplicates": self.duplicates,
            "rejected": self.rejected,
            "last_error": self.last_error,
            "last_polled_at": self.last_polled_at.map(|t| t.to_rfc3339()),
            "updated_at": self.updated_at.to_rfc3339(),
        })
    }
}

/// What one poll did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PollOutcome {
    pub read: u64,
    pub accepted: u64,
    pub duplicates: u64,
    pub rejected: u64,
}

const COLUMNS: &str = "name, kind, config, mapping, checkpoint, paused, state, lag, consumed, duplicates, rejected, last_error, last_polled_at, updated_at";

fn stream_row(r: &postgres::Row) -> EventStream {
    EventStream {
        name: r.get(0),
        kind: r.get(1),
        config: r.get(2),
        mapping: r.get(3),
        checkpoint: r.get(4),
        paused: r.get(5),
        state: r.get(6),
        lag: r.get(7),
        consumed: r.get(8),
        duplicates: r.get(9),
        rejected: r.get(10),
        last_error: r.get(11),
        last_polled_at: r.get(12),
        updated_at: r.get(13),
    }
}

/// Checks a stream before it is stored.
///
/// # Errors
/// `PLAT-STRM-001` for a bad name, kind or mapping; the `PLAT-SECRET-` diagnostics for an inline
/// credential.
pub fn validate(
    name: &str,
    kind: &str,
    config: &Value,
    mapping: &Value,
) -> Result<(), Vec<Diagnostic>> {
    let mut problems = Vec::new();
    if !valid_name(name) {
        problems.push(invalid(
            "name: use 1-64 lower-case letters, digits, '-' or '_'",
        ));
    }
    if !matches!(kind, "kafka" | "nats") {
        problems.push(invalid("kind: use kafka or nats"));
    }
    if let Some(object) = config.as_object() {
        if object.contains_key("checkpoint") {
            problems.push(invalid(
                "config.checkpoint: the platform keeps the checkpoint; use replay to move it",
            ));
        }
        let needed: &[&str] = if kind == "kafka" {
            &["url", "topic"]
        } else {
            &["url", "stream"]
        };
        for key in needed {
            if object
                .get(*key)
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
            {
                problems.push(invalid(format!("config.{key}: required")));
            }
        }
    } else {
        problems.push(invalid("config: expected an object"));
    }
    problems.extend(pipeline_model::validation::validate_config_secrets(
        config, "config",
    ));
    problems.extend(check_mapping(mapping));
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems)
    }
}

fn check_mapping(mapping: &Value) -> Vec<Diagnostic> {
    let Some(object) = mapping.as_object() else {
        return vec![invalid("mapping: expected an object")];
    };
    let mut out = Vec::new();
    let field = |key: &str| object.get(key).and_then(Value::as_str);
    if field("profile_id").is_none_or(str::is_empty) {
        out.push(invalid(
            "mapping.profile_id: name the message field that holds the profile",
        ));
    }
    if field("type").is_none_or(str::is_empty) && field("type_value").is_none_or(str::is_empty) {
        out.push(invalid(
            "mapping: give type (a message field) or type_value (one event type for every message)",
        ));
    }
    for key in object.keys() {
        if !matches!(
            key.as_str(),
            "profile_id" | "type" | "type_value" | "id" | "ts" | "properties"
        ) {
            out.push(invalid(format!("mapping.{key}: unknown setting")));
        }
    }
    if let Some(list) = object.get("properties")
        && !list
            .as_array()
            .is_some_and(|l| l.iter().all(Value::is_string) && l.len() <= 64)
    {
        out.push(invalid(
            "mapping.properties: a list of up to 64 message fields (all fields when absent)",
        ));
    }
    out
}

/// A field of a message: a top-level key, or a dotted path into nested objects.
fn lookup<'a>(message: &'a Message, path: &str) -> Option<&'a Value> {
    let mut parts = path.split('.');
    let mut current = message.get(parts.next()?)?;
    for part in parts {
        current = current.as_object()?.get(part)?;
    }
    if current.is_null() {
        None
    } else {
        Some(current)
    }
}

fn as_text(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn as_time(value: &Value) -> Option<DateTime<Utc>> {
    match value {
        Value::String(s) => DateTime::parse_from_rfc3339(s)
            .ok()
            .map(|t| t.with_timezone(&Utc)),
        Value::Number(n) => {
            // Seconds or milliseconds since the epoch.
            let n = n.as_i64()?;
            if n.abs() >= 100_000_000_000 {
                DateTime::from_timestamp_millis(n)
            } else {
                DateTime::from_timestamp(n, 0)
            }
        }
        _ => None,
    }
}

/// The position of a message in its stream: what the readers put in `_offset` or
/// `_stream_sequence`, with the partition when there is one.
fn position(message: &Message) -> Option<String> {
    let at = message
        .get("_offset")
        .or_else(|| message.get("_stream_sequence"))
        .and_then(as_text)?;
    Some(match message.get("_partition").and_then(as_text) {
        Some(p) => format!("{p}:{at}"),
        None => at,
    })
}

/// Turns one message into an event.
///
/// # Errors
/// The reason the message cannot be an event; the reasons never repeat a value of the message.
pub fn map_message(
    stream: &str,
    message: &Message,
    mapping: &Value,
    now: DateTime<Utc>,
) -> Result<EventInput, String> {
    let setting = |key: &str| {
        mapping
            .get(key)
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())
    };
    let profile_field = setting("profile_id").ok_or("the stream has no profile_id mapping")?;
    let profile_id = lookup(message, profile_field)
        .and_then(as_text)
        .ok_or_else(|| format!("field '{profile_field}' is missing or not text or a number"))?;
    let kind = match (setting("type"), setting("type_value")) {
        (Some(field), _) => lookup(message, field)
            .and_then(as_text)
            .ok_or_else(|| format!("field '{field}' is missing or not text"))?,
        (None, Some(value)) => value.to_owned(),
        (None, None) => return Err("the stream has no type mapping".to_owned()),
    };
    let at = position(message).ok_or("the message has no position")?;
    let ts = match setting("ts") {
        Some(field) => lookup(message, field)
            .and_then(as_time)
            .ok_or_else(|| format!("field '{field}' is missing or not a time"))?,
        None => message
            .get("_timestamp")
            .and_then(as_time)
            .ok_or("the message has no time; map ts to one of its fields")?,
    };
    // A fixed id is the key of the event: the stream and position make it the same on
    // redelivery, a mapped id lets the producer decide.
    let id = match setting("id") {
        Some(field) => lookup(message, field)
            .and_then(as_text)
            .ok_or_else(|| format!("field '{field}' is missing or not text"))?,
        None => format!("{stream}-{at}"),
    };
    let properties: Map<String, Value> = match mapping.get("properties").and_then(Value::as_array) {
        Some(list) => list
            .iter()
            .filter_map(Value::as_str)
            .filter_map(|f| lookup(message, f).map(|v| (f.to_owned(), v.clone())))
            .collect(),
        None => message
            .iter()
            .filter(|(k, v)| !k.starts_with('_') && !v.is_null())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    };
    let event = EventInput {
        id: Some(id),
        profile_id,
        kind,
        ts: Some(ts),
        properties: Value::Object(properties),
        source: Some(format!("stream:{stream}")),
    };
    let problems = check(&event, now);
    if problems.is_empty() {
        Ok(event)
    } else {
        Err(problems.join("; "))
    }
}

impl Control {
    /// Creates or replaces a stream, keeping its checkpoint and counters.
    ///
    /// # Errors
    /// The [`validate`] diagnostics; a database diagnostic.
    pub fn put_event_stream(
        &mut self,
        workspace: &str,
        name: &str,
        kind: &str,
        config: &Value,
        mapping: &Value,
        actor: &str,
    ) -> Result<Value, Vec<Diagnostic>> {
        if !valid_workspace(workspace) {
            return Err(vec![invalid(
                "workspace: lower-case letters, digits, '-' or '_'",
            )]);
        }
        validate(name, kind, config, mapping)?;
        self.scope(workspace).map_err(|d| vec![d])?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.event_streams (workspace, name, kind, config, mapping, updated_by)
                     VALUES ($1, $2, $3, $4, $5, $6)
                     ON CONFLICT (workspace, name) DO UPDATE
                       SET kind = EXCLUDED.kind, config = EXCLUDED.config, mapping = EXCLUDED.mapping,
                           updated_by = EXCLUDED.updated_by, updated_at = now()"
                ),
                &[&workspace, &name, &kind, config, mapping, &actor],
            )
            .map_err(|e| vec![db_error("write stream", &e)])?;
        self.event_stream(workspace, name).map_err(|d| vec![d])
    }

    /// The workspace's streams.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn event_streams(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.event_streams WHERE workspace = $1 ORDER BY name"
                ),
                &[&workspace],
            )
            .map_err(|e| db_error("list streams", &e))?;
        Ok(rows.iter().map(|r| stream_row(r).to_json()).collect())
    }

    /// One stream.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when there is none; a database diagnostic.
    pub fn event_stream(&mut self, workspace: &str, name: &str) -> Result<Value, Diagnostic> {
        Ok(self.load_stream(workspace, name)?.to_json())
    }

    /// One stream as a struct.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when there is none; a database diagnostic.
    pub fn load_stream(&mut self, workspace: &str, name: &str) -> Result<EventStream, Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        self.client
            .query_opt(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.event_streams WHERE workspace = $1 AND name = $2"
                ),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("read stream", &e))?
            .map(|r| stream_row(&r))
            .ok_or_else(|| {
                Diagnostic::invalid("stream", format!("no stream '{name}'"))
                    .with_code("PLAT-CTL-003")
            })
    }

    /// Deletes a stream and its rejects. Events already stored stay.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when there is none; a database diagnostic.
    pub fn delete_event_stream(&mut self, workspace: &str, name: &str) -> Result<(), Diagnostic> {
        self.load_stream(workspace, name)?;
        let s = self.s().to_owned();
        for table in ["event_stream_rejects", "event_streams"] {
            let column = if table == "event_streams" {
                "name"
            } else {
                "stream"
            };
            self.client
                .execute(
                    &format!("DELETE FROM {s}.{table} WHERE workspace = $1 AND {column} = $2"),
                    &[&workspace, &name],
                )
                .map_err(|e| db_error("delete stream", &e))?;
        }
        Ok(())
    }

    /// Pauses or resumes a stream; a paused stream is not polled and its lag grows.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when there is none; a database diagnostic.
    pub fn set_stream_paused(
        &mut self,
        workspace: &str,
        name: &str,
        paused: bool,
    ) -> Result<Value, Diagnostic> {
        self.load_stream(workspace, name)?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "UPDATE {s}.event_streams
                     SET paused = $3, state = CASE WHEN $3 THEN 'paused' ELSE 'idle' END, updated_at = now()
                     WHERE workspace = $1 AND name = $2"
                ),
                &[&workspace, &name, &paused],
            )
            .map_err(|e| db_error("pause stream", &e))?;
        self.event_stream(workspace, name)
    }

    /// Sets a stream's checkpoint back so the next poll reads again from there: `None` reads
    /// from the start of what the broker still holds. Events already stored are recognised by
    /// their ids and not stored twice.
    ///
    /// # Errors
    /// `PLAT-STRM-001` for a position that is not a number; `PLAT-CTL-003` when there is no
    /// such stream; a database diagnostic.
    pub fn replay_event_stream(
        &mut self,
        workspace: &str,
        name: &str,
        from: Option<&str>,
    ) -> Result<Value, Diagnostic> {
        if let Some(from) = from
            && from.parse::<u64>().is_err()
        {
            return Err(invalid("from: a position (an offset or a sequence number)"));
        }
        self.load_stream(workspace, name)?;
        let s = self.s().to_owned();
        // The reader resumes after the checkpoint, so replaying from N means checkpoint N-1.
        let checkpoint = from
            .and_then(|f| f.parse::<u64>().ok())
            .filter(|n| *n > 0)
            .map(|n| (n - 1).to_string());
        self.client
            .execute(
                &format!(
                    "UPDATE {s}.event_streams SET checkpoint = $3, last_error = NULL, updated_at = now()
                     WHERE workspace = $1 AND name = $2"
                ),
                &[&workspace, &name, &checkpoint],
            )
            .map_err(|e| db_error("replay stream", &e))?;
        self.event_stream(workspace, name)
    }

    /// The recent rejects of a stream, newest first: position and reason.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn event_stream_rejects(
        &mut self,
        workspace: &str,
        name: &str,
    ) -> Result<Vec<Value>, Diagnostic> {
        self.load_stream(workspace, name)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT position, reason, at FROM {s}.event_stream_rejects
                     WHERE workspace = $1 AND stream = $2 ORDER BY at DESC, position DESC LIMIT {KEEP_REJECTS}"
                ),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("list rejects", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                json!({
                    "position": r.get::<_, String>(0),
                    "reason": r.get::<_, String>(1),
                    "at": r.get::<_, DateTime<Utc>>(2).to_rfc3339(),
                })
            })
            .collect())
    }

    /// Every unpaused stream of every workspace, for the scheduler: `(workspace, name)`.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn due_event_streams(&mut self) -> Result<Vec<(String, String)>, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(|e| db_error("scheduler scope", &e))?;
        let rows = self.client.query(
            &format!(
                "SELECT workspace, name FROM {s}.event_streams WHERE NOT paused ORDER BY 1, 2"
            ),
            &[],
        );
        let _ = self
            .client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[]);
        Ok(rows
            .map_err(|e| db_error("list streams", &e))?
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect())
    }

    /// Stores what one poll read: maps each message, writes the events, rejects the messages
    /// that cannot be mapped, and moves the checkpoint to `last` in the same call. `lag` is how many
    /// messages the broker holds beyond that checkpoint, as the poll worked it out.
    ///
    /// Nothing moves when the event write fails: the error is recorded on the stream and the
    /// next poll reads the same messages again.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when there is no such stream; the event write's diagnostics.
    pub fn ingest_stream_rows(
        &mut self,
        workspace: &str,
        name: &str,
        messages: &[Message],
        last: Option<u64>,
        lag: Option<i64>,
    ) -> Result<PollOutcome, Vec<Diagnostic>> {
        let stream = self.load_stream(workspace, name).map_err(|d| vec![d])?;
        let now = Utc::now();
        let mut events = Vec::new();
        let mut rejects: Vec<(String, String)> = Vec::new();
        for message in messages {
            match map_message(name, message, &stream.mapping, now) {
                Ok(event) => events.push(event),
                Err(reason) => rejects.push((
                    position(message).unwrap_or_else(|| "unknown".to_owned()),
                    reason,
                )),
            }
        }
        let mut accepted = 0;
        let mut duplicates = 0;
        for chunk in events.chunks(MAX_BATCH) {
            match self.append_events(workspace, chunk) {
                Ok(done) => {
                    accepted += done.accepted;
                    duplicates += done.duplicates;
                }
                Err(problems) => {
                    let _ = self.note_stream_failure(
                        workspace,
                        name,
                        &problems
                            .iter()
                            .map(|p| p.message.clone())
                            .collect::<Vec<_>>()
                            .join("; "),
                    );
                    return Err(problems);
                }
            }
        }
        let outcome = PollOutcome {
            read: messages.len() as u64,
            accepted,
            duplicates,
            rejected: rejects.len() as u64,
        };
        self.finish_poll(workspace, name, &outcome, &rejects, last, lag)
            .map_err(|d| vec![d])?;
        Ok(outcome)
    }

    fn finish_poll(
        &mut self,
        workspace: &str,
        name: &str,
        outcome: &PollOutcome,
        rejects: &[(String, String)],
        last: Option<u64>,
        lag: Option<i64>,
    ) -> Result<(), Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        for (position, reason) in rejects {
            self.client
                .execute(
                    &format!(
                        "INSERT INTO {s}.event_stream_rejects (workspace, stream, position, reason)
                         VALUES ($1, $2, $3, $4)"
                    ),
                    &[&workspace, &name, position, reason],
                )
                .map_err(|e| db_error("record reject", &e))?;
        }
        if !rejects.is_empty() {
            self.client
                .execute(
                    &format!(
                        "DELETE FROM {s}.event_stream_rejects WHERE workspace = $1 AND stream = $2
                           AND ctid NOT IN (SELECT ctid FROM {s}.event_stream_rejects
                                            WHERE workspace = $1 AND stream = $2
                                            ORDER BY at DESC LIMIT {KEEP_REJECTS})"
                    ),
                    &[&workspace, &name],
                )
                .map_err(|e| db_error("trim rejects", &e))?;
        }
        let checkpoint = last.map(|l| l.to_string());
        let lag = lag.map(|l| l.max(0));
        let accepted = i64::try_from(outcome.accepted).unwrap_or(i64::MAX);
        let duplicates = i64::try_from(outcome.duplicates).unwrap_or(i64::MAX);
        let rejected = i64::try_from(outcome.rejected).unwrap_or(i64::MAX);
        self.client
            .execute(
                &format!(
                    "UPDATE {s}.event_streams
                     SET checkpoint = COALESCE($3, checkpoint),
                         lag = COALESCE($4, lag),
                         consumed = consumed + $5, duplicates = duplicates + $6, rejected = rejected + $7,
                         state = CASE WHEN paused THEN 'paused' ELSE 'running' END,
                         last_error = NULL, last_polled_at = now()
                     WHERE workspace = $1 AND name = $2"
                ),
                &[
                    &workspace,
                    &name,
                    &checkpoint,
                    &lag,
                    &accepted,
                    &duplicates,
                    &rejected,
                ],
            )
            .map_err(|e| db_error("record poll", &e))?;
        Ok(())
    }

    /// Records that a poll failed; the checkpoint stays so the next poll reads the same messages.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn note_stream_failure(
        &mut self,
        workspace: &str,
        name: &str,
        message: &str,
    ) -> Result<(), Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let message: String = message.chars().take(500).collect();
        self.client
            .execute(
                &format!(
                    "UPDATE {s}.event_streams SET state = 'error', last_error = $3, last_polled_at = now()
                     WHERE workspace = $1 AND name = $2"
                ),
                &[&workspace, &name, &message],
            )
            .map(|_| ())
            .map_err(|e| db_error("record stream failure", &e))
    }

    /// Lag of every stream, for the metrics page: `(workspace, stream, lag)`.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn stream_lags(&mut self) -> Result<Vec<(String, String, i64)>, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(|e| db_error("scheduler scope", &e))?;
        let rows = self.client.query(
            &format!("SELECT workspace, name, lag FROM {s}.event_streams WHERE lag IS NOT NULL ORDER BY 1, 2"),
            &[],
        );
        let _ = self
            .client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[]);
        Ok(rows
            .map_err(|e| db_error("stream lag", &e))?
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2)))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(pairs: &[(&str, Value)]) -> Message {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect()
    }

    #[test]
    fn a_message_becomes_an_event_with_a_stable_id() {
        let mapping =
            json!({"profile_id": "user.id", "type": "kind", "properties": ["page", "user.plan"]});
        let m = message(&[
            ("user", json!({"id": "u1", "plan": "pro"})),
            ("kind", json!("page_view")),
            ("page", json!("/home")),
            ("noise", json!(1)),
            ("_offset", json!(7)),
            ("_partition", json!(0)),
            ("_timestamp", json!("2026-12-14T10:00:00Z")),
        ]);
        let now = Utc::now();
        let a = map_message("web", &m, &mapping, now).unwrap();
        let b = map_message("web", &m, &mapping, now).unwrap();
        assert_eq!(a.id, b.id);
        assert_eq!(a.id.as_deref(), Some("web-0:7"));
        assert_eq!(a.profile_id, "u1");
        assert_eq!(a.kind, "page_view");
        assert_eq!(a.properties, json!({"page": "/home", "user.plan": "pro"}));
        assert_eq!(a.source.as_deref(), Some("stream:web"));
    }

    #[test]
    fn reasons_name_the_field_and_not_its_value() {
        let mapping = json!({"profile_id": "who", "type_value": "seen"});
        let m = message(&[
            ("who", json!({"secret": "alice@example.com"})),
            ("_offset", json!(1)),
            ("_timestamp", json!("2026-12-14T10:00:00Z")),
        ]);
        let reason = map_message("s", &m, &mapping, Utc::now()).unwrap_err();
        assert!(reason.contains("'who'"), "{reason}");
        assert!(!reason.contains("alice"), "{reason}");
        let no_time = message(&[("who", json!("u")), ("_offset", json!(1))]);
        assert!(map_message("s", &no_time, &mapping, Utc::now()).is_err());
    }

    #[test]
    fn a_stream_is_checked_before_it_is_stored() {
        let mapping = json!({"profile_id": "id", "type_value": "seen"});
        let good = json!({"url": "secret://kafka-url", "topic": "events"});
        assert!(validate("web", "kafka", &good, &mapping).is_ok());
        assert!(validate("Web!", "kafka", &good, &mapping).is_err());
        assert!(validate("web", "mqtt", &good, &mapping).is_err());
        assert!(validate("web", "nats", &good, &mapping).is_err());
        let inline = json!({"url": "secret://u", "topic": "t", "token": "hunter22"});
        assert!(validate("web", "kafka", &inline, &mapping).is_err());
        assert!(validate("web", "kafka", &good, &json!({"profile_id": "id"})).is_err());
        let moved = json!({"url": "secret://u", "topic": "t", "checkpoint": "5"});
        assert!(validate("web", "kafka", &moved, &mapping).is_err());
    }
}
