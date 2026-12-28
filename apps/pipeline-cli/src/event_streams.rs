//! Reading event streams (E19-4): one poll of a Kafka topic or NATS subject into the event store.
//!
//! The control plane keeps the stream's definition, checkpoint and counters
//! (`control::streams`); this module does the part that needs a broker. It resolves the
//! `secret://` references of the connection settings at the moment of the poll, reads what is
//! new after the checkpoint and hands the messages over. A build without the broker's feature
//! says so in the stream's last error and leaves the checkpoint alone.
use connectors::secrets::PlatformSecrets;
use control::Control;
use control::streams::{Message, PollOutcome};
use platform_core::{Diagnostic, SecretProvider, SecretReference};
use serde_json::{Value, json};
use std::time::Duration;

fn failure(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("stream", message).with_code("PLAT-STRM-003")
}

/// The configuration with every `secret://` reference replaced by its value.
pub(crate) fn resolve(value: &Value, secrets: &PlatformSecrets) -> Result<Value, Diagnostic> {
    Ok(match value {
        Value::String(text) if text.starts_with("secret://") => {
            let reference = SecretReference::parse_uri(text)
                .ok_or_else(|| failure("a secret reference is malformed"))??;
            Value::String(
                secrets
                    .resolve(&reference)?
                    .expose_for_connector()
                    .to_owned(),
            )
        }
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| resolve(v, secrets).map(|v| (k.clone(), v)))
                .collect::<Result<_, _>>()?,
        ),
        other => other.clone(),
    })
}

/// What a broker read returned.
struct Batch {
    rows: Vec<Message>,
    last: Option<u64>,
    /// The position of the newest message the broker holds, as the same kind of number as
    /// `last`, and the position before the first message (what a stream with no checkpoint is
    /// behind from).
    newest: i64,
    before_first: i64,
}

#[cfg(feature = "kafka")]
fn read_kafka(config: &Value) -> Result<Batch, Diagnostic> {
    let fetched = connectors::kafka_io::fetch_rows(config)?;
    Ok(Batch {
        rows: fetched.rows,
        last: fetched.last.and_then(|l| u64::try_from(l).ok()),
        newest: fetched.end - 1,
        before_first: -1,
    })
}

#[cfg(not(feature = "kafka"))]
fn read_kafka(_: &Value) -> Result<Batch, Diagnostic> {
    Err(failure(
        "this build has no Kafka support; build pipeline-cli with --features kafka (the container image has it)",
    ))
}

#[cfg(feature = "nats")]
fn read_nats(config: &Value) -> Result<Batch, Diagnostic> {
    let fetched = connectors::nats_io::fetch_rows(config)?;
    Ok(Batch {
        rows: fetched.rows,
        last: fetched.last,
        newest: i64::try_from(fetched.end).unwrap_or(i64::MAX),
        before_first: 0,
    })
}

#[cfg(not(feature = "nats"))]
fn read_nats(_: &Value) -> Result<Batch, Diagnostic> {
    Err(failure(
        "this build has no NATS support; build pipeline-cli with --features nats (the container image has it)",
    ))
}

/// Polls one stream once: reads what is new, stores it, moves the checkpoint.
///
/// A failure is written on the stream (`last_error`, state `error`) and returned; the
/// checkpoint stays, so the next poll reads the same messages again.
///
/// # Errors
/// The reason the poll failed.
pub fn poll(
    control: &mut Control,
    workspace: &str,
    name: &str,
    secrets: &PlatformSecrets,
) -> Result<PollOutcome, Vec<Diagnostic>> {
    let stream = control.load_stream(workspace, name).map_err(|d| vec![d])?;
    match read(workspace, &stream, secrets) {
        Ok(batch) => {
            let before = stream
                .checkpoint
                .as_deref()
                .and_then(|c| c.parse::<i64>().ok())
                .unwrap_or(batch.before_first);
            let behind = batch
                .last
                .and_then(|l| i64::try_from(l).ok())
                .map_or(before, |l| l.max(before));
            let lag = (batch.newest - behind).max(0);
            control.ingest_stream_rows(workspace, name, &batch.rows, batch.last, Some(lag))
        }
        Err(error) => {
            let _ = control.note_stream_failure(workspace, name, &error.message);
            Err(vec![error])
        }
    }
}

fn read(
    workspace: &str,
    stream: &control::streams::EventStream,
    secrets: &PlatformSecrets,
) -> Result<Batch, Diagnostic> {
    // A customer's stream may only name that customer's secrets (E36-3).
    crate::secret_scope::check(
        workspace,
        &stream.config.to_string(),
        &std::collections::BTreeMap::new(),
    )?;
    let _client = connectors::secrets::client_scope(Some(workspace));
    let mut config = resolve(&stream.config, secrets)?;
    let object = config
        .as_object_mut()
        .ok_or_else(|| failure("the stream's config is not an object"))?;
    if let Some(checkpoint) = &stream.checkpoint {
        object.insert("checkpoint".into(), Value::String(checkpoint.clone()));
    }
    // A poll is short so the scheduler can get round to every stream.
    object
        .entry("max_messages")
        .or_insert_with(|| json!(poll_batch()));
    object.entry("wait_ms").or_insert_with(|| json!(500));
    object.entry("start").or_insert_with(|| json!("first"));
    match stream.kind.as_str() {
        "kafka" => read_kafka(&config),
        "nats" => read_nats(&config),
        other => Err(failure(format!("kind '{other}' is not a stream kind"))),
    }
}

/// The most messages one poll takes (`CDP_STREAM_BATCH`, default 2000).
fn poll_batch() -> u64 {
    std::env::var("CDP_STREAM_BATCH")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n| (1..=100_000).contains(n))
        .unwrap_or(2000)
}

/// Seconds between passes over the streams (`CDP_STREAM_POLL_SECONDS`, default 5).
#[must_use]
pub fn poll_interval() -> Duration {
    Duration::from_secs(
        std::env::var("CDP_STREAM_POLL_SECONDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|n| (1..=3600).contains(n))
            .unwrap_or(5),
    )
}

/// One pass over every stream that is not paused. Failures are on the streams themselves.
pub fn poll_all(control: &mut Control, secrets: &PlatformSecrets) {
    let due = match control.due_event_streams() {
        Ok(due) => due,
        Err(error) => {
            eprintln!("warning: could not list event streams: {error}");
            return;
        }
    };
    for (workspace, name) in due {
        match poll(control, &workspace, &name, secrets) {
            Ok(done) if done.read > 0 => eprintln!(
                "stream {workspace}/{name}: read {}, stored {}, duplicates {}, rejected {}",
                done.read, done.accepted, done.duplicates, done.rejected
            ),
            Ok(_) => {}
            Err(problems) => eprintln!(
                "warning: stream {workspace}/{name} failed: {}",
                problems
                    .first()
                    .map_or("unknown error", |p| p.message.as_str())
            ),
        }
    }
}
