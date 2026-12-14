//! NATS `JetStream` sink (E11-4): one JSON message per row.
//!
//! Every message is published with a `Nats-Msg-Id`, so the stream drops a
//! repeat inside its duplicate window. With `message_id: <column>` that id is
//! the column's value, which makes a rerun of the same rows idempotent; without
//! it the id is `<run id>:<row number>`, which only de-duplicates a retried
//! publish inside one run.
use crate::debezium::Format;
use crate::pg::SinkReport;
use async_nats::jetstream::{self, context::PublishAckFuture};
use async_nats::{ConnectOptions, HeaderMap};
use data_batch::arrow::array::RecordBatch;
use data_batch::rows::{Row, batch_to_rows, rows_to_batch};
use futures::StreamExt;
use platform_core::Diagnostic;
use serde_json::Value;

fn problem(code: &str, path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(path, message).with_code(code)
}

/// The sink's settings.
#[derive(Clone, Debug)]
pub struct NatsConfig {
    pub url: String,
    pub token: Option<String>,
    pub subject: String,
    /// The stream that must capture the subject.
    pub stream: String,
    /// Create the stream (capturing the subject) when it does not exist.
    pub create_stream: bool,
    pub message_id: Option<String>,
}

impl NatsConfig {
    /// # Errors
    /// `PLAT-NATS-001` for a missing or malformed setting.
    pub fn parse(config: &Value) -> Result<Self, Diagnostic> {
        let text = |key: &str| config.get(key).and_then(Value::as_str).map(str::to_owned);
        let bad = |key: &str, message: &str| {
            problem("PLAT-NATS-001", &format!("spec.sink.config.{key}"), message)
        };
        let url =
            text("url").ok_or_else(|| bad("url", "give the server as url (nats://host:4222)"))?;
        let subject =
            text("subject").ok_or_else(|| bad("subject", "give the subject to publish to"))?;
        if subject.contains(['*', '>', ' ']) || subject.is_empty() {
            return Err(bad(
                "subject",
                "a subject to publish to has no wildcards or spaces",
            ));
        }
        let stream = text("stream")
            .ok_or_else(|| bad("stream", "name the stream that captures the subject"))?;
        let format = text("format").unwrap_or_else(|| "json".into());
        if format != "json" {
            return Err(bad("format", "the NATS sink writes json only"));
        }
        Ok(Self {
            url,
            token: text("token"),
            subject,
            stream,
            create_stream: config
                .get("create_stream")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            message_id: text("message_id"),
        })
    }
}

/// Publishes a run's rows to a stream.
pub struct NatsSink {
    config: NatsConfig,
    run_id: String,
    runtime: tokio::runtime::Runtime,
    context: Option<jetstream::Context>,
    published: u64,
}

impl NatsSink {
    /// # Errors
    /// `PLAT-NATS-001` for a bad configuration.
    pub fn new(config: &Value, run_id: &str) -> Result<Self, Diagnostic> {
        let config = NatsConfig::parse(config)?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| problem("PLAT-NATS-002", "sink", e.to_string()))?;
        Ok(Self {
            config,
            run_id: run_id.to_owned(),
            runtime,
            context: None,
            published: 0,
        })
    }

    async fn connect(config: &NatsConfig) -> Result<jetstream::Context, Diagnostic> {
        let options = match &config.token {
            Some(token) => ConnectOptions::with_token(token.clone()),
            None => ConnectOptions::new(),
        };
        let client = options
            .connect(&config.url)
            .await
            .map_err(|e| problem("PLAT-NATS-002", "sink", format!("cannot connect: {e}")))?;
        let context = jetstream::new(client);
        match context.get_stream(&config.stream).await {
            Ok(_) => {}
            Err(_) if config.create_stream => {
                context
                    .create_stream(jetstream::stream::Config {
                        name: config.stream.clone(),
                        subjects: vec![config.subject.clone()],
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| {
                        problem(
                            "PLAT-NATS-003",
                            "sink",
                            format!("cannot create the stream: {e}"),
                        )
                    })?;
            }
            Err(e) => {
                return Err(problem(
                    "PLAT-NATS-003",
                    "spec.sink.config.stream",
                    format!("stream {} is not available: {e}", config.stream),
                )
                .with_remediation("create the stream, or set create_stream: true"));
            }
        }
        Ok(context)
    }

    /// Publishes every row of the batch and waits for the stream to
    /// acknowledge each message.
    ///
    /// # Errors
    /// `PLAT-NATS-002` for a connection or publish failure, `PLAT-NATS-004`
    /// when the key column is missing or empty in a row.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        let rows = batch_to_rows(batch)?;
        if self.context.is_none() {
            self.context = Some(self.runtime.block_on(Self::connect(&self.config))?);
        }
        let context = self
            .context
            .clone()
            .ok_or_else(|| problem("PLAT-NATS-002", "sink", "not connected"))?;
        let mut messages = Vec::with_capacity(rows.len());
        for (index, row) in rows.iter().enumerate() {
            let id = match &self.config.message_id {
                Some(column) => match row.get(column) {
                    Some(Value::String(text)) if !text.is_empty() => text.clone(),
                    Some(Value::Number(number)) => number.to_string(),
                    _ => {
                        return Err(problem(
                            "PLAT-NATS-004",
                            "spec.sink.config.message_id",
                            format!(
                                "column {column} is missing or empty in row {}",
                                self.published + index as u64 + 1
                            ),
                        ));
                    }
                },
                None => format!("{}:{}", self.run_id, self.published + index as u64),
            };
            let body = serde_json::to_vec(row)
                .map_err(|e| problem("PLAT-NATS-005", "sink", e.to_string()))?;
            messages.push((id, body));
        }
        let subject = self.config.subject.clone();
        let count = messages.len() as u64;
        self.runtime.block_on(async move {
            let mut pending: Vec<PublishAckFuture> = Vec::with_capacity(messages.len());
            for (id, body) in messages {
                let mut headers = HeaderMap::new();
                headers.insert(async_nats::header::NATS_MESSAGE_ID, id.as_str());
                let ack = context
                    .publish_with_headers(subject.clone(), headers, body.into())
                    .await
                    .map_err(|e| {
                        problem("PLAT-NATS-002", "sink", format!("publish failed: {e}"))
                    })?;
                pending.push(ack);
            }
            for ack in pending {
                ack.await.map_err(|e| {
                    problem("PLAT-NATS-002", "sink", format!("not acknowledged: {e}"))
                })?;
            }
            Ok::<(), Diagnostic>(())
        })?;
        self.published += count;
        Ok(())
    }

    /// # Errors
    /// Never fails: every message was acknowledged as it was published.
    pub fn commit(self) -> Result<SinkReport, Diagnostic> {
        Ok(SinkReport {
            rows_copied: self.published,
            rows_affected: self.published,
            mode: "publish".into(),
            tls: None,
        })
    }
}

/// Settings of the source.
#[derive(Clone, Debug)]
pub struct NatsSourceConfig {
    pub url: String,
    pub token: Option<String>,
    pub stream: String,
    /// Only messages on this subject (may use wildcards).
    pub subject: Option<String>,
    /// The last stream sequence a committed run delivered.
    pub checkpoint: Option<u64>,
    /// `first` reads the stream from its start on a first run; `new` only what arrives after.
    pub start_new: bool,
    pub max_messages: usize,
    pub batch_size: usize,
    pub wait: std::time::Duration,
    pub metadata: bool,
    pub format: Format,
}

impl NatsSourceConfig {
    /// # Errors
    /// `PLAT-NATS-001` for a missing or malformed setting.
    pub fn parse(config: &Value) -> Result<Self, Diagnostic> {
        let text = |key: &str| config.get(key).and_then(Value::as_str).map(str::to_owned);
        let number =
            |key: &str, default: u64| config.get(key).and_then(Value::as_u64).unwrap_or(default);
        let bad = |key: &str, message: &str| {
            problem(
                "PLAT-NATS-001",
                &format!("spec.source.config.{key}"),
                message,
            )
        };
        let url =
            text("url").ok_or_else(|| bad("url", "give the server as url (nats://host:4222)"))?;
        let stream = text("stream").ok_or_else(|| bad("stream", "name the stream to read"))?;
        let start = text("start").unwrap_or_else(|| "first".into());
        if !["first", "new"].contains(&start.as_str()) {
            return Err(bad("start", "use first or new"));
        }
        let format = Format::parse(&text("format").unwrap_or_else(|| "json".into()))
            .ok_or_else(|| bad("format", "use json or debezium"))?;
        let checkpoint = match config.get("checkpoint").and_then(Value::as_str) {
            Some(text) => Some(
                text.parse::<u64>()
                    .map_err(|_| bad("checkpoint", "the checkpoint is not a stream sequence"))?,
            ),
            None => None,
        };
        let max_messages = number("max_messages", 10_000);
        let batch_size = number("batch_size", 8192);
        if max_messages == 0 || batch_size == 0 {
            return Err(bad(
                "max_messages",
                "max_messages and batch_size must be above zero",
            ));
        }
        Ok(Self {
            url,
            token: text("token"),
            stream,
            subject: text("subject"),
            checkpoint,
            start_new: start == "new",
            max_messages: usize::try_from(max_messages).unwrap_or(usize::MAX),
            batch_size: usize::try_from(batch_size).unwrap_or(8192),
            wait: std::time::Duration::from_millis(number("wait_ms", 2000)),
            format,
            metadata: config
                .get("include_metadata")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        })
    }
}

/// Reads the messages of a stream after the committed sequence.
///
/// The offset is the platform's own checkpoint: a run reads with a throwaway
/// consumer that starts at the checkpoint and acknowledges nothing, so a run
/// that fails before its checkpoint reads the same messages again, and one
/// that completes never does.
pub struct NatsReader {
    batches: std::vec::IntoIter<RecordBatch>,
    rows: u64,
    last: Option<u64>,
}

impl NatsReader {
    /// # Errors
    /// `PLAT-NATS-001` for settings, `-002` when the server cannot be
    /// reached, `-003` for a missing stream, `-007` when messages after the
    /// checkpoint were removed from the stream and `-008` for a message that
    /// is not a JSON object.
    pub fn open(config: &Value) -> Result<Self, Diagnostic> {
        let config = NatsSourceConfig::parse(config)?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| problem("PLAT-NATS-002", "source", e.to_string()))?;
        let (rows, last, _) = runtime.block_on(read(&config))?;
        let count = rows.len() as u64;
        let mut batches = Vec::new();
        for chunk in rows.chunks(config.batch_size) {
            batches.push(rows_to_batch(chunk)?);
        }
        Ok(Self {
            batches: batches.into_iter(),
            rows: count,
            // Skipped messages (tombstones, truncates) still move the offset on.
            last,
        })
    }

    #[must_use]
    pub fn rows_read(&self) -> u64 {
        self.rows
    }

    /// The last stream sequence delivered; the run's checkpoint.
    #[must_use]
    pub fn cursor(&self) -> Option<String> {
        self.last.map(|sequence| sequence.to_string())
    }
}

impl Iterator for NatsReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        self.batches.next().map(Ok)
    }
}

/// Where this run starts reading.
fn start_sequence(
    config: &NatsSourceConfig,
    state: &jetstream::stream::State,
) -> Result<u64, Diagnostic> {
    Ok(match config.checkpoint {
        Some(done) => {
            if state.messages > 0 && done + 1 < state.first_sequence {
                return Err(problem(
                    "PLAT-NATS-007",
                    "spec.source.config.checkpoint",
                    format!(
                        "messages {}..{} were removed from the stream before they were read",
                        done + 1,
                        state.first_sequence - 1
                    ),
                )
                .with_remediation(
                    "raise the stream's retention, or accept the loss by clearing the checkpoint",
                ));
            }
            done + 1
        }
        None if config.start_new => state.last_sequence + 1,
        None => state.first_sequence.max(1),
    })
}

/// What one poll of a stream returned (E19-4): the messages as rows, the sequence of the last one
/// read, and the last sequence in the stream, so the caller can say how far behind it is.
#[derive(Debug)]
pub struct Fetched {
    pub rows: Vec<Row>,
    pub last: Option<u64>,
    pub end: u64,
}

/// Reads one poll's worth of messages as rows, with `_stream_sequence`, `_subject` and
/// `_timestamp` (when the stream stored the message, RFC 3339) on each.
///
/// # Errors
/// As [`NatsReader::open`].
pub fn fetch_rows(config: &Value) -> Result<Fetched, Diagnostic> {
    let mut config = NatsSourceConfig::parse(config)?;
    config.metadata = true;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| problem("PLAT-NATS-002", "source", e.to_string()))?;
    let (rows, last, end) = runtime.block_on(read(&config))?;
    Ok(Fetched { rows, last, end })
}

async fn read(config: &NatsSourceConfig) -> Result<(Vec<Row>, Option<u64>, u64), Diagnostic> {
    let options = match &config.token {
        Some(token) => ConnectOptions::with_token(token.clone()),
        None => ConnectOptions::new(),
    };
    let client = options
        .connect(&config.url)
        .await
        .map_err(|e| problem("PLAT-NATS-002", "source", format!("cannot connect: {e}")))?;
    let context = jetstream::new(client);
    let mut stream = context.get_stream(&config.stream).await.map_err(|e| {
        problem(
            "PLAT-NATS-003",
            "spec.source.config.stream",
            format!("stream {} is not available: {e}", config.stream),
        )
    })?;
    let state = stream
        .info()
        .await
        .map_err(|e| problem("PLAT-NATS-002", "source", e.to_string()))?
        .state
        .clone();
    let start = start_sequence(config, &state)?;
    if state.messages == 0 || start > state.last_sequence {
        return Ok((Vec::new(), None, state.last_sequence));
    }
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            deliver_policy: jetstream::consumer::DeliverPolicy::ByStartSequence {
                start_sequence: start,
            },
            ack_policy: jetstream::consumer::AckPolicy::None,
            filter_subject: config.subject.clone().unwrap_or_default(),
            inactive_threshold: std::time::Duration::from_secs(60),
            ..Default::default()
        })
        .await
        .map_err(|e| {
            problem(
                "PLAT-NATS-002",
                "source",
                format!("cannot create the consumer: {e}"),
            )
        })?;
    let mut messages = consumer
        .fetch()
        .max_messages(config.max_messages)
        .expires(config.wait)
        .messages()
        .await
        .map_err(|e| problem("PLAT-NATS-002", "source", e.to_string()))?;
    let mut rows = Vec::new();
    let mut last = None;
    while let Some(next) = messages.next().await {
        let message = next.map_err(|e| problem("PLAT-NATS-002", "source", e.to_string()))?;
        let info = message
            .info()
            .map_err(|e| problem("PLAT-NATS-002", "source", e.to_string()))?;
        let sequence = info.stream_sequence;
        let stored_at = chrono::DateTime::from_timestamp(
            info.published.unix_timestamp(),
            info.published.nanosecond(),
        );
        last = Some(sequence);
        let Some(mut row) = config
            .format
            .decode(&message.payload, &sequence.to_string())?
        else {
            if sequence >= state.last_sequence {
                break;
            }
            continue;
        };
        if config.metadata {
            row.insert("_stream_sequence".into(), Value::from(sequence));
            row.insert(
                "_subject".into(),
                Value::String(message.subject.to_string()),
            );
            if let Some(at) = stored_at {
                row.insert("_timestamp".into(), Value::String(at.to_rfc3339()));
            }
        }
        rows.push(row);
        if sequence >= state.last_sequence || rows.len() >= config.max_messages {
            break;
        }
    }
    Ok((rows, last, state.last_sequence))
}
