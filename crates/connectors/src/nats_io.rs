//! NATS `JetStream` sink (E11-4): one JSON message per row.
//!
//! Every message is published with a `Nats-Msg-Id`, so the stream drops a
//! repeat inside its duplicate window. With `message_id: <column>` that id is
//! the column's value, which makes a rerun of the same rows idempotent; without
//! it the id is `<run id>:<row number>`, which only de-duplicates a retried
//! publish inside one run.
use crate::pg::SinkReport;
use async_nats::jetstream::{self, context::PublishAckFuture};
use async_nats::{ConnectOptions, HeaderMap};
use data_batch::arrow::array::RecordBatch;
use data_batch::rows::batch_to_rows;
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
