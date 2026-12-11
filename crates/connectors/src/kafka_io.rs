//! Kafka source and sink (E11-4) on a pure-Rust client, one partition per
//! pipeline. The offset is the platform's own checkpoint.
use crate::debezium::Format;
use crate::pg::SinkReport;
use data_batch::arrow::array::RecordBatch;
use data_batch::rows::{Row, batch_to_rows, rows_to_batch};
use platform_core::Diagnostic;
use rskafka::client::partition::{Compression, OffsetAt, PartitionClient, UnknownTopicHandling};
use rskafka::client::{Client, ClientBuilder};
use rskafka::record::Record;
use serde_json::Value;
use std::sync::Arc;

fn problem(code: &str, path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(path, message).with_code(code)
}

fn runtime() -> Result<tokio::runtime::Runtime, Diagnostic> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| problem("PLAT-KAFKA-002", "kafka", e.to_string()))
}

async fn connect(url: &str) -> Result<Client, Diagnostic> {
    let brokers: Vec<String> = url
        .trim_start_matches("kafka://")
        .split(',')
        .map(|b| b.trim().to_owned())
        .filter(|b| !b.is_empty())
        .collect();
    ClientBuilder::new(brokers)
        .build()
        .await
        .map_err(|e| problem("PLAT-KAFKA-002", "kafka", format!("cannot connect: {e}")))
}

async fn partition(
    client: &Client,
    topic: &str,
    index: i32,
    create: bool,
) -> Result<PartitionClient, Diagnostic> {
    if create {
        let exists = client
            .list_topics()
            .await
            .map_err(|e| problem("PLAT-KAFKA-002", "kafka", e.to_string()))?
            .iter()
            .any(|t| t.name == topic);
        if !exists {
            client
                .controller_client()
                .map_err(|e| problem("PLAT-KAFKA-002", "kafka", e.to_string()))?
                .create_topic(topic, index.max(0) + 1, 1, 5_000)
                .await
                .map_err(|e| {
                    problem(
                        "PLAT-KAFKA-003",
                        "kafka",
                        format!("cannot create the topic: {e}"),
                    )
                })?;
        }
    }
    client
        .partition_client(topic.to_owned(), index, UnknownTopicHandling::Error)
        .await
        .map_err(|e| {
            problem(
                "PLAT-KAFKA-003",
                "spec.config.topic",
                format!("topic {topic} partition {index} is not available: {e}"),
            )
            .with_remediation("create the topic, or set create_topic: true on the sink")
        })
}

fn text(config: &Value, key: &str) -> Option<String> {
    config.get(key).and_then(Value::as_str).map(str::to_owned)
}

/// The sink's settings.
#[derive(Clone, Debug)]
pub struct KafkaSinkConfig {
    pub url: String,
    pub topic: String,
    pub partition: i32,
    pub key: Option<String>,
    pub create_topic: bool,
}

impl KafkaSinkConfig {
    /// # Errors
    /// `PLAT-KAFKA-001` for a missing or malformed setting.
    pub fn parse(config: &Value) -> Result<Self, Diagnostic> {
        let bad = |key: &str, message: &str| {
            problem(
                "PLAT-KAFKA-001",
                &format!("spec.sink.config.{key}"),
                message,
            )
        };
        if text(config, "format").is_some_and(|f| f != "json") {
            return Err(bad("format", "the Kafka sink writes json only"));
        }
        Ok(Self {
            url: text(config, "url")
                .ok_or_else(|| bad("url", "give the brokers as url (host:9092[,host:9092])"))?,
            topic: text(config, "topic").ok_or_else(|| bad("topic", "give the topic"))?,
            partition: i32::try_from(config.get("partition").and_then(Value::as_i64).unwrap_or(0))
                .ok()
                .filter(|p| *p >= 0)
                .ok_or_else(|| bad("partition", "use a partition number from 0"))?,
            key: text(config, "key"),
            create_topic: config
                .get("create_topic")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        })
    }
}

/// Publishes a run's rows to one partition, one JSON record per row.
pub struct KafkaSink {
    config: KafkaSinkConfig,
    runtime: tokio::runtime::Runtime,
    target: Option<Arc<PartitionClient>>,
    published: u64,
}

impl KafkaSink {
    /// # Errors
    /// `PLAT-KAFKA-001` for a bad configuration.
    pub fn new(config: &Value) -> Result<Self, Diagnostic> {
        Ok(Self {
            config: KafkaSinkConfig::parse(config)?,
            runtime: runtime()?,
            target: None,
            published: 0,
        })
    }

    /// Publishes every row and waits for the broker's acknowledgement.
    ///
    /// # Errors
    /// `PLAT-KAFKA-002` for a connection or publish failure, `-003` for a
    /// missing topic and `-004` when the key column is missing in a row.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        let rows = batch_to_rows(batch)?;
        let mut records = Vec::with_capacity(rows.len());
        for (index, row) in rows.iter().enumerate() {
            let key = match &self.config.key {
                Some(column) => match row.get(column) {
                    Some(Value::String(t)) if !t.is_empty() => Some(t.clone().into_bytes()),
                    Some(Value::Number(n)) => Some(n.to_string().into_bytes()),
                    _ => {
                        return Err(problem(
                            "PLAT-KAFKA-004",
                            "spec.sink.config.key",
                            format!(
                                "column {column} is missing or empty in row {}",
                                self.published + index as u64 + 1
                            ),
                        ));
                    }
                },
                None => None,
            };
            records.push(Record {
                key,
                value: Some(
                    serde_json::to_vec(row)
                        .map_err(|e| problem("PLAT-KAFKA-005", "sink", e.to_string()))?,
                ),
                headers: std::collections::BTreeMap::new(),
                timestamp: chrono_now(),
            });
        }
        let count = records.len() as u64;
        let config = self.config.clone();
        let existing = self.target.clone();
        let target = self.runtime.block_on(async move {
            let target = if let Some(target) = existing {
                target
            } else {
                let client = connect(&config.url).await?;
                Arc::new(
                    partition(
                        &client,
                        &config.topic,
                        config.partition,
                        config.create_topic,
                    )
                    .await?,
                )
            };
            for chunk in records.chunks(500) {
                target
                    .produce(chunk.to_vec(), Compression::NoCompression)
                    .await
                    .map_err(|e| {
                        problem("PLAT-KAFKA-002", "sink", format!("publish failed: {e}"))
                    })?;
            }
            Ok::<_, Diagnostic>(target)
        })?;
        self.target = Some(target);
        self.published += count;
        Ok(())
    }

    /// # Errors
    /// Never fails: every record was acknowledged as it was published.
    pub fn commit(self) -> Result<SinkReport, Diagnostic> {
        Ok(SinkReport {
            rows_copied: self.published,
            rows_affected: self.published,
            mode: "publish".into(),
            tls: None,
        })
    }
}

fn chrono_now() -> chrono::DateTime<chrono::Utc> {
    chrono::Utc::now()
}

/// The source's settings.
#[derive(Clone, Debug)]
pub struct KafkaSourceConfig {
    pub url: String,
    pub topic: String,
    pub partition: i32,
    /// The last offset a committed run delivered.
    pub checkpoint: Option<i64>,
    pub start_new: bool,
    pub max_messages: usize,
    pub batch_size: usize,
    pub wait_ms: i32,
    pub format: Format,
    pub metadata: bool,
}

impl KafkaSourceConfig {
    /// # Errors
    /// `PLAT-KAFKA-001` for a missing or malformed setting.
    pub fn parse(config: &Value) -> Result<Self, Diagnostic> {
        let bad = |key: &str, message: &str| {
            problem(
                "PLAT-KAFKA-001",
                &format!("spec.source.config.{key}"),
                message,
            )
        };
        let number =
            |key: &str, default: u64| config.get(key).and_then(Value::as_u64).unwrap_or(default);
        let start = text(config, "start").unwrap_or_else(|| "first".into());
        if !["first", "new"].contains(&start.as_str()) {
            return Err(bad("start", "use first or new"));
        }
        let max_messages = number("max_messages", 10_000);
        let batch_size = number("batch_size", 8192);
        if max_messages == 0 || batch_size == 0 {
            return Err(bad(
                "max_messages",
                "max_messages and batch_size must be above zero",
            ));
        }
        Ok(Self {
            url: text(config, "url")
                .ok_or_else(|| bad("url", "give the brokers as url (host:9092[,host:9092])"))?,
            topic: text(config, "topic").ok_or_else(|| bad("topic", "give the topic"))?,
            partition: i32::try_from(config.get("partition").and_then(Value::as_i64).unwrap_or(0))
                .ok()
                .filter(|p| *p >= 0)
                .ok_or_else(|| bad("partition", "use a partition number from 0"))?,
            checkpoint: match text(config, "checkpoint") {
                Some(t) => Some(
                    t.parse::<i64>()
                        .map_err(|_| bad("checkpoint", "the checkpoint is not an offset"))?,
                ),
                None => None,
            },
            start_new: start == "new",
            max_messages: usize::try_from(max_messages).unwrap_or(usize::MAX),
            batch_size: usize::try_from(batch_size).unwrap_or(8192),
            wait_ms: i32::try_from(number("wait_ms", 1000)).unwrap_or(1000),
            format: Format::parse(&text(config, "format").unwrap_or_else(|| "json".into()))
                .ok_or_else(|| bad("format", "use json or debezium"))?,
            metadata: config
                .get("include_metadata")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        })
    }
}

/// Reads a partition after the committed offset.
pub struct KafkaReader {
    batches: std::vec::IntoIter<RecordBatch>,
    rows: u64,
    last: Option<i64>,
}

impl KafkaReader {
    /// # Errors
    /// `PLAT-KAFKA-001` for settings, `-002` when the broker cannot be
    /// reached, `-003` for a missing topic, `-007` when records after the
    /// checkpoint were removed by retention and `PLAT-DBZ-001` for a message
    /// the format cannot read.
    pub fn open(config: &Value) -> Result<Self, Diagnostic> {
        let config = KafkaSourceConfig::parse(config)?;
        let (rows, last) = runtime()?.block_on(read(&config))?;
        let count = rows.len() as u64;
        let mut batches = Vec::new();
        for chunk in rows.chunks(config.batch_size) {
            batches.push(rows_to_batch(chunk)?);
        }
        Ok(Self {
            batches: batches.into_iter(),
            rows: count,
            last,
        })
    }

    #[must_use]
    pub fn rows_read(&self) -> u64 {
        self.rows
    }

    /// The last offset delivered; the run's checkpoint.
    #[must_use]
    pub fn cursor(&self) -> Option<String> {
        self.last.map(|offset| offset.to_string())
    }
}

impl Iterator for KafkaReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        self.batches.next().map(Ok)
    }
}

async fn read(config: &KafkaSourceConfig) -> Result<(Vec<Row>, Option<i64>), Diagnostic> {
    let client = connect(&config.url).await?;
    let target = partition(&client, &config.topic, config.partition, false).await?;
    let fail =
        |e: rskafka::client::error::Error| problem("PLAT-KAFKA-002", "source", e.to_string());
    let earliest = target.get_offset(OffsetAt::Earliest).await.map_err(fail)?;
    let latest = target.get_offset(OffsetAt::Latest).await.map_err(fail)?;
    let mut next = match config.checkpoint {
        Some(done) => {
            if done + 1 < earliest {
                return Err(problem(
                    "PLAT-KAFKA-007",
                    "spec.source.config.checkpoint",
                    format!(
                        "records {}..{} were removed from the topic before they were read",
                        done + 1,
                        earliest - 1
                    ),
                )
                .with_remediation(
                    "raise the topic's retention, or accept the loss by clearing the checkpoint",
                ));
            }
            done + 1
        }
        None if config.start_new => latest,
        None => earliest,
    };
    let mut rows = Vec::new();
    let mut last = None;
    while next < latest && rows.len() < config.max_messages {
        let (records, _) = target
            .fetch_records(next, 1..8_000_000, config.wait_ms)
            .await
            .map_err(fail)?;
        if records.is_empty() {
            break;
        }
        for entry in records {
            if entry.offset >= latest || rows.len() >= config.max_messages {
                break;
            }
            last = Some(entry.offset);
            next = entry.offset + 1;
            let body = entry.record.value.unwrap_or_default();
            if let Some(mut row) = config.format.decode(&body, &entry.offset.to_string())? {
                if config.metadata {
                    row.insert("_offset".into(), Value::from(entry.offset));
                    row.insert("_partition".into(), Value::from(config.partition));
                }
                rows.push(row);
            }
        }
    }
    Ok((rows, last))
}
