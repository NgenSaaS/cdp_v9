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

fn brokers(url: &str) -> Vec<String> {
    url.trim_start_matches("kafka://")
        .split(',')
        .map(|b| b.trim().to_owned())
        .filter(|b| !b.is_empty())
        .collect()
}

/// How the client secures its connection to the brokers.
///
/// TLS is verified by default for any broker that is not on this machine;
/// plaintext to a remote broker needs `tls: false` together with
/// `CDP_ALLOW_INSECURE_TLS=1` (the same switch as for `PostgreSQL`). SASL
/// credentials never travel over plaintext to a remote broker.
#[derive(Clone)]
pub struct Security {
    tls: bool,
    ca_file: Option<String>,
    sasl: Option<Sasl>,
}

#[derive(Clone)]
struct Sasl {
    mechanism: String,
    username: String,
    password: String,
}

impl std::fmt::Debug for Security {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Security")
            .field("tls", &self.tls)
            .field("ca_file", &self.ca_file)
            .field("sasl", &self.sasl.as_ref().map(|s| s.mechanism.clone()))
            .finish()
    }
}

fn is_local(broker: &str) -> bool {
    let host = broker
        .rsplit_once(':')
        .map_or(broker, |(host, _)| host)
        .trim_matches(['[', ']']);
    matches!(host, "localhost" | "127.0.0.1" | "::1")
}

impl Security {
    /// Reads `tls`, `tls_ca_file` and `sasl: { mechanism, username, password }`.
    ///
    /// # Errors
    /// `PLAT-KAFKA-001` for a malformed setting, `PLAT-TLS-001` for plaintext
    /// to a remote broker (or SASL over it) without the override.
    pub fn parse(config: &Value, url: &str, side: &str) -> Result<Self, Diagnostic> {
        let at = |key: &str| format!("spec.{side}.config.{key}");
        let bad = |key: &str, message: &str| problem("PLAT-KAFKA-001", &at(key), message);
        let all_local = brokers(url).iter().all(|b| is_local(b));
        let tls = match config.get("tls") {
            None => !all_local,
            Some(Value::Bool(flag)) => *flag,
            Some(_) => return Err(bad("tls", "use true or false")),
        };
        let ca_file = text(config, "tls_ca_file");
        if ca_file.is_some() && !tls {
            return Err(bad("tls_ca_file", "a CA file needs tls: true"));
        }
        let sasl = match config.get("sasl") {
            None | Some(Value::Null) => None,
            Some(sasl) => {
                let field = |key: &str| {
                    text(sasl, key)
                        .filter(|v| !v.is_empty())
                        .ok_or_else(|| bad("sasl", &format!("sasl needs {key}")))
                };
                let mechanism = field("mechanism")?.to_ascii_lowercase();
                if !["plain", "scram-sha-256", "scram-sha-512"].contains(&mechanism.as_str()) {
                    return Err(bad(
                        "sasl",
                        "mechanism is plain, scram-sha-256 or scram-sha-512",
                    ));
                }
                Some(Sasl {
                    mechanism,
                    username: field("username")?,
                    password: field("password")?,
                })
            }
        };
        let insecure = std::env::var("CDP_ALLOW_INSECURE_TLS").as_deref() == Ok("1");
        if !tls && !all_local && !insecure {
            return Err(problem(
                "PLAT-TLS-001",
                &at("tls"),
                "plaintext Kafka to a remote broker is not allowed; remove tls: false, or set CDP_ALLOW_INSECURE_TLS=1 for development only",
            ));
        }
        if sasl.is_some() && !tls && !all_local {
            return Err(problem(
                "PLAT-TLS-001",
                &at("sasl"),
                "SASL credentials are not sent over plaintext to a remote broker; use tls: true",
            ));
        }
        Ok(Self { tls, ca_file, sasl })
    }

    fn tls_config(&self) -> Result<Arc<rustls::ClientConfig>, Diagnostic> {
        let mut roots = rustls::RootCertStore::empty();
        if let Some(path) = &self.ca_file {
            let pem = std::fs::read(path).map_err(|e| {
                problem(
                    "PLAT-KAFKA-004",
                    "tls_ca_file",
                    format!("cannot read {path}: {e}"),
                )
            })?;
            let certificates = rustls_pemfile_certs(&pem)?;
            let (added, _) = roots.add_parsable_certificates(certificates);
            if added == 0 {
                return Err(problem(
                    "PLAT-KAFKA-004",
                    "tls_ca_file",
                    format!("{path} holds no certificate"),
                ));
            }
        } else {
            let loaded = rustls_native_certs::load_native_certs();
            roots.add_parsable_certificates(loaded.certs);
        }
        // The ring provider rskafka itself builds on. Its default set lacks
        // post-quantum key exchange, which brokers do not offer yet.
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| problem("PLAT-KAFKA-004", "tls", e.to_string()))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Ok(Arc::new(config))
    }
}

/// The certificates in a PEM file.
fn rustls_pemfile_certs(
    pem: &[u8],
) -> Result<Vec<rustls::pki_types::CertificateDer<'static>>, Diagnostic> {
    use rustls::pki_types::pem::PemObject;
    rustls::pki_types::CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| {
            problem(
                "PLAT-KAFKA-004",
                "tls_ca_file",
                format!("not a PEM certificate file: {e}"),
            )
        })
}

async fn connect(url: &str, security: &Security) -> Result<Client, Diagnostic> {
    let mut builder = ClientBuilder::new(brokers(url));
    if security.tls {
        builder = builder.tls_config(security.tls_config()?);
    }
    if let Some(sasl) = &security.sasl {
        let credentials =
            rskafka::client::Credentials::new(sasl.username.clone(), sasl.password.clone());
        let config = match sasl.mechanism.as_str() {
            "plain" => rskafka::client::SaslConfig::Plain(credentials),
            "scram-sha-256" => rskafka::client::SaslConfig::ScramSha256(credentials),
            _ => rskafka::client::SaslConfig::ScramSha512(credentials),
        };
        builder = builder.sasl_config(config);
    }
    // A listener that never answers (plaintext sent to a TLS port, say) must
    // not hold the run for ever.
    tokio::time::timeout(CONNECT_TIMEOUT, builder.build())
        .await
        .map_err(|_| {
            problem(
                "PLAT-KAFKA-002",
                "kafka",
                format!(
                    "cannot connect: no answer within {} s (is the TLS setting right for this port?)",
                    CONNECT_TIMEOUT.as_secs()
                ),
            )
        })?
        .map_err(|e| problem("PLAT-KAFKA-002", "kafka", format!("cannot connect: {e}")))
}

const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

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
    pub security: Security,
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
        let url = text(config, "url")
            .ok_or_else(|| bad("url", "give the brokers as url (host:9092[,host:9092])"))?;
        let security = Security::parse(config, &url, "sink")?;
        Ok(Self {
            url,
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
            security,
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
                let client = connect(&config.url, &config.security).await?;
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
    pub security: Security,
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
        let url = text(config, "url")
            .ok_or_else(|| bad("url", "give the brokers as url (host:9092[,host:9092])"))?;
        let security = Security::parse(config, &url, "source")?;
        Ok(Self {
            url,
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
            security,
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
        let (rows, last, _) = runtime()?.block_on(read(&config))?;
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

/// What one poll of a topic partition returned (E19-4): the messages as rows, the offset of the
/// last one read, and the offset the partition ends at, so the caller can say how far behind it is.
#[derive(Debug)]
pub struct Fetched {
    pub rows: Vec<Row>,
    pub last: Option<i64>,
    /// The offset the next message will get; a reader that has `last` is `end - 1 - last` behind.
    pub end: i64,
}

/// Reads one poll's worth of messages as rows, with `_offset`, `_partition` and `_timestamp`
/// (the broker's time of the record, RFC 3339) on each.
///
/// # Errors
/// As [`KafkaReader::open`].
pub fn fetch_rows(config: &Value) -> Result<Fetched, Diagnostic> {
    let mut config = KafkaSourceConfig::parse(config)?;
    config.metadata = true;
    let (rows, last, end) = runtime()?.block_on(read(&config))?;
    Ok(Fetched { rows, last, end })
}

async fn read(config: &KafkaSourceConfig) -> Result<(Vec<Row>, Option<i64>, i64), Diagnostic> {
    let client = connect(&config.url, &config.security).await?;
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
                    row.insert(
                        "_timestamp".into(),
                        Value::String(entry.record.timestamp.to_rfc3339()),
                    );
                }
                rows.push(row);
            }
        }
    }
    Ok((rows, last, latest))
}

#[cfg(test)]
mod security_tests {
    use super::*;
    use serde_json::json;

    fn parse(config: &Value) -> Result<Security, Diagnostic> {
        let url = config["url"].as_str().unwrap().to_owned();
        Security::parse(config, &url, "sink")
    }

    #[test]
    fn tls_is_required_for_remote_brokers_and_off_for_this_machine() {
        assert!(!parse(&json!({"url": "localhost:9092"})).unwrap().tls);
        assert!(
            !parse(&json!({"url": "127.0.0.1:9092,[::1]:9093"}))
                .unwrap()
                .tls
        );
        assert!(
            parse(&json!({"url": "broker.example.org:9093"}))
                .unwrap()
                .tls
        );
        assert!(
            parse(&json!({"url": "localhost:9092,broker:9092"}))
                .unwrap()
                .tls
        );
        let refused = parse(&json!({"url": "broker.example.org:9092", "tls": false})).unwrap_err();
        assert_eq!(refused.code, "PLAT-TLS-001");
    }

    #[test]
    fn sasl_needs_a_known_mechanism_and_credentials_and_never_travels_in_plaintext() {
        let ok = parse(&json!({"url": "b.example.org:9093", "sasl":
            {"mechanism": "SCRAM-SHA-512", "username": "u", "password": "p"}}))
        .unwrap();
        assert_eq!(ok.sasl.as_ref().unwrap().mechanism, "scram-sha-512");
        for sasl in [
            json!({"mechanism": "gssapi", "username": "u", "password": "p"}),
            json!({"mechanism": "plain", "username": "u"}),
            json!({"username": "u", "password": "p"}),
        ] {
            let error = parse(&json!({"url": "localhost:9093", "sasl": sasl})).unwrap_err();
            assert_eq!(error.code, "PLAT-KAFKA-001");
        }
        // Local plaintext with SASL is allowed (a development broker); a CA
        // file without TLS is a mistake.
        assert!(
            parse(&json!({"url": "localhost:9092", "sasl":
                {"mechanism": "plain", "username": "u", "password": "p"}}))
            .is_ok()
        );
        assert_eq!(
            parse(&json!({"url": "localhost:9092", "tls_ca_file": "/x.pem"}))
                .unwrap_err()
                .code,
            "PLAT-KAFKA-001"
        );
    }

    #[test]
    fn the_debug_form_never_shows_credentials() {
        let security = parse(&json!({"url": "b.example.org:9093", "sasl":
            {"mechanism": "plain", "username": "alice", "password": "hunter2"}}))
        .unwrap();
        let shown = format!("{security:?}");
        assert!(
            !shown.contains("hunter2") && !shown.contains("alice"),
            "{shown}"
        );
    }

    #[test]
    fn a_ca_file_must_hold_a_certificate() {
        let dir = std::env::temp_dir().join(format!("cdp-kafka-ca-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("empty.pem");
        std::fs::write(&file, "not a certificate").unwrap();
        let security = parse(&json!({"url": "b.example.org:9093",
            "tls_ca_file": file.to_str().unwrap()}))
        .unwrap();
        let error = security.tls_config().unwrap_err();
        assert_eq!(error.code, "PLAT-KAFKA-004");
        let missing = parse(&json!({"url": "b.example.org:9093", "tls_ca_file": "/no/such.pem"}))
            .unwrap()
            .tls_config()
            .unwrap_err();
        assert_eq!(missing.code, "PLAT-KAFKA-004");
    }
}
