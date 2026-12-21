//! The second source (E29-3): a Kafka topic, usually a pipeline's output, read into the same
//! guardrails, embedding and write path as the platform's feed.
//!
//! A message is JSON. The customer id is the message key, or the `id_field` of the value when the
//! key is empty. A message with no value (a tombstone), or with `"deleted": true`, removes that
//! customer's vector; any other JSON object is the customer's fields. A message that is not
//! JSON, or has no id, is counted and skipped; it never stops the stream, and its content is
//! never logged.
//!
//! The place to resume from is one offset per partition, saved by the caller after each batch is
//! written, so a restart reads from where the last batch ended and a replay writes the same
//! points again. Consent and erasure are the pipeline's to apply before it writes the topic;
//! removal here is by tombstone.
use crate::{ConfigError, resolve_secret_in};
use rskafka::client::partition::{OffsetAt, UnknownTopicHandling};
use rskafka::client::{Client, ClientBuilder};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// Where in the topic to begin when nothing has been saved.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Start {
    /// From the oldest message still on the topic.
    #[default]
    Earliest,
    /// Only messages written from now on.
    Latest,
}

/// How to sign in to the brokers.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SaslConfig {
    /// `plain`, `scram-sha-256` or `scram-sha-512`.
    pub mechanism: String,
    pub username: String,
    /// A `secret://` reference to the password.
    pub password: String,
}

const fn default_wait() -> i32 {
    500
}

fn default_id_field() -> String {
    "id".to_owned()
}

/// The settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaConfig {
    /// `host:port` of one or more brokers.
    pub brokers: Vec<String>,
    pub topic: String,
    /// Partitions to read; every partition of the topic when left out.
    #[serde(default)]
    pub partitions: Option<Vec<i32>>,
    #[serde(default)]
    pub start: Start,
    /// TLS is on unless this is `false`, which is accepted only for brokers on this machine.
    #[serde(default)]
    pub tls: Option<bool>,
    /// A PEM file of certificate authorities, when the brokers' certificates are private.
    #[serde(default)]
    pub tls_ca_file: Option<String>,
    #[serde(default)]
    pub sasl: Option<SaslConfig>,
    /// The field of the message that holds the customer id when the key is empty.
    #[serde(default = "default_id_field")]
    pub id_field: String,
    /// How long a read waits for new messages, in milliseconds, 0 to 5000.
    #[serde(default = "default_wait")]
    pub wait_ms: i32,
}

fn is_local(broker: &str) -> bool {
    let host = broker.rsplit_once(':').map_or(broker, |(h, _)| h);
    host == "localhost" || host == "127.0.0.1" || host == "[::1]"
}

impl KafkaConfig {
    /// Checks the settings.
    ///
    /// # Errors
    /// With the setting at fault.
    pub fn check(&self) -> Result<(), ConfigError> {
        let bad = |m: &str| Err(ConfigError(format!("sync.kafka: {m}")));
        if self.brokers.is_empty()
            || self
                .brokers
                .iter()
                .any(|b| !b.contains(':') || b.contains("://") || b.contains(' '))
        {
            return bad("brokers: one or more host:port");
        }
        if self.topic.is_empty()
            || self.topic.len() > 249
            || !self
                .topic
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
        {
            return bad("topic: letters, digits, '.', '_' or '-'");
        }
        if let Some(p) = &self.partitions
            && (p.is_empty() || p.iter().any(|n| *n < 0))
        {
            return bad("partitions: one or more partition numbers, 0 or more");
        }
        if !(0..=5000).contains(&self.wait_ms) {
            return bad("wait_ms: 0 to 5000");
        }
        if self.id_field.is_empty() {
            return bad("id_field: a field name");
        }
        let all_local = self.brokers.iter().all(|b| is_local(b));
        let tls = self.tls.unwrap_or(!all_local);
        if !tls && !all_local {
            return bad("tls: may be false only for brokers on this machine");
        }
        if let Some(s) = &self.sasl {
            if !matches!(
                s.mechanism.as_str(),
                "plain" | "scram-sha-256" | "scram-sha-512"
            ) {
                return bad("sasl.mechanism: plain, scram-sha-256 or scram-sha-512");
            }
            if !s.password.starts_with("secret://") {
                return bad("sasl.password: must be a secret:// reference, never the password");
            }
            if s.username.is_empty() {
                return bad("sasl.username: a user name");
            }
            if !tls && !all_local {
                return bad("sasl: credentials are not sent without TLS to a remote broker");
            }
        }
        if let Some(f) = &self.tls_ca_file
            && f.is_empty()
        {
            return bad("tls_ca_file: a path");
        }
        Ok(())
    }
}

/// What one message means.
#[derive(Clone, Debug, PartialEq)]
pub enum Decoded {
    Upsert(String, Map<String, Value>),
    Remove(String),
    Malformed,
}

/// Reads one message's key and value.
#[must_use]
pub fn decode(key: Option<&[u8]>, value: Option<&[u8]>, id_field: &str) -> Decoded {
    let key_id = key
        .and_then(|k| std::str::from_utf8(k).ok())
        .filter(|k| !k.is_empty())
        .map(str::to_owned);
    let Some(value) = value.filter(|v| !v.is_empty()) else {
        // A tombstone.
        return key_id.map_or(Decoded::Malformed, Decoded::Remove);
    };
    let Ok(Value::Object(fields)) = serde_json::from_slice::<Value>(value) else {
        return Decoded::Malformed;
    };
    let id = key_id.or_else(|| match fields.get(id_field) {
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        Some(Value::Number(n)) => Some(n.to_string()),
        _ => None,
    });
    let Some(id) = id else {
        return Decoded::Malformed;
    };
    if id.len() > 512 {
        return Decoded::Malformed;
    }
    if fields.get("deleted") == Some(&Value::Bool(true)) {
        return Decoded::Remove(id);
    }
    Decoded::Upsert(id, fields)
}

/// Keeps the last message for each customer, in the order those last messages arrived, so an
/// update followed by a removal (or the reverse) in one batch ends as the topic says.
#[must_use]
pub fn collapse(decoded: Vec<Decoded>) -> Vec<Decoded> {
    let id = |d: &Decoded| match d {
        Decoded::Upsert(i, _) | Decoded::Remove(i) => Some(i.clone()),
        Decoded::Malformed => None,
    };
    let mut last: BTreeMap<String, usize> = BTreeMap::new();
    for (n, d) in decoded.iter().enumerate() {
        if let Some(i) = id(d) {
            last.insert(i, n);
        }
    }
    decoded
        .into_iter()
        .enumerate()
        .filter(|(n, d)| id(d).is_none_or(|i| last.get(&i) == Some(n)))
        .map(|(_, d)| d)
        .collect()
}

/// The saved place: the next offset to read, for each partition.
pub type Offsets = BTreeMap<i32, i64>;

/// What one read brought.
#[derive(Debug, Default)]
pub struct Batch {
    /// Platform-feed shaped events: `{id, type: upsert|remove, attributes}`.
    pub events: Vec<Value>,
    /// The place to resume from once these events are written.
    pub offsets: Offsets,
    /// Messages that were skipped.
    pub malformed: u64,
    /// Messages read, including skipped ones.
    pub read: u64,
    /// Whether the topic held more than this read took.
    pub more: bool,
}

/// A topic, read.
pub struct KafkaSource {
    config: KafkaConfig,
    password: Option<String>,
    runtime: Arc<tokio::runtime::Runtime>,
    client: Option<Client>,
}

fn problem(what: &str, e: impl std::fmt::Display) -> String {
    let detail: String = e.to_string().chars().take(200).collect();
    format!("kafka {what}: {detail}")
}

impl KafkaSource {
    /// Prepares the source; nothing is sent until the first read.
    ///
    /// # Errors
    /// When the settings are wrong or the password's secret has no value.
    pub fn new(config: KafkaConfig, secrets_dir: Option<&str>) -> Result<Self, String> {
        config.check().map_err(|e| e.0)?;
        let password = config
            .sasl
            .as_ref()
            .map(|s| resolve_secret_in(&s.password, secrets_dir))
            .transpose()
            .map_err(|e| e.0)?;
        let runtime = Arc::new(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| problem("runtime", e))?,
        );
        Ok(Self {
            config,
            password,
            runtime,
            client: None,
        })
    }

    fn tls_config(&self) -> Result<Arc<rustls::ClientConfig>, String> {
        let mut roots = rustls::RootCertStore::empty();
        if let Some(path) = &self.config.tls_ca_file {
            use rustls::pki_types::pem::PemObject;
            let pem = std::fs::read(path).map_err(|e| problem("tls_ca_file", e))?;
            let certs = rustls::pki_types::CertificateDer::pem_slice_iter(&pem)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| problem("tls_ca_file", e))?;
            let (added, _) = roots.add_parsable_certificates(certs);
            if added == 0 {
                return Err("kafka tls_ca_file: no certificate in the file".to_owned());
            }
        } else {
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        }
        #[allow(deprecated)] // the provider rskafka itself builds on
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| problem("tls", e))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Ok(Arc::new(config))
    }

    async fn connect(&self) -> Result<Client, String> {
        let all_local = self.config.brokers.iter().all(|b| is_local(b));
        let mut builder = ClientBuilder::new(self.config.brokers.clone());
        if self.config.tls.unwrap_or(!all_local) {
            builder = builder.tls_config(self.tls_config()?);
        }
        if let (Some(s), Some(pw)) = (&self.config.sasl, &self.password) {
            let c = rskafka::client::Credentials::new(s.username.clone(), pw.clone());
            builder = builder.sasl_config(match s.mechanism.as_str() {
                "plain" => rskafka::client::SaslConfig::Plain(c),
                "scram-sha-256" => rskafka::client::SaslConfig::ScramSha256(c),
                _ => rskafka::client::SaslConfig::ScramSha512(c),
            });
        }
        tokio::time::timeout(CONNECT_TIMEOUT, builder.build())
            .await
            .map_err(|_| {
                "kafka connect: no answer within 20 s (is the TLS setting right for this port?)"
                    .to_owned()
            })?
            .map_err(|e| problem("connect", e))
    }

    /// Reads up to `max` messages from the saved place (or the start), across the partitions.
    ///
    /// # Errors
    /// When the brokers cannot be reached, the topic is missing, or messages the saved place
    /// points at have been deleted by the topic's retention before they were read.
    pub fn poll(&mut self, from: &Offsets, max: usize) -> Result<Batch, String> {
        let runtime = Arc::clone(&self.runtime);
        let result = runtime.block_on(self.read(from, max));
        if result.is_err() {
            // A fresh connection next time.
            self.client = None;
        }
        result
    }

    async fn read(&mut self, from: &Offsets, max: usize) -> Result<Batch, String> {
        let client = match self.client.take() {
            Some(c) => c,
            None => self.connect().await?,
        };
        let outcome = self.read_with(&client, from, max).await;
        if outcome.is_ok() {
            self.client = Some(client);
        }
        outcome
    }

    async fn read_with(
        &self,
        client: &Client,
        from: &Offsets,
        max: usize,
    ) -> Result<Batch, String> {
        let topic = &self.config.topic;
        let partitions: Vec<i32> = if let Some(p) = &self.config.partitions {
            p.clone()
        } else {
            let topics = client
                .list_topics()
                .await
                .map_err(|e| problem("list topics", e))?;
            let t = topics
                .iter()
                .find(|t| &t.name == topic)
                .ok_or_else(|| format!("kafka: topic {topic} does not exist"))?;
            t.partitions.iter().copied().collect()
        };
        let max = u64::try_from(max).unwrap_or(u64::MAX);
        let mut batch = Batch {
            offsets: from.clone(),
            ..Batch::default()
        };
        let mut decoded: Vec<Decoded> = Vec::new();
        // Every partition gets a starting place before any is read, so a topic read from its
        // end (`start: latest`) does not skip what arrives on a partition not reached yet.
        let mut plan = Vec::new();
        for p in partitions {
            let pc = client
                .partition_client(topic.clone(), p, UnknownTopicHandling::Error)
                .await
                .map_err(|e| problem(&format!("partition {p}"), e))?;
            let earliest = pc
                .get_offset(OffsetAt::Earliest)
                .await
                .map_err(|e| problem("offsets", e))?;
            let latest = pc
                .get_offset(OffsetAt::Latest)
                .await
                .map_err(|e| problem("offsets", e))?;
            let next = match from.get(&p) {
                Some(n) if *n < earliest => {
                    return Err(format!(
                        "kafka: partition {p}: messages {n}..{} were removed from the topic before they were read; raise its retention, or accept the loss by deleting the checkpoint's offsets",
                        earliest - 1
                    ));
                }
                Some(n) => *n,
                None if self.config.start == Start::Latest => latest,
                None => earliest,
            };
            batch.offsets.insert(p, next);
            plan.push((p, pc, next, latest));
        }
        for (p, pc, mut next, latest) in plan {
            while next < latest && batch.read < max {
                let (records, _) = pc
                    .fetch_records(next, 1..8_000_000, self.config.wait_ms)
                    .await
                    .map_err(|e| problem("read", e))?;
                if records.is_empty() {
                    break;
                }
                for r in records {
                    if r.offset >= latest || batch.read >= max {
                        break;
                    }
                    batch.read += 1;
                    next = r.offset + 1;
                    match decode(
                        r.record.key.as_deref(),
                        r.record.value.as_deref(),
                        &self.config.id_field,
                    ) {
                        Decoded::Malformed => batch.malformed += 1,
                        d => decoded.push(d),
                    }
                }
            }
            batch.offsets.insert(p, next);
            if next < latest {
                batch.more = true;
            }
        }
        batch.events = collapse(decoded)
            .into_iter()
            .map(|d| match d {
                Decoded::Upsert(id, attrs) => {
                    json!({"id": id, "type": "upsert", "attributes": attrs})
                }
                Decoded::Remove(id) => json!({"id": id, "type": "remove"}),
                Decoded::Malformed => Value::Null,
            })
            .collect();
        Ok(batch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(y: &str) -> Result<KafkaConfig, String> {
        let c: KafkaConfig = serde_yaml_ng::from_str(y).map_err(|e| e.to_string())?;
        c.check().map_err(|e| e.0)?;
        Ok(c)
    }

    #[test]
    fn a_message_is_an_upsert_a_removal_or_skipped() {
        let k = Some(&b"c-1"[..]);
        let v = Some(&br#"{"bio":"likes tea","city":"Oslo"}"#[..]);
        let Decoded::Upsert(id, f) = decode(k, v, "id") else {
            panic!("an upsert")
        };
        assert_eq!((id.as_str(), f["city"].as_str()), ("c-1", Some("Oslo")));
        // The id from the value when there is no key; numbers become text.
        assert_eq!(
            decode(None, Some(&br#"{"id":42,"bio":"x"}"#[..]), "id"),
            Decoded::Upsert(
                "42".to_owned(),
                json!({"id":42,"bio":"x"}).as_object().unwrap().clone()
            )
        );
        // A tombstone and an explicit deleted flag remove.
        assert_eq!(decode(k, None, "id"), Decoded::Remove("c-1".to_owned()));
        assert_eq!(
            decode(k, Some(b""), "id"),
            Decoded::Remove("c-1".to_owned())
        );
        assert_eq!(
            decode(k, Some(&br#"{"deleted":true}"#[..]), "id"),
            Decoded::Remove("c-1".to_owned())
        );
        // Not JSON, not an object, no id, a tombstone with no key, an id that is too long.
        for (key, value) in [
            (k, Some(&b"not json"[..])),
            (k, Some(&b"[1,2]"[..])),
            (None, Some(&br#"{"bio":"x"}"#[..])),
            (None, None),
            (Some(&[0xff, 0xfe][..]), Some(&br#"{"bio":"x"}"#[..])),
        ] {
            assert_eq!(decode(key, value, "id"), Decoded::Malformed);
        }
        let long = "x".repeat(513);
        assert_eq!(
            decode(Some(long.as_bytes()), Some(&b"{}"[..]), "id"),
            Decoded::Malformed
        );
    }

    #[test]
    fn the_last_message_for_a_customer_wins() {
        let up = |i: &str, n: i64| {
            Decoded::Upsert(i.to_owned(), json!({"n": n}).as_object().unwrap().clone())
        };
        let out = collapse(vec![
            up("a", 1),
            up("b", 1),
            up("a", 2),
            Decoded::Remove("b".to_owned()),
            up("c", 1),
        ]);
        assert_eq!(
            out,
            vec![up("a", 2), Decoded::Remove("b".to_owned()), up("c", 1)]
        );
    }

    #[test]
    fn a_sync_reads_the_feed_or_a_topic_not_both() {
        let sync = |y: &str| -> Result<(), String> {
            serde_yaml_ng::from_str::<crate::sync::SyncConfig>(y)
                .map_err(|e| e.to_string())?
                .check()
                .map_err(|e| e.0)
        };
        let k = "kafka: {brokers: ['localhost:9092'], topic: t}\n";
        assert!(sync(&format!("checkpoint: /tmp/c.json\n{k}")).is_ok());
        assert!(sync("checkpoint: /tmp/c.json\npurpose: p\n").is_ok());
        assert!(
            sync(&format!("checkpoint: /tmp/c.json\npurpose: p\n{k}"))
                .unwrap_err()
                .contains("two different sources")
        );
        assert!(
            sync("checkpoint: /tmp/c.json\n")
                .unwrap_err()
                .contains("purpose")
        );
        assert!(
            sync("checkpoint: /tmp/c.json\nkafka: {brokers: [], topic: t}\n")
                .unwrap_err()
                .contains("brokers")
        );
    }

    #[test]
    fn the_settings_are_checked() {
        let ok = "brokers: [localhost:9092]\ntopic: customers.out\n";
        assert!(cfg(ok).is_ok());
        assert!(
            cfg("brokers: []\ntopic: t\n")
                .unwrap_err()
                .contains("brokers")
        );
        assert!(
            cfg("brokers: ['kafka://b:9092']\ntopic: t\n")
                .unwrap_err()
                .contains("brokers")
        );
        assert!(
            cfg("brokers: [b:9092]\ntopic: 'a b'\n")
                .unwrap_err()
                .contains("topic")
        );
        assert!(
            cfg("brokers: [b:9092]\ntopic: t\ntls: false\n")
                .unwrap_err()
                .contains("tls")
        );
        assert!(
            cfg("brokers: [b:9092]\ntopic: t\nwait_ms: 99999\n")
                .unwrap_err()
                .contains("wait_ms")
        );
        assert!(
            cfg("brokers: [b:9092]\ntopic: t\npartitions: []\n")
                .unwrap_err()
                .contains("partitions")
        );
        assert!(
            cfg(
                "brokers: [b:9092]\ntopic: t\nsasl: {mechanism: plain, username: u, password: pw}\n"
            )
            .unwrap_err()
            .contains("secret://")
        );
        assert!(
            cfg("brokers: [b:9092]\ntopic: t\nsasl: {mechanism: gssapi, username: u, password: 'secret://env/P'}\n")
                .unwrap_err()
                .contains("mechanism")
        );
        assert!(
            cfg("brokers: [localhost:9092]\ntopic: t\ntls: false\nsasl: {mechanism: scram-sha-512, username: u, password: 'secret://env/P'}\n")
                .is_ok()
        );
        assert!(
            cfg(&format!("{ok}colour: red\n"))
                .unwrap_err()
                .contains("colour")
        );
    }
}
