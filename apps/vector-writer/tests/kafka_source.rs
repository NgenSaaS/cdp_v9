//! The Kafka source (E29-3) against a real Kafka: messages in, vectors out, and a restart that
//! reads from the saved offsets and nowhere else. The embedding API is a fake; the vector
//! database is an in-memory one that outlives the restart, as a real database would.
#![cfg(feature = "it")]
#![allow(clippy::too_many_lines)]
mod common;
use common::{World, serve};
use rskafka::client::ClientBuilder;
use rskafka::client::partition::{Compression, UnknownTopicHandling};
use rskafka::record::Record;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use vector_writer::embed::{EmbedConfig, Embedder};
use vector_writer::guard::{Guard, GuardConfig};
use vector_writer::kafka::{KafkaConfig, KafkaSource};
use vector_writer::sync::{Checkpoint, Platform, SyncConfig, Syncer};
use vector_writer::target::{Hit, Page, Point, Target, TargetError};

type Held = Arc<Mutex<BTreeMap<String, (Vec<f32>, String)>>>;

struct Mem(Held);

impl Target for Mem {
    fn name(&self) -> &'static str {
        "memory"
    }
    fn ensure(&mut self, _: usize) -> Result<(), TargetError> {
        Ok(())
    }
    fn upsert(&mut self, points: &[Point]) -> Result<(), TargetError> {
        let mut h = self.0.lock().unwrap();
        for p in points {
            h.insert(p.id.clone(), (p.vector.clone(), p.hash.clone()));
        }
        Ok(())
    }
    fn delete(&mut self, ids: &[String]) -> Result<(), TargetError> {
        let mut h = self.0.lock().unwrap();
        for i in ids {
            h.remove(i);
        }
        Ok(())
    }
    fn entries(&mut self, _: Option<&str>, _: usize) -> Result<Page, TargetError> {
        let h = self.0.lock().unwrap();
        Ok(Page {
            entries: h
                .iter()
                .map(|(k, (_, hash))| (k.clone(), hash.clone()))
                .collect(),
            next: None,
        })
    }
    fn nearest(&mut self, _: &[f32], _: usize) -> Result<Vec<Hit>, TargetError> {
        Ok(Vec::new())
    }
}

fn rig(base: &str, brokers: &str, topic: &str, held: &Held, dir: &std::path::Path) -> Syncer {
    let embedder = Embedder::new(
        serde_yaml_ng::from_str::<EmbedConfig>(&format!(
            "provider: openai_compatible\nurl: {base}/v1/embeddings\nmodel: m\nmax_retries: 0\nbatch_size: 50\ndimensions: 4\n"
        ))
        .unwrap(),
    )
    .unwrap();
    let guard = Guard::new(
        serde_yaml_ng::from_str::<GuardConfig>("text_fields: [bio]\nmetadata_fields: [city]\n")
            .unwrap(),
    )
    .unwrap();
    let kafka: KafkaConfig = serde_yaml_ng::from_str(&format!(
        "brokers: ['{brokers}']\ntopic: {topic}\nwait_ms: 200\n"
    ))
    .unwrap();
    let sync: SyncConfig = serde_yaml_ng::from_str(&format!(
        "page_size: 2\ncheckpoint: {}/cp.json\nkafka:\n  brokers: ['{brokers}']\n  topic: {topic}\n  wait_ms: 200\n",
        dir.display()
    ))
    .unwrap();
    Syncer::new(
        Platform {
            url: base.to_owned(),
            token: "unused".into(),
            workspace: "acme".into(),
        },
        sync,
        guard,
        embedder,
        None,
        Box::new(Mem(held.clone())),
        vec![],
        4,
    )
    .unwrap()
    .with_kafka(KafkaSource::new(kafka, None).unwrap())
}

fn record(key: &str, value: Option<&str>) -> Record {
    Record {
        key: Some(key.as_bytes().to_vec()),
        value: value.map(|v| v.as_bytes().to_vec()),
        headers: BTreeMap::new(),
        timestamp: chrono::Utc::now(),
    }
}

#[test]
fn a_restart_reads_from_the_saved_offsets_and_nowhere_else() {
    let brokers = std::env::var("CDP_IT_KAFKA_URL")
        .expect("CDP_IT_KAFKA_URL must point at a Kafka broker (see docker-compose.yml)");
    let topic = format!("vw.it.{}", std::process::id());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let client = rt
        .block_on(ClientBuilder::new(vec![brokers.clone()]).build())
        .unwrap();
    rt.block_on(
        client
            .controller_client()
            .unwrap()
            .create_topic(&topic, 2, 1, 10_000),
    )
    .unwrap();
    let produce = |partition: i32, records: Vec<Record>| {
        rt.block_on(async {
            let pc = client
                .partition_client(topic.clone(), partition, UnknownTopicHandling::Retry)
                .await
                .unwrap();
            pc.produce(records, Compression::NoCompression)
                .await
                .unwrap();
        });
    };

    let world = Arc::new(Mutex::new(World::default()));
    let base = serve(world.clone());
    let dir = std::env::temp_dir().join(format!("vw-kafka-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let held: Held = Arc::default();

    // First run: three customers over two partitions, and one message that is not JSON.
    produce(
        0,
        vec![
            record("a", Some(r#"{"bio":"alpha tea","city":"Oslo"}"#)),
            record("c", Some(r#"{"bio":"gamma","city":"Rome"}"#)),
        ],
    );
    produce(
        1,
        vec![
            record("b", Some(r#"{"bio":"beta","city":"Bern"}"#)),
            record("junk", Some("this is not json")),
        ],
    );
    let mut first = rig(&base, &brokers, &topic, &held, &dir);
    let st = first.run_once().unwrap();
    assert_eq!((st.upserted, st.malformed, st.read), (3, 1, 4), "{st:?}");
    assert_eq!(
        held.lock().unwrap().keys().cloned().collect::<Vec<_>>(),
        vec!["a", "b", "c"]
    );
    let saved = Checkpoint::load(&dir.join("cp.json")).unwrap();
    assert_eq!(
        saved.offsets,
        BTreeMap::from([(0, 2), (1, 2)]),
        "one offset per partition, after the last message read"
    );
    drop(first);

    // The service restarts. New messages: an update, a tombstone, a new customer.
    produce(
        0,
        vec![
            record("a", Some(r#"{"bio":"alpha coffee","city":"Oslo"}"#)),
            record("c", None),
        ],
    );
    produce(
        1,
        vec![record("d", Some(r#"{"bio":"delta","city":"Doha"}"#))],
    );
    world.lock().unwrap().embedded_texts.clear();
    let mut second = rig(&base, &brokers, &topic, &held, &dir);
    let st = second.run_once().unwrap();
    assert_eq!(
        (st.read, st.upserted, st.removed, st.malformed),
        (3, 2, 1, 0),
        "only the three new messages were read: {st:?}"
    );
    assert_eq!(
        held.lock().unwrap().keys().cloned().collect::<Vec<_>>(),
        vec!["a", "b", "d"],
        "c was removed by its tombstone"
    );
    let mut texts = world.lock().unwrap().embedded_texts.clone();
    texts.sort();
    assert_eq!(
        texts.len(),
        2,
        "only the changed and the new customer were embedded: {texts:?}"
    );
    drop(second);

    // Restart again with nothing new: nothing is read, nothing is embedded.
    world.lock().unwrap().embedded_texts.clear();
    let mut third = rig(&base, &brokers, &topic, &held, &dir);
    let st = third.run_once().unwrap();
    assert_eq!((st.read, st.upserted, st.removed), (0, 0, 0), "{st:?}");
    assert_eq!(world.lock().unwrap().embedded_texts.len(), 0);
    assert_eq!(
        third.sweep().unwrap(),
        0,
        "a topic has no platform list to sweep against"
    );

    let _ = rt.block_on(
        client
            .controller_client()
            .unwrap()
            .delete_topic(&topic, 10_000),
    );
    let _ = std::fs::remove_dir_all(&dir);
}
