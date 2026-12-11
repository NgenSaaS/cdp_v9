//! The `RisingWave` executor (E11-5) against a real `RisingWave` and Kafka
//! (docker compose `risingwave` and `kafka`).
#![cfg(feature = "kafka")]

use std::process::Command;

/// `RisingWave` reaches Kafka on the compose network, the test on localhost.
const INSIDE: &str = "kafka:29092";

fn services() -> Option<(String, String)> {
    let kafka = std::env::var("CDP_IT_KAFKA_URL")
        .ok()
        .filter(|u| !u.is_empty());
    let rw = std::env::var("CDP_IT_RISINGWAVE_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if let (Some(k), Some(r)) = (kafka, rw) {
        return Some((k, r));
    }
    assert!(
        std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
        "CDP_IT_KAFKA_URL and CDP_IT_RISINGWAVE_URL are required"
    );
    None
}

fn produce(url: &str, topic: &str, messages: &[&str]) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let client = rskafka::client::ClientBuilder::new(vec![url.to_owned()])
            .build()
            .await
            .unwrap();
        let exists = client
            .list_topics()
            .await
            .unwrap()
            .iter()
            .any(|t| t.name == topic);
        if !exists {
            client
                .controller_client()
                .unwrap()
                .create_topic(topic, 1, 1, 5_000)
                .await
                .unwrap();
        }
        let partition = client
            .partition_client(
                topic.to_owned(),
                0,
                rskafka::client::partition::UnknownTopicHandling::Retry,
            )
            .await
            .unwrap();
        let records = messages
            .iter()
            .map(|m| rskafka::record::Record {
                key: None,
                value: if m.is_empty() {
                    None
                } else {
                    Some(m.as_bytes().to_vec())
                },
                headers: std::collections::BTreeMap::new(),
                timestamp: chrono_now(),
            })
            .collect();
        partition
            .produce(
                records,
                rskafka::client::partition::Compression::NoCompression,
            )
            .await
            .unwrap();
    });
}

fn chrono_now() -> rskafka::chrono::DateTime<rskafka::chrono::Utc> {
    rskafka::chrono::Utc::now()
}

fn definition(name: &str, topic: &str, out: &str, measure: &str) -> String {
    format!(
        "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: {name} }}
spec:
  lifecycle: continuous
  state: {{ checkpoint: true }}
  execution: streaming
  source:
    connector: kafka
    config:
      url: {INSIDE}
      topic: {topic}
      columns: {{ id: bigint, status: varchar, amount: double precision }}
  transformations:
    - type: aggregate
      group_by: [status]
      measures:
        - {{ name: orders, function: count }}
        - {{ name: revenue, function: {measure}, field: amount }}
  sink: {{ connector: kafka, config: {{ url: {INSIDE}, topic: {out} }} }}
"
    )
}

fn streaming(
    action: &str,
    file: &std::path::Path,
    rw: &str,
    from: Option<&std::path::Path>,
) -> String {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"));
    command.args([
        "streaming",
        action,
        file.to_str().unwrap(),
        "--risingwave",
        rw,
    ]);
    if let Some(from) = from {
        command.args(["--from", from.to_str().unwrap()]);
    }
    let output = command.output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "streaming {action} failed: {text}");
    text
}

fn wait_for(rw: &str, sql: &str, expected: &[&[&str]]) {
    let mut client = connectors::pg::connect(rw, &serde_json::Value::Null)
        .unwrap()
        .0;
    let mut last = Vec::new();
    for _ in 0..60 {
        last = client
            .simple_query(sql)
            .unwrap()
            .into_iter()
            .filter_map(|m| match m {
                postgres::SimpleQueryMessage::Row(row) => Some(
                    (0..row.len())
                        .map(|i| row.get(i).unwrap_or("").to_owned())
                        .collect::<Vec<_>>(),
                ),
                _ => None,
            })
            .collect::<Vec<_>>();
        if last
            .iter()
            .map(|r| r.iter().map(String::as_str).collect::<Vec<_>>())
            .collect::<Vec<_>>()
            == expected.iter().map(|r| r.to_vec()).collect::<Vec<_>>()
        {
            return;
        }
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
    panic!("{sql} never returned {expected:?}; last {last:?}");
}

#[test]
fn a_streaming_pipeline_is_deployed_updated_paused_and_dropped() {
    let Some((kafka, rw)) = services() else {
        return;
    };
    let id = std::process::id();
    let topic = format!("cdp-rw-{id}");
    let out = format!("cdp-rw-out-{id}");
    let name = format!("rw-{id}");
    let dir = std::env::temp_dir().join(format!("cdp-rw-{id}"));
    std::fs::create_dir_all(&dir).unwrap();
    produce(
        &kafka,
        &topic,
        &[
            r#"{"id":1,"status":"PAID","amount":10.5}"#,
            r#"{"id":2,"status":"PAID","amount":4.5}"#,
            r#"{"id":3,"status":"OPEN","amount":7.0}"#,
        ],
    );
    let v1 = dir.join("v1.yaml");
    std::fs::write(&v1, definition(&name, &topic, &out, "sum")).unwrap();
    let view = format!("cdp_{}_mv", name.replace('-', "_"));

    let explained = streaming("explain", &v1, &rw, None);
    assert!(explained.contains("CREATE MATERIALIZED VIEW"));

    let deployed = streaming("deploy", &v1, &rw, None);
    assert!(deployed.contains("state=deployed"), "{deployed}");
    // A second deploy changes nothing.
    assert!(streaming("deploy", &v1, &rw, None).contains("state=deployed"));
    wait_for(
        &rw,
        &format!("SELECT status, orders, revenue FROM {view} ORDER BY status"),
        &[&["OPEN", "1", "7"], &["PAID", "2", "15"]],
    );

    // Paused: new messages wait; resumed: they are counted.
    streaming("pause", &v1, &rw, None);
    produce(
        &kafka,
        &topic,
        &[r#"{"id":4,"status":"OPEN","amount":3.0}"#],
    );
    std::thread::sleep(std::time::Duration::from_secs(3));
    wait_for(
        &rw,
        &format!("SELECT orders FROM {view} WHERE status = 'OPEN'"),
        &[&["1"]],
    );
    streaming("resume", &v1, &rw, None);
    wait_for(
        &rw,
        &format!("SELECT orders FROM {view} WHERE status = 'OPEN'"),
        &[&["2"]],
    );

    // Updated: the view is rebuilt from the topic with the new measure.
    let v2 = dir.join("v2.yaml");
    std::fs::write(&v2, definition(&name, &topic, &out, "max")).unwrap();
    let updated = streaming("update", &v2, &rw, Some(&v1));
    assert!(updated.contains("state=deployed"), "{updated}");
    wait_for(
        &rw,
        &format!("SELECT status, revenue FROM {view} ORDER BY status"),
        &[&["OPEN", "7"], &["PAID", "10.5"]],
    );

    let status = streaming("status", &v2, &rw, None);
    assert!(status.contains("state=deployed"), "{status}");
    let dropped = streaming("drop", &v2, &rw, None);
    assert!(dropped.contains("state=absent"), "{dropped}");
    // Dropping again is harmless.
    assert!(streaming("drop", &v2, &rw, None).contains("state=absent"));
}

#[test]
fn what_risingwave_cannot_run_is_refused_without_connecting() {
    let dir = std::env::temp_dir().join(format!("cdp-rw-bad-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("bad.yaml");
    std::fs::write(
        &file,
        definition("bad", "t", "o", "sum").replace(
            "type: aggregate",
            "type: sort\n      by: [id]\n    - type: aggregate",
        ),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["streaming", "explain", file.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let text = String::from_utf8_lossy(&output.stderr).to_string()
        + &String::from_utf8_lossy(&output.stdout);
    assert!(text.contains("PLAT-RW-002"), "{text}");
}
