//! The Kafka source and sink (E11-4) and Debezium decoding (E11-3), against
//! a real broker (docker compose `kafka`).
#![cfg(feature = "kafka")]

use std::path::{Path, PathBuf};
use std::process::Command;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-kafka-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn broker() -> Option<String> {
    let url = std::env::var("CDP_IT_KAFKA_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_KAFKA_URL is required"
        );
    }
    url
}

fn run(dir: &Path, file: &Path) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["run", file.to_str().unwrap()])
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .output()
        .unwrap()
}

fn text(output: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn rows_read(output: &std::process::Output) -> u64 {
    let out = text(output);
    out.split("rows_read=")
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("no rows_read in: {out}"))
}

fn writer(dir: &Path, topic: &str, extra: &str) -> PathBuf {
    let path = dir.join("w.yaml");
    std::fs::write(
        &path,
        format!(
            "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: to-kafka }}
spec:
  lifecycle: one_time
  source: {{ connector: csv, config: {{ path: '{d}/in.csv' }} }}
  sink:
    connector: kafka
    config:
      url: secret://env/CDP_IT_KAFKA_URL
      topic: {topic}
{extra}",
            d = dir.display()
        ),
    )
    .unwrap();
    path
}

fn reader(dir: &Path, topic: &str, extra: &str) -> PathBuf {
    let path = dir.join("r.yaml");
    std::fs::write(
        &path,
        format!(
            "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: from-kafka }}
spec:
  lifecycle: one_time
  source:
    connector: kafka
    config:
      url: secret://env/CDP_IT_KAFKA_URL
      topic: {topic}
      wait_ms: 500
{extra}  sink: {{ connector: parquet, config: {{ path: '{d}/out.parquet' }} }}
",
            d = dir.display()
        ),
    )
    .unwrap();
    path
}

/// The output column as text, read with `PyArrow`; None when it is absent
/// or `PyArrow` is not installed.
fn column(dir: &Path, name: &str) -> Option<Vec<String>> {
    let script = format!(
        "import json, pyarrow.parquet as q\nt = q.read_table('{}/out.parquet')\nprint(json.dumps([str(v) for v in t.column('{name}').to_pylist()]))\n",
        dir.display()
    );
    let out = Command::new("python3")
        .args(["-c", &script])
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| serde_json::from_slice(&out.stdout).ok())
        .flatten()
}

#[test]
fn every_row_is_a_record_and_a_key_column_is_the_record_key() {
    let Some(_) = broker() else { return };
    let dir = scratch("rows");
    let topic = format!("cdp-rows-{}", std::process::id());
    let file = writer(&dir, &topic, "      create_topic: true\n      key: id\n");
    std::fs::write(dir.join("in.csv"), "id,name\n1,ada\n2,grace\n3,edsger\n").unwrap();
    let wrote = run(&dir, &file);
    assert!(wrote.status.success(), "{}", text(&wrote));
    // Read it back through the source, with the key column.
    let read = reader(&dir, &topic, "");
    let first = run(&dir, &read);
    assert!(first.status.success(), "{}", text(&first));
    assert_eq!(rows_read(&first), 3, "{}", text(&first));
    if let Some(names) = column(&dir, "name") {
        assert_eq!(names, ["ada", "grace", "edsger"]);
    }

    // A missing key column is reported, and a missing topic is refused.
    let broken = writer(&dir, &topic, "      key: nope\n");
    let output = run(&dir, &broken);
    assert!(
        text(&output).contains("PLAT-KAFKA-004"),
        "{}",
        text(&output)
    );
    let missing = writer(&dir, &format!("nosuch-{}", std::process::id()), "");
    let output = run(&dir, &missing);
    assert!(
        text(&output).contains("PLAT-KAFKA-003"),
        "{}",
        text(&output)
    );
}

#[test]
fn a_source_reads_each_message_once_across_runs() {
    let Some(_) = broker() else { return };
    let dir = scratch("source");
    let topic = format!("cdp-once-{}", std::process::id());
    let write = writer(&dir, &topic, "      create_topic: true\n");
    std::fs::write(dir.join("in.csv"), "id,name\n1,ada\n2,grace\n3,edsger\n").unwrap();
    assert!(run(&dir, &write).status.success());
    let file = reader(&dir, &topic, "      max_messages: 2\n");
    assert_eq!(rows_read(&run(&dir, &file)), 2);
    assert_eq!(rows_read(&run(&dir, &file)), 1);
    assert_eq!(rows_read(&run(&dir, &file)), 0);
    std::fs::write(dir.join("in.csv"), "id,name\n4,barbara\n5,donald\n").unwrap();
    assert!(run(&dir, &write).status.success());
    assert_eq!(rows_read(&run(&dir, &file)), 2);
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

#[test]
fn debezium_events_become_rows_with_their_operation() {
    let Some(url) = broker() else { return };
    let dir = scratch("debezium");
    let topic = format!("cdp-dbz-{}", std::process::id());
    produce(
        &url,
        &topic,
        &[
            r#"{"before":null,"after":{"id":1,"name":"ada"},"op":"c","ts_ms":1000}"#,
            r#"{"schema":{"type":"struct"},"payload":{"before":{"id":1,"name":"ada"},"after":{"id":1,"name":"ada l"},"op":"u","source":{"ts_ms":2000}}}"#,
            "", // a tombstone carries no row
            r#"{"before":{"id":1,"name":"ada l"},"after":null,"op":"d","ts_ms":3000}"#,
        ],
    );
    let file = reader(&dir, &topic, "      format: debezium\n");
    let output = run(&dir, &file);
    assert!(output.status.success(), "{}", text(&output));
    assert_eq!(rows_read(&output), 3, "{}", text(&output));
    if let Some(ops) = column(&dir, "__op") {
        assert_eq!(ops, ["c", "u", "d"]);
    }

    // Something that is not a change event stops the run with a clear code.
    let bad = format!("cdp-dbz-bad-{}", std::process::id());
    produce(&url, &bad, &[r#"{"id":1}"#]);
    // A fresh state folder: the pipeline's name is shared, so its checkpoint would be too.
    let other = scratch("debezium-bad");
    let output = run(&other, &reader(&other, &bad, "      format: debezium\n"));
    assert!(!output.status.success(), "{}", text(&output));
    assert!(text(&output).contains("PLAT-DBZ-001"), "{}", text(&output));
}

#[test]
fn a_bad_configuration_is_refused_before_anything_is_sent() {
    let dir = scratch("config");
    std::fs::write(dir.join("in.csv"), "id\n1\n").unwrap();
    let file = reader(&dir, "t", "      format: xml\n");
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["run", file.to_str().unwrap()])
        .env("CDP_IT_KAFKA_URL", "127.0.0.1:1")
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        text(&output).contains("PLAT-KAFKA-001"),
        "{}",
        text(&output)
    );
}

// ---- TLS and SASL (a broker that needs both: docker compose `kafka-secure`) ----

/// The secured broker's settings, or None where it is not available.
fn secure() -> Option<String> {
    let url = std::env::var("CDP_IT_KAFKA_SECURE_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_KAFKA_SECURE_URL is required"
        );
    }
    url
}

fn secure_run(dir: &Path, file: &Path) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["run", file.to_str().unwrap()])
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .output()
        .unwrap()
}

/// Config lines for the secured broker; `password` picks right or wrong.
fn secure_config(password: &str, tls: &str) -> String {
    let ca = std::env::var("CDP_IT_KAFKA_SECURE_CA").unwrap_or_default();
    // The variable is relative to the repository root; tests run in the package folder.
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let ca = if Path::new(&ca).is_absolute() {
        ca
    } else {
        root.join(&ca).display().to_string()
    };
    // A CA file only goes with tls: true.
    let ca = if tls.contains("true") {
        format!("      tls_ca_file: '{ca}'\n")
    } else {
        String::new()
    };
    format!(
        "      url: secret://env/CDP_IT_KAFKA_SECURE_URL
{tls}{ca}      sasl:
        mechanism: plain
        username: secret://env/CDP_IT_KAFKA_SECURE_USER
        password: secret://env/{password}
"
    )
}

#[test]
fn a_broker_with_tls_and_sasl_plain_is_written_and_read() {
    let Some(_) = secure() else { return };
    let dir = scratch("secure");
    let topic = format!("cdp-secure-{}", std::process::id());
    std::fs::write(dir.join("in.csv"), "id,name\n1,ada\n2,grace\n").unwrap();
    let write = |password: &str, tls: &str| {
        let path = dir.join(format!("w-{password}-{}.yaml", tls.len()));
        std::fs::write(
            &path,
            format!(
                "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: secure-write }}
spec:
  lifecycle: one_time
  source: {{ connector: csv, config: {{ path: '{d}/in.csv' }} }}
  sink:
    connector: kafka
    config:
{c}      topic: {topic}
      create_topic: true
",
                d = dir.display(),
                c = secure_config(password, tls)
            ),
        )
        .unwrap();
        path
    };
    // The right credentials over TLS publish both rows.
    let published = secure_run(
        &dir,
        &write("CDP_IT_KAFKA_SECURE_PASSWORD", "      tls: true\n"),
    );
    assert!(published.status.success(), "{}", text(&published));

    // And a source reads them back the same way.
    let read = dir.join("r.yaml");
    std::fs::write(
        &read,
        format!(
            "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: secure-read }}
spec:
  lifecycle: one_time
  source:
    connector: kafka
    config:
{c}      topic: {topic}
      wait_ms: 500
  sink: {{ connector: parquet, config: {{ path: '{d}/out.parquet' }} }}
",
            d = dir.display(),
            c = secure_config("CDP_IT_KAFKA_SECURE_PASSWORD", "      tls: true\n")
        ),
    )
    .unwrap();
    let first = secure_run(&dir, &read);
    assert!(first.status.success(), "{}", text(&first));
    assert_eq!(rows_read(&first), 2, "{}", text(&first));

    // A wrong password is refused by the broker, and so is plaintext to a
    // TLS listener; neither leaves a half-written topic or a stack trace.
    let wrong = {
        let file = write("CDP_IT_KAFKA_WRONG", "      tls: true\n");
        Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
            .args(["run", file.to_str().unwrap()])
            .env("CDP_IT_KAFKA_WRONG", "not-the-password")
            .env("CDP_STATE_DIR", dir.join("state-wrong"))
            .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
            .output()
            .unwrap()
    };
    assert!(!wrong.status.success());
    assert!(text(&wrong).contains("PLAT-KAFKA-002"), "{}", text(&wrong));
    assert!(!text(&wrong).contains("not-the-password"));
    let plaintext = secure_run(
        &dir,
        &write("CDP_IT_KAFKA_SECURE_PASSWORD", "      tls: false\n"),
    );
    assert!(!plaintext.status.success());
    assert!(
        text(&plaintext).contains("PLAT-KAFKA-002"),
        "{}",
        text(&plaintext)
    );
}

/// Debezium creates, updates and deletes reach a `PostgreSQL` table as the
/// same changes: the sink's `deletes` marker is the `__op` column.
#[cfg(feature = "it")]
#[test]
fn debezium_changes_are_applied_to_a_table_including_deletes() {
    let (Some(url), Some(pg)) = (
        broker(),
        std::env::var("CDP_IT_PG_URL")
            .ok()
            .filter(|u| !u.is_empty()),
    ) else {
        return;
    };
    let dir = scratch("debezium-table");
    let id = std::process::id();
    let topic = format!("cdp-dbz-table-{id}");
    let table = format!("cdp_dbz_customers_{id}");
    let mut db = connectors::pg::connect(&pg, &serde_json::Value::Null)
        .unwrap()
        .0;
    db.batch_execute(&format!(
        "DROP TABLE IF EXISTS {table};
         CREATE TABLE {table} (id int PRIMARY KEY, name text, __op text, __ts_ms bigint)"
    ))
    .unwrap();
    let names = |db: &mut postgres::Client| -> Vec<String> {
        db.query(
            &format!("SELECT id || ':' || name FROM {table} ORDER BY id"),
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect()
    };
    let file = dir.join("dbz.yaml");
    std::fs::write(
        &file,
        format!(
            "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: dbz-to-table }}
spec:
  lifecycle: one_time
  state: {{ checkpoint: true }}
  source:
    connector: kafka
    config: {{ url: secret://env/CDP_IT_KAFKA_URL, topic: {topic}, format: debezium, wait_ms: 500 }}
  sink:
    connector: postgresql
    config:
      url: secret://env/CDP_IT_PG_URL
      table: {table}
      mode: upsert
      keys: [id]
      deletes: {{ column: __op, value: d }}
"
        ),
    )
    .unwrap();

    produce(
        &url,
        &topic,
        &[
            r#"{"before":null,"after":{"id":1,"name":"ada"},"op":"c","ts_ms":1000}"#,
            r#"{"before":null,"after":{"id":2,"name":"grace"},"op":"c","ts_ms":1001}"#,
            r#"{"before":null,"after":{"id":3,"name":"edsger"},"op":"c","ts_ms":1002}"#,
            r#"{"schema":{"type":"struct"},"payload":{"before":{"id":1,"name":"ada"},"after":{"id":1,"name":"ada l"},"op":"u","ts_ms":2000}}"#,
            r#"{"before":{"id":2,"name":"grace"},"after":null,"op":"d","ts_ms":2001}"#,
            "",
        ],
    );
    let output = run(&dir, &file);
    assert!(output.status.success(), "{}", text(&output));
    assert_eq!(names(&mut db), ["1:ada l", "3:edsger"], "{}", text(&output));

    // A later run applies only what is new: a delete, and a re-created key.
    produce(
        &url,
        &topic,
        &[
            r#"{"before":{"id":3,"name":"edsger"},"after":null,"op":"d","ts_ms":3000}"#,
            r#"{"before":null,"after":{"id":2,"name":"grace h"},"op":"c","ts_ms":3001}"#,
        ],
    );
    let output = run(&dir, &file);
    assert!(output.status.success(), "{}", text(&output));
    assert_eq!(
        names(&mut db),
        ["1:ada l", "2:grace h"],
        "{}",
        text(&output)
    );
    db.batch_execute(&format!("DROP TABLE {table}")).unwrap();
}
