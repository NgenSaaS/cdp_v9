//! The NATS `JetStream` sink (E11-4). The stream's own monitoring endpoint
//! (`/jsz`) is the independent witness of how many messages it holds.
#![cfg(feature = "nats")]

use std::path::{Path, PathBuf};
use std::process::Command;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-nats-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn pipeline(dir: &Path, stream: &str, extra: &str) -> PathBuf {
    let path = dir.join("p.yaml");
    std::fs::write(
        &path,
        format!(
            "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: to-nats }}
spec:
  lifecycle: one_time
  source: {{ connector: csv, config: {{ path: '{d}/in.csv' }} }}
  sink:
    connector: nats
    config:
      url: secret://env/CDP_IT_NATS_URL
      subject: {stream}.rows
      stream: {stream}
{extra}",
            d = dir.display()
        ),
    )
    .unwrap();
    path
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

/// Messages held by a stream, from the server's monitoring endpoint.
fn messages(monitor: &str, stream: &str) -> u64 {
    let out = Command::new("curl")
        .args(["-sf", &format!("{monitor}/jsz?streams=true&accounts=true")])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "the monitoring endpoint did not answer"
    );
    let body: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    body["account_details"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|a| a["stream_detail"].as_array().into_iter().flatten())
        .find(|s| s["name"] == stream)
        .map_or(0, |s| s["state"]["messages"].as_u64().unwrap_or(0))
}

fn environment() -> Option<(String, String)> {
    let url = std::env::var("CDP_IT_NATS_URL")
        .ok()
        .filter(|u| !u.is_empty());
    let monitor = std::env::var("CDP_IT_NATS_MONITOR_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() || monitor.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_NATS_URL and CDP_IT_NATS_MONITOR_URL are required"
        );
        return None;
    }
    Some((url.unwrap(), monitor.unwrap()))
}

#[test]
fn every_row_is_a_message_and_a_key_makes_a_rerun_idempotent() {
    let Some((_, monitor)) = environment() else {
        return;
    };
    let dir = scratch("rows");
    let stream = format!("CDP{}", std::process::id());
    let file = pipeline(
        &dir,
        &stream,
        "      create_stream: true\n      message_id: id\n",
    );
    std::fs::write(dir.join("in.csv"), "id,name\n1,ada\n2,grace\n3,edsger\n").unwrap();
    let first = run(&dir, &file);
    assert!(first.status.success(), "{}", text(&first));
    assert_eq!(messages(&monitor, &stream), 3);

    // The same rows again: the stream drops the repeats by message id.
    let again = run(&dir, &file);
    assert!(again.status.success(), "{}", text(&again));
    assert_eq!(messages(&monitor, &stream), 3);

    // One new row is added.
    std::fs::write(dir.join("in.csv"), "id,name\n1,ada\n4,barbara\n").unwrap();
    let more = run(&dir, &file);
    assert!(more.status.success(), "{}", text(&more));
    assert_eq!(messages(&monitor, &stream), 4);
}

#[test]
fn a_missing_stream_is_refused_and_a_missing_key_column_is_reported() {
    let Some((_, _)) = environment() else { return };
    let dir = scratch("refuse");
    std::fs::write(dir.join("in.csv"), "id,name\n1,ada\n").unwrap();
    let missing = format!("NOSUCH{}", std::process::id());
    let output = run(&dir, &pipeline(&dir, &missing, ""));
    assert!(!output.status.success());
    assert!(text(&output).contains("PLAT-NATS-003"), "{}", text(&output));

    let stream = format!("KEY{}", std::process::id());
    let file = pipeline(
        &dir,
        &stream,
        "      create_stream: true\n      message_id: nope\n",
    );
    let output = run(&dir, &file);
    assert!(!output.status.success());
    assert!(text(&output).contains("PLAT-NATS-004"), "{}", text(&output));
}

#[test]
fn a_bad_configuration_is_refused_before_anything_is_sent() {
    let dir = scratch("config");
    std::fs::write(dir.join("in.csv"), "id\n1\n").unwrap();
    let file = pipeline(&dir, "S", "");
    let broken = std::fs::read_to_string(&file)
        .unwrap()
        .replace("subject: S.rows", "subject: 'a.*'");
    std::fs::write(&file, broken).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["run", file.to_str().unwrap()])
        .env("CDP_IT_NATS_URL", "nats://127.0.0.1:1")
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(text(&output).contains("PLAT-NATS-001"), "{}", text(&output));
}

fn reader(dir: &Path, stream: &str, extra: &str) -> PathBuf {
    let path = dir.join("r.yaml");
    std::fs::write(
        &path,
        format!(
            "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: from-nats }}
spec:
  lifecycle: one_time
  source:
    connector: nats
    config:
      url: secret://env/CDP_IT_NATS_URL
      stream: {stream}
      wait_ms: 500
{extra}  sink: {{ connector: parquet, config: {{ path: '{d}/out-{{run_id}}.parquet' }} }}
",
            d = dir.display()
        ),
    )
    .unwrap();
    path
}

fn rows_read(output: &std::process::Output) -> u64 {
    let out = text(output);
    out.split("rows_read=")
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("no rows_read in: {out}"))
}

#[test]
fn a_source_reads_each_message_once_across_runs() {
    let Some((_, _)) = environment() else { return };
    let dir = scratch("source");
    let stream = format!("SRC{}", std::process::id());
    let writer = pipeline(
        &dir,
        &stream,
        "      create_stream: true\n      message_id: id\n",
    );
    std::fs::write(dir.join("in.csv"), "id,name\n1,ada\n2,grace\n3,edsger\n").unwrap();
    let wrote = run(&dir, &writer);
    assert!(wrote.status.success(), "{}", text(&wrote));

    // A small max_messages makes the offset do the work across runs.
    let file = reader(&dir, &stream, "      max_messages: 2\n");
    let first = run(&dir, &file);
    assert!(first.status.success(), "{}", text(&first));
    assert_eq!(rows_read(&first), 2, "{}", text(&first));
    let second = run(&dir, &file);
    assert_eq!(rows_read(&second), 1, "{}", text(&second));
    let third = run(&dir, &file);
    assert!(third.status.success(), "{}", text(&third));
    assert_eq!(rows_read(&third), 0, "{}", text(&third));

    // New messages arrive; only they are read.
    std::fs::write(dir.join("in.csv"), "id,name\n4,barbara\n5,donald\n").unwrap();
    let more = run(&dir, &writer);
    assert!(more.status.success(), "{}", text(&more));
    let fourth = run(&dir, &file);
    assert_eq!(rows_read(&fourth), 2, "{}", text(&fourth));
}

#[test]
fn debezium_events_over_jetstream_become_rows_with_their_operation() {
    let Some((url, _)) = environment() else {
        return;
    };
    let dir = scratch("debezium");
    let stream = format!("DBZ{}", std::process::id());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let client = async_nats::connect(&url).await.unwrap();
        let context = async_nats::jetstream::new(client);
        context
            .create_stream(async_nats::jetstream::stream::Config {
                name: stream.clone(),
                subjects: vec![format!("{stream}.>")],
                ..Default::default()
            })
            .await
            .unwrap();
        for body in [
            r#"{"before":null,"after":{"id":1,"name":"ada"},"op":"c","ts_ms":1}"#,
            r#"{"before":{"id":1,"name":"ada"},"after":{"id":1,"name":"ada l"},"op":"u","ts_ms":2}"#,
            r#"{"before":{"id":1,"name":"ada l"},"after":null,"op":"d","ts_ms":3}"#,
        ] {
            context
                .publish(format!("{stream}.orders"), body.into())
                .await
                .unwrap()
                .await
                .unwrap();
        }
    });
    let file = reader(&dir, &stream, "      format: debezium\n");
    let output = run(&dir, &file);
    assert!(output.status.success(), "{}", text(&output));
    assert_eq!(rows_read(&output), 3, "{}", text(&output));
}
