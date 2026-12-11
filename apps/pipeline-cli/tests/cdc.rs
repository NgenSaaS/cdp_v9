//! `PostgreSQL` change data capture (E11-2) against `docker compose --profile it`
//! (the compose database runs with `wal_level=logical`).
#![cfg(feature = "it")]

use pipeline_cli::{RunOptions, StateLocation, run_yaml_with};
use std::time::{SystemTime, UNIX_EPOCH};

fn pg_url() -> Option<String> {
    match std::env::var("CDP_IT_PG_URL") {
        Ok(url) if !url.is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
                "CDP_IT_PG_URL is required"
            );
            eprintln!("skipping: CDP_IT_PG_URL is not set");
            None
        }
    }
}

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("{prefix}_{}_{nanos}", std::process::id())
}

fn db(url: &str) -> postgres::Client {
    connectors::pg::connect(url, &serde_json::Value::Null)
        .expect("connect")
        .0
}

fn rows(db: &mut postgres::Client, table: &str) -> Vec<(i32, Option<String>)> {
    db.query(&format!("SELECT id, note FROM {table} ORDER BY id"), &[])
        .expect("select")
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect()
}

fn pipeline(name: &str, source: &str, target: &str, slot: &str) -> String {
    format!(
        "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: {name} }}
spec:
  lifecycle: scheduled
  schedule: {{ cron: '*/15 * * * *' }}
  state: {{ checkpoint: true }}
  source:
    connector: postgresql_cdc
    config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {source}, slot: {slot}, publication: {slot}_pub }}
  sink:
    connector: postgresql
    config:
      url: 'secret://env/CDP_IT_PG_URL'
      table: {target}
      keys: [id]
      deletes: {{ column: _op, value: delete }}
"
    )
}

#[test]
fn changes_are_replicated_in_commit_order() {
    let Some(url) = pg_url() else { return };
    let mut db = db(&url);
    let wal: String = db.query_one("SHOW wal_level", &[]).expect("wal").get(0);
    if wal != "logical" {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "wal_level must be logical"
        );
        eprintln!("skipping: wal_level is {wal}");
        return;
    }
    let (source, target) = (unique("cdc_src"), unique("cdc_dst"));
    let slot = unique("cdc_slot").to_lowercase();
    let name = unique("cdc-pipe").replace('_', "-");
    db.batch_execute(&format!(
        "CREATE TABLE {source} (id int PRIMARY KEY, note text NOT NULL);
         CREATE TABLE {target} (id int PRIMARY KEY, note text NOT NULL);"
    ))
    .expect("setup");
    let yaml = pipeline(&name, &source, &target, &slot);
    let options = |fail_after_sink| RunOptions {
        state: StateLocation::Directory(std::env::temp_dir().join(unique("cdc-state"))),
        fail_after_sink,
        ..RunOptions::default()
    };
    // One state directory for the whole test.
    let state = StateLocation::Directory(std::env::temp_dir().join(unique("cdc-state")));
    let normal = RunOptions {
        state: state.clone(),
        ..options(false)
    };
    let crash = RunOptions {
        state: state.clone(),
        ..options(true)
    };

    // The first run only creates the slot.
    let first = run_yaml_with(&yaml, &normal).expect("create the slot");
    assert_eq!(first.rows_read, 0);

    // Insert, update, delete and a key change, each in its own transaction.
    db.batch_execute(&format!(
        "INSERT INTO {source} VALUES (1, 'a'), (2, 'b'), (3, 'c');
         UPDATE {source} SET note = 'b2' WHERE id = 2;
         DELETE FROM {source} WHERE id = 3;
         INSERT INTO {source} VALUES (4, 'd');
         UPDATE {source} SET id = 5 WHERE id = 4;"
    ))
    .expect("changes");
    let second = run_yaml_with(&yaml, &normal).expect("replicate");
    assert!(second.rows_read >= 5, "{second:?}");
    assert_eq!(
        rows(&mut db, &target),
        [
            (1, Some("a".into())),
            (2, Some("b2".into())),
            (5, Some("d".into()))
        ]
    );
    assert!(second.checkpoint.is_some());

    // Nothing new: nothing read, nothing changed.
    let idle = run_yaml_with(&yaml, &normal).expect("idle");
    assert_eq!(idle.rows_read, 0);

    // A crash after the sink commit and before the checkpoint re-delivers
    // the same transactions, and the keyed sink applies them again harmlessly.
    db.batch_execute(&format!(
        "INSERT INTO {source} VALUES (6, 'f'); DELETE FROM {source} WHERE id = 1;"
    ))
    .expect("more changes");
    let error = run_yaml_with(&yaml, &crash).expect_err("simulated crash");
    assert_eq!(error[0].code, "PLAT-TEST-001");
    let retry = run_yaml_with(&yaml, &normal).expect("redelivery");
    assert!(retry.rows_read >= 2, "{retry:?}");
    assert_eq!(
        rows(&mut db, &target),
        [
            (2, Some("b2".into())),
            (5, Some("d".into())),
            (6, Some("f".into()))
        ]
    );
    assert_eq!(rows(&mut db, &target), rows(&mut db, &source));

    // The slot is moved past what was delivered.
    let again = run_yaml_with(&yaml, &normal).expect("caught up");
    assert_eq!(again.rows_read, 0);

    db.batch_execute(&format!(
        "SELECT pg_drop_replication_slot('{slot}'); DROP PUBLICATION {slot}_pub;
         DROP TABLE {source}; DROP TABLE {target};"
    ))
    .expect("cleanup");
}
