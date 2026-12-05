//! Run state and idempotency (E6-1..3) against `docker compose --profile it`.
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

fn count(db: &mut postgres::Client, table: &str) -> i64 {
    db.query_one(&format!("SELECT count(*) FROM {table}"), &[])
        .expect("count")
        .get(0)
}

fn incremental_pipeline(name: &str, source: &str, target: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '*/15 * * * *' }}\n  source: {{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {source}, incremental: {{ column: updated_at }} }} }}\n  sink: {{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {target}, keys: [id] }} }}\n"
    )
}

#[allow(clippy::too_many_lines)]
/// The process "dies" after the sink commit and before the checkpoint. The
/// next run re-reads from the old cursor; keyed upserts make that safe: no row
/// is lost, none is duplicated, and rows that already arrived do not change.
#[test]
fn kill_after_sink_loses_nothing_and_reruns_change_nothing() {
    let Some(url) = pg_url() else { return };
    let mut db = db(&url);
    let (source, target, name) = (
        unique("st_src"),
        unique("st_dst"),
        unique("st-pipe").replace('_', "-"),
    );
    db.batch_execute(&format!(
        "CREATE TABLE {source} (id int8 PRIMARY KEY, updated_at timestamptz NOT NULL, v text);
         INSERT INTO {source} SELECT g, timestamptz '2024-01-01' + g * interval '1 second', 'v' || g FROM generate_series(1, 100) g;
         CREATE TABLE {target} (id int8 PRIMARY KEY, updated_at timestamptz, v text);"
    ))
    .expect("setup");
    let yaml = incremental_pipeline(&name, &source, &target);
    let state = StateLocation::Postgres(url.clone());
    let crash = RunOptions {
        state: state.clone(),
        fail_after_sink: true,
        ..RunOptions::default()
    };
    let normal = RunOptions {
        state: state.clone(),
        fail_after_sink: false,
        ..RunOptions::default()
    };

    let error = run_yaml_with(&yaml, &crash).expect_err("simulated crash");
    assert_eq!(error[0].code, "PLAT-TEST-001");
    assert_eq!(
        count(&mut db, &target),
        100,
        "the sink committed before the crash"
    );
    assert!(
        state
            .open()
            .expect("store")
            .load(&name)
            .expect("load")
            .is_none(),
        "no checkpoint was saved"
    );

    db.batch_execute(&format!(
        "INSERT INTO {source} SELECT g, timestamptz '2024-01-01' + g * interval '1 second', 'v' || g FROM generate_series(101, 110) g"
    ))
    .expect("new rows");
    let rerun = run_yaml_with(&yaml, &normal).expect("rerun");
    assert_eq!(
        rerun.rows_read, 110,
        "re-reads from the last committed cursor (none)"
    );
    assert_eq!(
        rerun.rows_affected, 10,
        "rows that already arrived are unchanged"
    );
    assert_eq!(
        count(&mut db, &target),
        110,
        "nothing lost, nothing duplicated"
    );
    assert!(
        rerun
            .checkpoint
            .as_deref()
            .is_some_and(|c| c.starts_with("2024-01-01 00:01:50")),
        "{:?}",
        rerun.checkpoint
    );

    let again = run_yaml_with(&yaml, &normal).expect("third run");
    assert_eq!(
        (again.rows_read, again.rows_affected),
        (0, 0),
        "a completed run changes nothing"
    );
    assert_eq!(
        again.checkpoint, rerun.checkpoint,
        "the cursor is kept when nothing new arrives"
    );

    db.batch_execute(&format!(
        "UPDATE {source} SET v = 'changed', updated_at = updated_at + interval '1 day' WHERE id = 5"
    ))
    .expect("update");
    let update = run_yaml_with(&yaml, &normal).expect("fourth run");
    assert_eq!((update.rows_read, update.rows_affected), (1, 1));
    let v: String = db
        .query_one(&format!("SELECT v FROM {target} WHERE id = 5"), &[])
        .expect("v")
        .get(0);
    assert_eq!(v, "changed");

    // A row that commits late with a value just below the cursor is found by the lookback window.
    db.batch_execute(&format!(
        "INSERT INTO {source} VALUES (111, timestamptz '2024-01-02 00:00:04', 'late')"
    ))
    .expect("late row");
    let late_yaml = yaml.replace(
        "incremental: { column: updated_at }",
        "incremental: { column: updated_at, lookback: '10 minutes' }",
    );
    let late = run_yaml_with(&late_yaml, &normal).expect("lookback run");
    assert_eq!(
        late.rows_affected, 1,
        "only the late row changes; re-read rows are skipped"
    );
    assert_eq!(count(&mut db, &target), 111);
    db.batch_execute(&format!("DROP TABLE {source}; DROP TABLE {target}"))
        .expect("drop");
}

#[test]
fn two_runners_cannot_own_one_pipeline() {
    let Some(url) = pg_url() else { return };
    let name = unique("st-lease").replace('_', "-");
    let state = StateLocation::Postgres(url.clone());
    let mut holder = state.open().expect("store");
    let lease = holder.acquire(&name, "runner-a").expect("first lease");
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', query: 'SELECT 1 AS id' }} }}\n  sink: {{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', table: never_written }} }}\n"
    );
    let error = run_yaml_with(
        &yaml,
        &RunOptions {
            state: state.clone(),
            fail_after_sink: false,
            ..RunOptions::default()
        },
    )
    .expect_err("lease is held");
    assert_eq!(error[0].code, "PLAT-STATE-001");
    holder.release(lease).expect("release");
    drop(holder);

    // A runner that dies without releasing (connection closed) frees the pipeline.
    let mut crashed = state.open().expect("store");
    let old_lease = crashed
        .acquire(&name, "runner-b")
        .expect("lease after release");
    drop(crashed);
    let mut next = state.open().expect("store");
    let fresh = next
        .acquire(&name, "runner-c")
        .expect("lease after a crash");
    assert!(fresh.fencing_token > old_lease.fencing_token);
    let mut zombie = state.open().expect("store");
    let checkpoint = state::store::StoredCheckpoint {
        version: state::store::CHECKPOINT_VERSION.into(),
        pipeline: name.clone(),
        position: Some("x".into()),
        run_id: "zombie".into(),
        fencing_token: old_lease.fencing_token,
        rows: 0,
        committed_at: String::new(),
        schema: None,
    };
    assert_eq!(
        zombie
            .commit(&old_lease, &checkpoint)
            .expect_err("fenced")
            .code,
        "PLAT-STATE-002"
    );
    next.release(fresh).expect("release");
}

#[test]
fn replace_mode_swaps_atomically_and_reruns_identically() {
    let Some(url) = pg_url() else { return };
    let mut db = db(&url);
    let target = unique("st_replace");
    db.batch_execute(&format!(
        "CREATE TABLE {target} (id int4, name text); INSERT INTO {target} VALUES (99, 'old')"
    ))
    .expect("setup");
    let directory = std::env::temp_dir().join(unique("cdp_state"));
    let options = RunOptions {
        state: StateLocation::Directory(directory.clone()),
        fail_after_sink: false,
        ..RunOptions::default()
    };
    let csv = std::env::temp_dir().join(unique("replace.csv"));
    std::fs::write(&csv, "id,name\n1,Ada\n2,Bob\n").expect("csv");
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: st-replace }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  sink: {{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {target}, mode: replace }} }}\n",
        csv.display()
    );
    let snapshot = |db: &mut postgres::Client| -> Vec<(i32, String)> {
        db.query(&format!("SELECT id, name FROM {target} ORDER BY id"), &[])
            .expect("rows")
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect()
    };
    run_yaml_with(&yaml, &options).expect("first");
    let first = snapshot(&mut db);
    assert_eq!(
        first,
        vec![(1, "Ada".into()), (2, "Bob".into())],
        "old rows are gone"
    );
    run_yaml_with(&yaml, &options).expect("rerun");
    assert_eq!(snapshot(&mut db), first, "a rerun leaves the same content");
    std::fs::write(&csv, "id,name\n").expect("empty csv");
    run_yaml_with(&yaml, &options).expect("empty");
    assert_eq!(
        count(&mut db, &target),
        0,
        "replacing with nothing empties the target"
    );
    db.batch_execute(&format!("DROP TABLE {target}"))
        .expect("drop");
    let _ = std::fs::remove_dir_all(directory);
    let _ = std::fs::remove_file(csv);
}
