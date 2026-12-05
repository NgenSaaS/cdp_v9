//! Recovery suite (E6-4): a run is killed at every phase, then run again,
//! and the target must hold every row exactly once.
//!
//! The process aborts at a crash point (`CDP_TEST_CRASH_AT`), as a kill
//! would stop it: no unwinding, no clean-up and no lease release. The phases:
//!
//! | Phase | State at the crash |
//! | --- | --- |
//! | `after_first_write` | rows streamed to the sink, nothing committed |
//! | `before_sink_commit` | everything streamed, nothing committed |
//! | `after_sink_commit` | data committed, checkpoint not saved |
//! | `after_checkpoint` | checkpoint saved, files not archived |
//! | `dataset_publish` | one dataset file in place, no manifest |
//!
//! Scenarios: files into a keyed table (with archiving), an incremental
//! table into a keyed table, and files into a partitioned dataset. Append
//! sinks are not covered: a rerun after the sink commit appends again, which
//! the README documents. The suite runs in the integration job and nightly.
#![cfg(feature = "it")]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const PHASES: [&str; 4] = [
    "after_first_write",
    "before_sink_commit",
    "after_sink_commit",
    "after_checkpoint",
];

fn database() -> Option<String> {
    let url = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        eprintln!("skipping: CDP_IT_PG_URL is not set");
    }
    url
}

fn admin(url: &str) -> postgres::Client {
    connectors::pg::connect(url, &serde_json::Value::Null)
        .unwrap()
        .0
}

fn fresh(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-recovery-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn run(dir: &Path, yaml: &str, crash: Option<&str>) -> Output {
    let file = dir.join("pipeline.yaml");
    std::fs::write(&file, yaml).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"));
    command
        .arg("run")
        .arg(&file)
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .env_remove("CDP_TEST_CRASH_AT");
    if let Some(phase) = crash {
        command.env("CDP_TEST_CRASH_AT", phase);
    }
    command.output().unwrap()
}

fn crashed(output: &Output, phase: &str) {
    assert!(
        !output.status.success(),
        "{phase}: the run should have been killed"
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(&format!("crash point {phase}")),
        "{phase}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn succeeded(output: &Output, context: &str) -> String {
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        output.status.success(),
        "{context}: {stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    stdout
}

fn rows(client: &mut postgres::Client, table: &str) -> Vec<(i64, String)> {
    client
        .query(
            &format!("SELECT id, amount::text FROM {table} ORDER BY id"),
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect()
}

fn expected(ids: std::ops::RangeInclusive<i64>) -> Vec<(i64, String)> {
    ids.map(|id| (id, format!("{}.50", id * 10))).collect()
}

#[test]
fn files_into_a_keyed_table_recover_at_every_phase() {
    let Some(url) = database() else {
        return;
    };
    let mut client = admin(&url);
    for phase in PHASES {
        let dir = fresh(&format!("files-{phase}"));
        let table = format!("recovery_files_{}", std::process::id());
        client
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {table}; CREATE TABLE {table} (id bigint PRIMARY KEY, amount numeric(10,2))"
            ))
            .unwrap();
        std::fs::create_dir_all(dir.join("inbox")).unwrap();
        std::fs::write(dir.join("inbox/a.csv"), "id,amount\n1,10.50\n2,20.50\n").unwrap();
        std::fs::write(dir.join("inbox/b.csv"), "id,amount\n3,30.50\n4,40.50\n").unwrap();
        let yaml = format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: recovery-files }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}/inbox/*.csv', batch_size: 1, archive: {{ directory: '{}/archive' }} }} }}\n  transformations:\n    - {{ type: derive, fields: {{ id: 'cast(id as integer)', amount: 'cast(amount as decimal(10,2))' }} }}\n  sink: {{ connector: postgresql, config: {{ url: secret://env/CDP_IT_PG_URL, table: {table}, keys: [id] }} }}\n",
            dir.display(),
            dir.display()
        );
        crashed(&run(&dir, &yaml, Some(phase)), phase);
        let visible = rows(&mut client, &table);
        if phase.starts_with("after_first") || phase.starts_with("before") {
            assert!(
                visible.is_empty(),
                "{phase}: nothing is visible before the commit: {visible:?}"
            );
        }
        succeeded(&run(&dir, &yaml, None), phase);
        assert_eq!(
            rows(&mut client, &table),
            expected(1..=4),
            "{phase}: every row exactly once"
        );
        assert_eq!(
            std::fs::read_dir(dir.join("inbox")).unwrap().count(),
            0,
            "{phase}: inbox emptied"
        );
        assert_eq!(
            std::fs::read_dir(dir.join("archive")).unwrap().count(),
            2,
            "{phase}: both files archived"
        );
        client
            .batch_execute(&format!("DROP TABLE {table}"))
            .unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[test]
fn an_incremental_table_recovers_at_every_phase() {
    let Some(url) = database() else {
        return;
    };
    let mut client = admin(&url);
    let (source, target) = (
        format!("recovery_src_{}", std::process::id()),
        format!("recovery_tgt_{}", std::process::id()),
    );
    for phase in PHASES {
        let dir = fresh(&format!("incremental-{phase}"));
        client
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {source}; DROP TABLE IF EXISTS {target};
                 CREATE TABLE {source} (id bigint PRIMARY KEY, amount numeric(10,2), updated_at timestamptz);
                 CREATE TABLE {target} (id bigint PRIMARY KEY, amount numeric(10,2), updated_at timestamptz);
                 INSERT INTO {source} SELECT g, g * 10 + 0.5, '2026-12-01'::timestamptz + g * interval '1 hour'
                   FROM generate_series(1, 3) g;"
            ))
            .unwrap();
        let yaml = format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: recovery-incremental }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: postgresql, config: {{ url: secret://env/CDP_IT_PG_URL, table: {source}, batch_size: 1, incremental: {{ column: updated_at }} }} }}\n  sink: {{ connector: postgresql, config: {{ url: secret://env/CDP_IT_PG_URL, table: {target}, keys: [id] }} }}\n"
        );
        succeeded(&run(&dir, &yaml, None), "initial load");
        client
            .batch_execute(&format!(
                "INSERT INTO {source} SELECT g, g * 10 + 0.5, '2026-12-01'::timestamptz + g * interval '1 hour'
                   FROM generate_series(4, 6) g;"
            ))
            .unwrap();
        crashed(&run(&dir, &yaml, Some(phase)), phase);
        let resumed = succeeded(&run(&dir, &yaml, None), phase);
        assert!(
            resumed.contains("checkpoint=2026-12-01 06:00:00"),
            "{phase}: {resumed}"
        );
        assert_eq!(
            rows(&mut client, &target),
            expected(1..=6),
            "{phase}: every row exactly once"
        );
        let idle = succeeded(&run(&dir, &yaml, None), phase);
        assert!(
            idle.contains("rows_read=0"),
            "{phase}: the cursor moved past every row: {idle}"
        );
        let _ = std::fs::remove_dir_all(dir);
    }
    client
        .batch_execute(&format!("DROP TABLE {source}; DROP TABLE {target}"))
        .unwrap();
}

#[test]
fn a_partitioned_dataset_recovers_before_its_manifest() {
    for phase in ["after_first_write", "before_sink_commit", "dataset_publish"] {
        let dir = fresh(&format!("dataset-{phase}"));
        std::fs::write(
            dir.join("orders.csv"),
            "id,region\n1,North\n2,South\n3,North\n4,East\n",
        )
        .unwrap();
        let lake = dir.join("lake");
        let yaml = format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: recovery-dataset }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}', batch_size: 1 }} }}\n  sink: {{ connector: parquet, config: {{ path: '{}', partition_by: [region] }} }}\n",
            dir.join("orders.csv").display(),
            lake.display()
        );
        crashed(&run(&dir, &yaml, Some(phase)), phase);
        succeeded(&run(&dir, &yaml, None), phase);
        let manifests: Vec<_> = std::fs::read_dir(lake.join("_manifests"))
            .unwrap()
            .collect();
        assert_eq!(manifests.len(), 1, "{phase}: only the rerun committed");
        let manifest: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(manifests[0].as_ref().unwrap().path()).unwrap(),
        )
        .unwrap();
        assert_eq!(manifest["rows"], 4, "{phase}");
        let listed: Vec<String> = manifest["files"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["path"].as_str().unwrap().to_owned())
            .collect();
        let mut on_disk = Vec::new();
        for region in std::fs::read_dir(&lake).unwrap() {
            let region = region.unwrap().path();
            let name = region.file_name().unwrap().to_string_lossy().into_owned();
            if name.starts_with('_') {
                continue;
            }
            for file in std::fs::read_dir(&region).unwrap() {
                let file = file.unwrap().file_name().to_string_lossy().into_owned();
                on_disk.push(format!("{name}/{file}"));
            }
        }
        on_disk.sort();
        let mut listed = listed;
        listed.sort();
        assert_eq!(on_disk, listed, "{phase}: no file outside the manifest");
        assert!(!lake.join("_staging").exists(), "{phase}: staging cleaned");
        let _ = std::fs::remove_dir_all(dir);
    }
}
