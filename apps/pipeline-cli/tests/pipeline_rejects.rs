//! Pipeline quarantine in the database (E22-4): rows a pipeline's quality rules remove are kept,
//! masked, in the failed-records store under `pipeline:<name>`, next to the files.
#![cfg(feature = "it")]
use control::Control;
use pipeline_cli::control_plane::{ControlDb, WorkerOptions, run_worker};
use std::path::{Path, PathBuf};
use std::process::Command;

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn cli(args: &[&str], env: &[(&str, &str)]) {
    let output = Command::new(CLI)
        .args(args)
        .envs(env.iter().copied())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn walk(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.extend(walk(&path));
        } else {
            out.push(path);
        }
    }
    out
}

#[test]
fn rows_a_pipeline_quarantines_show_in_the_failed_records_store() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        return;
    };
    let schema = format!("cdp_it_pipeline_rejects_{}", std::process::id());
    let dir = std::env::temp_dir().join(format!("cdp-rejects-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("people.csv"),
        "id,email,city\n1,ada@mail.org,Oslo\n2,not-an-email,Rome\n3,also bad,Lima\n",
    )
    .unwrap();
    let yaml = dir.join("people.yaml");
    std::fs::write(
        &yaml,
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: people }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations:\n    - type: quality\n      rules:\n        - {{ name: email_valid, check: \"email like '%@%'\", on_fail: quarantine }}\n  sink:\n    connector: parquet\n    config: {{ path: '{}' }}\n",
            dir.join("people.csv").display(),
            dir.join("people.parquet").display()
        ),
    )
    .unwrap();
    let env = [
        ("CDP_CONTROL_URL", url.as_str()),
        ("CDP_CONTROL_SCHEMA", schema.as_str()),
    ];
    cli(&["register", "--json", yaml.to_str().unwrap()], &env);
    cli(&["trigger", "--json", "people"], &env);
    let mut options = WorkerOptions::new("rejects-it");
    options.once = true;
    options.run = pipeline_cli::RunOptions {
        state: pipeline_cli::StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..pipeline_cli::RunOptions::default()
    };
    let db = ControlDb {
        url: url.clone(),
        schema: schema.clone(),
    };
    // Register queues a first run and trigger a second; work until the queue is empty.
    let mut runs = 0;
    loop {
        let done = run_worker(&db, &options).unwrap();
        assert_eq!(done.failed, 0);
        if done.succeeded == 0 {
            break;
        }
        runs += done.succeeded;
    }
    assert!(runs >= 1);

    let mut c = Control::connect(&url, &schema).unwrap();
    let failed = c
        .failed_records("default", Some("pipeline:people"), "open", 50, 0)
        .unwrap();
    let records = failed["records"].as_array().unwrap();
    assert_eq!(records.len(), 2 * runs, "{failed}");
    assert_eq!(failed["counts"]["open"], 2 * runs);
    for r in records {
        assert_eq!(r["source"], "pipeline:people");
        assert_eq!(r["rules"][0]["message"], "email_valid", "{r}");
        // The e-mail is personal: it is stored masked, never in clear.
        let email = r["attributes"]["email"].as_str().unwrap();
        assert!(
            email != "not-an-email" && email != "also bad",
            "email kept in clear: {r}"
        );
        // Other values are kept as they are, so the failure can be understood.
        assert!(["Rome", "Lima"].contains(&r["attributes"]["city"].as_str().unwrap()));
    }
    // Another workspace sees nothing, and a row can be dismissed with a note.
    let other = c
        .failed_records("acme", Some("pipeline:people"), "open", 10, 0)
        .unwrap();
    assert_eq!(other["records"].as_array().unwrap().len(), 0);
    let id = records[0]["id"].as_i64().unwrap();
    c.dismiss_failed("default", id, "known bad export").unwrap();
    let after = c
        .failed_records("default", Some("pipeline:people"), "open", 50, 0)
        .unwrap();
    assert_eq!(after["counts"]["open"], 2 * runs - 1, "{after}");
    // The files still have every row.
    let lines: usize = walk(&dir.join("evidence"))
        .iter()
        .filter(|p| p.file_name().is_some_and(|n| n == "quarantine.jsonl"))
        .map(|p| std::fs::read_to_string(p).unwrap().lines().count())
        .sum();
    assert_eq!(lines, 2 * runs);
    let _ = std::fs::remove_dir_all(&dir);
}
