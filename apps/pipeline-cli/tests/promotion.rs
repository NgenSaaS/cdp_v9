//! Environment promotion (E9-6): one pipeline version moves dev → test →
//! prod as the same document, and each environment's overlay decides where
//! it reads and writes.
#![cfg(feature = "it")]

use control::Control;
use pipeline_cli::control_plane::{ControlDb, WorkerOptions, run_worker};
use pipeline_cli::{RunOptions, RunParameters, StateLocation};
use std::path::Path;
use std::process::Command;

fn database() -> Option<String> {
    let url = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
    }
    url
}

fn cli(url: &str, schema: &str, args: &[&str]) -> (i32, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(args)
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env_remove("CDP_OVERLAY")
        .output()
        .unwrap();
    (
        output.status.code().unwrap(),
        String::from_utf8(output.stdout).unwrap(),
        String::from_utf8(output.stderr).unwrap(),
    )
}

/// The one document every environment runs. Its paths are the dev ones.
fn document(dir: &Path) -> String {
    format!(
        "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: orders }}
spec:
  lifecycle: scheduled
  schedule: {{ cron: '0 2 * * *' }}
  parameters:
    minimum: {{ type: integer }}
  source: {{ connector: csv, config: {{ path: '{dir}/dev/orders.csv' }} }}
  transformations:
    - {{ type: filter, expression: \"amount >= ${{minimum}}\" }}
  sink: {{ connector: parquet, config: {{ path: '{dir}/dev/orders.parquet' }} }}
",
        dir = dir.display()
    )
}

fn overlay(dir: &Path, environment: &str, minimum: u32) -> String {
    format!(
        "apiVersion: platform/v2
kind: Overlay
metadata: {{ name: {environment} }}
spec:
  parameters: {{ minimum: {minimum} }}
  pipelines:
    orders:
      source: {{ config: {{ path: '{dir}/{environment}/orders.csv' }} }}
      sink: {{ config: {{ path: '{dir}/{environment}/orders.parquet' }} }}
",
        dir = dir.display()
    )
}

#[test]
#[allow(clippy::too_many_lines)]
fn the_same_version_is_promoted_and_each_environment_runs_its_own_overlay() {
    let Some(url) = database() else {
        return;
    };
    let tag = std::process::id();
    let schemas: Vec<String> = ["dev", "test", "prod"]
        .iter()
        .map(|e| format!("cdp_it_promo_{e}_{tag}"))
        .collect();
    let dir = std::env::temp_dir().join(format!("cdp-promotion-{tag}"));
    let _ = std::fs::remove_dir_all(&dir);
    for environment in ["dev", "test", "prod"] {
        std::fs::create_dir_all(dir.join(environment)).unwrap();
    }
    // The same orders, a different amount of them, in every environment.
    for (environment, body) in [
        ("dev", "id,amount\n1,5\n2,50\n3,500\n"),
        ("test", "id,amount\n1,5\n2,50\n3,500\n4,5000\n"),
        (
            "prod",
            "id,amount\n1,5\n2,50\n3,500\n4,5000\n5,50000\n6,1\n7,9000\n",
        ),
    ] {
        std::fs::write(dir.join(environment).join("orders.csv"), body).unwrap();
    }
    let yaml = document(&dir);
    let file = dir.join("orders.yaml");
    std::fs::write(&file, &yaml).unwrap();
    let mut overlays = Vec::new();
    for (environment, minimum) in [("dev", 10), ("test", 100), ("prod", 1000)] {
        let path = dir.join(format!("{environment}-overlay.yaml"));
        std::fs::write(&path, overlay(&dir, environment, minimum)).unwrap();
        overlays.push(path);
    }

    // Registered in dev: the document needs the overlay for its parameter default.
    let (code, _, err) = cli(&url, &schemas[0], &["register", file.to_str().unwrap()]);
    assert_eq!(code, 3, "without the overlay `minimum` has no value: {err}");
    let (code, out, err) = cli(
        &url,
        &schemas[0],
        &[
            "register",
            "--overlay",
            overlays[0].to_str().unwrap(),
            file.to_str().unwrap(),
        ],
    );
    assert_eq!(code, 0, "{out}{err}");

    // Promote: export from dev, import into test and prod.
    let bundle = dir.join("orders.bundle.json");
    let (code, out, err) = cli(
        &url,
        &schemas[0],
        &[
            "export",
            "orders",
            "--environment",
            "dev",
            "--out",
            bundle.to_str().unwrap(),
        ],
    );
    assert_eq!(code, 0, "{out}{err}");
    let mut hashes = Vec::new();
    for (index, environment) in ["test", "prod"].iter().enumerate() {
        let (code, out, err) = cli(
            &url,
            &schemas[index + 1],
            &[
                "import",
                "--json",
                "--overlay",
                overlays[index + 1].to_str().unwrap(),
                bundle.to_str().unwrap(),
            ],
        );
        assert_eq!(code, 0, "{environment}: {out}{err}");
        let imported: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(imported["changed"], true);
        hashes.push(imported["hash"].as_str().unwrap().to_owned());
    }
    assert_eq!(hashes[0], hashes[1], "test and prod hold the same document");
    let dev_hash = cli(&url, &schemas[0], &["export", "orders"]).1;
    let dev_bundle: control::registry::Bundle = serde_json::from_str(&dev_hash).unwrap();
    assert_eq!(dev_bundle.hash, hashes[0], "and so does dev");

    // Byte for byte the same document everywhere, with its origin recorded.
    let mut stored = Vec::new();
    for schema in &schemas {
        let mut control = Control::connect(&url, schema).unwrap();
        stored.push(control.version("orders", 1).unwrap().yaml);
    }
    assert!(stored.iter().all(|y| *y == yaml), "no edits on the way");
    let mut admin = connectors::pg::connect(&url, &serde_json::Value::Null)
        .unwrap()
        .0;
    let origin: Option<String> = admin
        .query_one(
            &format!(
                "SELECT promoted_from FROM {}.pipeline_versions WHERE name = 'orders'",
                schemas[2]
            ),
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(
        origin.as_deref(),
        Some(format!("dev v1 {}", &dev_bundle.hash[..12]).as_str())
    );

    // Importing the same bundle again changes nothing.
    let (code, out, _) = cli(
        &url,
        &schemas[2],
        &[
            "import",
            "--json",
            "--overlay",
            overlays[2].to_str().unwrap(),
            bundle.to_str().unwrap(),
        ],
    );
    assert_eq!(code, 0);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&out).unwrap()["changed"],
        false
    );

    // Each environment runs the same version with its own overlay.
    let mut evidence = Vec::new();
    for (index, environment) in ["dev", "test", "prod"].iter().enumerate() {
        let mut control = Control::connect(&url, &schemas[index]).unwrap();
        let job = control.trigger("orders", chrono::Utc::now()).unwrap();
        let mut options = WorkerOptions::new(format!("promo-{environment}"));
        options.once = true;
        options.run = RunOptions {
            state: StateLocation::Directory(dir.join(format!("{environment}-state"))),
            evidence_dir: dir.join(format!("{environment}-evidence")),
            parameters: RunParameters {
                overlay: Some(pipeline_cli::load_overlay(&overlays[index]).expect("overlay loads")),
                ..RunParameters::default()
            },
            ..RunOptions::default()
        };
        let db = ControlDb {
            url: url.clone(),
            schema: schemas[index].clone(),
        };
        let done = run_worker(&db, &options).unwrap();
        assert_eq!(done.succeeded, 1, "{environment}: {done:?}");
        assert!(
            dir.join(environment).join("orders.parquet").exists(),
            "{environment} wrote to its own path"
        );
        let content = control.artifact(job, "evidence.json").unwrap().content;
        evidence.push((
            control.job(job).unwrap().rows_written,
            serde_json::from_str::<serde_json::Value>(&content).unwrap(),
        ));
    }
    // Dev keeps orders of 10 or more (2 of 3); test 100 or more (2 of 4); prod 1000 or more (3 of 7).
    assert_eq!(
        evidence.iter().map(|(rows, _)| *rows).collect::<Vec<_>>(),
        [Some(2), Some(2), Some(3)]
    );
    for ((_, e), environment) in evidence.iter().zip(["dev", "test", "prod"]) {
        assert_eq!(e["environment"], environment);
        assert_eq!(
            e["document_hash"], hashes[0],
            "the evidence names the one version that ran"
        );
        assert!(e["parameters"]["minimum"].as_str().is_some());
    }
    let overlay_hashes: Vec<&str> = evidence
        .iter()
        .map(|(_, e)| e["overlay_hash"].as_str().unwrap())
        .collect();
    assert_eq!(
        overlay_hashes
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        3,
        "each environment's overlay is identified"
    );
    assert_eq!(
        evidence[1].1["parameters"]["minimum"], "100",
        "the overlay supplied the parameter"
    );

    // A bundle changed after export is refused.
    let tampered = std::fs::read_to_string(&bundle)
        .unwrap()
        .replace("amount >=", "amount >");
    let tampered_path = dir.join("tampered.json");
    std::fs::write(&tampered_path, tampered).unwrap();
    let (code, out, _) = cli(
        &url,
        &schemas[1],
        &["import", "--json", tampered_path.to_str().unwrap()],
    );
    assert_eq!(code, 3, "{out}");
    assert!(out.contains("PLAT-ENV-002"), "{out}");

    for schema in &schemas {
        admin
            .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
            .unwrap();
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn an_overlay_cannot_change_the_logic() {
    let dir = std::env::temp_dir().join(format!("cdp-overlay-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let bad = dir.join("bad.yaml");
    std::fs::write(
        &bad,
        "apiVersion: platform/v2\nkind: Overlay\nmetadata: { name: prod }\nspec:\n  defaults:\n    transformations: []\n",
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["validate", "--json", "--overlay"])
        .arg(&bad)
        .arg(dir.join("p.yaml"))
        .env_remove("CDP_OVERLAY")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(3));
    assert!(String::from_utf8_lossy(&output.stdout).contains("PLAT-ENV-001"));
    // And an overlay file that is missing is an error, not a silent no-op.
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["validate", "--json", "--overlay"])
        .arg(dir.join("absent.yaml"))
        .arg(dir.join("p.yaml"))
        .env_remove("CDP_OVERLAY")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(3));
    assert!(String::from_utf8_lossy(&output.stdout).contains("PLAT-ENV-001"));
    let _ = std::fs::remove_dir_all(dir);
}
