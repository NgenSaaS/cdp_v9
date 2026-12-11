//! Run parameters (E2-6): the same document loads any date range without
//! being edited, and a scheduled job renders with its own fire time.

use std::path::Path;
use std::process::Command;

const EVENTS: &str = "id,day,region\n1,2026-12-01,north\n2,2026-12-02,south\n3,2026-12-03,north\n4,2026-12-04,east\n5,2026-12-05,south\n";

/// The pipeline: a date window over the CSV, written to a file named for it.
fn document(dir: &Path) -> String {
    format!(
        "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: windowed }}
spec:
  lifecycle: one_time
  parameters:
    from: {{ type: date, description: first day to load }}
    to: {{ type: date, default: '2099-01-01', description: day to stop before }}
  source: {{ connector: csv, config: {{ path: '{dir}/events.csv' }} }}
  transformations:
    - {{ type: filter, expression: \"day >= '${{from}}' and day < '${{to}}'\" }}
  sink: {{ connector: parquet, config: {{ path: '{dir}/out-${{from}}.parquet' }} }}
",
        dir = dir.display()
    )
}

fn cli(dir: &Path, args: &[&str]) -> (i32, serde_json::Value) {
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(args)
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .output()
        .unwrap();
    let json = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| {
        serde_json::Value::String(String::from_utf8_lossy(&output.stdout).into_owned())
    });
    (output.status.code().unwrap_or(-1), json)
}

fn evidence(report: &serde_json::Value) -> serde_json::Value {
    let path = Path::new(report["evidence"].as_str().unwrap()).join("evidence.json");
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

#[test]
fn one_document_loads_any_date_range() {
    let dir = std::env::temp_dir().join(format!("cdp-params-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("events.csv"), EVENTS).unwrap();
    let file = dir.join("windowed.yaml");
    std::fs::write(&file, document(&dir)).unwrap();
    let file = file.to_str().unwrap();

    // Two ranges from the same file, unchanged.
    let (code, first) = cli(
        &dir,
        &[
            "run",
            "--json",
            file,
            "--param",
            "from=2026-12-02",
            "--param",
            "to=2026-12-04",
        ],
    );
    assert_eq!(code, 0, "{first}");
    assert_eq!(first["rows_written"], 2, "{first}");
    assert!(dir.join("out-2026-12-02.parquet").exists());
    let recorded = evidence(&first)["parameters"].clone();
    assert_eq!(
        recorded,
        serde_json::json!({ "from": "2026-12-02", "to": "2026-12-04" })
    );

    let (code, second) = cli(&dir, &["run", "--json", file, "--param", "from=2026-12-04"]);
    assert_eq!(code, 0, "{second}");
    assert_eq!(
        second["rows_written"], 2,
        "the default end keeps the rest: {second}"
    );
    assert!(dir.join("out-2026-12-04.parquet").exists());

    // Explain shows the rendered plan.
    let (code, explain) = cli(
        &dir,
        &["explain", "--json", file, "--param", "from=2026-12-01"],
    );
    assert_eq!(code, 0, "{explain}");
    assert!(
        explain.to_string().contains("day >= '2026-12-01'"),
        "{explain}"
    );

    // A missing, undeclared or mistyped value is a configuration error (exit 3).
    for (args, expected) in [
        (vec!["run", "--json", file], "PLAT-PARAM-002"),
        (
            vec![
                "run",
                "--json",
                file,
                "--param",
                "from=2026-12-01",
                "--param",
                "form=x",
            ],
            "PLAT-PARAM-001",
        ),
        (
            vec!["run", "--json", file, "--param", "from=last week"],
            "PLAT-PARAM-003",
        ),
        (
            vec!["validate", "--json", file, "--param", "from"],
            "PLAT-PARAM-003",
        ),
    ] {
        let (code, failed) = cli(&dir, &args);
        assert_eq!(code, 3, "{args:?}: {failed}");
        assert_eq!(
            failed["diagnostics"][0]["code"], expected,
            "{args:?}: {failed}"
        );
    }
    // The failed run still filed its evidence under the pipeline's name.
    assert!(dir.join("evidence/windowed").read_dir().unwrap().count() >= 3);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_built_in_date_follows_as_of() {
    let dir = std::env::temp_dir().join(format!("cdp-params-asof-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("events.csv"), EVENTS).unwrap();
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: yesterday }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 2 * * *' }}\n  source: {{ connector: csv, config: {{ path: '{dir}/events.csv' }} }}\n  transformations:\n    - {{ type: filter, expression: \"day = '${{run.date - 1d}}'\" }}\n  sink: {{ connector: parquet, config: {{ path: '{dir}/daily-${{run.date}}.parquet' }} }}\n",
        dir = dir.display()
    );
    let file = dir.join("yesterday.yaml");
    std::fs::write(&file, yaml).unwrap();
    let (code, report) = cli(
        &dir,
        &[
            "run",
            "--json",
            file.to_str().unwrap(),
            "--as-of",
            "2026-12-04",
        ],
    );
    assert_eq!(code, 0, "{report}");
    assert_eq!(report["rows_written"], 1, "{report}");
    assert!(dir.join("daily-2026-12-04.parquet").exists());
    assert_eq!(evidence(&report)["parameters"]["run.date"], "2026-12-04");
    let _ = std::fs::remove_dir_all(dir);
}

/// A triggered job keeps its values; the worker renders with them and with
/// the job's fire time as `run.date`.
#[cfg(feature = "it")]
#[test]
fn a_job_keeps_its_parameters_and_fire_time() {
    use chrono::{TimeZone, Utc};
    use pipeline_cli::control_plane::{ControlDb, WorkerOptions, check_trigger, run_worker};
    use pipeline_cli::{RunOptions, StateLocation};
    use std::collections::BTreeMap;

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
    let schema = format!("cdp_it_params_{}", std::process::id());
    let dir = std::env::temp_dir().join(format!("cdp-params-job-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("events.csv"), EVENTS).unwrap();
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: regional }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 2 * * *' }}\n  parameters:\n    region: {{ default: north }}\n  source: {{ connector: csv, config: {{ path: '{dir}/events.csv' }} }}\n  transformations:\n    - {{ type: filter, expression: \"region = '${{region}}' and day < '${{run.date}}'\" }}\n  sink: {{ connector: parquet, config: {{ path: '{dir}/${{run.date}}-${{region}}.parquet' }} }}\n",
        dir = dir.display()
    );
    let mut control = control::Control::connect(&url, &schema).unwrap();
    let pipeline = pipeline_cli::validate_yaml(&yaml).unwrap();
    control.register(&pipeline, &yaml, Utc::now()).unwrap();

    let typo = BTreeMap::from([("regoin".to_owned(), "south".to_owned())]);
    let refused = check_trigger(&mut control, "regional", &typo).unwrap_err();
    assert_eq!(refused[0].code, "PLAT-PARAM-001");

    let south = BTreeMap::from([("region".to_owned(), "south".to_owned())]);
    check_trigger(&mut control, "regional", &south).unwrap();
    let fire = Utc.with_ymd_and_hms(2026, 12, 5, 2, 0, 0).unwrap();
    let job = control.trigger_with("regional", fire, &south).unwrap();
    assert_eq!(control.job(job).unwrap().parameters, south);

    let mut options = WorkerOptions::new("it-params");
    options.once = true;
    options.run = RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    };
    let db = ControlDb {
        url: url.clone(),
        schema: schema.clone(),
    };
    let done = run_worker(&db, &options).unwrap();
    assert_eq!(done.succeeded, 1, "{done:?}");
    let row = control.job(job).unwrap();
    assert_eq!(row.rows_written, Some(1), "south rows before 2026-12-05");
    assert!(dir.join("2026-12-05-south.parquet").exists());
    let evidence = control.artifact(job, "evidence.json").unwrap().content;
    let evidence: serde_json::Value = serde_json::from_str(&evidence).unwrap();
    assert_eq!(
        evidence["parameters"],
        serde_json::json!({ "region": "south", "run.date": "2026-12-05" })
    );
    drop(control);
    let mut admin = connectors::pg::connect(&url, &serde_json::Value::Null)
        .unwrap()
        .0;
    admin
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
