//! Quality results (E22-1): rule outcomes per run, from the evidence each
//! run kept, equal what `evidence.json` says for the same run.
#![cfg(feature = "it")]

use chrono::Utc;
use control::Control;
use pipeline_cli::control_plane::{ControlDb, WorkerOptions, run_worker};
use pipeline_cli::{RunOptions, StateLocation, validate_yaml};
use serde_json::{Value, json};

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

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn results_match_the_evidence_of_each_run() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_qres_{}", std::process::id());
    let dir = std::env::temp_dir().join(format!("cdp_qres_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let csv = dir.join("people.csv");
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: people }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 2 * * *' }}\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations:\n    - type: quality\n      rules:\n        - {{ name: amount_positive, check: \"amount > 0\", on_fail: warn }}\n        - {{ name: email_present, check: \"email like '%@%'\", on_fail: warn }}\n  sink: {{ connector: parquet, config: {{ path: '{}' }} }}\n",
        csv.display(),
        dir.join("people.parquet").display()
    );
    let mut control = Control::connect(&url, &schema).unwrap();
    let pipeline = validate_yaml(&yaml).unwrap_or_else(|e| panic!("{e:?}"));
    control.register(&pipeline, &yaml, Utc::now()).unwrap();

    let db = ControlDb {
        url: url.clone(),
        schema: schema.clone(),
    };
    let mut options = WorkerOptions::new("it-worker");
    options.once = true;
    options.run = RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    };
    // Two runs with different data, so there is a history.
    let mut jobs = Vec::new();
    for (n, data) in [
        "id,email,amount\n1,a@x.io,10\n2,,5\n3,c@x.io,-1\n4,d@x.io,-2\n",
        "id,email,amount\n1,a@x.io,10\n2,b@x.io,5\n3,c@x.io,-1\n4,d@x.io,2\n",
    ]
    .iter()
    .enumerate()
    {
        std::fs::write(&csv, data).unwrap();
        let at = Utc::now() + chrono::Duration::seconds(i64::try_from(n).unwrap());
        jobs.push(control.trigger("people", at).unwrap());
        let done = run_worker(&db, &options).unwrap();
        assert_eq!((done.succeeded, done.failed), (1, 0), "{done:?}");
    }

    let out = control
        .quality_results("default", None, Some("people"), None, 10)
        .unwrap();
    let runs = out["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 2);
    for run in runs {
        let job = run["job"].as_i64().unwrap();
        let kept = control.artifact(job, "evidence.json").unwrap();
        let evidence: Value = serde_json::from_str(&kept.content).unwrap();
        let from_evidence = evidence["quality"].as_array().unwrap();
        let from_api = run["rules"].as_array().unwrap();
        assert_eq!(from_evidence.len(), from_api.len());
        for (e, a) in from_evidence.iter().zip(from_api) {
            assert_eq!(e["name"], a["name"]);
            assert_eq!(e["checked"], a["checked"]);
            assert_eq!(e["failed"], a["failed"]);
        }
    }
    // Newest run first; its amount rule failed on one of four rows, the older on two.
    let rule = |run: &Value, name: &str| -> Value {
        run["rules"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["name"] == name)
            .cloned()
            .unwrap()
    };
    assert_eq!(rule(&runs[0], "amount_positive")["failed"], 1);
    assert_eq!(rule(&runs[1], "amount_positive")["failed"], 2);
    let trend = out["rules"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["rule"] == "amount_positive")
        .unwrap();
    assert_eq!(trend["direction"], "improving");
    let email = out["rules"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["rule"] == "email_present")
        .unwrap();
    assert_eq!(email["direction"], "improving");
    // One rule only: every run lists just that rule, and the other rule's trend is gone.
    let only = control
        .quality_results("default", None, Some("people"), Some("amount_positive"), 10)
        .unwrap();
    for run in only["runs"].as_array().unwrap() {
        let names: Vec<&Value> = run["rules"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| &r["name"])
            .collect();
        assert_eq!(names, [&json!("amount_positive")]);
    }
    assert!(
        only["rules"]
            .as_array()
            .unwrap()
            .iter()
            .all(|t| t["rule"] == "amount_positive"),
        "{only}"
    );
    // A bad name is refused.
    assert!(
        control
            .quality_results("default", Some("Bad Name"), None, None, 5)
            .is_err()
    );
    drop(control);
    let mut client = connectors::pg::connect(&url, &serde_json::Value::Null)
        .unwrap()
        .0;
    client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
