//! Quality rules, evidence bundles and reconciliation (E7) against
//! `docker compose --profile it`.
#![cfg(feature = "it")]

use pipeline_cli::{RunOptions, StateLocation, run_yaml_with};
use serde_json::Value;
use std::time::{SystemTime, UNIX_EPOCH};

fn pg_url() -> Option<String> {
    match std::env::var("CDP_IT_PG_URL") {
        Ok(url) if !url.is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
                "CDP_IT_PG_URL is required"
            );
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
    connectors::pg::connect(url, &Value::Null)
        .expect("connect")
        .0
}

fn options() -> RunOptions {
    RunOptions {
        state: StateLocation::Directory(std::env::temp_dir().join(unique("ev_state"))),
        evidence_dir: std::env::temp_dir().join(unique("ev_bundles")),
        ..RunOptions::default()
    }
}

fn bundle(options: &RunOptions, pipeline: &str) -> (Value, String) {
    let pipeline_dir = options.evidence_dir.join(pipeline);
    let run = std::fs::read_dir(&pipeline_dir)
        .expect("evidence dir")
        .next()
        .expect("one run")
        .expect("entry")
        .path();
    let json = serde_json::from_slice(&std::fs::read(run.join("evidence.json")).expect("json"))
        .expect("parse");
    (
        json,
        std::fs::read_to_string(run.join("evidence.html")).expect("html"),
    )
}

#[test]
fn quality_rules_quarantine_with_reasons_and_evidence_records_every_run() {
    let Some(url) = pg_url() else { return };
    let mut db = db(&url);
    let (target, rejects) = (unique("ev_people"), unique("ev_rejects"));
    db.batch_execute(&format!(
        "CREATE TABLE {target} (id int4 PRIMARY KEY, email text, amount numeric(10,2))"
    ))
    .expect("setup");
    let csv = std::env::temp_dir().join(unique("people.csv"));
    std::fs::write(
        &csv,
        "id,email,amount\n1,a@x.io,10\n2,broken,5\n3,c@x.io,-1\n1,dup@x.io,7\n4,,3\n",
    )
    .expect("csv");
    let yaml = |rules: &str, name: &str| {
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations:\n    - type: quality\n      rules:\n{rules}\n      quarantine: {{ table: {rejects} }}\n  sink: {{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {target}, keys: [id] }} }}\n",
            csv.display()
        )
    };
    let rules = "        - { name: email_valid, check: \"email like '%@%'\", on_fail: quarantine }\n        - { name: one_per_id, unique: [id], on_fail: quarantine }\n        - { name: amount_positive, check: \"amount > 0\", on_fail: warn }";
    let options = options();
    let report = run_yaml_with(&yaml(rules, "ev-quality"), &options).expect("run");
    assert_eq!(
        (report.rows_read, report.rows_written, report.quarantined),
        (5, 2, 3)
    );
    let rows = db
        .query(&format!("SELECT array_to_string(reasons, ','), record->>'id' FROM {rejects} ORDER BY record->>'id', 1"), &[])
        .expect("rejects");
    let found: Vec<(String, String)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(
        found,
        vec![
            ("one_per_id".into(), "1".into()),
            ("email_valid".into(), "2".into()),
            ("email_valid".into(), "4".into())
        ],
        "each rejected row carries its reason codes"
    );
    let (json, html) = bundle(&options, "ev-quality");
    assert_eq!(json["status"], "succeeded");
    assert_eq!(json["counts"]["quarantined_by_rules"], 3);
    assert_eq!(json["counts"]["affected"], 2);
    assert_eq!(
        json["quality"][2]["failed"], 1,
        "warn rule counted amount -1"
    );
    assert_eq!(json["plan_hash"].as_str().map(str::len), Some(64));
    assert!(
        json["explain"]
            .as_str()
            .unwrap_or_default()
            .contains("Executor: NativeRust")
    );
    assert!(html.contains("amount_positive") && html.contains("succeeded"));
    assert!(
        !html.contains("broken") && !html.contains("secret"),
        "the bundle never shows row values or connection settings"
    );

    let failing = "        - { name: amount_positive, check: \"amount > 0\", on_fail: fail }";
    let failed_options = RunOptions {
        evidence_dir: std::env::temp_dir().join(unique("ev_failed")),
        ..options.clone()
    };
    let errors =
        run_yaml_with(&yaml(failing, "ev-quality-fail"), &failed_options).expect_err("fail rule");
    assert_eq!(errors[0].code, "PLAT-QUAL-001");
    let (json, _) = bundle(&failed_options, "ev-quality-fail");
    assert_eq!(
        json["status"], "failed",
        "a failed run still leaves evidence"
    );
    assert_eq!(json["diagnostics"][0]["code"], "PLAT-QUAL-001");
    let count: i64 = db
        .query_one(&format!("SELECT count(*) FROM {target}"), &[])
        .expect("count")
        .get(0);
    assert_eq!(count, 2, "the failed run committed nothing");
    db.batch_execute(&format!("DROP TABLE {target}; DROP TABLE {rejects}"))
        .expect("drop");
    let _ = std::fs::remove_file(csv);
}

#[test]
fn reconciliation_signs_off_matching_loads_and_flags_differences() {
    let Some(url) = pg_url() else { return };
    let mut db = db(&url);
    let (source, target) = (unique("ev_src"), unique("ev_dst"));
    db.batch_execute(&format!(
        "CREATE TABLE {source} (id int8 PRIMARY KEY, amount numeric(12,2), note text, at timestamptz);
         INSERT INTO {source} SELECT g, g * 1.25, 'n' || g, timestamptz '2024-01-01' + g * interval '1 hour' FROM generate_series(1, 1000) g;
         CREATE TABLE {target} (id int8 PRIMARY KEY, amount numeric(12,2), note text, at timestamptz);"
    ))
    .expect("setup");
    let yaml = |name: &str, filter: &str, on_mismatch: &str| {
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {source} }} }}\n  transformations: [{filter}]\n  sink: {{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {target}, keys: [id], reconcile: {{ keys: [id], sums: [amount], hash: [note, at], ranges: 4, on_mismatch: {on_mismatch} }} }} }}\n"
        )
    };
    let options = options();
    run_yaml_with(&yaml("ev-recon", "", "fail"), &options).expect("matching load");
    let (json, html) = bundle(&options, "ev-recon");
    let recon = &json["reconciliation"];
    assert_eq!(recon["passed"], true);
    assert_eq!(recon["ranges"].as_array().map(Vec::len), Some(4));
    assert_eq!(
        recon["ranges"][0]["source_rows"],
        recon["ranges"][0]["target_rows"]
    );
    assert!(html.contains("matched"));

    db.batch_execute(&format!(
        "UPDATE {target} SET note = 'tampered' WHERE id = 900"
    ))
    .expect("tamper");
    let warn_options = RunOptions {
        evidence_dir: std::env::temp_dir().join(unique("ev_warn")),
        ..options.clone()
    };
    run_yaml_with(
        &yaml(
            "ev-recon-warn",
            "{ type: filter, expression: \"id <= 500\" }",
            "warn",
        ),
        &warn_options,
    )
    .expect("warn only");
    let (json, html) = bundle(&warn_options, "ev-recon-warn");
    assert_eq!(
        json["status"], "succeeded",
        "on_mismatch: warn keeps the run successful"
    );
    assert_eq!(
        json["reconciliation"]["passed"], false,
        "row 900 was tampered and is outside the filter"
    );
    assert_eq!(json["diagnostics"][0]["code"], "PLAT-RECON-001");
    assert_eq!(json["diagnostics"][0]["severity"], "warning");
    assert!(html.contains("MISMATCH"));
    db.batch_execute(&format!("DELETE FROM {target} WHERE id > 990"))
        .expect("drop rows");
    let fail_options = RunOptions {
        evidence_dir: std::env::temp_dir().join(unique("ev_fail")),
        ..options
    };
    let errors = run_yaml_with(
        &yaml(
            "ev-recon-fail",
            "{ type: filter, expression: \"id <= 500\" }",
            "fail",
        ),
        &fail_options,
    )
    .expect_err("mismatch");
    assert_eq!(errors[0].code, "PLAT-RECON-001");
    let (json, _) = bundle(&fail_options, "ev-recon-fail");
    let ranges = json["reconciliation"]["ranges"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert!(
        ranges[3]["matches"] == false && ranges[0]["matches"] == true,
        "only the last key range differs"
    );
    db.batch_execute(&format!("DROP TABLE {source}; DROP TABLE {target}"))
        .expect("drop");
}
