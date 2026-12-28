//! Data-quality anomalies learned from each dataset's own history (E38-5): after five runs, a
//! run that writes far fewer rows, or a column that starts to go empty, is reported with the range
//! that was expected; a dataset not written for much longer than usual is late; a client sees
//! and acknowledges its own.
#![cfg(feature = "it")]
use chrono::{Duration, Utc};
use control::Control;
use control::anomalies::Anomaly;
use control::catalog::{DatasetFacts, RunLineage};
use control::queue::Outcome;
use std::collections::BTreeMap;

fn doc(name: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '/tmp/in.csv' }} }}\n  sink: {{ connector: parquet, config: {{ path: '/tmp/out.parquet' }} }}\n"
    )
}

/// One finished run that wrote `rows` rows with `nulls` nulls in `email`.
fn run(c: &mut Control, key: &str, at: chrono::DateTime<Utc>, rows: u64, nulls: u64) -> i64 {
    let id = c.trigger(key, at).unwrap();
    let job = c.claim("w1", 60).unwrap().expect("a run");
    assert_eq!(job.id, id);
    let lineage = RunLineage {
        inputs: vec![],
        outputs: vec![DatasetFacts {
            namespace: "file".into(),
            name: "/out/orders.parquet".into(),
            connector: "parquet".into(),
            rows: Some(rows),
            nulls: Some(BTreeMap::from([
                ("email".to_owned(), nulls),
                ("id".to_owned(), 0),
            ])),
            ..DatasetFacts::default()
        }],
    };
    c.complete(
        &job,
        "w1",
        &Outcome::Succeeded {
            run_id: format!("r{id}"),
            rows_read: rows,
            rows_written: rows,
            bytes_written: rows,
            artifacts: vec![],
            lineage: Some(lineage),
        },
    )
    .unwrap();
    id
}

#[test]
fn unusual_runs_are_found_from_the_datasets_own_history() {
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
    let schema = format!("cdp_it_anom_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    c.create_account("acme", "acme", "test").unwrap();
    let yaml = doc("orders");
    let pipeline = pipeline_cli::validate_yaml(&yaml).unwrap_or_else(|e| panic!("{e:?}"));
    let start = Utc::now() - Duration::days(10);
    c.register_in("acme", &pipeline, &yaml, start, None)
        .unwrap();
    let key = control::pipeline_key("acme", "orders");

    // Five ordinary runs: about a thousand rows, almost no empty emails. Nothing is judged yet.
    for (hour, rows) in [(0, 1000), (1, 1020), (2, 980), (3, 1010), (4, 990)] {
        run(&mut c, &key, start + Duration::hours(hour), rows, 2);
    }
    assert_eq!(
        c.anomalies("acme", false, 50).unwrap(),
        Vec::<Anomaly>::new()
    );

    // An ordinary sixth run is fine; then one that wrote 40 rows, with half the emails empty.
    run(&mut c, &key, start + Duration::hours(5), 1005, 3);
    assert!(
        c.anomalies("acme", false, 50).unwrap().is_empty(),
        "an ordinary run"
    );
    let odd = run(&mut c, &key, start + Duration::hours(6), 40, 20);
    let found = c.anomalies("acme", false, 50).unwrap();
    let kinds: Vec<(&str, Option<&str>)> = found
        .iter()
        .map(|a| (a.kind.as_str(), a.column.as_deref()))
        .collect();
    assert!(kinds.contains(&("volume", None)), "{found:?}");
    assert!(kinds.contains(&("nulls", Some("email"))), "{found:?}");
    assert!(!kinds.contains(&("nulls", Some("id"))), "{found:?}");
    let volume = found.iter().find(|a| a.kind == "volume").unwrap();
    assert_eq!(volume.job_id, Some(odd));
    assert!(
        volume.expected_low > 40.0 && volume.expected_high < 2000.0,
        "{volume:?}"
    );
    assert!(volume.message.contains("40 rows"), "{}", volume.message);
    assert_eq!(volume.view()["pipeline"], "orders");

    // Late: the dataset was written about hourly (the runs above all finished just now, so their
    // times are set as a real hourly history would have them); days later, it is reported once.
    let mut admin = connectors::pg::connect(&url, &serde_json::Value::Null)
        .unwrap()
        .0;
    admin
        .execute(
            &format!(
                "UPDATE {schema}.dataset_runs r SET at = $1::timestamptz + (j.scheduled_for - $1::timestamptz)
                 FROM {schema}.jobs j WHERE j.id = r.job_id"
            ),
            &[&start],
        )
        .unwrap();
    assert_eq!(c.check_freshness(start + Duration::hours(6)).unwrap(), 0);
    assert_eq!(c.check_freshness(Utc::now()).unwrap(), 1);
    assert_eq!(
        c.check_freshness(Utc::now()).unwrap(),
        0,
        "once per last write"
    );

    // Acknowledging: another client cannot, the client can, and it leaves the open list.
    let first = found[0].id;
    assert!(c.acknowledge_anomaly("globex", first, "x").is_err());
    c.acknowledge_anomaly("acme", first, "ada").unwrap();
    let open = c.anomalies("acme", true, 50).unwrap();
    assert!(open.iter().all(|a| a.id != first));
    assert_eq!(open.len(), 2, "{open:?}");
    assert_eq!(
        c.anomalies("globex", false, 50).unwrap(),
        Vec::<Anomaly>::new()
    );

    drop(c);
    admin
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

/// A run counts the nulls it wrote in each column, for the history above.
#[test]
fn a_run_counts_the_nulls_it_writes() {
    let dir = std::env::temp_dir().join(format!("cdp-nulls-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    // JSON nulls (an empty CSV field is an empty string, not a null).
    std::fs::write(
        dir.join("in.jsonl"),
        "{\"id\": 1, \"email\": \"a@x\"}\n{\"id\": 2, \"email\": null}\n{\"id\": 3, \"email\": null}\n",
    )
    .unwrap();
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: nulls }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: json, config: {{ path: '{}' }} }}\n  sink: {{ connector: parquet, config: {{ path: '{}' }} }}\n",
        dir.join("in.jsonl").display(),
        dir.join("out.parquet").display()
    );
    let report = pipeline_cli::run_yaml_with(
        &yaml,
        &pipeline_cli::RunOptions {
            state: pipeline_cli::StateLocation::Directory(dir.join("state")),
            evidence_dir: dir.join("evidence"),
            ..pipeline_cli::RunOptions::default()
        },
    )
    .unwrap_or_else(|e| panic!("{e:?}"));
    let lineage = report.lineage.expect("lineage");
    let nulls = lineage.outputs[0].nulls.clone().expect("nulls");
    assert_eq!(nulls.get("id"), Some(&0), "{nulls:?}");
    assert_eq!(nulls.get("email"), Some(&2), "{nulls:?}");
    let _ = std::fs::remove_dir_all(dir);
}
