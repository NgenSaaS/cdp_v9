//! Schema-change detection (E31-2): a column added, dropped or retyped on a catalogued
//! dataset is recorded, shown, and can be dismissed.
#![cfg(feature = "it")]
use chrono::{Duration, Utc};
use control::Control;
use control::catalog::{DatasetFacts, Field, RunLineage};
use control::queue::Outcome;
use serde_json::Value;
use std::collections::BTreeMap;

fn field(name: &str, t: &str) -> Field {
    Field {
        name: name.into(),
        data_type: t.into(),
    }
}

fn lineage(schema: Vec<Field>) -> RunLineage {
    RunLineage {
        inputs: vec![],
        outputs: vec![DatasetFacts {
            namespace: "file".into(),
            name: "orders.parquet".into(),
            connector: "parquet".into(),
            owner: None,
            description: None,
            tags: vec![],
            classification: BTreeMap::new(),
            schema: Some(schema),
            rows: Some(1),
            columns: None,
            nulls: None,
        }],
    }
}

fn run(c: &mut Control, at: i64, schema: Vec<Field>) {
    c.trigger("drift-demo", Utc::now() + Duration::seconds(at))
        .unwrap();
    let job = c.claim("w", 60).unwrap().expect("a job");
    let outcome = Outcome::Succeeded {
        run_id: format!("r{at}"),
        rows_read: 1,
        rows_written: 1,
        bytes_written: 1,
        artifacts: vec![],
        lineage: Some(lineage(schema)),
    };
    assert!(c.complete(&job, "w", &outcome).unwrap());
}

#[test]
fn a_changed_schema_is_recorded_once_and_can_be_dismissed() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_drift_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let body = "apiVersion: platform/v2\nkind: Pipeline\nmetadata: { name: drift-demo }\nspec:\n  lifecycle: one_time\n  source: { connector: csv, config: { path: in.csv } }\n  transformations:\n    - { type: project, mapping: { id: id } }\n  sink: { connector: parquet, config: { path: out.parquet } }\n";
    let pipeline = pipeline_model::Pipeline::parse_yaml(body).unwrap();
    c.register(&pipeline, body, Utc::now()).unwrap();

    run(&mut c, 0, vec![field("id", "int"), field("email", "text")]);
    assert_eq!(
        c.schema_changes(false).unwrap().len(),
        0,
        "the first schema is a start, not a change"
    );
    run(&mut c, 1, vec![field("id", "int"), field("email", "text")]);
    assert_eq!(c.schema_changes(false).unwrap().len(), 0, "same schema");

    run(&mut c, 2, vec![field("id", "text"), field("plan", "text")]);
    let changes = c.schema_changes(false).unwrap();
    let mut seen: Vec<(String, String)> = changes
        .iter()
        .map(|v| {
            (
                v["kind"].as_str().unwrap().to_owned(),
                v["column"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    seen.sort();
    assert_eq!(
        seen,
        [
            ("added".to_owned(), "plan".to_owned()),
            ("dropped".to_owned(), "email".to_owned()),
            ("retyped".to_owned(), "id".to_owned()),
        ]
    );
    let retyped = changes.iter().find(|v| v["kind"] == "retyped").unwrap();
    assert_eq!(retyped["from"], "int");
    assert_eq!(retyped["to"], "text");
    assert_eq!(retyped["dataset"], "file/orders.parquet");

    let feed = c.activity("acme", 50).unwrap();
    assert_eq!(
        feed.iter().filter(|i| i["kind"] == "schema_change").count(),
        3
    );
    let id = retyped["id"].as_i64().unwrap();
    c.dismiss_schema_change(id, "eng").unwrap();
    assert!(c.dismiss_schema_change(id, "eng").is_err(), "once");
    assert_eq!(c.schema_changes(false).unwrap().len(), 2);
    let feed = c.activity("acme", 50).unwrap();
    assert_eq!(
        feed.iter().filter(|i| i["kind"] == "schema_change").count(),
        2,
        "a reviewed change leaves the feed"
    );
    let all = c.schema_changes(true).unwrap();
    assert_eq!(all.len(), 3);
    let done = all.iter().find(|v| v["id"].as_i64() == Some(id)).unwrap();
    assert_eq!(done["dismissed_by"], "eng");

    drop(c);
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
