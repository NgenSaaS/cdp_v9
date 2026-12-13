//! What waits for an administrator is listed in one place (decision 9): exports with personal
//! data and backfill requests, per workspace for exports; a decided one drops off.
#![cfg(feature = "it")]
use chrono::Utc;
use control::Control;
use pipeline_cli::validate_yaml;
use serde_json::Value;

#[test]
fn pending_exports_and_backfills_are_listed_until_decided() {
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
    let schema = format!("cdp_it_approvals_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let yaml = "apiVersion: platform/v2\nkind: Pipeline\nmetadata: { name: orders }\nspec:\n  lifecycle: scheduled\n  schedule: { cron: '0 2 * * *' }\n  source: { connector: csv, config: { path: '/tmp/orders.csv' } }\n  sink: { connector: parquet, config: { path: '/tmp/orders.parquet' } }\n";
    let pipeline = validate_yaml(yaml).unwrap_or_else(|e| panic!("{e:?}"));
    c.register(&pipeline, yaml, Utc::now()).unwrap();
    let cols = vec!["city".to_owned()];
    let clear = c
        .create_export(
            "acme",
            "ana",
            &Value::Null,
            &cols,
            "csv",
            true,
            "audit prep",
        )
        .unwrap();
    c.create_export(
        "acme",
        "ana",
        &Value::Null,
        &cols,
        "csv",
        false,
        "masked one",
    )
    .unwrap();
    c.create_export(
        "globex",
        "bo",
        &Value::Null,
        &cols,
        "csv",
        true,
        "other workspace",
    )
    .unwrap();
    c.request_backfill("orders", "2026-01-01", None, "late data", "ana")
        .unwrap();

    let p = c.pending_approvals("acme").unwrap();
    assert_eq!(p["total"], 2, "{p}");
    assert_eq!(p["exports"].as_array().unwrap().len(), 1);
    assert_eq!(p["exports"][0]["reason"], "audit prep");
    assert_eq!(p["backfills"][0]["pipeline"], "orders");
    assert_eq!(
        c.pending_approvals("globex").unwrap()["exports"][0]["reason"],
        "other workspace"
    );

    c.decide_export("acme", clear["id"].as_i64().unwrap(), "carol", true)
        .unwrap();
    assert_eq!(c.pending_approvals("acme").unwrap()["total"], 1);
}
