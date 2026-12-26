//! Configuration as code (E32-1): export a workspace, apply a document, and see only the
//! differences change.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Value, json};

fn doc(city: &str) -> Value {
    json!({
        "version": 1,
        "sources": [{ "name": "crm", "connector": "csv", "config": { "path": "crm.csv" }, "description": "CRM" }],
        "mappings": [{ "source": "crm", "id_column": "id", "mapping": { "email": "email_addr" } }],
        "audiences": [{ "name": "oslo-mail", "segment": "locals", "purpose": "marketing",
            "destination": { "kind": "pull" } }],
        "segments": [{ "name": "locals", "description": "People in a city",
            "definition": { "filter": { "field": "city", "op": "eq", "value": city } } }],
        "tracking_plan": { "mode": "warn", "events": [{ "event": "order", "required": ["total"] }] },
    })
}

fn actions(report: &Value, kind: &str) -> Vec<String> {
    report["applied"][kind]
        .as_array()
        .map(|a| {
            a.iter()
                .map(|x| x["action"].as_str().unwrap().to_owned())
                .collect()
        })
        .unwrap_or_default()
}

#[test]
fn a_document_is_checked_then_applied_and_only_differences_change() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_cfg_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();

    // A dry run changes nothing.
    let plan = c.apply_config("acme", &doc("Oslo"), "eng", true).unwrap();
    assert_eq!(actions(&plan, "sources"), ["create"]);
    assert_eq!(c.sources("acme").unwrap().len(), 0);
    assert_eq!(c.segments("acme").unwrap().len(), 0);

    let done = c.apply_config("acme", &doc("Oslo"), "eng", false).unwrap();
    assert_eq!(actions(&done, "segments"), ["create"]);
    assert_eq!(actions(&done, "mappings"), ["create"]);
    assert_eq!(actions(&done, "audiences"), ["create"]);
    assert_eq!(c.audiences("acme").unwrap().len(), 1);
    assert_eq!(c.mapping("acme", "crm", None).unwrap().unwrap().version, 1);
    assert_eq!(actions(&done, "tracking_events"), ["apply"]);
    assert_eq!(c.sources("acme").unwrap().len(), 1);
    assert_eq!(c.tracking_plan("acme").unwrap()["mode"], "warn");

    // The same document again changes nothing, and a segment gets no new version.
    let again = c.apply_config("acme", &doc("Oslo"), "eng", false).unwrap();
    for kind in [
        "sources",
        "mappings",
        "segments",
        "audiences",
        "tracking_events",
        "tracking_mode",
    ] {
        assert!(
            actions(&again, kind).iter().all(|a| a == "unchanged"),
            "{kind}: {again}"
        );
    }
    assert_eq!(c.segment("acme", "locals").unwrap().unwrap()["version"], 1);

    // A changed definition is a new version, which is not published.
    let changed = c.apply_config("acme", &doc("Pune"), "eng", false).unwrap();
    assert_eq!(actions(&changed, "segments"), ["update"]);
    let seg = c.segment("acme", "locals").unwrap().unwrap();
    assert_eq!(seg["version"], 2);
    assert_eq!(seg["published_version"], Value::Null);

    // The export is what was applied, and applying it back is a no-op.
    let exported = c.export_config("acme").unwrap();
    assert_eq!(exported["sources"][0]["name"], "crm");
    assert_eq!(exported["tracking_plan"]["events"][0]["event"], "order");
    assert_eq!(exported["mappings"][0]["mapping"]["email"], "email_addr");
    assert_eq!(exported["audiences"][0]["segment"], "locals");
    let back = c.apply_config("acme", &exported, "eng", false).unwrap();
    assert!(actions(&back, "segments").iter().all(|a| a == "unchanged"));

    // One bad part refuses the whole document: nothing is changed.
    let mut bad = doc("Oslo");
    bad["sources"][0]["config"] = json!({ "path": "other.csv" });
    bad["segments"][0]["name"] = json!("Bad Name");
    bad["tracking_plan"]["mode"] = json!("loud");
    bad["audiences"][0]["segment"] = json!("nowhere");
    bad["mappings"][0]["source"] = json!("ghost");
    let refused = c.apply_config("acme", &bad, "eng", false).unwrap_err();
    assert!(refused.len() >= 2, "{refused:?}");
    assert_eq!(c.sources("acme").unwrap()[0].config["path"], "crm.csv");

    // Another workspace is untouched.
    assert_eq!(c.sources("globex").unwrap().len(), 0);

    drop(c);
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[test]
fn prune_deletes_only_what_the_document_leaves_out_and_never_what_is_in_use() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_cfgp_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let source =
        |name: &str| json!({ "name": name, "connector": "csv", "config": { "path": "a.csv" } });
    let start = json!({
        "version": 1,
        "sources": [source("keep"), source("old"), source("used")],
        "tracking_plan": { "mode": "warn", "events": [
            { "event": "order", "required": ["total"] }, { "event": "refund", "required": [] }] },
    });
    c.apply_config("acme", &start, "eng", false).unwrap();

    // Without prune nothing is deleted, however much the document leaves out.
    let shrunk = json!({
        "version": 1, "sources": [source("keep")],
        "tracking_plan": { "events": [{ "event": "order", "required": ["total"] }] },
    });
    c.apply_config("acme", &shrunk, "eng", false).unwrap();
    assert_eq!(c.sources("acme").unwrap().len(), 3);

    // A pipeline that refers to `used` stops it being pruned, and nothing at all changes.
    let yaml = "apiVersion: platform/v2\nkind: Pipeline\nmetadata: { name: copy }\nspec:\n  lifecycle: one_time\n  source: { ref: used, config: { table: t } }\n  sink: { connector: parquet, config: { path: out.parquet } }\n";
    let expanded = pipeline_cli::refs::expand(&mut c, "acme", yaml).unwrap();
    let validated = pipeline_cli::validate_yaml(&expanded).unwrap_or_else(|e| panic!("{e:?}"));
    c.register_in("acme", &validated, yaml, chrono::Utc::now(), None)
        .unwrap();
    let mut pruning = shrunk.clone();
    pruning["prune"] = json!(true);
    let refused = c.apply_config("acme", &pruning, "eng", false).unwrap_err();
    assert!(
        refused
            .iter()
            .any(|d| d.message.contains("pipeline copy still uses it")),
        "{refused:?}"
    );
    assert_eq!(c.sources("acme").unwrap().len(), 3, "nothing changed");

    // With `used` in the document, a dry run reports the deletion and a real run makes it.
    pruning["sources"] = json!([source("keep"), source("used")]);
    let plan = c.apply_config("acme", &pruning, "eng", true).unwrap();
    assert_eq!(
        actions(&plan, "sources")
            .iter()
            .filter(|a| *a == "delete")
            .count(),
        1
    );
    assert_eq!(
        c.sources("acme").unwrap().len(),
        3,
        "a dry run deletes nothing"
    );
    let done = c.apply_config("acme", &pruning, "eng", false).unwrap();
    assert_eq!(actions(&done, "tracking_events"), ["unchanged", "delete"]);
    let names: Vec<String> = c
        .sources("acme")
        .unwrap()
        .into_iter()
        .map(|s| s.name)
        .collect();
    assert_eq!(names, ["keep", "used"]);
    let events = c.tracking_plan("acme").unwrap()["events"]
        .as_array()
        .unwrap()
        .len();
    assert_eq!(events, 1);
}
