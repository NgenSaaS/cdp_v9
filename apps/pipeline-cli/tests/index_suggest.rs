//! E23-7: indexes are suggested for the attributes that saved searches and
//! segments already use and that have no index.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Value, json};

#[test]
fn indexes_are_suggested_for_what_searches_and_segments_use() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_sugg_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let eq = |f: &str, v: &str| json!({"field": f, "op": "eq", "value": v});
    c.put_search(
        "acme",
        "pune",
        "ana",
        false,
        true,
        None,
        &json!({"filter": eq("city", "Pune"), "sort": {"field": "lifetime_value"}}),
    )
    .unwrap();
    c.put_search(
        "acme",
        "leeds",
        "ana",
        false,
        true,
        None,
        &json!({"filter": eq("city", "Leeds")}),
    )
    .unwrap();
    c.put_segment(
        "acme",
        "golds",
        "ana",
        None,
        &json!({"filter": eq("loyalty_tier", "gold")}),
    )
    .unwrap();
    // A search on personal data is refused at save, so it cannot be suggested.
    let list = c.suggest_indexes("acme").unwrap();
    let names: Vec<&str> = list
        .iter()
        .filter_map(|s| s["attribute"].as_str())
        .collect();
    assert_eq!(names[0], "city", "most used first: {list:?}");
    assert!(names.contains(&"lifetime_value") && names.contains(&"loyalty_tier"));
    assert_eq!(list[0]["uses"], 2);
    assert_eq!(list[0]["used_by"], json!(["search leeds", "search pune"]));
    // Once an attribute is indexed it is no longer suggested; other workspaces see nothing.
    c.index_attribute("acme", "city").unwrap();
    let after: Vec<Value> = c.suggest_indexes("acme").unwrap();
    assert!(after.iter().all(|s| s["attribute"] != "city"), "{after:?}");
    assert_eq!(c.suggest_indexes("other").unwrap(), Vec::<Value>::new());
    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
