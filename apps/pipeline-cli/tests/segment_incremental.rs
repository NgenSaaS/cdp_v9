//! E25-2: an incremental evaluation ends with the same members as a full one.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

fn put(c: &mut Control, id: &str, city: &str, ltv: i64) {
    let attrs: Map<String, Value> = json!({ "city": city, "lifetime_value": ltv })
        .as_object()
        .unwrap()
        .clone();
    c.put_profile("acme", id, &attrs).unwrap();
}

fn members(c: &mut Control, segment: &str) -> BTreeSet<String> {
    let page = c
        .segment_members("acme", segment, 500, None)
        .unwrap()
        .unwrap();
    page["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn an_incremental_pass_ends_with_the_members_a_full_pass_would() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_incr_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for n in 0..40 {
        put(
            &mut c,
            &format!("p{n:02}"),
            if n % 2 == 0 { "Pune" } else { "Oslo" },
            n,
        );
    }
    let def = json!({"filter": {"and": [
        {"field": "city", "op": "eq", "value": "Pune"},
        {"field": "lifetime_value", "op": "gte", "value": 10}]}});
    c.put_segment("acme", "rich-pune", "ana", None, &def)
        .unwrap();
    c.publish_segment("acme", "rich-pune", "ana", None).unwrap();

    // The first pass has nothing to build on, so it is full.
    let first = c.evaluate_segment("acme", "rich-pune").unwrap();
    assert_eq!(
        (first["mode"].clone(), first["members"].clone()),
        (json!("full"), json!(15)),
        "{first}"
    );
    // Nothing written since: incremental, nothing changes.
    let quiet = c.evaluate_segment("acme", "rich-pune").unwrap();
    assert_eq!(
        (
            quiet["mode"].clone(),
            quiet["entered"].clone(),
            quiet["exited"].clone()
        ),
        (json!("incremental"), json!(0), json!(0)),
        "{quiet}"
    );

    // Writes: one enters (p01 moves to Pune), one leaves (p10 drops its value), one is outside.
    put(&mut c, "p01", "Pune", 30);
    put(&mut c, "p10", "Pune", 3);
    put(&mut c, "p03", "Leeds", 50);
    let inc = c.evaluate_segment("acme", "rich-pune").unwrap();
    assert_eq!(
        (
            inc["mode"].clone(),
            inc["entered"].clone(),
            inc["exited"].clone()
        ),
        (json!("incremental"), json!(1), json!(1)),
        "{inc}"
    );
    let after_inc = members(&mut c, "rich-pune");
    assert!(after_inc.contains("p01") && !after_inc.contains("p10"));
    // A full pass over the same data changes nothing: both ended in the same place.
    let full = c.evaluate_segment_mode("acme", "rich-pune", true).unwrap();
    assert_eq!(
        (
            full["mode"].clone(),
            full["entered"].clone(),
            full["exited"].clone()
        ),
        (json!("full"), json!(0), json!(0)),
        "{full}"
    );
    assert_eq!(members(&mut c, "rich-pune"), after_inc);

    // A new published version is evaluated in full, once.
    let wider = json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}});
    c.put_segment("acme", "rich-pune", "ana", None, &wider)
        .unwrap();
    c.publish_segment("acme", "rich-pune", "ana", None).unwrap();
    let v2 = c.evaluate_segment("acme", "rich-pune").unwrap();
    assert_eq!(v2["mode"], "full", "{v2}");
    assert_eq!(
        c.evaluate_segment("acme", "rich-pune").unwrap()["mode"],
        "incremental"
    );

    // Consent depends on another table, so such a segment is always evaluated in full.
    let consent =
        json!({"filter": {"consent": {"purpose": "marketing_email", "status": "granted"}}});
    c.put_segment("acme", "opted-in", "ana", None, &consent)
        .unwrap();
    c.publish_segment("acme", "opted-in", "ana", None).unwrap();
    c.evaluate_segment("acme", "opted-in").unwrap();
    assert_eq!(
        c.evaluate_segment("acme", "opted-in").unwrap()["mode"],
        "full"
    );

    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
