//! Segments (E25-1, E25-2, E25-7, E25-8) against `PostgreSQL`: versions,
//! publishing, evaluation into a membership table, history and rollback.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};

fn put(c: &mut Control, ws: &str, id: &str, attrs: &Value) {
    let map: Map<String, Value> = attrs.as_object().unwrap().clone();
    c.put_profile(ws, id, &map)
        .unwrap_or_else(|e| panic!("{e:?}"));
}

fn ids(page: &Value) -> Vec<String> {
    page["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_segment_is_versioned_published_evaluated_and_its_changes_are_logged() {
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
    let schema = format!("cdp_it_seg_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for (id, city, tier) in [
        ("a", "Pune", "gold"),
        ("b", "Pune", "silver"),
        ("c", "Chennai", "gold"),
    ] {
        put(
            &mut c,
            "acme",
            id,
            &json!({"city": city, "loyalty_tier": tier}),
        );
    }
    put(&mut c, "other", "z", &json!({"city": "Pune"}));
    let pune = json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}});

    // Invalid definitions are refused with a diagnostic; a draft is not evaluated.
    assert!(
        c.put_segment(
            "acme",
            "bad",
            "ana",
            None,
            &json!({"filter": {"field": "nope", "op": "eq", "value": 1}})
        )
        .is_err()
    );
    assert!(
        c.put_segment(
            "acme",
            "bad",
            "ana",
            None,
            &json!({"filter": {"field": "email", "op": "eq", "value": "x@y.z"}})
        )
        .is_err(),
        "personal fields cannot be compared"
    );
    let (made, created) = c
        .put_segment("acme", "pune", "ana", Some("In Pune"), &pune)
        .unwrap();
    assert!(created);
    assert_eq!(
        (made["state"].as_str(), made["version"].as_i64()),
        (Some("draft"), Some(1))
    );
    assert!(
        c.evaluate_segment("acme", "pune").is_err(),
        "a draft is not evaluated"
    );

    // Publish, evaluate: a and b enter, once each.
    let live = c.publish_segment("acme", "pune", "eve", None).unwrap();
    assert_eq!(
        (live["state"].as_str(), live["published_by"].as_str()),
        (Some("live"), Some("eve"))
    );
    let first = c.evaluate_segment("acme", "pune").unwrap();
    assert_eq!(
        (
            first["entered"].as_i64(),
            first["exited"].as_i64(),
            first["members"].as_i64()
        ),
        (Some(2), Some(0), Some(2))
    );
    let again = c.evaluate_segment("acme", "pune").unwrap();
    assert_eq!(
        (again["entered"].as_i64(), again["exited"].as_i64()),
        (Some(0), Some(0)),
        "nothing changed, nothing logged"
    );
    assert_eq!(
        ids(&c
            .segment_members("acme", "pune", 10, None)
            .unwrap()
            .unwrap()),
        ["a", "b"]
    );

    // Data changes: b moves away, c arrives. Only the differences are logged.
    put(
        &mut c,
        "acme",
        "b",
        &json!({"city": "Delhi", "loyalty_tier": "silver"}),
    );
    put(
        &mut c,
        "acme",
        "c",
        &json!({"city": "Pune", "loyalty_tier": "gold"}),
    );
    let second = c.evaluate_segment("acme", "pune").unwrap();
    assert_eq!(
        (
            second["entered"].as_i64(),
            second["exited"].as_i64(),
            second["members"].as_i64()
        ),
        (Some(1), Some(1), Some(2))
    );
    assert_eq!(
        ids(&c
            .segment_members("acme", "pune", 10, None)
            .unwrap()
            .unwrap()),
        ["a", "c"]
    );
    let history = c
        .segment_history("acme", "pune", 10, None)
        .unwrap()
        .unwrap();
    let changes: Vec<(String, String)> = history["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| {
            (
                h["profile_id"].as_str().unwrap().into(),
                h["change"].as_str().unwrap().into(),
            )
        })
        .collect();
    assert_eq!(
        changes.len(),
        4,
        "a, b entered; then b exited and c entered: {history}"
    );
    assert!(
        changes.contains(&("b".into(), "exited".into()))
            && changes.contains(&("c".into(), "entered".into()))
    );
    // Counts reconcile: entries minus exits is the member count.
    let entered = changes.iter().filter(|(_, k)| k == "entered").count();
    let exited = changes.len() - entered;
    assert_eq!(
        i64::try_from(entered - exited).unwrap(),
        second["members"].as_i64().unwrap()
    );
    // Paging the history walks it without repeats.
    let p1 = c.segment_history("acme", "pune", 3, None).unwrap().unwrap();
    let next = p1["next"].as_i64().expect("more history");
    let p2 = c
        .segment_history("acme", "pune", 3, Some(next))
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            p1["changes"].as_array().unwrap().len(),
            p2["changes"].as_array().unwrap().len()
        ),
        (3, 1)
    );

    // Editing makes version 2 but leaves version 1 live until published.
    let gold = json!({"filter": {"field": "loyalty_tier", "op": "eq", "value": "gold"}});
    let (v2, was_new) = c.put_segment("acme", "pune", "ana", None, &gold).unwrap();
    assert!(!was_new);
    assert_eq!(
        (
            v2["state"].as_str(),
            v2["version"].as_i64(),
            v2["published_version"].as_i64()
        ),
        (Some("live_with_changes"), Some(2), Some(1))
    );
    assert_eq!(c.evaluate_segment("acme", "pune").unwrap()["version"], 1);
    c.publish_segment("acme", "pune", "eve", None).unwrap();
    let third = c.evaluate_segment("acme", "pune").unwrap();
    assert_eq!(
        (
            third["version"].as_i64(),
            third["entered"].as_i64(),
            third["exited"].as_i64()
        ),
        (Some(2), Some(0), Some(0)),
        "a and c are both gold and in Pune"
    );
    assert!(c.publish_segment("acme", "pune", "eve", Some(9)).is_err());

    // Rolling back publishes a copy of version 1 as version 3 and says so.
    let back = c.rollback_segment("acme", "pune", "eve", 1).unwrap();
    assert_eq!(
        (back["version"].as_i64(), back["state"].as_str()),
        (Some(3), Some("live"))
    );
    assert_eq!(back["versions"][0]["note"], "rollback to version 1");
    assert_eq!(back["versions"][0]["definition"], pune);
    assert!(c.rollback_segment("acme", "pune", "eve", 7).is_err());

    // Everyone: no filter. Another workspace sees none of this.
    c.put_segment("acme", "everyone", "ana", None, &json!({}))
        .unwrap();
    c.publish_segment("acme", "everyone", "eve", None).unwrap();
    assert_eq!(
        c.evaluate_segment("acme", "everyone").unwrap()["members"],
        3
    );
    assert_eq!(c.segments("other").unwrap(), Vec::<Value>::new());
    assert!(c.segment("other", "pune").unwrap().is_none());
    assert!(
        c.segment_members("other", "pune", 10, None)
            .unwrap()
            .is_none()
    );
    assert_eq!(c.segments("acme").unwrap().len(), 2);

    // Versions and history cannot be edited.
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    for table in ["segment_versions", "segment_history"] {
        assert!(
            raw.batch_execute(&format!(
                "SELECT set_config('cdp.workspace', 'acme', false); DELETE FROM {schema}.{table}"
            ))
            .is_err(),
            "{table} must be append-only"
        );
    }
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
