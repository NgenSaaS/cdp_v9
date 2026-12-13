//! Attribute change history (E24-1): every change of a profile is logged by the database,
//! open attributes with old and new value, personal ones only as changed, and erasure takes
//! the history with the profile.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};

fn attrs(v: &Value) -> Map<String, Value> {
    v.as_object().unwrap().clone()
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn changes_are_logged_without_personal_values_and_leave_with_the_customer() {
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
    let schema = format!("cdp_it_chg_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    c.put_profile(
        ws,
        "c1",
        &attrs(&json!({"city": "London", "email": "ada@example.test", "lifetime_value": 5})),
    )
    .unwrap();
    // The same values again change nothing, so log nothing.
    c.put_profile(
        ws,
        "c1",
        &attrs(&json!({"city": "London", "email": "ada@example.test", "lifetime_value": 5})),
    )
    .unwrap();
    c.put_profile(
        ws,
        "c1",
        &attrs(&json!({"city": "Paris", "email": "ada@other.test", "lifetime_value": 5})),
    )
    .unwrap();
    c.put_profile(
        ws,
        "c1",
        &attrs(&json!({"city": "Paris", "lifetime_value": 9})),
    )
    .unwrap();

    let log = c.profile_changes(ws, "c1", 50).unwrap().unwrap();
    assert_eq!(log.len(), 3, "created, then two real changes: {log:?}");
    assert_eq!(log[2]["changes"], json!({"created": true}));
    assert_eq!(
        log[1]["changes"],
        json!({"city": {"from": "London", "to": "Paris"}, "email": {"changed": true}})
    );
    assert_eq!(
        log[0]["changes"],
        json!({"email": {"changed": true}, "lifetime_value": {"from": 5, "to": 9}})
    );
    assert!(log[0]["version"].as_i64() > log[1]["version"].as_i64());
    let text = serde_json::to_string(&log).unwrap();
    assert!(
        !text.contains("example.test") && !text.contains("other.test"),
        "no personal value in the history: {text}"
    );
    // Another workspace sees none of it; an unknown customer is none.
    assert!(c.profile_changes("other", "c1", 50).unwrap().is_none());
    assert!(c.profile_changes(ws, "nobody", 50).unwrap().is_none());

    // A value that came from a source record says so in the aggregate, with the rule that chose it,
    // and the change it made is in the history too.
    let joined = c
        .resolve_record(
            ws,
            "crm",
            "9",
            &attrs(&json!({"city": "Oslo", "first_name": "Bo"})),
        )
        .unwrap();
    let agg = c
        .customer_aggregate(ws, &joined.profile_id)
        .unwrap()
        .unwrap();
    let city = agg["attributes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["name"] == "city")
        .unwrap();
    assert_eq!(city["provenance"]["origin"], "source", "{city}");
    assert_eq!(city["provenance"]["source"], "crm");
    assert_eq!(city["provenance"]["rule"], "recent");
    let made = c
        .profile_changes(ws, &joined.profile_id, 5)
        .unwrap()
        .unwrap();
    assert!(
        made.iter()
            .any(|m| m["changes"] == json!({"created": true})),
        "{made:?}"
    );

    // Erasure removes the history with the customer.
    c.erase_customer(ws, "c1", "c1", "ana", "right to erasure request")
        .unwrap();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "SELECT set_config('cdp.workspace', '{ws}', false)"
    ))
    .unwrap();
    let left: i64 = raw
        .query_one(
            &format!("SELECT count(*) FROM {schema}.profile_changes WHERE workspace = '{ws}' AND profile_id = 'c1'"),
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(left, 0);
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
