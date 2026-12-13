//! E24-7: the timeline filters by event source on the server.
#![cfg(feature = "it")]
use control::Control;
use control::events::{EventInput, EventQuery};
use serde_json::{Value, json};

#[test]
fn the_timeline_can_be_limited_to_one_source() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_evsrc_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ev = |id: &str, source: Option<&str>| EventInput {
        id: Some(id.to_owned()),
        profile_id: "p1".to_owned(),
        kind: "visit".to_owned(),
        ts: Some(chrono::Utc::now()),
        properties: json!({}),
        source: source.map(str::to_owned),
    };
    c.append_events(
        "acme",
        &[ev("a", Some("shop")), ev("b", Some("app")), ev("c", None)],
    )
    .unwrap();
    let ids = |c: &mut Control, source: Option<&str>| -> Vec<String> {
        let q = EventQuery {
            source: source.map(str::to_owned),
            limit: 50,
            ..Default::default()
        };
        let mut v: Vec<String> = c
            .profile_events("acme", "p1", &q)
            .unwrap()
            .into_iter()
            .map(|e| e.id)
            .collect();
        v.sort();
        v
    };
    assert_eq!(ids(&mut c, None), ["a", "b", "c"]);
    assert_eq!(ids(&mut c, Some("shop")), ["a"]);
    assert_eq!(ids(&mut c, Some("nope")), Vec::<String>::new());
    let bad = EventQuery {
        source: Some(String::new()),
        limit: 5,
        ..Default::default()
    };
    assert!(c.profile_events("acme", "p1", &bad).is_err());
    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
