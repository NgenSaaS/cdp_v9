//! Segments that follow events (E34-1): events mark the segment, the scheduler pass evaluates
//! it no more often than its interval, and another workspace is not touched.
#![cfg(feature = "it")]
use chrono::{Duration, Utc};
use control::Control;
use control::events::EventInput;
use serde_json::{Map, Value, json};

fn order(id: &str, who: &str) -> EventInput {
    EventInput {
        id: Some(id.to_owned()),
        profile_id: who.to_owned(),
        kind: "order".to_owned(),
        ts: Some(Utc::now()),
        properties: json!({}),
        source: Some("web".to_owned()),
    }
}

fn person(c: &mut Control, ws: &str, id: &str) {
    let m: Map<String, Value> = json!({"email": format!("{id}@x.test")})
        .as_object()
        .unwrap()
        .clone();
    c.put_profile(ws, id, &m).unwrap();
}

fn members(c: &mut Control, ws: &str, name: &str) -> i64 {
    c.segment(ws, name).unwrap().unwrap()["member_count"]
        .as_i64()
        .unwrap_or(0)
}

#[test]
fn a_segment_follows_events_at_most_once_per_interval() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_evr_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for who in ["p1", "p2", "p3"] {
        person(&mut c, "acme", who);
    }
    person(&mut c, "globex", "g1");
    c.put_segment(
        "acme",
        "buyers",
        "ana",
        None,
        &json!({"filter": {"event": {"type": "order", "within_days": 30}}}),
    )
    .unwrap();
    c.publish_segment("acme", "buyers", "ana", None).unwrap();
    c.evaluate_segment("acme", "buyers").unwrap();

    // Bad input is refused; an unknown segment too.
    assert!(c.put_event_refresh("acme", "buyers", 10, "ana").is_err());
    assert!(
        c.put_event_refresh("acme", "buyers", 90_000, "ana")
            .is_err()
    );
    assert!(c.put_event_refresh("acme", "nope", 300, "ana").is_err());

    // Events before the segment follows anything mark nothing.
    c.append_events("acme", &[order("e0", "p1")]).unwrap();
    assert_eq!(c.run_event_refreshes(Utc::now()).unwrap().len(), 0);

    c.put_event_refresh("acme", "buyers", 300, "ana").unwrap();
    assert_eq!(c.event_refreshes("globex").unwrap().len(), 0);
    // Nothing is waiting yet, so nothing runs.
    assert_eq!(c.run_event_refreshes(Utc::now()).unwrap().len(), 0);

    // An event in another workspace does not mark this one.
    c.append_events("globex", &[order("e1", "g1")]).unwrap();
    assert_eq!(c.run_event_refreshes(Utc::now()).unwrap().len(), 0);

    c.append_events("acme", &[order("e2", "p2")]).unwrap();
    let list = c.event_refreshes("acme").unwrap();
    assert_ne!(list[0]["waiting_since"], Value::Null);
    let t0 = Utc::now();
    let runs = c.run_event_refreshes(t0).unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].name, "buyers");
    assert_eq!(runs[0].error, None);
    assert_eq!(members(&mut c, "acme", "buyers"), 2);
    let list = c.event_refreshes("acme").unwrap();
    assert_eq!(list[0]["waiting_since"], Value::Null);
    assert_eq!(list[0]["last_status"], "succeeded");

    // A burst inside the interval waits; one pass after the interval evaluates it once.
    c.append_events("acme", &[order("e3", "p3")]).unwrap();
    assert_eq!(
        c.run_event_refreshes(t0 + Duration::seconds(60))
            .unwrap()
            .len(),
        0
    );
    assert_eq!(members(&mut c, "acme", "buyers"), 2);
    let runs = c.run_event_refreshes(t0 + Duration::seconds(301)).unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(members(&mut c, "acme", "buyers"), 3);
    assert_eq!(
        c.run_event_refreshes(t0 + Duration::seconds(700))
            .unwrap()
            .len(),
        0
    );

    // Turned off, events mark nothing.
    assert!(c.remove_event_refresh("acme", "buyers").unwrap());
    assert!(!c.remove_event_refresh("acme", "buyers").unwrap());
    c.append_events("acme", &[order("e4", "p1")]).unwrap();
    assert_eq!(
        c.run_event_refreshes(t0 + Duration::seconds(2000))
            .unwrap()
            .len(),
        0
    );

    drop(c);
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
