//! The tracking plan (E31-3): off checks nothing, warn counts what breaks the plan, enforce
//! refuses it, and the counts hold names only.
#![cfg(feature = "it")]
use control::Control;
use control::events::EventInput;
use serde_json::{Map, Value, json};

fn ev(id: &str, kind: &str, props: Value) -> EventInput {
    EventInput {
        id: Some(id.to_owned()),
        profile_id: "p1".to_owned(),
        kind: kind.to_owned(),
        ts: Some(chrono::Utc::now()),
        properties: props,
        source: Some("web".to_owned()),
    }
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn the_plan_counts_in_warn_and_refuses_in_enforce() {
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
    let schema = format!("cdp_it_trk_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let attrs: Map<String, Value> = [("email".to_owned(), json!("ada@example.test"))]
        .into_iter()
        .collect();
    c.put_profile("acme", "p1", &attrs).unwrap();

    // Bad input is refused.
    assert!(c.set_tracking_mode("acme", "loud", "eng").is_err());
    assert!(
        c.put_tracked_event("acme", "order", &["bad name".to_owned()], "eng")
            .is_err()
    );
    assert!(c.remove_tracked_event("acme", "order").is_err());

    // Off (the default): nothing is checked, even with a plan.
    c.put_tracked_event(
        "acme",
        "order",
        &["total".to_owned(), "currency".to_owned()],
        "eng",
    )
    .unwrap();
    c.put_tracked_event("acme", "visit", &[], "eng").unwrap();
    let off = c.append_events("acme", &[ev("a", "mystery", json!({}))]);
    assert!(off.is_ok(), "{off:?}");

    // Warn: everything is stored; breaks are counted by event type and problem.
    c.set_tracking_mode("acme", "warn", "eng").unwrap();
    c.append_events(
        "acme",
        &[
            ev("b1", "order", json!({"total": 5, "currency": "NOK"})),
            ev("b2", "order", json!({"total": 5})),
            ev("b3", "order", json!({"total": null, "currency": "NOK"})),
            ev("b4", "mystery", json!({})),
            ev("b5", "visit", json!({})),
        ],
    )
    .unwrap();
    let plan = c.tracking_plan("acme").unwrap();
    assert_eq!(plan["mode"], "warn");
    let count = |plan: &Value, event: &str, problem: &str| -> (i64, i64) {
        plan["violations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["event"] == event && v["problem"] == problem)
            .map_or((0, 0), |v| {
                (v["seen"].as_i64().unwrap(), v["refused"].as_i64().unwrap())
            })
    };
    assert_eq!(count(&plan, "order", "missing:currency"), (1, 0));
    assert_eq!(count(&plan, "order", "missing:total"), (1, 0));
    assert_eq!(count(&plan, "mystery", "unplanned"), (1, 0), "{plan}");
    assert_eq!(
        c.profile_events(
            "acme",
            "p1",
            &control::events::EventQuery {
                before: None,
                after: None,
                kind: None,
                source: None,
                limit: 50
            }
        )
        .unwrap()
        .len(),
        6
    );

    // Enforce: a batch that breaks the plan is refused whole, each break named; a clean one passes.
    c.set_tracking_mode("acme", "enforce", "eng").unwrap();
    let refused = c
        .append_events(
            "acme",
            &[
                ev("c1", "order", json!({"total": 1, "currency": "NOK"})),
                ev("c2", "order", json!({})),
                ev("c3", "mystery", json!({})),
            ],
        )
        .unwrap_err();
    let text = format!("{refused:?}");
    assert!(
        text.contains("events[1] order: missing:total, missing:currency")
            && text.contains("events[2] mystery: unplanned"),
        "{text}"
    );
    assert!(!text.contains("events[0]"));
    assert!(
        c.append_events(
            "acme",
            &[ev("d1", "order", json!({"total": 1, "currency": "NOK"}))]
        )
        .is_ok()
    );
    let plan = c.tracking_plan("acme").unwrap();
    assert_eq!(count(&plan, "mystery", "unplanned"), (2, 1));
    assert_eq!(count(&plan, "order", "missing:total"), (2, 1));
    let shown = plan.to_string();
    assert!(!shown.contains("ada@example.test"));

    // Another workspace is unaffected; removing an event type leaves it unplanned.
    assert!(
        c.append_events("globex", &[ev("g1", "mystery", json!({}))])
            .is_ok()
    );
    c.remove_tracked_event("acme", "order").unwrap();
    assert!(
        c.append_events("acme", &[ev("e1", "order", json!({}))])
            .is_err()
    );

    // An empty plan plans nothing, so nothing is unplanned.
    c.remove_tracked_event("acme", "visit").unwrap();
    assert!(
        c.append_events("acme", &[ev("f1", "anything", json!({}))])
            .is_ok()
    );
}
