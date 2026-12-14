//! Event streams (E19-4), the part that needs only `PostgreSQL`: a stream's definition, mapping,
//! rejects, pause, replay and the idempotent store. The broker reads are in `stream_brokers.rs`.
#![cfg(feature = "it")]
use control::Control;
use control::events::EventQuery;
use control::streams::Message;
use serde_json::{Value, json};

fn message(offset: i64, profile: Value, kind: &str, at: &str) -> Message {
    [
        ("user".to_owned(), profile),
        ("kind".to_owned(), json!(kind)),
        ("page".to_owned(), json!("/home")),
        ("_offset".to_owned(), json!(offset)),
        ("_partition".to_owned(), json!(0)),
        ("_timestamp".to_owned(), json!(at)),
    ]
    .into_iter()
    .collect()
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_stream_maps_stores_rejects_replays_and_never_stores_twice() {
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
    let schema = format!("cdp_it_streams_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    let config = json!({"url": "secret://env/KAFKA", "topic": "web"});
    let mapping = json!({"profile_id": "user", "type": "kind", "properties": ["page"]});

    // Refused: an inline credential, a moved checkpoint, no mapping, a bad kind.
    for (kind, config, mapping) in [
        (
            "kafka",
            json!({"url": "secret://env/K", "topic": "t", "sasl": {"password": "hunter22"}}),
            mapping.clone(),
        ),
        (
            "kafka",
            json!({"url": "secret://env/K", "topic": "t", "checkpoint": "5"}),
            mapping.clone(),
        ),
        ("kafka", config.clone(), json!({"profile_id": "user"})),
        ("mqtt", config.clone(), mapping.clone()),
    ] {
        assert!(
            c.put_event_stream(ws, "web", kind, &config, &mapping, "ops")
                .is_err(),
            "{kind} {config}"
        );
    }
    let saved = c
        .put_event_stream(ws, "web", "kafka", &config, &mapping, "ops")
        .unwrap();
    assert_eq!(saved["checkpoint"], Value::Null);
    assert_eq!(saved["paused"], false);
    assert_eq!(saved["config"], config, "only references are stored");

    // Three good messages, one without a profile, one with a type that is not a type.
    let batch = vec![
        message(0, json!("u1"), "page_view", "2026-12-14T10:00:00Z"),
        message(1, json!("u1"), "click", "2026-12-14T10:00:01Z"),
        message(2, json!("u2"), "page_view", "2026-12-14T10:00:02Z"),
        message(
            3,
            json!({"x": "alice@example.com"}),
            "page_view",
            "2026-12-14T10:00:03Z",
        ),
        message(4, json!("u3"), "Not A Type", "2026-12-14T10:00:04Z"),
    ];
    let done = c
        .ingest_stream_rows(ws, "web", &batch, Some(4), Some(0))
        .unwrap();
    assert_eq!(
        (done.read, done.accepted, done.duplicates, done.rejected),
        (5, 3, 0, 2)
    );
    let stream = c.event_stream(ws, "web").unwrap();
    assert_eq!(stream["checkpoint"], "4");
    assert_eq!(stream["lag"], 0);
    assert_eq!(stream["consumed"], 3);
    assert_eq!(stream["rejected"], 2);
    assert_eq!(stream["state"], "running");

    let rejects = c.event_stream_rejects(ws, "web").unwrap();
    assert_eq!(rejects.len(), 2, "{rejects:?}");
    let text = serde_json::to_string(&rejects).unwrap();
    assert!(text.contains("0:3") && text.contains("0:4"), "{text}");
    assert!(
        !text.contains("alice"),
        "a reject never carries a value: {text}"
    );

    let events = c
        .profile_events(
            ws,
            "u1",
            &EventQuery {
                source: Some("stream:web".into()),
                limit: 10,
                ..EventQuery::default()
            },
        )
        .unwrap();
    assert_eq!(events.len(), 2);
    assert!(
        events
            .iter()
            .all(|e| e.properties == json!({"page": "/home"}))
    );

    // A redelivery (the checkpoint did not move before a crash) stores nothing twice.
    let again = c
        .ingest_stream_rows(ws, "web", &batch[..3], Some(2), Some(2))
        .unwrap();
    assert_eq!((again.accepted, again.duplicates), (0, 3));
    assert_eq!(c.event_stream(ws, "web").unwrap()["lag"], 2);

    // Pause and resume; replay from a position and from the start.
    assert_eq!(
        c.set_stream_paused(ws, "web", true).unwrap()["state"],
        "paused"
    );
    assert_eq!(c.due_event_streams().unwrap().len(), 0);
    c.set_stream_paused(ws, "web", false).unwrap();
    assert!(
        c.due_event_streams()
            .unwrap()
            .contains(&(ws.to_owned(), "web".to_owned()))
    );
    assert_eq!(
        c.replay_event_stream(ws, "web", Some("3")).unwrap()["checkpoint"],
        "2"
    );
    assert_eq!(
        c.replay_event_stream(ws, "web", None).unwrap()["checkpoint"],
        Value::Null
    );
    assert!(c.replay_event_stream(ws, "web", Some("soon")).is_err());

    // A failed write keeps the checkpoint and says why; a failure note clears on the next poll.
    c.note_stream_failure(ws, "web", "broker unreachable")
        .unwrap();
    let failed = c.event_stream(ws, "web").unwrap();
    assert_eq!(failed["state"], "error");
    assert_eq!(failed["last_error"], "broker unreachable");
    c.ingest_stream_rows(ws, "web", &[], None, Some(0)).unwrap();
    assert_eq!(
        c.event_stream(ws, "web").unwrap()["last_error"],
        Value::Null
    );

    // The lag is on the metrics page's list; another workspace sees none of it.
    assert!(
        c.stream_lags()
            .unwrap()
            .iter()
            .any(|(w, s, _)| w == ws && s == "web")
    );
    assert_eq!(c.event_streams("other").unwrap().len(), 0);
    assert!(c.event_stream("other", "web").is_err());

    c.delete_event_stream(ws, "web").unwrap();
    assert!(c.event_stream(ws, "web").is_err());
    assert!(c.event_stream_rejects(ws, "web").is_err());
    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
