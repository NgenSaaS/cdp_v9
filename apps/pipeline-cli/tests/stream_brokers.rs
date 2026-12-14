//! Event streams against real brokers (E19-4): messages published to a Kafka topic and a NATS
//! subject arrive as events, a second poll reads only what is new, and a replay stores nothing
//! twice. Needs the docker compose `kafka` and `nats` services (CI starts them).
#![cfg(all(feature = "it", feature = "kafka", feature = "nats"))]
use connectors::secrets::PlatformSecrets;
use control::Control;
use control::events::EventQuery;
use data_batch::rows::{Row, rows_to_batch};
use pipeline_cli::event_streams::poll;
use serde_json::{Value, json};

fn env(name: &str) -> Option<String> {
    let value = std::env::var(name).ok().filter(|u| !u.is_empty());
    if value.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "{name} is required"
        );
    }
    value
}

fn rows(from: i64, count: i64) -> Vec<Row> {
    (from..from + count)
        .map(|i| {
            [
                ("who".to_owned(), json!(format!("p{}", i % 3))),
                ("what".to_owned(), json!("page_view")),
                ("n".to_owned(), json!(i)),
            ]
            .into_iter()
            .collect()
        })
        .collect()
}

fn stored(c: &mut Control, ws: &str, stream: &str) -> usize {
    (0..3)
        .map(|p| {
            c.profile_events(
                ws,
                &format!("p{p}"),
                &EventQuery {
                    source: Some(format!("stream:{stream}")),
                    limit: 100,
                    ..EventQuery::default()
                },
            )
            .unwrap()
            .len()
        })
        .sum()
}

fn connect(url: &str, tag: &str) -> (Control, String) {
    let schema = format!("cdp_it_brokers_{tag}_{}", std::process::id());
    (Control::connect(url, &schema).unwrap(), schema)
}

fn drop_schema(url: &str, schema: &str) {
    let (mut raw, _) = connectors::pg::connect(url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

#[test]
fn kafka_messages_arrive_once_and_a_replay_stores_nothing_twice() {
    let (Some(pg), Some(kafka)) = (env("CDP_IT_PG_URL"), env("CDP_IT_KAFKA_URL")) else {
        return;
    };
    let topic = format!("cdp-stream-{}", std::process::id());
    let mut sink = connectors::kafka_io::KafkaSink::new(&json!({
        "url": kafka, "topic": topic, "create_topic": true
    }))
    .unwrap();
    sink.write(&rows_to_batch(&rows(0, 7)).unwrap()).unwrap();
    sink.commit().unwrap();

    let (mut c, schema) = connect(&pg, "kafka");
    // The broker address is a secret reference, resolved at the poll.
    let secrets = PlatformSecrets::from_env();
    c.put_event_stream(
        "acme",
        "web",
        "kafka",
        &json!({"url": "secret://env/CDP_IT_KAFKA_URL", "topic": topic}),
        &json!({"profile_id": "who", "type": "what", "properties": ["n"]}),
        "ci",
    )
    .unwrap();
    let first = poll(&mut c, "acme", "web", &secrets).unwrap();
    assert_eq!((first.read, first.accepted, first.duplicates), (7, 7, 0));
    assert_eq!(stored(&mut c, "acme", "web"), 7);
    let stream = c.event_stream("acme", "web").unwrap();
    assert_eq!(stream["checkpoint"], "6");
    assert_eq!(stream["lag"], 0);

    // Nothing new: nothing read. Three more: only those.
    assert_eq!(poll(&mut c, "acme", "web", &secrets).unwrap().read, 0);
    let mut sink =
        connectors::kafka_io::KafkaSink::new(&json!({"url": kafka, "topic": topic})).unwrap();
    sink.write(&rows_to_batch(&rows(7, 3)).unwrap()).unwrap();
    sink.commit().unwrap();
    let next = poll(&mut c, "acme", "web", &secrets).unwrap();
    assert_eq!((next.read, next.accepted), (3, 3));

    // Replay from the start: everything is read again and nothing is stored twice.
    c.replay_event_stream("acme", "web", None).unwrap();
    let replay = poll(&mut c, "acme", "web", &secrets).unwrap();
    assert_eq!(
        (replay.read, replay.accepted, replay.duplicates),
        (10, 0, 10)
    );
    assert_eq!(stored(&mut c, "acme", "web"), 10);

    // A broker that cannot be reached is said on the stream and the checkpoint stays.
    c.put_event_stream(
        "acme",
        "gone",
        "kafka",
        &json!({"url": "127.0.0.1:1", "topic": topic}),
        &json!({"profile_id": "who", "type_value": "seen"}),
        "ci",
    )
    .unwrap();
    assert!(poll(&mut c, "acme", "gone", &secrets).is_err());
    let gone = c.event_stream("acme", "gone").unwrap();
    assert_eq!(gone["state"], "error");
    assert_eq!(gone["checkpoint"], Value::Null);
    drop(c);
    drop_schema(&pg, &schema);
}

#[test]
fn nats_messages_arrive_once_and_a_replay_stores_nothing_twice() {
    let (Some(pg), Some(nats)) = (env("CDP_IT_PG_URL"), env("CDP_IT_NATS_URL")) else {
        return;
    };
    let stream_name = format!("CDPSTREAM{}", std::process::id());
    let subject = format!("cdpstream{}.events", std::process::id());
    let publish = |from: i64, count: i64| {
        let mut sink = connectors::nats_io::NatsSink::new(
            &json!({"url": nats, "subject": subject, "stream": stream_name, "create_stream": true}),
            &format!("stream-test-{from}"),
        )
        .unwrap();
        sink.write(&rows_to_batch(&rows(from, count)).unwrap())
            .unwrap();
        sink.commit().unwrap();
    };
    publish(0, 6);

    let (mut c, schema) = connect(&pg, "nats");
    let secrets = PlatformSecrets::from_env();
    c.put_event_stream(
        "acme",
        "bus",
        "nats",
        &json!({"url": "secret://env/CDP_IT_NATS_URL", "stream": stream_name, "subject": subject}),
        &json!({"profile_id": "who", "type": "what", "properties": ["n"]}),
        "ci",
    )
    .unwrap();
    let first = poll(&mut c, "acme", "bus", &secrets).unwrap();
    assert_eq!((first.read, first.accepted), (6, 6));
    assert_eq!(c.event_stream("acme", "bus").unwrap()["lag"], 0);
    assert_eq!(poll(&mut c, "acme", "bus", &secrets).unwrap().read, 0);

    publish(6, 2);
    let next = poll(&mut c, "acme", "bus", &secrets).unwrap();
    assert_eq!((next.read, next.accepted), (2, 2));

    c.replay_event_stream("acme", "bus", None).unwrap();
    let replay = poll(&mut c, "acme", "bus", &secrets).unwrap();
    assert_eq!((replay.read, replay.accepted, replay.duplicates), (8, 0, 8));
    assert_eq!(stored(&mut c, "acme", "bus"), 8);
    drop(c);
    drop_schema(&pg, &schema);
}
