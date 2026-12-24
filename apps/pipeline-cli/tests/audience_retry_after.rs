//! A REST destination that says how long to wait (a `Retry-After` header on 429 or 503) is
//! waited for, and one that does not is retried on the destination's own schedule.
#![cfg(feature = "it")]
use connectors::secrets::PlatformSecrets;
use control::Control;
use pipeline_cli::audience_delivery::deliver_now;
use serde_json::{Map, Value, json};
use std::io::{Read, Write};
use std::net::TcpListener;

/// Answers every request with `status` and an optional extra header.
fn server(status: u16, header: Option<&'static str>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/hook", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut buf = [0u8; 8192];
            let mut raw = Vec::new();
            while !raw.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = stream.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&buf[..n]);
            }
            let extra = header.map_or_else(String::new, |h| format!("{h}\r\n"));
            let _ = stream.write_all(
                format!(
                    "HTTP/1.1 {status} X\r\n{extra}Content-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .as_bytes(),
            );
        }
    });
    url
}

fn wait_of(url: &str, schema: &str, sync: i64) -> f64 {
    let (mut db, _) = connectors::pg::connect(url, &Value::Null).unwrap();
    db.execute("SELECT set_config('cdp.workspace', 'acme', false)", &[])
        .unwrap();
    db.query_one(
        &format!(
            "SELECT EXTRACT(EPOCH FROM (next_attempt_at - now()))::float8 FROM {schema}.audience_deliveries WHERE sync_id = $1"
        ),
        &[&sync],
    )
    .unwrap()
    .get(0)
}

#[test]
fn a_retry_after_is_waited_for_and_without_one_the_backoff_applies() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let tag = std::process::id();
    let schema = format!("cdp_it_retryafter_{tag}");
    let mut c = Control::connect(&url, &schema).unwrap();
    let map: Map<String, Value> = json!({"city": "Pune"}).as_object().unwrap().clone();
    c.put_profile("acme", "p1", &map).unwrap();
    c.set_consent("acme", "p1", "ads", "granted", "ana", None)
        .unwrap();
    c.put_segment(
        "acme",
        "pune",
        "ana",
        None,
        &json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}}),
    )
    .unwrap();
    c.publish_segment("acme", "pune", "eve", None).unwrap();

    let dir = std::env::temp_dir().join(format!("cdp-retryafter-{tag}"));
    std::fs::create_dir_all(&dir).unwrap();
    for (name, value) in [
        ("busy", server(429, Some("Retry-After: 90"))),
        ("down", server(500, None)),
        ("odd", server(503, Some("Retry-After: soon"))),
    ] {
        std::fs::write(dir.join(format!("acme.{name}")), value).unwrap();
    }
    let secrets = PlatformSecrets::with_file_directory(&dir);

    let mut waits = Vec::new();
    for name in ["busy", "down", "odd"] {
        c.put_audience(
            "acme",
            name,
            "ana",
            None,
            "pune",
            "ads",
            &json!({"kind": "rest", "url": format!("secret://file/acme.{name}"), "max_attempts": 3,
                "retry_base_seconds": 5, "retry_max_seconds": 8}),
        )
        .unwrap();
        let sync = c.sync_audience("acme", name, "eve", None).unwrap()["id"]
            .as_i64()
            .unwrap();
        let done = deliver_now(&mut c, "acme", name, sync, &secrets).unwrap();
        assert_eq!(done["status"], "retrying", "{done}");
        waits.push(wait_of(&url, &schema, sync));
    }
    assert!(
        (85.0..=90.5).contains(&waits[0]),
        "429 with Retry-After: 90 waits about 90 s, longer than the destination's own ceiling: {}",
        waits[0]
    );
    assert!(
        (0.0..=5.5).contains(&waits[1]),
        "no header: the base, {}",
        waits[1]
    );
    assert!(
        (0.0..=5.5).contains(&waits[2]),
        "an unreadable header is ignored: {}",
        waits[2]
    );

    drop(c);
    let _ = std::fs::remove_dir_all(&dir);
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
