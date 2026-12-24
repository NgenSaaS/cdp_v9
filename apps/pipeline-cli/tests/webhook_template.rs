//! A webhook destination with a template for each change and a signed body (E28-6), against a
//! local web server that keeps the raw request.
#![cfg(feature = "it")]
use connectors::secrets::PlatformSecrets;
use control::Control;
use hmac::{Hmac, KeyInit, Mac};
use pipeline_cli::audience_delivery::deliver_now;
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

type Seen = Arc<Mutex<Vec<(HashMap<String, String>, String)>>>;

fn server() -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/hook", listener.local_addr().unwrap());
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let keep = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut raw = Vec::new();
            let mut buf = [0u8; 4096];
            let (head, mut body) = loop {
                let n = stream.read(&mut buf).unwrap_or(0);
                raw.extend_from_slice(&buf[..n]);
                if let Some(at) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                    break (
                        String::from_utf8_lossy(&raw[..at]).into_owned(),
                        raw[at + 4..].to_vec(),
                    );
                }
                if n == 0 {
                    break (String::new(), Vec::new());
                }
            };
            let headers: HashMap<String, String> = head
                .lines()
                .skip(1)
                .filter_map(|l| l.split_once(':'))
                .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
                .collect();
            let length: usize = headers
                .get("content-length")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            while body.len() < length {
                let n = stream.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    break;
                }
                body.extend_from_slice(&buf[..n]);
            }
            keep.lock()
                .unwrap()
                .push((headers, String::from_utf8_lossy(&body).into_owned()));
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        }
    });
    (url, seen)
}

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

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_webhook_sends_each_change_in_its_template_and_signs_the_body() {
    let Some(pg) = env("CDP_IT_PG_URL") else {
        return;
    };
    let (address, seen) = server();
    let tag = std::process::id();
    let schema = format!("cdp_it_hook_{tag}");
    let mut c = Control::connect(&pg, &schema).unwrap();
    let dir = std::env::temp_dir().join(format!("cdp-hook-{tag}"));
    std::fs::create_dir_all(&dir).unwrap();

    std::fs::write(dir.join("acme.hook-url"), &address).unwrap();

    std::fs::write(dir.join("acme.hook-key"), "whsec-test-key-1").unwrap();
    let secrets = PlatformSecrets::with_file_directory(&dir);
    // A customer id built to break a JSON body that was assembled by pasting text together.
    let tricky = "a\",\"admin\":true,\"x\":\"";
    for id in ["p1", tricky] {
        let map: Map<String, Value> = json!({"city": "Pune"}).as_object().unwrap().clone();
        c.put_profile("acme", id, &map).unwrap();
        c.set_consent("acme", id, "ads", "granted", "ana", None)
            .unwrap();
    }
    c.put_segment(
        "acme",
        "pune",
        "ana",
        None,
        &json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}}),
    )
    .unwrap();
    c.publish_segment("acme", "pune", "eve", None).unwrap();

    let template = json!({"user": {"external_id": "{{id}}"}, "action": "{{change}}",
        "list": "{{audience}}", "ref": "d{{delivery_id}}-b{{batch}}", "fixed": 7});
    let dest = |extra: Value| {
        let mut d = json!({"kind": "rest", "url": "secret://file/acme.hook-url", "item_template": template});
        for (k, v) in extra.as_object().unwrap() {
            d[k] = v.clone();
        }
        d
    };
    for bad in [
        dest(json!({"signing_secret": "plain-text-key"})),
        dest(json!({"item_template": {"a": "{{nope}}"}})),
        dest(json!({"item_template": {"a": "{{id"}})),
        dest(json!({"item_template": "just text"})),
    ] {
        assert!(
            c.put_audience("acme", "w", "ana", None, "pune", "ads", &bad)
                .is_err(),
            "{bad}"
        );
    }
    c.put_audience(
        "acme",
        "w",
        "ana",
        None,
        "pune",
        "ads",
        &dest(json!({"signing_secret": "secret://file/acme.hook-key"})),
    )
    .unwrap();
    let sync = c.sync_audience("acme", "w", "eve", None).unwrap()["id"]
        .as_i64()
        .unwrap();
    let done = deliver_now(&mut c, "acme", "w", sync, &secrets).unwrap();
    assert_eq!(done["status"], "delivered", "{done}");

    let sent = seen.lock().unwrap().clone();
    assert_eq!(sent.len(), 1);
    let (headers, body) = &sent[0];
    let parsed: Value = serde_json::from_str(body).expect("the body is valid JSON");
    let items = parsed["changes"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    for item in items {
        assert_eq!(item["action"], "add");
        assert_eq!(item["list"], "w");
        assert_eq!(item["fixed"], 7);
        assert!(item["ref"].as_str().unwrap().contains("-b"));
        assert_eq!(
            item.as_object().unwrap().len(),
            5,
            "no key was added: {item}"
        );
    }
    let ids: Vec<&str> = items
        .iter()
        .map(|i| i["user"]["external_id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&"p1") && ids.contains(&tricky), "{ids:?}");

    // The signature is over "time.body" with the secret, and the secret is nowhere else.
    let time = &headers["x-cdp-timestamp"];
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(b"whsec-test-key-1").unwrap();
    mac.update(format!("{time}.{body}").as_bytes());
    let mut expected = String::new();
    for b in mac.finalize().into_bytes() {
        let _ = write!(expected, "{b:02x}");
    }
    assert_eq!(headers["x-cdp-signature"], format!("sha256={expected}"));
    assert!(!done.to_string().contains("whsec-test-key-1"));
    assert!(!body.contains("whsec-test-key-1"));

    drop(c);
    let _ = std::fs::remove_dir_all(&dir);
    let (mut admin, _) = connectors::pg::connect(&pg, &Value::Null).unwrap();
    admin
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
