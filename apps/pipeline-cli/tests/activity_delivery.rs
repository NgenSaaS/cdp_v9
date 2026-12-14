//! Activity delivery (E17-7): new warnings and errors in the feed go out as a digest by webhook
//! and by email; history is not replayed; a failed send is retried; nothing a record held leaves.
#![cfg(feature = "it")]
use control::Control;
use control::sources::SourceInput;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::{Arc, Mutex};

/// A webhook that keeps every body posted to it.
fn webhook() -> (String, Arc<Mutex<Vec<Value>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/hook", listener.local_addr().unwrap());
    let kept = Arc::new(Mutex::new(Vec::new()));
    let sink = kept.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut length = 0;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            sink.lock()
                .unwrap()
                .push(serde_json::from_slice(&body).unwrap());
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        }
    });
    (url, kept)
}

/// A relay on this machine that accepts any message and keeps its text.
fn relay() -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let kept = Arc::new(Mutex::new(Vec::new()));
    let sink = kept.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let _ = stream.write_all(b"220 fake relay\r\n");
            let mut data = false;
            let mut message = String::new();
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    break;
                }
                if data {
                    if line == ".\r\n" {
                        data = false;
                        sink.lock().unwrap().push(std::mem::take(&mut message));
                        let _ = stream.write_all(b"250 queued\r\n");
                    } else {
                        message.push_str(&line);
                    }
                    continue;
                }
                let upper = line.to_ascii_uppercase();
                let reply: &[u8] = if upper.starts_with("EHLO") || upper.starts_with("HELO") {
                    b"250-fake\r\n250 8BITMIME\r\n"
                } else if upper.starts_with("DATA") {
                    data = true;
                    b"354 go on\r\n"
                } else if upper.starts_with("QUIT") {
                    let _ = stream.write_all(b"221 bye\r\n");
                    break;
                } else {
                    b"250 ok\r\n"
                };
                let _ = stream.write_all(reply);
            }
        }
    });
    (port, kept)
}

#[test]
#[allow(clippy::too_many_lines)] // one scenario, read top to bottom
fn new_alerts_are_sent_once_as_a_digest_and_nothing_a_record_held_leaves() {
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
    let schema = format!("cdp_it_actdel_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    c.put_source(
        "acme",
        "crm",
        &SourceInput {
            connector: "postgresql".to_owned(),
            config: json!({ "url": "secret://crm", "table": "public.people" }),
            description: None,
            owner: None,
        },
    )
    .unwrap();
    let (hook_url, hooks) = webhook();
    let (port, mails) = relay();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    let run = |hook: &str| {
        let out = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
            .args(["scheduler", "--once"])
            .env("CDP_CONTROL_URL", &url)
            .env("CDP_CONTROL_SCHEMA", &schema)
            .env("CDP_ACTIVITY_WEBHOOK", hook)
            .env("CDP_SMTP_URL", format!("smtp://127.0.0.1:{port}"))
            .env("CDP_ACTIVITY_EMAIL_FROM", "CDP <cdp@example.test>")
            .env(
                "CDP_ACTIVITY_EMAIL_TO",
                "ops@example.test, lead@example.test",
            )
            .env("CDP_ACTIVITY_NOTIFY_MINUTES", "1")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stderr).into_owned()
    };
    let backdate = |raw: &mut postgres::Client| {
        raw.batch_execute(&format!(
            "UPDATE {schema}.activity_delivery SET last_sent_at = now() - interval '1 hour'"
        ))
        .unwrap();
    };

    // A failed record is already there when delivery is switched on: it is history, not sent.
    raw.batch_execute(&format!(
        "SELECT set_config('cdp.workspace', 'acme', false);
         INSERT INTO {schema}.customer_rejects (workspace, source, profile_id, reasons, row_data) VALUES ('acme', 'crm', '1', '[]', '{{\"email\":\"private-value@example.test\"}}')"
    ))
    .unwrap();
    run(&hook_url);
    assert_eq!(hooks.lock().unwrap().len(), 0, "history is not replayed");
    assert_eq!(mails.lock().unwrap().len(), 0);

    // A new failure after that goes out once on each channel.
    raw.batch_execute(&format!(
        "INSERT INTO {schema}.customer_rejects (workspace, source, profile_id, reasons, row_data) VALUES ('acme', 'crm', '9', '[]', '{{\"email\":\"other-private@example.test\"}}')"
    ))
    .unwrap();
    backdate(&mut raw);
    run(&hook_url);
    {
        let hooks = hooks.lock().unwrap();
        assert_eq!(hooks.len(), 1, "{hooks:?}");
        assert_eq!(hooks[0]["event"], "activity_digest");
        assert_eq!(hooks[0]["workspace"], "acme");
        assert_eq!(hooks[0]["items"][0]["kind"], "quality_breach");
        assert!(
            hooks[0]["items"][0]["text"]
                .as_str()
                .unwrap()
                .contains("crm")
        );
    }
    {
        let mails = mails.lock().unwrap();
        assert_eq!(mails.len(), 1, "one message for both recipients");
        assert!(mails[0].contains("[acme]"), "{}", mails[0]);
        assert!(mails[0].contains("ops@example.test") && mails[0].contains("lead@example.test"));
        assert!(
            mails[0].contains("failed records waiting in crm"),
            "{}",
            mails[0]
        );
    }
    let everything = format!("{:?}{:?}", hooks.lock().unwrap(), mails.lock().unwrap());
    assert!(
        !everything.contains("private-value"),
        "no record value leaves"
    );

    // Nothing new: nothing more is sent, even once the interval has passed.
    raw.batch_execute(&format!(
        "UPDATE {schema}.activity_delivery SET last_sent_at = now() - interval '1 hour'"
    ))
    .unwrap();
    run(&hook_url);
    assert_eq!(hooks.lock().unwrap().len(), 1);
    assert_eq!(mails.lock().unwrap().len(), 1);

    // A channel that is down is retried, and the watermark does not move past what it missed.
    raw.batch_execute(&format!(
        "INSERT INTO {schema}.customer_rejects (workspace, source, profile_id, reasons, row_data) VALUES ('acme', 'crm', '2', '[]', '{{}}');
         UPDATE {schema}.activity_delivery SET last_sent_at = now() - interval '1 hour'"
    ))
    .unwrap();
    let log = run("http://127.0.0.1:1/down");
    assert!(log.contains("not sent"), "{log}");
    assert!(
        !log.contains("127.0.0.1:1"),
        "the address is not logged: {log}"
    );
    assert_eq!(hooks.lock().unwrap().len(), 1, "the webhook was down");
    assert_eq!(
        mails.lock().unwrap().len(),
        2,
        "email is a channel of its own"
    );
    run(&hook_url);
    assert_eq!(hooks.lock().unwrap().len(), 2, "retried once it is back");
    assert_eq!(
        mails.lock().unwrap().len(),
        2,
        "and not sent twice by email"
    );

    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
