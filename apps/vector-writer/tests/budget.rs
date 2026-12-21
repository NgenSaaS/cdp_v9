//! Spend and rate guardrails (E29-6): daily caps with a report, the per-minute cap, the circuit
//! breaker closing and opening, saved state surviving a restart, and the budget in front of a
//! real (fake-server) provider call.
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use vector_writer::budget::{Budget, BudgetConfig, Refused, Stop, embed_within, estimate_tokens};
use vector_writer::embed::{EmbedConfig, Embedder};

fn budget(y: &str) -> Budget {
    Budget::new(serde_yaml_ng::from_str::<BudgetConfig>(y).unwrap(), None).unwrap()
}

const DAY: u64 = 86_400;

#[test]
fn daily_caps_stop_embedding_with_a_report_and_reset_at_midnight_utc() {
    let mut b = budget("daily_requests: 3\ndaily_tokens: 100");
    let t0 = 20_000 * DAY + 3600;
    b.admit(t0, 1, 40).unwrap();
    b.admit(t0 + 1, 1, 40).unwrap();
    assert_eq!(
        b.admit(t0 + 2, 1, 40),
        Err(Stop::DailyTokens),
        "120 > 100 tokens"
    );
    assert_eq!(b.state().tokens, 80, "a refused call is not counted");
    b.admit(t0 + 3, 1, 20).unwrap();
    assert_eq!(
        b.admit(t0 + 4, 1, 1),
        Err(Stop::DailyRequests),
        "a fourth call"
    );
    let m = b.metrics(t0 + 4);
    assert!(m.contains("vector_writer_embed_requests_today 3"), "{m}");
    assert!(m.contains("vector_writer_embed_tokens_today 100"));
    assert!(m.contains("why=\"daily_tokens\"} 1") && m.contains("why=\"daily_requests\"} 1"));
    // The next UTC day starts clean.
    b.admit(21_000 * DAY, 1, 40).unwrap();
    assert_eq!(b.state().requests, 1);
}

#[test]
fn the_minute_cap_says_how_long_to_wait() {
    let mut b = budget("requests_per_minute: 2");
    let t = 5 * DAY + 10;
    b.admit(t, 1, 1).unwrap();
    b.admit(t + 5, 1, 1).unwrap();
    assert_eq!(
        b.admit(t + 20, 1, 1),
        Err(Stop::RateLimited(40)),
        "the window ends at t+60"
    );
    b.admit(t + 61, 1, 1).unwrap();
}

#[test]
fn the_breaker_opens_after_failures_probes_once_and_closes_on_success() {
    let mut b = budget("breaker_failures: 3\nbreaker_open_seconds: 30");
    let t = 7 * DAY;
    for i in 0..2 {
        b.admit(t + i, 1, 1).unwrap();
        b.record_failure(t + i);
    }
    b.admit(t + 2, 1, 1).unwrap();
    b.record_failure(t + 2);
    assert_eq!(
        b.admit(t + 10, 1, 1),
        Err(Stop::BreakerOpen(22)),
        "open until t+32"
    );
    assert!(b.metrics(t + 10).contains("vector_writer_breaker_open 1"));
    // After the wait one probe goes out; if it fails the breaker opens again for another 30s.
    b.admit(t + 32, 1, 1).unwrap();
    b.record_failure(t + 32);
    assert_eq!(b.admit(t + 40, 1, 1), Err(Stop::BreakerOpen(22)));
    // A probe that works closes it, and the failure count starts over.
    b.admit(t + 62, 1, 1).unwrap();
    b.record_success();
    b.admit(t + 63, 1, 1).unwrap();
    b.record_failure(t + 63);
    b.admit(t + 64, 1, 1).unwrap();
    assert!(b.metrics(t + 64).contains("vector_writer_breaker_open 0"));
}

#[test]
fn a_restart_keeps_the_days_count() {
    let mut b = budget("daily_requests: 2");
    let t = 9 * DAY + 5;
    b.admit(t, 2, 10).unwrap();
    let saved = serde_json::to_string(b.state()).unwrap();
    let mut again = Budget::new(
        serde_yaml_ng::from_str("daily_requests: 2").unwrap(),
        Some(serde_json::from_str(&saved).unwrap()),
    )
    .unwrap();
    assert_eq!(again.admit(t + 100, 1, 1), Err(Stop::DailyRequests));
}

#[test]
fn estimates_and_configuration() {
    assert_eq!(
        estimate_tokens(&["abcd".into(), "abcde".into(), String::new()]),
        1 + 2
    );
    let bad = |y: &str| match serde_yaml_ng::from_str::<BudgetConfig>(y) {
        Err(e) => e.to_string(),
        Ok(c) => Budget::new(c, None)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default(),
    };
    assert!(bad("daily_tokens: 0").contains("cap of 0"));
    assert!(bad("breaker_failures: 0").contains("breaker_failures"));
    assert!(bad("breaker_open_seconds: 0").contains("breaker_open_seconds"));
    assert!(bad("daily_requests: 5\nweekly: 1").contains("weekly"));
    let base =
        "platform:\n  url: https://cdp.example.com\n  token: secret://env/T\n  workspace: acme\n";
    assert!(
        vector_writer::Config::parse(&format!("{base}budget:\n  daily_tokens: 1000\n")).is_ok()
    );
    assert!(vector_writer::Config::parse(&format!("{base}budget:\n  daily_tokens: 0\n")).is_err());
}

/// A server that answers every call with `status` and counts the calls.
fn server(status: u16, body: &str) -> (String, Arc<Mutex<u32>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/v1/embeddings", listener.local_addr().unwrap());
    let hits = Arc::new(Mutex::new(0));
    let h = hits.clone();
    let body = body.to_owned();
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let Ok(mut s) = s else { continue };
            // Read the whole request before answering; closing with part of it unread resets the
            // connection and the client sees a network error.
            let mut data = Vec::new();
            let mut buf = [0u8; 8192];
            loop {
                let n = s.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    break;
                }
                data.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&data).into_owned();
                if let Some(i) = text.find("\r\n\r\n") {
                    let len = text[..i]
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .and_then(|v| v.trim().parse::<usize>().ok())
                        })
                        .unwrap_or(0);
                    if data.len() >= i + 4 + len {
                        break;
                    }
                }
            }
            *h.lock().unwrap() += 1;
            let _ = write!(
                s,
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (url, hits)
}

#[test]
fn the_budget_sits_in_front_of_the_provider() {
    let embedder = |url: &str| {
        let cfg: EmbedConfig = serde_yaml_ng::from_str(&format!(
            "provider: openai_compatible\nurl: {url}\nmodel: m\nmax_retries: 0\nbatch_size: 2\n"
        ))
        .unwrap();
        Embedder::new(cfg).unwrap()
    };
    let texts: Vec<String> = (0..4).map(|i| format!("text {i}")).collect();
    // Working provider: 4 texts in batches of 2 is 2 calls counted.
    let (url, _) = server(
        200,
        r#"{"data":[{"index":0,"embedding":[1.0]},{"index":1,"embedding":[2.0]}]}"#,
    );
    let mut b = budget("daily_requests: 3");
    let e = embedder(&url);
    assert_eq!(embed_within(&mut b, &e, &texts).unwrap().len(), 4);
    assert_eq!(b.state().requests, 2);
    // Two more calls would pass the cap of 3: refused before anything is sent.
    let (url2, hits2) = server(200, "{}");
    let e2 = embedder(&url2);
    let err = embed_within(&mut b, &e2, &texts).unwrap_err();
    assert!(matches!(err, Refused::Budget(Stop::DailyRequests)), "{err}");
    assert_eq!(*hits2.lock().unwrap(), 0, "nothing reached the provider");
    // A provider that fails opens the breaker; after that nothing is sent at all.
    let (url3, hits3) = server(500, "boom");
    let e3 = embedder(&url3);
    let mut b = budget("breaker_failures: 2\nbreaker_open_seconds: 600");
    for _ in 0..2 {
        assert!(matches!(
            embed_within(&mut b, &e3, &texts[..1]),
            Err(Refused::Provider(_))
        ));
    }
    let err = embed_within(&mut b, &e3, &texts[..1]).unwrap_err();
    assert!(
        matches!(err, Refused::Budget(Stop::BreakerOpen(_))),
        "{err}"
    );
    assert_eq!(*hits3.lock().unwrap(), 2, "the third call never went out");
}
