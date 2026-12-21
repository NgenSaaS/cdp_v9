//! A fake platform feed and embedding API on one local server, and a direct database connection
//! for the tests' own checks. Shared by the integration tests.
#![allow(dead_code)] // each test file uses part of it
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

pub fn pg_url() -> String {
    std::env::var("VW_IT_PGVECTOR_URL").expect(
        "VW_IT_PGVECTOR_URL must point at a PostgreSQL with pgvector (see docker-compose.yml)",
    )
}

#[derive(Default)]
pub struct World {
    /// (seq, event)
    pub events: Vec<(i64, Value)>,
    pub eligible: Vec<String>,
    pub embed_calls: u32,
    pub embedded_texts: Vec<String>,
}

fn read_request(s: &mut std::net::TcpStream) -> Option<(String, Vec<u8>)> {
    let mut data = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = s.read(&mut buf).ok()?;
        if n == 0 {
            return None;
        }
        data.extend_from_slice(&buf[..n]);
        let text = String::from_utf8_lossy(&data).into_owned();
        if let Some(i) = text.find("\r\n\r\n") {
            let len = text[..i]
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            if data.len() >= i + 4 + len {
                let line = text.lines().next()?.to_owned();
                return Some((line, data[i + 4..i + 4 + len].to_vec()));
            }
        }
    }
}

fn query(line: &str, key: &str) -> Option<String> {
    let q = line.split_whitespace().nth(1)?.split_once('?')?.1;
    q.split('&').find_map(|kv| {
        let (k, v) = kv.split_once('=')?;
        (k == key).then(|| v.replace("%2C", ","))
    })
}

/// One server playing both the platform's feed and the embedding API.
pub fn serve(world: Arc<Mutex<World>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut sock) = stream else { continue };
            let Some((line, body)) = read_request(&mut sock) else {
                continue;
            };
            let mut st = world.lock().unwrap();
            let answer = if line.contains("/v1/feed/profiles") {
                let after: i64 = query(&line, "after")
                    .and_then(|a| a.parse().ok())
                    .unwrap_or(0);
                let limit: usize = query(&line, "limit")
                    .and_then(|a| a.parse().ok())
                    .unwrap_or(100);
                let rest: Vec<_> = st.events.iter().filter(|(q, _)| *q > after).collect();
                let page: Vec<Value> = rest
                    .iter()
                    .take(limit)
                    .map(|(q, e)| {
                        let mut e = e.clone();
                        e["seq"] = json!(q);
                        e
                    })
                    .collect();
                let next = rest
                    .iter()
                    .take(limit)
                    .next_back()
                    .map_or(after, |(q, _)| *q);
                json!({"events": page, "next": next, "more": rest.len() > limit})
            } else if line.contains("/v1/feed/ids") {
                let cursor = query(&line, "after").unwrap_or_default();
                let mut ids: Vec<String> = st
                    .eligible
                    .iter()
                    .filter(|i| **i > cursor)
                    .cloned()
                    .collect();
                ids.sort();
                let more = ids.len() > 2;
                ids.truncate(2); // small pages, so the sweep must follow the cursor
                let next = if more { ids.last().cloned() } else { None };
                json!({"ids": ids, "next": next})
            } else if line.contains("/v1/embeddings") {
                let req: Value = serde_json::from_slice(&body).unwrap();
                st.embed_calls += 1;
                let data: Vec<Value> = req["input"].as_array().unwrap().iter().enumerate().map(|(i, t)| {
                    let t = t.as_str().unwrap().to_owned();
                    st.embedded_texts.push(t.clone());
                    let c = |ch: char| {
                        let n = t.chars().filter(|x| x.eq_ignore_ascii_case(&ch)).count();
                    f32::from(u8::try_from(n).unwrap())
                    };
                    json!({"index": i, "embedding": [c('a') + 0.1, c('e') + 0.1, c('o') + 0.1, c('t') + 0.1]})
                }).collect();
                json!({"data": data})
            } else {
                json!({})
            };
            let text = answer.to_string();
            let _ = write!(
                sock,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
                text.len()
            );
        }
    });
    base
}

pub fn profile(seq: i64, id: &str, bio: &str, city: &str) -> (i64, Value) {
    (
        seq,
        json!({"type": "upsert", "id": id, "version": 1, "synthetic": false,
               "attributes": {"bio": bio, "city": city, "status": "active"}}),
    )
}

/// A direct connection for the test's own checks (TLS to a local server, certificate unchecked).
pub fn raw() -> postgres::Client {
    let tls = native_tls::TlsConnector::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .unwrap();
    postgres::Client::connect(&pg_url(), postgres_native_tls::MakeTlsConnector::new(tls)).unwrap()
}
