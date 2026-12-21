//! The Weaviate writer (E29-10). Against a fake that speaks Weaviate's REST and GraphQL APIs as
//! its documentation describes them (always run), and against a real Weaviate when
//! `VW_IT_WEAVIATE_URL` is set (CI starts one; feature `it`).
// A test fake: sizes and limits here are small, and the buffer holds one request.
#![allow(
    clippy::cast_possible_truncation,
    clippy::large_stack_arrays,
    clippy::too_many_lines
)]
mod common;
use common::conformance;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use vector_writer::target::TargetConfig;

#[derive(Default)]
struct Fake {
    class: Option<String>,
    objects: BTreeMap<String, (Vec<f64>, Value)>,
    auth_seen: Vec<String>,
    bad_ids: u32,
}

fn is_uuid(s: &str) -> bool {
    let p: Vec<&str> = s.split('-').collect();
    p.len() == 5
        && [8, 4, 4, 4, 12]
            .iter()
            .zip(&p)
            .all(|(n, x)| x.len() == *n && x.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn serve(state: Arc<Mutex<Fake>>, key: &'static str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut sock) = stream else { continue };
            let mut data = Vec::new();
            let mut buf = [0u8; 65536];
            let (head, body) = loop {
                let n = sock.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    break (String::new(), Vec::new());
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
                        break (text[..i].to_owned(), data[i + 4..i + 4 + len].to_vec());
                    }
                }
            };
            let first = head.lines().next().unwrap_or_default().to_owned();
            let mut parts = first.split_whitespace();
            let (method, target) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
            let auth = head
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("authorization:")
                        .map(|_| l.split_once(':').map_or("", |x| x.1).trim().to_owned())
                })
                .unwrap_or_default();
            let req: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let mut st = state.lock().unwrap();
            st.auth_seen.push(auth.clone());
            let (code, answer) = if auth == format!("Bearer {key}") {
                route(&mut st, method, target, &req)
            } else {
                (401, json!({"error": [{"message": "unauthorized"}]}))
            };
            let text = if code == 204 {
                String::new()
            } else {
                answer.to_string()
            };
            let _ = write!(
                sock,
                "HTTP/1.1 {code} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
                text.len()
            );
        }
    });
    base
}

fn query_of(target: &str, name: &str) -> Option<String> {
    target
        .split_once('?')?
        .1
        .split('&')
        .find_map(|kv| kv.strip_prefix(&format!("{name}=")).map(str::to_owned))
}

fn route(st: &mut Fake, method: &str, target: &str, req: &Value) -> (u16, Value) {
    let path = target.split('?').next().unwrap_or("");
    match (method, path) {
        ("GET", p) if p.starts_with("/v1/schema/") => match &st.class {
            Some(c) if p.ends_with(c.as_str()) => (200, json!({"class": c})),
            _ => (404, Value::Null),
        },
        ("POST", "/v1/schema") => {
            assert_eq!(req["vectorizer"], "none");
            assert_eq!(req["vectorIndexConfig"]["distance"], "cosine");
            assert!(
                req["class"]
                    .as_str()
                    .unwrap()
                    .starts_with(char::is_uppercase)
            );
            st.class = req["class"].as_str().map(str::to_owned);
            (200, req.clone())
        }
        ("POST", "/v1/batch/objects") => {
            let mut out = Vec::new();
            for o in req["objects"].as_array().unwrap() {
                let id = o["id"].as_str().unwrap().to_owned();
                if !is_uuid(&id) {
                    st.bad_ids += 1;
                }
                let v: Vec<f64> = o["vector"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|x| x.as_f64().unwrap())
                    .collect();
                let props = &o["properties"];
                assert!(props["cdp_id"].is_string() && props["cdp_hash"].is_string());
                // The stored fields travel as one JSON text.
                serde_json::from_str::<Value>(props["metadata"].as_str().unwrap()).unwrap();
                st.objects.insert(id.clone(), (v, props.clone()));
                out.push(json!({"id": id, "result": {"status": "SUCCESS"}}));
            }
            (200, Value::Array(out))
        }
        ("DELETE", p) if p.starts_with("/v1/objects/") => {
            let id = p.rsplit('/').next().unwrap();
            if st.objects.remove(id).is_some() {
                (204, Value::Null)
            } else {
                (404, Value::Null)
            }
        }
        ("GET", "/v1/objects") => {
            let limit: usize = query_of(target, "limit").unwrap().parse().unwrap();
            let after = query_of(target, "after").unwrap_or_default();
            let with_vector = query_of(target, "include").is_some_and(|i| i == "vector");
            let page: Vec<Value> = st
                .objects
                .iter()
                .filter(|(id, _)| **id > after)
                .take(limit)
                .map(|(id, (v, pr))| {
                    let mut o = json!({"id": id, "properties": pr});
                    if with_vector {
                        o["vector"] = json!(v);
                    }
                    o
                })
                .collect();
            (
                200,
                json!({"objects": page, "totalResults": st.objects.len()}),
            )
        }
        ("POST", "/v1/graphql") => {
            let q = req["query"].as_str().unwrap();
            let vec_text = q
                .split("vector:[")
                .nth(1)
                .unwrap()
                .split(']')
                .next()
                .unwrap();
            let qv: Vec<f64> = vec_text.split(',').map(|x| x.parse().unwrap()).collect();
            let k: usize = q
                .split("limit:")
                .nth(1)
                .unwrap()
                .split(')')
                .next()
                .unwrap()
                .parse()
                .unwrap();
            let norm = |v: &[f64]| v.iter().map(|x| x * x).sum::<f64>().sqrt();
            let mut hits: Vec<(f64, String)> = st
                .objects
                .values()
                .map(|(v, pr)| {
                    let cos =
                        v.iter().zip(&qv).map(|(a, b)| a * b).sum::<f64>() / (norm(v) * norm(&qv));
                    (1.0 - cos, pr["cdp_id"].as_str().unwrap().to_owned())
                })
                .collect();
            hits.sort_by(|a, b| a.0.total_cmp(&b.0));
            let out: Vec<Value> = hits
                .iter()
                .take(k)
                .map(|(d, id)| json!({"cdp_id": id, "_additional": {"distance": d}}))
                .collect();
            let class = st.class.clone().unwrap();
            (200, json!({"data": {"Get": {class: out}}}))
        }
        other => (
            400,
            json!({"error": [{"message": format!("unexpected {other:?}")}]}),
        ),
    }
}

fn open(
    base: &str,
    class: &str,
    key: Option<&str>,
    dir: &std::path::Path,
) -> Box<dyn vector_writer::target::Target> {
    let key_line = key.map_or(String::new(), |_| {
        "api_key: secret://file/WEAVIATE_KEY\n".to_owned()
    });
    if let Some(k) = key {
        std::fs::write(dir.join("WEAVIATE_KEY"), k).unwrap();
    }
    let cfg: TargetConfig = serde_yaml_ng::from_str(&format!(
        "kind: weaviate\nurl: {base}\nclass: {class}\n{key_line}"
    ))
    .unwrap();
    cfg.open(dir.to_str()).unwrap()
}

#[test]
fn weaviate_passes_the_writer_checks_on_the_wire_format_it_documents() {
    let state = Arc::new(Mutex::new(Fake::default()));
    let base = serve(state.clone(), "k-123");
    let dir = std::env::temp_dir().join(format!("vw-wv-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut t = open(&base, "Customers", Some("k-123"), &dir);
    conformance(t.as_mut());
    let st = state.lock().unwrap();
    assert_eq!(st.bad_ids, 0, "every object id is a UUID");
    assert!(
        st.auth_seen.iter().all(|k| k == "Bearer k-123"),
        "the key goes in the bearer header on every call"
    );
    drop(st);

    let mut wrong = open(&base, "Customers", Some("not-the-key"), &dir);
    let err = wrong.ensure(4).unwrap_err().to_string();
    assert!(
        err.contains("401") && !err.contains("not-the-key") && !err.contains("k-123"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_settings_are_checked() {
    let bad = |y: &str| match serde_yaml_ng::from_str::<TargetConfig>(y) {
        Err(e) => e.to_string(),
        Ok(c) => c.check().err().map(|e| e.0).unwrap_or_default(),
    };
    assert!(bad("kind: weaviate\nurl: http://wv.internal:8080\nclass: C").contains("https://"));
    assert!(
        bad("kind: weaviate\nurl: https://w.example.com\nclass: C\napi_key: abc")
            .contains("secret://")
    );
    assert!(bad("kind: weaviate\nurl: https://w.example.com\nclass: customers").contains("class"));
    assert!(
        bad("kind: weaviate\nurl: https://w.example.com\nclass: C\ncolour: red").contains("colour")
    );
    assert_eq!(
        bad("kind: weaviate\nurl: http://127.0.0.1:8080\nclass: Customers_1"),
        ""
    );
}

/// The same checks against a real Weaviate.
#[cfg(feature = "it")]
#[test]
fn weaviate_passes_the_writer_checks_against_a_real_server() {
    let base = std::env::var("VW_IT_WEAVIATE_URL")
        .expect("VW_IT_WEAVIATE_URL must point at a Weaviate server (see docker-compose.yml)");
    let dir = std::env::temp_dir().join(format!("vw-wv-real-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let class = format!("VwIt{}", std::process::id());
    let mut t = open(&base, &class, None, &dir);
    conformance(t.as_mut());
    let _ = ureq::delete(&format!("{base}/v1/schema/{class}")).call();
    let _ = std::fs::remove_dir_all(&dir);
}
