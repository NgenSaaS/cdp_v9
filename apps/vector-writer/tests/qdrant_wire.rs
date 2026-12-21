//! The Qdrant writer (E29-9). Two ways: against a fake that speaks Qdrant's REST API as its
//! documentation describes it (always run, so the wire format is checked everywhere), and against
//! a real Qdrant when `VW_IT_QDRANT_URL` is set (CI starts one; feature `it`).
// A test fake: sizes and limits here are small, and the buffer holds one request.
#![allow(clippy::cast_possible_truncation, clippy::large_stack_arrays)]
mod common;
use common::conformance;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use vector_writer::qdrant::point_id;
use vector_writer::target::TargetConfig;

#[derive(Default)]
struct Fake {
    size: Option<usize>,
    points: BTreeMap<String, (Vec<f64>, Value)>,
    keys_seen: Vec<String>,
    bad_ids: u32,
}

fn is_uuid(s: &str) -> bool {
    let p: Vec<&str> = s.split('-').collect();
    p.len() == 5
        && [8, 4, 4, 4, 12]
            .iter()
            .zip(&p)
            .all(|(n, x)| x.len() == *n && x.bytes().all(|b| b.is_ascii_hexdigit()))
        && p[2].starts_with('5')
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
            let (method, path) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
            let got_key = head
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("api-key:")
                        .map(|v| v.trim().to_owned())
                })
                .unwrap_or_default();
            let req: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let mut st = state.lock().unwrap();
            st.keys_seen.push(got_key.clone());
            let (code, answer) = if got_key == key {
                route(&mut st, method, path.split('?').next().unwrap_or(""), &req)
            } else {
                (401, json!({"status": {"error": "Invalid api-key"}}))
            };
            let text = answer.to_string();
            let _ = write!(
                sock,
                "HTTP/1.1 {code} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
                text.len()
            );
        }
    });
    base
}

fn route(st: &mut Fake, method: &str, path: &str, req: &Value) -> (u16, Value) {
    let rest = path.strip_prefix("/collections/").unwrap_or("");
    let (name, tail) = rest.split_once('/').unwrap_or((rest, ""));
    assert!(!name.is_empty());
    match (method, tail) {
        ("GET", "") => match st.size {
            None => (
                404,
                json!({"status": {"error": "Not found: Collection doesn't exist"}}),
            ),
            Some(n) => (
                200,
                json!({"result": {"config": {"params": {"vectors": {"size": n, "distance": "Cosine"}}}}, "status": "ok"}),
            ),
        },
        ("PUT", "") => {
            assert_eq!(req["vectors"]["distance"], "Cosine");
            st.size = req["vectors"]["size"].as_u64().map(|n| n as usize);
            (200, json!({"result": true, "status": "ok"}))
        }
        ("PUT", "points") => {
            for p in req["points"].as_array().unwrap() {
                let id = p["id"].as_str().unwrap().to_owned();
                if !is_uuid(&id) {
                    st.bad_ids += 1;
                }
                let v: Vec<f64> = p["vector"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|x| x.as_f64().unwrap())
                    .collect();
                assert_eq!(Some(v.len()), st.size, "vector size");
                assert!(p["payload"]["cdp_id"].is_string() && p["payload"]["cdp_hash"].is_string());
                st.points.insert(id, (v, p["payload"].clone()));
            }
            (
                200,
                json!({"result": {"status": "completed"}, "status": "ok"}),
            )
        }
        ("POST", "points/delete") => {
            for id in req["points"].as_array().unwrap() {
                st.points.remove(id.as_str().unwrap());
            }
            (
                200,
                json!({"result": {"status": "completed"}, "status": "ok"}),
            )
        }
        ("POST", "points/scroll") => {
            let limit = req["limit"].as_u64().unwrap() as usize;
            let from = req["offset"].as_str().unwrap_or("").to_owned();
            let rest: Vec<_> = st.points.iter().filter(|(id, _)| **id >= from).collect();
            let page: Vec<Value> = rest
                .iter()
                .take(limit)
                .map(|(id, (_, pl))| json!({"id": id, "payload": pl}))
                .collect();
            let next = rest.get(limit).map(|(id, _)| (*id).clone());
            (
                200,
                json!({"result": {"points": page, "next_page_offset": next}, "status": "ok"}),
            )
        }
        ("POST", "points/search") => {
            let q: Vec<f64> = req["vector"]
                .as_array()
                .unwrap()
                .iter()
                .map(|x| x.as_f64().unwrap())
                .collect();
            let norm = |v: &[f64]| v.iter().map(|x| x * x).sum::<f64>().sqrt();
            let mut hits: Vec<(f64, &Value)> = st
                .points
                .values()
                .map(|(v, pl)| {
                    (
                        v.iter().zip(&q).map(|(a, b)| a * b).sum::<f64>() / (norm(v) * norm(&q)),
                        pl,
                    )
                })
                .collect();
            hits.sort_by(|a, b| b.0.total_cmp(&a.0));
            let out: Vec<Value> = hits
                .iter()
                .take(req["limit"].as_u64().unwrap() as usize)
                .map(|(s, pl)| json!({"score": s, "payload": pl}))
                .collect();
            (200, json!({"result": out, "status": "ok"}))
        }
        other => (
            400,
            json!({"status": {"error": format!("unexpected {other:?}")}}),
        ),
    }
}

fn open(
    base: &str,
    collection: &str,
    key: Option<&str>,
    dir: &std::path::Path,
) -> Box<dyn vector_writer::target::Target> {
    let key_line = key.map_or(String::new(), |_| {
        "api_key: secret://file/QDRANT_KEY\n".to_owned()
    });
    if let Some(k) = key {
        std::fs::write(dir.join("QDRANT_KEY"), k).unwrap();
    }
    let cfg: TargetConfig = serde_yaml_ng::from_str(&format!(
        "kind: qdrant\nurl: {base}\ncollection: {collection}\n{key_line}"
    ))
    .unwrap();
    cfg.open(dir.to_str()).unwrap()
}

#[test]
fn qdrant_passes_the_writer_checks_on_the_wire_format_it_documents() {
    let state = Arc::new(Mutex::new(Fake::default()));
    let base = serve(state.clone(), "k-123");
    let dir = std::env::temp_dir().join(format!("vw-qd-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut t = open(&base, "customers", Some("k-123"), &dir);
    conformance(t.as_mut());
    let st = state.lock().unwrap();
    assert_eq!(st.bad_ids, 0, "every point id is a UUID");
    assert!(
        st.keys_seen.iter().all(|k| k == "k-123"),
        "the key goes in the api-key header on every call"
    );
    drop(st);

    // A wrong key is refused and the key does not appear in the error.
    let mut wrong = open(&base, "customers", Some("not-the-key"), &dir);
    let err = wrong.ensure(4).unwrap_err().to_string();
    assert!(
        err.contains("401") && !err.contains("not-the-key") && !err.contains("k-123"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_point_id_is_a_stable_uuid_and_the_settings_are_checked() {
    assert_eq!(point_id("customer-1"), point_id("customer-1"));
    assert_ne!(point_id("customer-1"), point_id("customer-2"));
    assert!(
        is_uuid(&point_id("customer-1")),
        "{}",
        point_id("customer-1")
    );
    let bad = |y: &str| match serde_yaml_ng::from_str::<TargetConfig>(y) {
        Err(e) => e.to_string(),
        Ok(c) => c.check().err().map(|e| e.0).unwrap_or_default(),
    };
    assert!(
        bad("kind: qdrant\nurl: http://qdrant.internal:6333\ncollection: c").contains("https://")
    );
    assert!(
        bad("kind: qdrant\nurl: https://q.example.com\ncollection: c\napi_key: abc")
            .contains("secret://")
    );
    assert!(
        bad("kind: qdrant\nurl: https://q.example.com\ncollection: 'a b'").contains("collection")
    );
    assert!(
        bad("kind: qdrant\nurl: https://q.example.com\ncollection: c\ncolour: red")
            .contains("colour")
    );
    assert_eq!(
        bad("kind: qdrant\nurl: http://127.0.0.1:6333\ncollection: c_1"),
        ""
    );
}

/// The same checks against a real Qdrant.
#[cfg(feature = "it")]
#[test]
fn qdrant_passes_the_writer_checks_against_a_real_server() {
    let base = std::env::var("VW_IT_QDRANT_URL")
        .expect("VW_IT_QDRANT_URL must point at a Qdrant server (see docker-compose.yml)");
    let dir = std::env::temp_dir().join(format!("vw-qd-real-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let name = format!("vw_it_{}", std::process::id());
    let mut t = open(&base, &name, None, &dir);
    conformance(t.as_mut());
    let _ = ureq::delete(&format!("{base}/collections/{name}")).call();
    let _ = std::fs::remove_dir_all(&dir);
}
