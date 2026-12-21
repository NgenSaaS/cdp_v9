//! The Milvus writer (E29-11). Against a fake that speaks Milvus's REST API (v2) as its
//! documentation describes it (always run), and against a real Milvus when `VW_IT_MILVUS_URL` is
//! set (CI starts one; feature `it`).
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
    dim: Option<usize>,
    rows: BTreeMap<String, (Vec<f64>, Value)>,
    auth_seen: Vec<String>,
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
            assert_eq!(method, "POST", "Milvus's REST API takes POST");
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
            let (http, answer) = if auth == format!("Bearer {key}") {
                (200, route(&mut st, path, &req))
            } else {
                (401, json!({"code": 1800, "message": "unauthorized"}))
            };
            let text = answer.to_string();
            let _ = write!(
                sock,
                "HTTP/1.1 {http} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
                text.len()
            );
        }
    });
    base
}

fn ok(data: Value) -> Value {
    json!({"code": 0, "data": data})
}

fn route(st: &mut Fake, path: &str, req: &Value) -> Value {
    assert!(req["collectionName"].is_string());
    match path {
        "/v2/vectordb/collections/describe" => match st.dim {
            None => json!({"code": 100, "message": "collection not found[collection=customers]"}),
            Some(n) => ok(json!({"fields": [
                {"name": "id", "type": "VarChar", "primaryKey": true, "params": [{"key": "max_length", "value": "1024"}]},
                {"name": "vector", "type": "FloatVector", "params": [{"key": "dim", "value": n.to_string()}]},
            ]})),
        },
        "/v2/vectordb/collections/create" => {
            assert_eq!(req["metricType"], "COSINE");
            assert_eq!(req["idType"], "VarChar");
            assert_eq!(req["params"]["consistencyLevel"], "Strong");
            st.dim = req["dimension"].as_u64().map(|n| n as usize);
            ok(json!({}))
        }
        "/v2/vectordb/entities/upsert" => {
            for r in req["data"].as_array().unwrap() {
                let v: Vec<f64> = r["vector"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|x| x.as_f64().unwrap())
                    .collect();
                assert_eq!(Some(v.len()), st.dim, "vector size");
                assert!(r["cdp_hash"].is_string() && r["metadata"].is_object());
                st.rows
                    .insert(r["id"].as_str().unwrap().to_owned(), (v, r.clone()));
            }
            ok(json!({"upsertCount": req["data"].as_array().unwrap().len()}))
        }
        "/v2/vectordb/entities/delete" => {
            let f = req["filter"].as_str().unwrap();
            let list: Vec<String> =
                serde_json::from_str(f.strip_prefix("id in ").expect("an id-in filter")).unwrap();
            for id in list {
                st.rows.remove(&id);
            }
            ok(json!({}))
        }
        "/v2/vectordb/entities/query" => {
            let f = req["filter"].as_str().unwrap();
            let after: String =
                serde_json::from_str(f.strip_prefix("id > ").expect("an id-greater filter"))
                    .unwrap();
            let limit = req["limit"].as_u64().unwrap() as usize;
            let rows: Vec<Value> = st
                .rows
                .iter()
                .filter(|(id, _)| **id > after)
                .take(limit)
                .map(|(id, (_, r))| json!({"id": id, "cdp_hash": r["cdp_hash"]}))
                .collect();
            ok(Value::Array(rows))
        }
        "/v2/vectordb/entities/search" => {
            let q: Vec<f64> = req["data"][0]
                .as_array()
                .unwrap()
                .iter()
                .map(|x| x.as_f64().unwrap())
                .collect();
            let norm = |v: &[f64]| v.iter().map(|x| x * x).sum::<f64>().sqrt();
            let mut hits: Vec<(f64, &String)> = st
                .rows
                .iter()
                .map(|(id, (v, _))| {
                    (
                        v.iter().zip(&q).map(|(a, b)| a * b).sum::<f64>() / (norm(v) * norm(&q)),
                        id,
                    )
                })
                .collect();
            hits.sort_by(|a, b| b.0.total_cmp(&a.0));
            let out: Vec<Value> = hits
                .iter()
                .take(req["limit"].as_u64().unwrap() as usize)
                .map(|(s, id)| json!({"id": id, "distance": s}))
                .collect();
            ok(Value::Array(out))
        }
        other => json!({"code": 1, "message": format!("unexpected {other}")}),
    }
}

fn open(
    base: &str,
    collection: &str,
    key: Option<&str>,
    dir: &std::path::Path,
) -> Box<dyn vector_writer::target::Target> {
    let key_line = key.map_or(String::new(), |_| {
        "token: secret://file/MILVUS_TOKEN\n".to_owned()
    });
    if let Some(k) = key {
        std::fs::write(dir.join("MILVUS_TOKEN"), k).unwrap();
    }
    let cfg: TargetConfig = serde_yaml_ng::from_str(&format!(
        "kind: milvus\nurl: {base}\ncollection: {collection}\n{key_line}"
    ))
    .unwrap();
    cfg.open(dir.to_str()).unwrap()
}

#[test]
fn milvus_passes_the_writer_checks_on_the_wire_format_it_documents() {
    let state = Arc::new(Mutex::new(Fake::default()));
    let base = serve(state.clone(), "k-123");
    let dir = std::env::temp_dir().join(format!("vw-mv-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut t = open(&base, "customers", Some("k-123"), &dir);
    conformance(t.as_mut());
    let st = state.lock().unwrap();
    assert!(
        st.auth_seen.iter().all(|k| k == "Bearer k-123"),
        "the token goes in the bearer header on every call"
    );
    drop(st);

    let mut wrong = open(&base, "customers", Some("not-the-key"), &dir);
    let err = wrong.ensure(4).unwrap_err().to_string();
    assert!(
        err.contains("401") && !err.contains("not-the-key") && !err.contains("k-123"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn ids_with_quotes_are_written_into_filters_safely() {
    let state = Arc::new(Mutex::new(Fake::default()));
    let base = serve(state.clone(), "k");
    let dir = std::env::temp_dir().join(format!("vw-mv-q-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut t = open(&base, "customers", Some("k"), &dir);
    t.ensure(4).unwrap();
    let id = r#"a"] or id != ["b"#;
    t.upsert(&[vector_writer::target::Point {
        id: id.to_owned(),
        vector: vec![1.0, 0.0, 0.0, 0.0],
        metadata: serde_json::Map::new(),
        hash: "h".to_owned(),
    }])
    .unwrap();
    assert_eq!(t.all_entries().unwrap().len(), 1);
    t.delete(&[id.to_owned()]).unwrap();
    assert_eq!(t.all_entries().unwrap(), Vec::<(String, String)>::new());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_settings_are_checked() {
    let bad = |y: &str| match serde_yaml_ng::from_str::<TargetConfig>(y) {
        Err(e) => e.to_string(),
        Ok(c) => c.check().err().map(|e| e.0).unwrap_or_default(),
    };
    assert!(bad("kind: milvus\nurl: http://mv.internal:19530\ncollection: c").contains("https://"));
    assert!(
        bad("kind: milvus\nurl: https://m.example.com\ncollection: c\ntoken: abc")
            .contains("secret://")
    );
    assert!(bad("kind: milvus\nurl: https://m.example.com\ncollection: 1c").contains("collection"));
    assert!(
        bad("kind: milvus\nurl: https://m.example.com\ncollection: c\ncolour: red")
            .contains("colour")
    );
    assert_eq!(
        bad("kind: milvus\nurl: http://127.0.0.1:19530\ncollection: c_1\ndatabase: prod"),
        ""
    );
}

/// The same checks against a real Milvus.
#[cfg(feature = "it")]
#[test]
fn milvus_passes_the_writer_checks_against_a_real_server() {
    let base = std::env::var("VW_IT_MILVUS_URL")
        .expect("VW_IT_MILVUS_URL must point at a Milvus server (see docker-compose.yml)");
    let dir = std::env::temp_dir().join(format!("vw-mv-real-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let name = format!("vw_it_{}", std::process::id());
    let mut t = open(&base, &name, None, &dir);
    conformance(t.as_mut());
    let _ = ureq::post(&format!("{base}/v2/vectordb/collections/drop"))
        .send_string(&json!({"collectionName": name}).to_string());
    let _ = std::fs::remove_dir_all(&dir);
}
