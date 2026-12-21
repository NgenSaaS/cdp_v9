//! The Chroma writer (E29-14). Against a fake that speaks Chroma's REST API v2 as its
//! documentation describes it (always run), and against a real Chroma when `VW_IT_CHROMA_URL` is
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

const COLLECTION_ID: &str = "6b1c0a52-33c1-4a39-9f0a-2f2a3a9d9a11";

#[derive(Default)]
struct Fake {
    created: bool,
    dim: Option<usize>,
    rows: BTreeMap<String, (Vec<f64>, Value)>,
    tokens_seen: Vec<String>,
}

fn serve(state: Arc<Mutex<Fake>>, token: &'static str) -> String {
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
            assert_eq!(method, "POST");
            let got = head
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("x-chroma-token:")
                        .map(|_| l.split_once(':').map_or("", |x| x.1).trim().to_owned())
                })
                .unwrap_or_default();
            let req: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let mut st = state.lock().unwrap();
            st.tokens_seen.push(got.clone());
            let (code, answer) = if got == token {
                route(&mut st, path, &req)
            } else {
                (
                    401,
                    json!({"error": "Unauthorized", "message": "invalid token"}),
                )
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

fn collection(st: &Fake) -> Value {
    json!({"id": COLLECTION_ID, "name": "customers", "dimension": st.dim,
           "configuration_json": {"hnsw": {"space": "cosine"}}})
}

fn route(st: &mut Fake, path: &str, req: &Value) -> (u16, Value) {
    let rest = path
        .strip_prefix("/api/v2/tenants/default_tenant/databases/default_database")
        .expect("the v2 path with tenant and database");
    if rest == "/collections" {
        assert_eq!(req["get_or_create"], true);
        assert_eq!(req["configuration"]["hnsw"]["space"], "cosine");
        st.created = true;
        return (200, collection(st));
    }
    let tail = rest
        .strip_prefix(&format!("/collections/{COLLECTION_ID}/"))
        .expect("a collection id from the open call");
    match tail {
        "upsert" => {
            let ids = req["ids"].as_array().unwrap();
            for (i, id) in ids.iter().enumerate() {
                let v: Vec<f64> = req["embeddings"][i]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|x| x.as_f64().unwrap())
                    .collect();
                if let Some(d) = st.dim {
                    assert_eq!(d, v.len(), "vector size");
                }
                st.dim = Some(v.len());
                let m = &req["metadatas"][i];
                // Chroma metadata holds plain values only.
                assert!(m["cdp_hash"].is_string() && m["metadata"].is_string());
                st.rows
                    .insert(id.as_str().unwrap().to_owned(), (v, m.clone()));
            }
            (200, json!({}))
        }
        "delete" => {
            for id in req["ids"].as_array().unwrap() {
                st.rows.remove(id.as_str().unwrap());
            }
            (200, json!([]))
        }
        "get" => {
            let limit = req["limit"].as_u64().unwrap() as usize;
            let offset = req["offset"].as_u64().unwrap() as usize;
            let page: Vec<(&String, &(Vec<f64>, Value))> =
                st.rows.iter().skip(offset).take(limit).collect();
            (
                200,
                json!({"ids": page.iter().map(|(i, _)| i).collect::<Vec<_>>(),
                       "metadatas": page.iter().map(|(_, (_, m))| m).collect::<Vec<_>>()}),
            )
        }
        "query" => {
            let q: Vec<f64> = req["query_embeddings"][0]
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
                        1.0 - v.iter().zip(&q).map(|(a, b)| a * b).sum::<f64>()
                            / (norm(v) * norm(&q)),
                        id,
                    )
                })
                .collect();
            hits.sort_by(|a, b| a.0.total_cmp(&b.0));
            let k = req["n_results"].as_u64().unwrap() as usize;
            let top: Vec<_> = hits.into_iter().take(k).collect();
            (
                200,
                json!({"ids": [top.iter().map(|(_, i)| i).collect::<Vec<_>>()],
                       "distances": [top.iter().map(|(d, _)| d).collect::<Vec<_>>()]}),
            )
        }
        other => (400, json!({"message": format!("unexpected {other}")})),
    }
}

fn open(
    base: &str,
    collection: &str,
    key: Option<&str>,
    dir: &std::path::Path,
) -> Box<dyn vector_writer::target::Target> {
    let key_line = key.map_or(String::new(), |_| {
        "token: secret://file/CHROMA_TOKEN\n".to_owned()
    });
    if let Some(k) = key {
        std::fs::write(dir.join("CHROMA_TOKEN"), k).unwrap();
    }
    let cfg: TargetConfig = serde_yaml_ng::from_str(&format!(
        "kind: chroma\nurl: {base}\ncollection: {collection}\n{key_line}"
    ))
    .unwrap();
    cfg.open(dir.to_str()).unwrap()
}

#[test]
fn chroma_passes_the_writer_checks_on_the_wire_format_it_documents() {
    let state = Arc::new(Mutex::new(Fake::default()));
    let base = serve(state.clone(), "t-123");
    let dir = std::env::temp_dir().join(format!("vw-ch-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut t = open(&base, "customers", Some("t-123"), &dir);
    conformance(t.as_mut());
    let st = state.lock().unwrap();
    assert!(
        st.tokens_seen.iter().all(|k| k == "t-123"),
        "the token goes in the X-Chroma-Token header on every call"
    );
    drop(st);

    let mut wrong = open(&base, "customers", Some("not-the-token"), &dir);
    let err = wrong.ensure(4).unwrap_err().to_string();
    assert!(
        err.contains("401") && !err.contains("not-the-token") && !err.contains("t-123"),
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
    assert!(
        bad("kind: chroma\nurl: http://ch.internal:8000\ncollection: cust").contains("https://")
    );
    assert!(
        bad("kind: chroma\nurl: https://c.example.com\ncollection: cust\ntoken: abc")
            .contains("secret://")
    );
    assert!(
        bad("kind: chroma\nurl: https://c.example.com\ncollection: 'a b'").contains("collection")
    );
    assert!(bad("kind: chroma\nurl: https://c.example.com\ncollection: ab").contains("collection"));
    assert!(
        bad("kind: chroma\nurl: https://c.example.com\ncollection: cust\ncolour: red")
            .contains("colour")
    );
    assert_eq!(
        bad("kind: chroma\nurl: http://127.0.0.1:8000\ncollection: cust_1\ntenant: acme"),
        ""
    );
}

/// The same checks against a real Chroma.
#[cfg(feature = "it")]
#[test]
fn chroma_passes_the_writer_checks_against_a_real_server() {
    let base = std::env::var("VW_IT_CHROMA_URL")
        .expect("VW_IT_CHROMA_URL must point at a Chroma server (see docker-compose.yml)");
    let dir = std::env::temp_dir().join(format!("vw-ch-real-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let name = format!("vw_it_{}", std::process::id());
    let mut t = open(&base, &name, None, &dir);
    conformance(t.as_mut());
    let _ = ureq::delete(&format!(
        "{base}/api/v2/tenants/default_tenant/databases/default_database/collections/{name}"
    ))
    .call();
    let _ = std::fs::remove_dir_all(&dir);
}
