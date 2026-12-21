//! The `Elasticsearch` and `OpenSearch` writer (E29-12). Against a fake that follows each
//! product's documented API (every build), and against real servers when `VW_IT_ELASTICSEARCH_URL`
//! and `VW_IT_OPENSEARCH_URL` are set (CI starts them; feature `it`).
// A test fake: sizes and limits here are small, and the buffer holds one request.
#![allow(clippy::cast_possible_truncation, clippy::large_stack_arrays)]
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
    flavor_os: bool,
    dims: Option<usize>,
    docs: BTreeMap<String, Value>,
    auth_seen: Vec<String>,
}

fn serve(state: Arc<Mutex<Fake>>, want_auth: &'static str) -> String {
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
            let auth = head
                .lines()
                .find_map(|l| {
                    l.strip_prefix("authorization: ")
                        .or_else(|| l.strip_prefix("Authorization: "))
                })
                .unwrap_or("")
                .to_owned();
            let mut st = state.lock().unwrap();
            st.auth_seen.push(auth.clone());
            let (code, answer) = if auth == want_auth {
                route(
                    &mut st,
                    method,
                    path.split('?').next().unwrap_or(""),
                    &String::from_utf8_lossy(&body),
                )
            } else {
                (
                    401,
                    json!({"error": {"reason": "missing authentication credentials"}}),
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

fn b64(input: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for c in input.chunks(3) {
        let n = (u32::from(c[0]) << 16)
            | (u32::from(*c.get(1).unwrap_or(&0)) << 8)
            | u32::from(*c.get(2).unwrap_or(&0));
        for i in 0..4 {
            out.push(if i <= c.len() {
                char::from(T[((n >> (18 - 6 * i)) & 63) as usize])
            } else {
                '='
            });
        }
    }
    out
}

fn cosine(a: &[f64], b: &[f64]) -> f64 {
    let dot: f64 = a.iter().zip(b).map(|(x, y)| x * y).sum();
    dot / (a.iter().map(|x| x * x).sum::<f64>().sqrt()
        * b.iter().map(|x| x * x).sum::<f64>().sqrt())
}

#[allow(clippy::too_many_lines)] // one fake server, one arm per documented call
fn route(st: &mut Fake, method: &str, path: &str, body: &str) -> (u16, Value) {
    let p = path.trim_start_matches('/');
    if method == "POST" && p == "_bulk" {
        let lines: Vec<&str> = body.lines().collect();
        let (mut items, mut i, mut errors) = (Vec::new(), 0, false);
        while i < lines.len() {
            let action: Value = serde_json::from_str(lines[i]).unwrap();
            if let Some(a) = action.get("index") {
                let doc: Value = serde_json::from_str(lines[i + 1]).unwrap();
                assert!(
                    doc["cdp_id"].is_string()
                        && doc["cdp_hash"].is_string()
                        && doc["metadata"].is_object()
                );
                assert_eq!(Some(doc["embedding"].as_array().unwrap().len()), st.dims);
                st.docs.insert(a["_id"].as_str().unwrap().to_owned(), doc);
                items.push(json!({"index": {"status": 200}}));
                i += 2;
            } else {
                let id = action["delete"]["_id"].as_str().unwrap();
                let found = st.docs.remove(id).is_some();
                errors |= !found;
                items.push(json!({"delete": {"status": if found { 200 } else { 404 }}}));
                i += 1;
            }
        }
        return (200, json!({"errors": errors, "items": items}));
    }
    let (idx, tail) = p.split_once('/').unwrap_or((p, ""));
    match (method, tail) {
        ("GET", "_mapping") => match st.dims {
            None => (404, json!({"error": {"reason": "no such index"}})),
            Some(n) => {
                let f = if st.flavor_os {
                    json!({"dimension": n})
                } else {
                    json!({"dims": n})
                };
                (
                    200,
                    json!({idx: {"mappings": {"properties": {"embedding": f}}}}),
                )
            }
        },
        ("PUT", "") => {
            let req: Value = serde_json::from_str(body).unwrap();
            let e = &req["mappings"]["properties"]["embedding"];
            if st.flavor_os {
                assert_eq!(e["type"], "knn_vector");
                assert_eq!(e["method"]["engine"], "lucene");
                assert_eq!(e["method"]["space_type"], "cosinesimil");
                assert_eq!(req["settings"]["index"]["knn"], true);
                st.dims = e["dimension"].as_u64().map(|n| n as usize);
            } else {
                assert_eq!(e["type"], "dense_vector");
                assert_eq!(e["similarity"], "cosine");
                assert_eq!(e["index"], true);
                st.dims = e["dims"].as_u64().map(|n| n as usize);
            }
            assert_eq!(req["mappings"]["properties"]["cdp_id"]["type"], "keyword");
            (200, json!({"acknowledged": true}))
        }
        ("POST", "_search") => {
            let req: Value = serde_json::from_str(body).unwrap();
            let size = req["size"].as_u64().unwrap() as usize;
            if req.get("sort").is_some() {
                assert_eq!(req["sort"], json!([{"cdp_id": "asc"}]));
                let after = req["search_after"][0].as_str().unwrap_or("");
                let hits: Vec<Value> = st
                    .docs
                    .iter()
                    .filter(|(id, _)| after.is_empty() || id.as_str() > after)
                    .take(size)
                    .map(|(_, d)| json!({"_source": {"cdp_id": d["cdp_id"], "cdp_hash": d["cdp_hash"]}}))
                    .collect();
                return (200, json!({"hits": {"hits": hits}}));
            }
            let q: Vec<f64> = if st.flavor_os {
                req["query"]["knn"]["embedding"]["vector"]
                    .as_array()
                    .expect("opensearch knn query")
            } else {
                req["knn"]["query_vector"]
                    .as_array()
                    .expect("elasticsearch knn section")
            }
            .iter()
            .map(|x| x.as_f64().unwrap())
            .collect();
            let mut scored: Vec<(f64, &Value)> = st
                .docs
                .values()
                .map(|d| {
                    let v: Vec<f64> = d["embedding"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|x| x.as_f64().unwrap())
                        .collect();
                    (f64::midpoint(1.0, cosine(&v, &q)), d)
                })
                .collect();
            scored.sort_by(|a, b| b.0.total_cmp(&a.0));
            let hits: Vec<Value> = scored
                .iter()
                .take(size)
                .map(|(s, d)| json!({"_score": s, "_source": {"cdp_id": d["cdp_id"]}}))
                .collect();
            (200, json!({"hits": {"hits": hits}}))
        }
        other => (
            400,
            json!({"error": {"reason": format!("unexpected {other:?}")}}),
        ),
    }
}

fn open(
    base: &str,
    flavor: &str,
    index: &str,
    auth_yaml: &str,
    dir: &std::path::Path,
) -> Box<dyn vector_writer::target::Target> {
    let cfg: TargetConfig = serde_yaml_ng::from_str(&format!(
        "kind: elastic\nflavor: {flavor}\nurl: {base}\nindex: {index}\n{auth_yaml}"
    ))
    .unwrap();
    cfg.open(dir.to_str()).unwrap()
}

fn scratch(tag: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("vw-es-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&d).unwrap();
    d
}

#[test]
fn elasticsearch_passes_the_writer_checks_on_the_documented_wire_format() {
    let state = Arc::new(Mutex::new(Fake::default()));
    let base = serve(state.clone(), "ApiKey key-abc");
    let dir = scratch("es");
    std::fs::write(dir.join("ES_KEY"), "key-abc\n").unwrap();
    let mut t = open(
        &base,
        "elasticsearch",
        "customers",
        "api_key: secret://file/ES_KEY\n",
        &dir,
    );
    conformance(t.as_mut());
    assert!(
        state
            .lock()
            .unwrap()
            .auth_seen
            .iter()
            .all(|a| a == "ApiKey key-abc")
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn opensearch_passes_the_writer_checks_with_basic_authentication() {
    let state = Arc::new(Mutex::new(Fake {
        flavor_os: true,
        ..Fake::default()
    }));
    // The header the client must send for these test credentials, worked out here rather than
    // written down as a literal.
    let want: &'static str = Box::leak(format!("Basic {}", b64(b"admin:s3cret")).into_boxed_str());
    let base = serve(state.clone(), want);
    let dir = scratch("os");
    std::fs::write(dir.join("OS_PASS"), "s3cret").unwrap();
    let mut t = open(
        &base,
        "opensearch",
        "customers",
        "username: admin\npassword: secret://file/OS_PASS\n",
        &dir,
    );
    conformance(t.as_mut());
    // Wrong credentials are refused and are not repeated in the error.
    std::fs::write(dir.join("OS_PASS"), "wrong-pass").unwrap();
    let mut bad = open(
        &base,
        "opensearch",
        "customers",
        "username: admin\npassword: secret://file/OS_PASS\n",
        &dir,
    );
    let err = bad.ensure(4).unwrap_err().to_string();
    assert!(
        err.contains("401") && !err.contains("wrong-pass") && !err.contains("s3cret"),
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
    let base = "kind: elastic\nflavor: elasticsearch\nurl: https://es.example.com:9200\nindex: customers\n";
    assert_eq!(bad(base), "");
    assert!(
        bad(&base.replace("https://es.example.com", "http://es.internal")).contains("https://")
    );
    assert!(bad(&format!("{base}api_key: abc\n")).contains("secret://"));
    assert!(bad(&format!("{base}username: u\n")).contains("go together"));
    assert!(
        bad(&format!(
            "{base}api_key: secret://env/K\nusername: u\npassword: secret://env/P\n"
        ))
        .contains("not both")
    );
    assert!(bad(&base.replace("customers", "Customers")).contains("index"));
    assert!(bad(&base.replace("elasticsearch", "solr")).contains("solr"));
    assert!(bad(&format!("{base}colour: red\n")).contains("colour"));
}

/// The same checks against real servers.
#[cfg(feature = "it")]
fn real(flavor: &str, var: &str) {
    let base = std::env::var(var).unwrap_or_else(|_| {
        panic!("{var} must point at a {flavor} server (see docker-compose.yml)")
    });
    let dir = scratch(flavor);
    let name = format!("vw-it-{}", std::process::id());
    let mut t = open(&base, flavor, &name, "", &dir);
    conformance(t.as_mut());
    let _ = ureq::delete(&format!("{base}/{name}")).call();
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "it")]
#[test]
fn elasticsearch_passes_the_writer_checks_against_a_real_server() {
    real("elasticsearch", "VW_IT_ELASTICSEARCH_URL");
}

#[cfg(feature = "it")]
#[test]
fn opensearch_passes_the_writer_checks_against_a_real_server() {
    real("opensearch", "VW_IT_OPENSEARCH_URL");
}
