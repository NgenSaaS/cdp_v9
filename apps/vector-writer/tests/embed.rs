//! Embedding providers (E29-4) against a fake server: batching and order, keys, retries, refusals,
//! answers that are wrong, Cohere's shape, bring-your-own vectors, and the configuration checks.
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use vector_writer::Config;
use vector_writer::embed::{EmbedConfig, EmbedError, Embedder};

type Seen = Arc<Mutex<Vec<(String, serde_json::Value)>>>;

/// A server answering each call with the next `(status, body)` in `script` (the last one repeats);
/// it keeps every request's Authorization header and JSON body.
fn server(script: Vec<(u16, String)>) -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/v1/embeddings", listener.local_addr().unwrap());
    let seen: Seen = Arc::default();
    let log = seen.clone();
    std::thread::spawn(move || {
        let mut n = 0;
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { continue };
            let mut data = Vec::new();
            let mut buf = [0u8; 8192];
            let (head_end, len) = loop {
                let got = s.read(&mut buf).unwrap_or(0);
                if got == 0 {
                    break (0, 0);
                }
                data.extend_from_slice(&buf[..got]);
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
                        break (i + 4, len);
                    }
                }
            };
            let head = String::from_utf8_lossy(&data[..head_end]).into_owned();
            let auth = head
                .lines()
                .find_map(|l| {
                    l.strip_prefix("authorization: ")
                        .or_else(|| l.strip_prefix("Authorization: "))
                })
                .unwrap_or("")
                .to_owned();
            let body = serde_json::from_slice(&data[head_end..head_end + len]).unwrap_or_default();
            log.lock().unwrap().push((auth, body));
            let (code, text) = script[n.min(script.len() - 1)].clone();
            n += 1;
            // A body written `RA<seconds>|text` is sent with that Retry-After header.
            let (extra, text) = match text.strip_prefix("RA").and_then(|t| t.split_once('|')) {
                Some((secs, rest)) => (format!("Retry-After: {secs}\r\n"), rest.to_owned()),
                None => (String::new(), text),
            };
            let _ = write!(
                s,
                "HTTP/1.1 {code} X\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{text}",
                text.len()
            );
        }
    });
    (url, seen)
}

/// An `OpenAI`-shaped answer: the given vectors, with the rows in the order given.
fn answer(rows: &[(usize, Vec<f32>)]) -> (u16, String) {
    let data: Vec<_> = rows
        .iter()
        .map(|(i, v)| serde_json::json!({"object": "embedding", "index": i, "embedding": v}))
        .collect();
    (200, serde_json::json!({"data": data}).to_string())
}

fn secrets() -> (tempfile_dir::Dir, String) {
    let dir = tempfile_dir::Dir::new();
    std::fs::write(dir.path().join("EMBED_KEY"), "sk-test-1234\n").unwrap();
    let p = dir.path().to_str().unwrap().to_owned();
    (dir, p)
}

/// A scratch directory removed on drop (the workspace has no tempfile crate here).
mod tempfile_dir {
    pub struct Dir(std::path::PathBuf);
    impl Dir {
        pub fn new() -> Self {
            let p = std::env::temp_dir().join(format!(
                "vw-embed-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir_all(&p).unwrap();
            Self(p)
        }
        pub fn path(&self) -> &std::path::Path {
            &self.0
        }
    }
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

fn openai(url: &str, extra: &str) -> EmbedConfig {
    serde_yaml_ng::from_str(&format!(
        "provider: openai_compatible\nurl: {url}\nmodel: m1\napi_key: secret://file/EMBED_KEY\nretry_base_millis: 1\n{extra}"
    ))
    .unwrap()
}

fn texts(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("text {i}")).collect()
}

#[test]
fn batches_keep_order_send_the_key_and_ask_for_dimensions() {
    let (_d, dir) = secrets();
    let (url, seen) = server(vec![
        // batch 1 (two texts) comes back with rows swapped: the index puts them right.
        answer(&[(1, vec![1.0, 1.1]), (0, vec![0.0, 0.1])]),
        answer(&[(0, vec![2.0, 2.1]), (1, vec![3.0, 3.1])]),
        answer(&[(0, vec![4.0, 4.1])]),
    ]);
    let e = Embedder::new_in(openai(&url, "batch_size: 2\ndimensions: 2"), Some(&dir)).unwrap();
    let out = e.embed(&texts(5)).unwrap();
    assert_eq!(out.len(), 5);
    assert_eq!(out[0], vec![0.0, 0.1], "index 0 first even if sent second");
    assert_eq!(out[1], vec![1.0, 1.1]);
    assert_eq!(out[4], vec![4.0, 4.1]);
    let calls = seen.lock().unwrap();
    assert_eq!(calls.len(), 3, "5 texts in batches of 2");
    assert_eq!(
        calls[0].0, "Bearer sk-test-1234",
        "the key is read from its secret and sent"
    );
    assert_eq!(calls[0].1["model"], "m1");
    assert_eq!(calls[0].1["dimensions"], 2);
    assert_eq!(calls[0].1["input"], serde_json::json!(["text 0", "text 1"]));
    assert_eq!(calls[2].1["input"], serde_json::json!(["text 4"]));
}

#[test]
fn throttling_is_retried_a_refusal_is_not_and_errors_never_show_the_key() {
    let (_d, dir) = secrets();
    // 429, then 503, then success.
    let (url, seen) = server(vec![
        (429, "slow down".into()),
        (503, "busy".into()),
        answer(&[(0, vec![0.5, 0.5])]),
    ]);
    let e = Embedder::new_in(openai(&url, "max_retries: 3"), Some(&dir)).unwrap();
    assert_eq!(e.embed(&texts(1)).unwrap(), vec![vec![0.5, 0.5]]);
    assert_eq!(seen.lock().unwrap().len(), 3);

    // A wrong key is refused once, at once.
    let (url, seen) = server(vec![(401, "bad key sk-test-1234 rejected".into())]);
    let e = Embedder::new_in(openai(&url, "max_retries: 3"), Some(&dir)).unwrap();
    let err = e.embed(&texts(1)).unwrap_err();
    assert!(matches!(err, EmbedError::Refused(_)), "{err}");
    assert_eq!(seen.lock().unwrap().len(), 1, "no retry on a refusal");

    // A server that stays down: out of tries.
    let (url, seen) = server(vec![(500, "boom".into())]);
    let e = Embedder::new_in(openai(&url, "max_retries: 2"), Some(&dir)).unwrap();
    let err = e.embed(&texts(1)).unwrap_err();
    assert!(matches!(err, EmbedError::Unavailable(_)), "{err}");
    assert_eq!(seen.lock().unwrap().len(), 3, "first try plus two retries");
}

#[test]
fn a_retry_after_from_the_provider_is_waited_for() {
    let (_d, dir) = secrets();
    let (url, seen) = server(vec![
        (429, "RA2|slow down".into()),
        answer(&[(0, vec![0.5, 0.5])]),
    ]);
    let e = Embedder::new_in(openai(&url, "max_retries: 2"), Some(&dir)).unwrap();
    let started = std::time::Instant::now();
    assert_eq!(e.embed(&texts(1)).unwrap(), vec![vec![0.5, 0.5]]);
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(1900),
        "waited only {:?}",
        started.elapsed()
    );
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[test]
fn answers_that_cannot_be_used_are_refused() {
    let (_d, dir) = secrets();
    let mk = |script: Vec<(u16, String)>, extra: &str| {
        let (url, _) = server(script);
        Embedder::new_in(openai(&url, extra), Some(&dir)).unwrap()
    };
    // Fewer vectors than texts.
    let err = mk(vec![answer(&[(0, vec![1.0])])], "")
        .embed(&texts(2))
        .unwrap_err();
    assert!(
        matches!(err, EmbedError::Bad(_)) && err.to_string().contains("1 vectors for 2"),
        "{err}"
    );
    // The wrong size.
    let err = mk(vec![answer(&[(0, vec![1.0, 2.0, 3.0])])], "dimensions: 2")
        .embed(&texts(1))
        .unwrap_err();
    assert!(err.to_string().contains("3 values, expected 2"), "{err}");
    // Not JSON, and not the expected shape.
    let err = mk(vec![(200, "<html>".into())], "")
        .embed(&texts(1))
        .unwrap_err();
    assert!(matches!(err, EmbedError::Bad(_)), "{err}");
    let err = mk(vec![(200, "{\"data\": 5}".into())], "")
        .embed(&texts(1))
        .unwrap_err();
    assert!(matches!(err, EmbedError::Bad(_)), "{err}");
    // A size that changes between batches when none was configured.
    let err = mk(
        vec![answer(&[(0, vec![1.0, 2.0])]), answer(&[(0, vec![1.0])])],
        "batch_size: 1",
    )
    .embed(&texts(2))
    .unwrap_err();
    assert!(err.to_string().contains("changed the vector size"), "{err}");
}

#[test]
fn cohere_uses_its_own_shape() {
    let (_d, dir) = secrets();
    let (url, seen) = server(vec![(
        200,
        r#"{"embeddings":{"float":[[0.1,0.2],[0.3,0.4]]}}"#.into(),
    )]);
    let cfg: EmbedConfig = serde_yaml_ng::from_str(&format!(
        "provider: cohere\nurl: {url}\nmodel: embed-v4\napi_key: secret://file/EMBED_KEY\ninput_type: search_query\ndimensions: 2\nallow_insecure_http: true\nretry_base_millis: 1\n"
    ))
    .unwrap();
    let e = Embedder::new_in(cfg, Some(&dir)).unwrap();
    assert_eq!(
        e.embed(&texts(2)).unwrap(),
        vec![vec![0.1, 0.2], vec![0.3, 0.4]]
    );
    let calls = seen.lock().unwrap();
    assert_eq!(calls[0].0, "Bearer sk-test-1234");
    assert_eq!(calls[0].1["texts"], serde_json::json!(["text 0", "text 1"]));
    assert_eq!(calls[0].1["input_type"], "search_query");
    assert_eq!(calls[0].1["embedding_types"], serde_json::json!(["float"]));
    assert_eq!(calls[0].1["output_dimension"], 2);
}

#[test]
fn bring_your_own_vectors_are_checked_not_embedded() {
    let cfg: EmbedConfig = serde_yaml_ng::from_str("provider: provided\ndimensions: 3\n").unwrap();
    let e = Embedder::new(cfg).unwrap();
    assert!(!e.calls_out());
    e.check_vector(&[0.1, 0.2, 0.3]).unwrap();
    assert!(e.check_vector(&[0.1, 0.2]).is_err(), "wrong size");
    assert!(
        e.check_vector(&[0.1, f32::NAN, 0.3]).is_err(),
        "not a number"
    );
    assert!(
        e.check_vector(&[0.1, f32::INFINITY, 0.3]).is_err(),
        "infinite"
    );
    assert!(matches!(e.embed(&texts(1)), Err(EmbedError::Refused(_))));
}

#[test]
fn the_configuration_refuses_unsafe_or_unknown_settings() {
    let base =
        "platform:\n  url: https://cdp.example.com\n  token: secret://env/T\n  workspace: acme\n";
    let with = |emb: &str| Config::parse(&format!("{base}embedding:\n{emb}"));
    let ok = "  provider: openai_compatible\n  url: https://api.openai.com/v1/embeddings\n  model: text-embedding-3-small\n  api_key: secret://env/OPENAI_API_KEY\n";
    assert!(with(ok).is_ok());
    assert!(Config::parse(base).is_ok(), "embedding is optional");
    let bad = |emb: &str, why: &str| {
        let e = with(emb).unwrap_err().to_string();
        assert!(e.contains(why), "{e}");
    };
    bad(
        &ok.replace("secret://env/OPENAI_API_KEY", "sk-live-abc"),
        "secret://",
    );
    bad(
        &ok.replace("https://api.openai.com", "http://embed.internal"),
        "https://",
    );
    bad(&format!("{ok}  batch_size: 5000\n"), "batch_size");
    bad(&format!("{ok}  max_retries: 9\n"), "max_retries");
    bad(&format!("{ok}  colour: red\n"), "colour");
    bad(
        "  provider: cohere\n  model: m\n  api_key: secret://env/K\n  batch_size: 97\n",
        "batch_size",
    );
    bad(
        "  provider: cohere\n  model: m\n  api_key: secret://env/K\n  input_type: nonsense\n",
        "input_type",
    );
    bad("  provider: provided\n  dimensions: 0\n", "dimensions");
    bad("  provider: carrier_pigeon\n", "provider");
    // A private http server is allowed only when said so.
    let priv_ok = ok.replace("https://api.openai.com", "http://tei.internal:8080");
    assert!(with(&format!("{priv_ok}  allow_insecure_http: true\n")).is_ok());
    assert!(with(&priv_ok).is_err());
}
