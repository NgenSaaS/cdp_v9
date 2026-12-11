//! REST API source (E5-9): paging, API-key auth, a throttled call, and an
//! incremental resume, against a small local server.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};

/// Seven records, one per day; the feed has three per page.
fn record(id: u32) -> String {
    format!("{{\"id\":{id},\"name\":\"item{id}\",\"updated_at\":\"2026-01-{id:02}T00:00:00Z\"}}")
}

/// Serves `/orders` until the process ends. Returns the port and the request
/// lines it saw (`path?query`, then the headers' API key verdict).
fn serve() -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    std::thread::spawn(move || {
        let mut throttled = false;
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                continue;
            }
            let target = line.split_whitespace().nth(1).unwrap_or("/").to_owned();
            let mut key_ok = false;
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).unwrap_or(0) == 0 || header.trim().is_empty() {
                    break;
                }
                key_ok |= header.to_ascii_lowercase().starts_with("x-api-key:")
                    && header.trim().ends_with("k-123");
            }
            let (status, extra, body) = if !key_ok {
                ("401 Unauthorized", "", String::new())
            } else if !throttled {
                throttled = true;
                ("429 Too Many Requests", "Retry-After: 0\r\n", String::new())
            } else {
                log.lock().unwrap().push(target.clone());
                ("200 OK", "", page(&target))
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {status}\r\n{extra}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (port, seen)
}

fn query(target: &str, name: &str) -> Option<String> {
    target
        .split_once('?')?
        .1
        .split('&')
        .find_map(|pair| pair.strip_prefix(&format!("{name}=")).map(str::to_owned))
}

fn page(target: &str) -> String {
    let since = query(target, "updated_since")
        .unwrap_or_default()
        .replace("%3A", ":");
    let page: u32 = query(target, "page")
        .and_then(|p| p.parse().ok())
        .unwrap_or(1);
    let all: Vec<u32> = (1..=7)
        .filter(|id| {
            record(*id).contains("updated_at") && format!("2026-01-{id:02}T00:00:00Z") > since
        })
        .collect();
    let items: Vec<String> = all
        .iter()
        .skip(((page - 1) * 3) as usize)
        .take(3)
        .map(|id| record(*id))
        .collect();
    format!("{{\"data\":{{\"items\":[{}]}}}}", items.join(","))
}

fn pipeline(dir: &Path, port: u16, key: &str) -> String {
    format!(
        "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: orders-feed }}
spec:
  lifecycle: scheduled
  schedule: {{ cron: '*/15 * * * *' }}
  state: {{ checkpoint: true }}
  source:
    connector: api
    config:
      url: http://127.0.0.1:{port}/orders
      auth: {{ type: api_key, name: X-API-Key, value: '{key}' }}
      records: data.items
      pagination: {{ type: page, param: page, size_param: size, size: 3 }}
      incremental: {{ column: updated_at, param: updated_since }}
      retry: {{ attempts: 2, max_wait_seconds: 1 }}
  sink: {{ connector: parquet, config: {{ path: '{dir}/orders-{{run_id}}.parquet' }} }}
",
        dir = dir.display()
    )
}

fn cli(dir: &Path, args: &[&str]) -> (i32, serde_json::Value) {
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(args)
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .env("CDP_ALLOW_INLINE_SECRETS", "1")
        .output()
        .unwrap();
    let json = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| {
        serde_json::Value::String(String::from_utf8_lossy(&output.stdout).into_owned())
    });
    (output.status.code().unwrap_or(-1), json)
}

#[test]
fn an_api_feed_pages_authenticates_and_resumes() {
    let dir = std::env::temp_dir().join(format!("cdp-api-src-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (port, seen) = serve();
    let file = dir.join("orders.yaml");

    // A wrong key is refused (exit 3) without echoing it.
    std::fs::write(&file, pipeline(&dir, port, "wrong")).unwrap();
    let (code, refused) = cli(&dir, &["run", "--json", file.to_str().unwrap()]);
    assert_ne!(code, 0, "{refused}");
    assert!(refused.to_string().contains("PLAT-API-004"), "{refused}");
    assert!(!refused.to_string().contains("wrong"), "{refused}");

    // First run: a throttled call is retried, then pages of 3, 3 and 1 end the feed (a short page is the last).
    std::fs::write(&file, pipeline(&dir, port, "k-123")).unwrap();
    let (code, first) = cli(&dir, &["run", "--json", file.to_str().unwrap()]);
    assert_eq!(code, 0, "{first}");
    assert_eq!(first["rows_written"], 7, "{first}");
    let pages = seen.lock().unwrap().len();
    assert_eq!(pages, 3, "{:?}", seen.lock().unwrap());

    // Second run asks only for what is newer than the cursor: nothing.
    let (code, second) = cli(&dir, &["run", "--json", file.to_str().unwrap()]);
    assert_eq!(code, 0, "{second}");
    assert_eq!(second["rows_written"], 0, "{second}");
    let log = seen.lock().unwrap().clone();
    assert!(
        log[3].contains("updated_since=2026-01-07T00%3A00%3A00Z")
            || log[3].contains("updated_since=2026-01-07T00:00:00Z"),
        "{log:?}"
    );
}
