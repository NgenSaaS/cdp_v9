//! The service frame (E29-1): it starts with the platform down, says so, notices when the platform
//! comes back, sends its token only to the platform, and stops when asked.
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use vector_writer::{Config, resolve_secret_in, start_with_token};

fn config(platform: &str, extra: &str) -> String {
    format!(
        "platform:\n  url: {platform}\n  token: secret://env/PLATFORM_TOKEN\n  workspace: acme\nlisten: 127.0.0.1:0\npoll_seconds: 1\n{extra}"
    )
}

fn get(addr: std::net::SocketAddr, path: &str) -> (u16, String) {
    let mut s = std::net::TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write!(
        s,
        "GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).unwrap();
    let code = out.split_whitespace().nth(1).unwrap().parse().unwrap();
    let body = out.split("\r\n\r\n").nth(1).unwrap_or_default().to_owned();
    (code, body)
}

fn wait_for(what: &str, mut f: impl FnMut() -> bool) {
    let until = Instant::now() + Duration::from_secs(15);
    while Instant::now() < until {
        if f() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("timed out waiting for {what}");
}

/// A platform on `listener` that answers `/v1/me` with `status` and keeps the Authorization header.
fn platform(listener: TcpListener, status: Arc<Mutex<u16>>, auth: Arc<Mutex<Vec<String>>>) {
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut buf = [0u8; 4096];
            let n = stream.read(&mut buf).unwrap_or(0);
            let head = String::from_utf8_lossy(&buf[..n]).into_owned();
            for line in head.lines() {
                if line.to_ascii_lowercase().starts_with("authorization:") {
                    auth.lock()
                        .unwrap()
                        .push(line.split_once(':').unwrap().1.trim().to_owned());
                }
            }
            let code = *status.lock().unwrap();
            let _ = stream.write_all(
                format!("HTTP/1.1 {code} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            );
        }
    });
}

#[test]
fn the_configuration_is_checked_and_a_token_is_only_ever_a_reference() {
    assert!(Config::parse(&config("https://cdp.example.com", "")).is_ok());
    assert!(Config::parse(&config("http://127.0.0.1:8080", "")).is_ok());
    for (text, why) in [
        (
            config("http://cdp.example.com", ""),
            "plain http to another machine",
        ),
        (
            config("https://cdp.example.com", "poll_seconds: 0\n"),
            "poll_seconds",
        ),
        (
            config("https://cdp.example.com", "owner: me\n"),
            "an unknown setting",
        ),
        (
            config("https://cdp.example.com", "listen: nowhere\n"),
            "listen",
        ),
        (
            "platform:\n  url: https://x.test\n  token: abc123\n  workspace: acme\n".to_owned(),
            "an inline token",
        ),
        (
            "platform:\n  url: https://x.test\n  token: secret://env/T\n  workspace: Bad Name\n"
                .to_owned(),
            "workspace",
        ),
    ] {
        assert!(Config::parse(&text).is_err(), "{why}");
    }
    // The refusal never shows the token it was given.
    let e = Config::parse(
        "platform:\n  url: https://x.test\n  token: hunter2hunter2\n  workspace: acme\n",
    )
    .unwrap_err()
    .to_string();
    assert!(!e.contains("hunter2"), "{e}");

    let dir = std::env::temp_dir().join(format!("vw-secrets-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("tok"), "  s3cret-value\n").unwrap();
    let d = dir.to_str().unwrap();
    assert_eq!(
        resolve_secret_in("secret://file/tok", Some(d)).unwrap(),
        "s3cret-value"
    );
    assert!(resolve_secret_in("secret://file/missing", Some(d)).is_err());
    assert!(resolve_secret_in("secret://file/../etc/passwd", Some(d)).is_err());
    assert!(resolve_secret_in("secret://file/tok", None).is_err());
    assert!(resolve_secret_in("https://x", Some(d)).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn it_runs_with_the_platform_down_and_recovers_when_it_returns() {
    // Find a free port, leave it unused so the platform is "down", and bring it up later.
    let free = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = free.local_addr().unwrap().port();
    drop(free);
    let cfg = Config::parse(&config(&format!("http://127.0.0.1:{port}"), "")).unwrap();
    let handle = start_with_token(
        &cfg,
        "tok-abc-123".to_owned(),
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap();
    let addr = handle.addr;

    // Down: alive, not ready, and the metrics say so.
    assert_eq!(get(addr, "/healthz"), (200, "ok".to_owned()));
    wait_for("a failed poll", || {
        get(addr, "/metrics").1.contains("poll_failures_total 1")
            || !get(addr, "/metrics").1.contains("poll_failures_total 0")
    });
    assert_eq!(get(addr, "/readyz").0, 503);
    assert!(
        get(addr, "/metrics")
            .1
            .contains("vector_writer_platform_up 0")
    );

    // Up: the same process becomes ready with no restart, having sent its token to the platform.
    let status = Arc::new(Mutex::new(200u16));
    let auth = Arc::new(Mutex::new(Vec::new()));
    platform(
        TcpListener::bind(("127.0.0.1", port)).unwrap(),
        status.clone(),
        auth.clone(),
    );
    wait_for("readiness", || get(addr, "/readyz").0 == 200);
    assert!(
        get(addr, "/metrics")
            .1
            .contains("vector_writer_platform_up 1")
    );
    assert!(
        auth.lock()
            .unwrap()
            .iter()
            .all(|a| a == "Bearer tok-abc-123")
    );
    assert!(!auth.lock().unwrap().is_empty());

    // The token is not in anything the service shows.
    for path in ["/healthz", "/readyz", "/metrics"] {
        assert!(!get(addr, path).1.contains("tok-abc-123"), "{path}");
    }

    // A platform that refuses the token is not "up" either.
    *status.lock().unwrap() = 401;
    wait_for("not ready after a refusal", || {
        get(addr, "/readyz").0 == 503
    });

    // Stopping takes effect promptly.
    let started = Instant::now();
    handle.stop();
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(
        std::net::TcpStream::connect(addr).is_err(),
        "the port is closed after the stop"
    );
}
