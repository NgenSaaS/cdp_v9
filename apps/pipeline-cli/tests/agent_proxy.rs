//! An agent in a client's network that reaches the platform only through its HTTP proxy
//! (E39-9). The platform is served over TLS; the proxy is a CONNECT proxy that asks for
//! credentials, so the agent's traffic is a tunnel the proxy cannot read; the agent takes and
//! runs its job through it, and with a wrong proxy password it reaches nothing.
#![cfg(feature = "it")]
use base64::Engine as _;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn serve(url: &str, schema: &str) -> (Child, String) {
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env_remove("CDP_CUSTOMER_ACCOUNTS")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(child.stderr.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let address = line
        .trim()
        .strip_prefix("listening on http://")
        .unwrap_or_else(|| panic!("{line}"))
        .to_owned();
    (child, address)
}

fn call(a: &str, method: &str, path: &str, body: Option<&str>) -> (u16, Value) {
    let r =
        ureq::request(method, &format!("http://{a}{path}")).set("Authorization", "Bearer t0ken");
    let result = match body {
        Some(b) => r.send_string(b),
        None => r.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{e}"),
    };
    let status = response.status();
    let text = response.into_string().unwrap_or_default();
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

/// Copies both ways between two plain sockets until either side closes.
fn pipe(a: TcpStream, b: TcpStream) {
    let (mut a2, mut b2) = (a.try_clone().unwrap(), b.try_clone().unwrap());
    let (mut a, mut b) = (a, b);
    let one = std::thread::spawn(move || {
        let _ = std::io::copy(&mut a, &mut b2);
        let _ = b2.shutdown(std::net::Shutdown::Both);
    });
    let _ = std::io::copy(&mut b, &mut a2);
    let _ = a2.shutdown(std::net::Shutdown::Both);
    let _ = one.join();
}

/// The platform's TLS front, as a load balancer would be: TLS outside, the API inside.
fn tls_front(identity: native_tls::Identity, inside: String) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let acceptor = Arc::new(native_tls::TlsAcceptor::new(identity).unwrap());
    std::thread::spawn(move || {
        for outside in listener.incoming().flatten() {
            let (acceptor, inside) = (acceptor.clone(), inside.clone());
            std::thread::spawn(move || {
                let raw = outside.try_clone().unwrap();
                let Ok(mut tls) = acceptor.accept(outside) else {
                    return;
                };
                let Ok(mut plain) = TcpStream::connect(&inside) else {
                    return;
                };
                // One thread both ways: short read timeouts on both sockets take turns.
                raw.set_read_timeout(Some(Duration::from_millis(5)))
                    .unwrap();
                plain
                    .set_read_timeout(Some(Duration::from_millis(5)))
                    .unwrap();
                let mut buf = vec![0u8; 64 * 1024];
                loop {
                    match tls.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            if plain.write_all(&buf[..n]).is_err() {
                                break;
                            }
                        }
                        Err(e)
                            if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                        Err(_) => break,
                    }
                    match plain.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            if tls.write_all(&buf[..n]).and_then(|()| tls.flush()).is_err() {
                                break;
                            }
                        }
                        Err(e)
                            if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                        Err(_) => break,
                    }
                }
                let _ = tls.shutdown();
            });
        }
    });
    port
}

/// A CONNECT proxy that asks for credentials and records what it was asked for.
fn proxy(credentials: String, seen: Arc<Mutex<Vec<String>>>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let expected = format!(
        "basic {}",
        base64::engine::general_purpose::STANDARD.encode(credentials)
    );
    std::thread::spawn(move || {
        for mut client in listener.incoming().flatten() {
            let (expected, seen) = (expected.clone(), seen.clone());
            std::thread::spawn(move || {
                let mut head = Vec::new();
                let mut byte = [0u8; 1];
                while !head.ends_with(b"\r\n\r\n") && head.len() < 16 * 1024 {
                    if client.read_exact(&mut byte).is_err() {
                        return;
                    }
                    head.push(byte[0]);
                }
                let head = String::from_utf8_lossy(&head).into_owned();
                let first = head.lines().next().unwrap_or_default().to_owned();
                let authorised = head.lines().any(|l| {
                    l.split_once(':').is_some_and(|(k, v)| {
                        k.eq_ignore_ascii_case("proxy-authorization")
                            && v.trim().eq_ignore_ascii_case(&expected)
                    })
                });
                let target = first
                    .strip_prefix("CONNECT ")
                    .and_then(|r| r.split_whitespace().next())
                    .map(str::to_owned);
                seen.lock().unwrap().push(format!(
                    "{first} {}",
                    if authorised { "authorised" } else { "refused" }
                ));
                let Some(target) = target.filter(|_| authorised) else {
                    let _ = client.write_all(
                        b"HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"corp\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                    return;
                };
                let port = target.rsplit_once(':').map_or("443", |(_, p)| p).to_owned();
                // This proxy reaches only this machine.
                let Ok(upstream) = TcpStream::connect(format!("127.0.0.1:{port}")) else {
                    let _ =
                        client.write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n");
                    return;
                };
                if client
                    .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                    .is_err()
                {
                    return;
                }
                pipe(client, upstream);
            });
        }
    });
    port
}

#[test]
#[allow(clippy::too_many_lines)] // one story: set up, refuse the wrong password, run through it
fn an_agent_behind_a_proxy_takes_and_runs_its_job() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        return;
    };
    let id = std::process::id();
    let schema = format!("cdp_it_agent_proxy_{id}");
    let dir = std::env::temp_dir().join(format!("cdp-agent-proxy-{id}"));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("in.csv"), "id,name\n1,Ada\n2,Bo\n").unwrap();

    // A certificate for localhost that only this test trusts.
    let made = Command::new("openssl")
        .current_dir(&dir)
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-keyout",
            "key.pem",
            "-out",
            "cert.pem",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost,IP:127.0.0.1",
        ])
        .output()
        .unwrap();
    assert!(
        made.status.success(),
        "{}",
        String::from_utf8_lossy(&made.stderr)
    );
    let identity = native_tls::Identity::from_pkcs8(
        &std::fs::read(dir.join("cert.pem")).unwrap(),
        &std::fs::read(dir.join("key.pem")).unwrap(),
    )
    .unwrap();

    let (mut server, a) = serve(&url, &schema);
    let tls_port = tls_front(identity, a.clone());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let user = format!("agent{id}");
    let password = format!("pw-{id}-x");
    let proxy_port = proxy(format!("{user}:{password}"), seen.clone());

    assert_eq!(
        call(
            &a,
            "POST",
            "/v1/accounts",
            Some(&json!({"id": "acme", "name": "acme"}).to_string())
        )
        .0,
        201
    );
    let document = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: copy }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  sink: {{ connector: csv, config: {{ path: '{}' }} }}\n",
        dir.join("in.csv").display(),
        dir.join("out-{run_id}.csv").display()
    );
    let (s, r) = call(&a, "POST", "/v1/pipelines?workspace=acme", Some(&document));
    assert!(s < 300, "{r}");
    let (s, created) = call(
        &a,
        "POST",
        "/v1/agents?workspace=acme",
        Some(&json!({ "name": "dc1" }).to_string()),
    );
    assert_eq!(s, 201, "{created}");
    std::fs::write(
        dir.join("agent.token"),
        format!("{}\n", created["token"].as_str().unwrap()),
    )
    .unwrap();
    assert_eq!(
        call(
            &a,
            "PUT",
            "/v1/pipelines/copy/runs-on?workspace=acme",
            Some(&json!({ "agent": "dc1" }).to_string())
        )
        .0,
        200
    );
    let (s, queued) = call(&a, "POST", "/v1/pipelines/copy/runs?workspace=acme", None);
    assert!(s < 300, "{queued}");

    let agent = |proxy_address: &str| {
        Command::new(CLI)
            .current_dir(&dir)
            .args([
                "agent",
                "--server",
                &format!("https://localhost:{tls_port}"),
                "--token-file",
                "agent.token",
                "--once",
            ])
            // The platform is on this machine here, which the usual HTTPS_PROXY never applies
            // to; CDP_PROXY, the platform's own setting, does.
            .env("CDP_PROXY", proxy_address)
            .env("SSL_CERT_FILE", dir.join("cert.pem"))
            .env("CDP_STATE_DIR", dir.join("state"))
            .env_remove("NO_PROXY")
            .env_remove("no_proxy")
            .output()
            .unwrap()
    };
    let says = |o: &std::process::Output| {
        format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        )
    };

    // A wrong proxy password: the proxy refuses the tunnel, the agent reaches nothing and the
    // job is still waiting. The password is not printed.
    let wrong = format!("http://{user}:not-{password}@127.0.0.1:{proxy_port}");
    let o = agent(&wrong);
    assert!(!o.status.success(), "{}", says(&o));
    assert!(!says(&o).contains(&password), "{}", says(&o));
    assert!(
        seen.lock().unwrap().iter().all(|l| l.ends_with("refused")),
        "{:?}",
        seen.lock().unwrap()
    );
    let (_, run) = call(
        &a,
        "GET",
        &format!("/v1/runs/{}?workspace=acme", queued["id"]),
        None,
    );
    assert_eq!(run["state"], "queued", "{run}");

    // The right one: the agent tunnels to the platform, takes the job, runs it and reports.
    let right = format!("http://{user}:{password}@127.0.0.1:{proxy_port}");
    let o = agent(&right);
    assert!(o.status.success(), "{}", says(&o));
    assert!(!says(&o).contains(&password), "{}", says(&o));
    let tunnels = seen.lock().unwrap().clone();
    assert!(
        tunnels
            .iter()
            .any(|l| l == &format!("CONNECT localhost:{tls_port} HTTP/1.1 authorised")),
        "the agent went through the proxy: {tunnels:?}"
    );
    let (_, run) = call(
        &a,
        "GET",
        &format!("/v1/runs/{}?workspace=acme", queued["id"]),
        None,
    );
    assert_eq!(run["state"], "succeeded", "{run}");
    assert_eq!(run["ran_on"], "agent:dc1", "{run}");
    assert_eq!(run["rows_written"], 2, "{run}");

    // NO_PROXY naming the platform skips the proxy: with a proxy that does not exist, the
    // agent still reaches the platform directly. So does HTTPS_PROXY for this machine.
    let before = seen.lock().unwrap().len();
    let o = Command::new(CLI)
        .current_dir(&dir)
        .args([
            "agent",
            "--server",
            &format!("https://localhost:{tls_port}"),
            "--token-file",
            "agent.token",
            "--once",
        ])
        .env("CDP_PROXY", "http://127.0.0.1:9")
        .env("NO_PROXY", "localhost")
        .env("SSL_CERT_FILE", dir.join("cert.pem"))
        .env("CDP_STATE_DIR", dir.join("state"))
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", says(&o));
    let o = Command::new(CLI)
        .current_dir(&dir)
        .args([
            "agent",
            "--server",
            &format!("https://localhost:{tls_port}"),
            "--token-file",
            "agent.token",
            "--once",
        ])
        .env("HTTPS_PROXY", "http://127.0.0.1:9")
        .env_remove("CDP_PROXY")
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .env("SSL_CERT_FILE", dir.join("cert.pem"))
        .env("CDP_STATE_DIR", dir.join("state"))
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", says(&o));
    assert_eq!(
        seen.lock().unwrap().len(),
        before,
        "no tunnel was asked for"
    );

    let _ = server.kill();
    let _ = server.wait();
    let _ = std::fs::remove_dir_all(&dir);
}
