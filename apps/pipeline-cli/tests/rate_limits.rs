//! Rate limits on the API (E37-6): each caller has its own budget of requests, and an address
//! that keeps failing to sign in gets 429 instead of filling the audit log; a good token from the
//! same address still works.
#![cfg(feature = "it")]
use serde_json::Value;
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn serve(url: &str, schema: &str, admin: &str, scraper: &str) -> (Child, String) {
    serve_with(url, schema, admin, scraper, &[])
}

fn serve_with(
    url: &str,
    schema: &str,
    admin: &str,
    scraper: &str,
    extra: &[(&str, &str)],
) -> (Child, String) {
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", admin)
        .env("CDP_METRICS_TOKEN", scraper)
        .env("CDP_API_RATE", "0.5")
        .env("CDP_API_BURST", "4")
        .env("CDP_API_AUTH_FAIL_RATE", "0.5")
        .env("CDP_API_AUTH_FAIL_BURST", "3")
        .env_remove("CDP_CUSTOMER_ACCOUNTS")
        .envs(extra.iter().copied())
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

/// Status, `Retry-After` and body.
fn get(a: &str, path: &str, token: &str) -> (u16, Option<String>, Value) {
    let response = match ureq::get(&format!("http://{a}{path}"))
        .set("Authorization", &format!("Bearer {token}"))
        .call()
    {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{e}"),
    };
    let status = response.status();
    let wait = response.header("Retry-After").map(str::to_owned);
    let text = response.into_string().unwrap_or_default();
    (
        status,
        wait,
        serde_json::from_str(&text).unwrap_or(Value::Null),
    )
}

#[test]
fn callers_are_held_to_their_rate_and_bad_tokens_do_not_flood() {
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
    let schema = format!("cdp_it_rate_{id}");
    // Made at run time, so no fixed credential-like value sits in the source.
    let (admin, scraper) = (format!("adm-{id}-x"), format!("scr-{id}-y"));
    let (mut server, a) = serve(&url, &schema, &admin, &scraper);

    // The burst is four requests; the fifth waits.
    for n in 0..4 {
        let (status, _, body) = get(&a, "/v1/me", &admin);
        assert_eq!(status, 200, "request {n}: {body}");
    }
    let (status, wait, body) = get(&a, "/v1/me", &admin);
    assert_eq!(status, 429, "{body}");
    assert_eq!(body["diagnostics"][0]["code"], "PLAT-API-429", "{body}");
    assert_eq!(
        wait.as_deref(),
        Some("2"),
        "half a request a second: two seconds"
    );
    // Another caller has its own budget.
    let (status, _, _) = get(&a, "/metrics", &scraper);
    assert_eq!(status, 200);

    // Bad tokens: three are refused and audited as 401; after that the address gets 429.
    for n in 0..3 {
        let (status, _, body) = get(&a, "/v1/runs", &format!("wrong-{n}"));
        assert_eq!(status, 401, "{body}");
    }
    let (status, wait, body) = get(&a, "/v1/runs", "wrong-again");
    assert_eq!(status, 429, "{body}");
    assert!(wait.is_some());
    // A good token from the same address is not shut out.
    let (status, _, _) = get(&a, "/metrics", &scraper);
    assert_eq!(status, 200, "a good token still works");

    // Only the three refusals that were answered 401 are in the audit log.
    std::thread::sleep(std::time::Duration::from_secs(3));
    let (status, _, audit) = get(&a, "/v1/audit?limit=100", &admin);
    assert_eq!(status, 200, "{audit}");
    let denied = audit.as_array().map_or(0, |entries| {
        entries
            .iter()
            .filter(|e| e["actor"] == "anonymous" && e["outcome"] == "denied")
            .count()
    });
    assert_eq!(denied, 3, "{audit}");

    let _ = server.kill();
    let _ = server.wait();
    let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

/// With `CDP_API_RATE_SCOPE=shared`, two API processes hold a caller to one budget (E37-8).
#[test]
fn replicas_share_a_callers_budget_when_asked() {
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
    let schema = format!("cdp_it_rate2_{id}");
    let (admin, scraper) = (format!("adm-{id}-s"), format!("scr-{id}-s"));
    let shared = [("CDP_API_RATE_SCOPE", "shared")];
    let (mut one, a) = serve_with(&url, &schema, &admin, &scraper, &shared);
    let (mut two, b) = serve_with(&url, &schema, &admin, &scraper, &shared);
    // A burst of four, spent across both replicas.
    for address in [&a, &b, &a, &b] {
        let (status, _, body) = get(address, "/v1/me", &admin);
        assert_eq!(status, 200, "{body}");
    }
    for address in [&a, &b] {
        let (status, wait, _) = get(address, "/v1/me", &admin);
        assert_eq!(status, 429, "the budget is shared");
        assert!(wait.is_some());
    }
    for child in [&mut one, &mut two] {
        let _ = child.kill();
        let _ = child.wait();
    }
    let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
