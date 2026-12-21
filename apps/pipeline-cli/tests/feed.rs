//! The change feed (E29-2): what a separate service reads to keep an outside copy up to date.
//! Consent is applied and personal values are masked before anything leaves; a customer who is
//! erased, merged away or withdrawn is not served, and the platform keeps no list of erased ids.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn serve(url: &str, schema: &str) -> (Child, String) {
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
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

/// Returns the status, the Retry-After header and the body.
fn call(
    address: &str,
    token: &str,
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> (u16, Option<String>, Value) {
    let request = ureq::request(method, &format!("http://{address}{path}"))
        .set("Authorization", &format!("Bearer {token}"));
    let result = match body {
        Some(b) => request.send_string(&b.to_string()),
        None => request.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{method} {path}: {e}"),
    };
    let status = response.status();
    let retry = response.header("retry-after").map(str::to_owned);
    let text = response.into_string().unwrap();
    (
        status,
        retry,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
    )
}

fn wait_past_the_hold_back() {
    // The feed holds back the last two seconds of changes.
    std::thread::sleep(std::time::Duration::from_millis(2300));
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn the_feed_serves_consented_changes_masked_and_lets_a_reader_find_who_is_gone() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_REQUIRE_ALL requires CDP_IT_PG_URL"
        );
        return;
    };
    let schema = format!("cdp_it_feed_{}", std::process::id());
    let (mut child, addr) = serve(&url, &schema);
    let admin = |m: &str, p: &str, b: Option<&Value>| call(&addr, "t0ken", m, p, b);
    let consent = |id: &str, status: &str| {
        admin(
            "PUT",
            &format!("/v1/customers/{id}/consent/embeddings"),
            Some(&json!({"status": status})),
        )
        .0
    };

    admin(
        "POST",
        "/v1/customers/batch",
        Some(&json!({"profiles": [
            {"id": "p1", "attributes": {"city": "Pune", "email": "ana.rao@example.com", "loyalty_tier": "gold"}},
            {"id": "p2", "attributes": {"city": "Oslo", "email": "bo.berg@example.com"}},
            {"id": "p3", "attributes": {"city": "Pune"}},
        ]})),
    );
    assert_eq!(consent("p1", "granted"), 200);
    assert_eq!(consent("p2", "granted"), 200);
    // p3 never agreed.
    wait_past_the_hold_back();

    // The first read: the two who agreed come as upserts, personal values masked, the third as a
    // remove with nothing about them.
    let (status, _, feed) = admin(
        "GET",
        "/v1/feed/profiles?purpose=embeddings&limit=100",
        None,
    );
    assert_eq!(status, 200, "{feed}");
    let events = feed["events"].as_array().unwrap();
    let of = |id: &str| events.iter().rev().find(|e| e["id"] == id).unwrap().clone();
    assert_eq!(of("p1")["type"], "upsert");
    assert_eq!(of("p1")["attributes"]["city"], "Pune");
    let shown_email = of("p1")["attributes"]["email"].as_str().unwrap().to_owned();
    assert!(
        shown_email.contains("***") && !shown_email.contains("ana.rao"),
        "{shown_email}"
    );
    assert_eq!(of("p3")["type"], "remove");
    assert!(
        of("p3").get("attributes").is_none(),
        "a remove carries nothing: {}",
        of("p3")
    );
    assert!(!feed.to_string().contains("ana.rao") && !feed.to_string().contains("bo.berg"));
    let mark = feed["next"].as_i64().unwrap();
    assert_eq!(feed["more"], false);

    // Nothing changed since: nothing is served.
    let (_, _, quiet) = admin(
        "GET",
        &format!("/v1/feed/profiles?purpose=embeddings&after={mark}"),
        None,
    );
    assert_eq!(quiet["events"], json!([]), "{quiet}");

    // A field list keeps only those attributes.
    let (_, _, narrow) = admin(
        "GET",
        "/v1/feed/profiles?purpose=embeddings&fields=city",
        None,
    );
    let p1 = narrow["events"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["id"] == "p1")
        .unwrap()
        .clone();
    assert_eq!(p1["attributes"], json!({"city": "Pune"}), "{p1}");

    // An update, a consent withdrawn and a consent granted each move the profile past the mark.
    admin(
        "POST",
        "/v1/customers/batch",
        Some(&json!({"profiles": [{"id": "p1", "attributes": {"city": "Goa"}}]})),
    );
    assert_eq!(consent("p2", "withdrawn"), 200);
    assert_eq!(consent("p3", "granted"), 200);
    wait_past_the_hold_back();
    let (_, _, changed) = admin(
        "GET",
        &format!("/v1/feed/profiles?purpose=embeddings&after={mark}"),
        None,
    );
    let events = changed["events"].as_array().unwrap();
    let latest = |id: &str| events.iter().rev().find(|e| e["id"] == id).unwrap().clone();
    assert_eq!(latest("p1")["type"], "upsert");
    assert_eq!(latest("p1")["attributes"]["city"], "Goa");
    assert_eq!(
        latest("p2")["type"],
        "remove",
        "a withdrawal is told to the reader: {changed}"
    );
    assert_eq!(
        latest("p3")["type"],
        "upsert",
        "a new agreement brings the profile in: {changed}"
    );
    // Pages come in order, a page at a time, with where to continue.
    let (_, _, page) = admin(
        "GET",
        &format!("/v1/feed/profiles?purpose=embeddings&after={mark}&limit=1"),
        None,
    );
    assert_eq!(page["events"].as_array().unwrap().len(), 1);
    assert_eq!(page["more"], true);

    // The id list is who is eligible now, in order, and it pages.
    let (_, _, ids) = admin("GET", "/v1/feed/ids?purpose=embeddings", None);
    assert_eq!(ids["ids"], json!(["p1", "p3"]), "{ids}");
    let (_, _, first) = admin("GET", "/v1/feed/ids?purpose=embeddings&limit=1", None);
    assert_eq!(
        (first["ids"].clone(), first["next"].clone()),
        (json!(["p1"]), json!("p1"))
    );
    let (_, _, rest) = admin(
        "GET",
        "/v1/feed/ids?purpose=embeddings&limit=1&after=p1",
        None,
    );
    assert_eq!(rest["ids"], json!(["p3"]));

    // An erased customer is gone from the id list and from the feed, and nothing remembers the id.
    let (status, _, _) = admin(
        "POST",
        "/v1/customers/p3/erase",
        Some(&json!({"confirm": "p3", "reason": "data subject request 77"})),
    );
    assert_eq!(status, 200);
    wait_past_the_hold_back();
    let (_, _, ids) = admin("GET", "/v1/feed/ids?purpose=embeddings", None);
    assert_eq!(ids["ids"], json!(["p1"]), "{ids}");
    let (_, _, all) = admin("GET", "/v1/feed/profiles?purpose=embeddings", None);
    assert!(
        !all["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["id"] == "p3"),
        "{all}"
    );
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.execute("SELECT set_config('cdp.workspace', 'default', false)", &[])
        .unwrap();
    let kept: i64 = db
        .query_one(
            &format!(
                "SELECT count(*) FROM {schema}.customer_profiles WHERE profile_id IN ('p1', 'p3')"
            ),
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(kept, 1, "p1 is there and the erased p3 row is gone");

    // Bad requests are refused, and another workspace sees none of this.
    assert_eq!(
        admin("GET", "/v1/feed/profiles", None).0,
        422,
        "a purpose is required"
    );
    assert_eq!(
        admin("GET", "/v1/feed/profiles?purpose=Bad%20Purpose", None).0,
        422
    );
    assert_eq!(
        admin("GET", "/v1/feed/profiles?purpose=embeddings&after=x", None).0,
        422
    );
    assert_eq!(
        admin(
            "GET",
            "/v1/feed/profiles?purpose=embeddings&fields=a;b",
            None
        )
        .0,
        422
    );
    let (_, _, other) = admin(
        "GET",
        "/v1/feed/profiles?purpose=embeddings&workspace=other",
        None,
    );
    assert_eq!(other["events"], json!([]), "{other}");

    let _ = child.kill();
    let _ = child.wait();
    db.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
