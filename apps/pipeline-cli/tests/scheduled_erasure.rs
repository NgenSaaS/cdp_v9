//! Scheduled erasure (E16-9): a request waits out its grace period, can be cancelled, and
//! when it falls due the scheduler erases the customer through the normal erasure path.
#![cfg(feature = "it")]
use chrono::{Duration, Utc};
use control::Control;
use serde_json::{Map, Value, json};

fn attrs(email: &str) -> Map<String, Value> {
    [("email".to_owned(), json!(email))].into_iter().collect()
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_queued_erasure_runs_when_due_and_not_before() {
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
    let schema = format!("cdp_it_sera_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let now = Utc::now();
    for (ws, id, email) in [
        ("acme", "1", "ada@example.test"),
        ("acme", "2", "bo@example.test"),
        ("acme", "3", "cy@example.test"),
        ("globex", "1", "dee@example.test"),
    ] {
        c.resolve_record(ws, "crm", id, &attrs(email)).unwrap();
    }

    // Careless requests queue nothing.
    let bad = |c: &mut Control, id: &str, confirm: &str, reason: &str, days: i64| {
        c.schedule_erasure("acme", id, confirm, "admin", reason, days, now)
            .unwrap_err()
    };
    assert_eq!(
        bad(&mut c, "crm:1", "crm:2", "long enough reason", 30).code,
        "PLAT-ERA-002"
    );
    assert_eq!(
        bad(&mut c, "crm:1", "crm:1", "short", 30).code,
        "PLAT-ERA-002"
    );
    assert_eq!(
        bad(&mut c, "crm:1", "crm:1", "long enough reason", 0).code,
        "PLAT-ERA-002"
    );
    assert_eq!(
        bad(&mut c, "crm:1", "crm:1", "long enough reason", 366).code,
        "PLAT-ERA-002"
    );
    assert_eq!(
        bad(&mut c, "nobody", "nobody", "long enough reason", 30).code,
        "PLAT-CTL-003"
    );
    assert_eq!(c.erasure_requests("acme", 50).unwrap().len(), 0);

    // Three requests in acme (one in globex): ada after 30 days, bo after 5, cy cancelled.
    let queue = |c: &mut Control, ws: &str, id: &str, days: i64| {
        c.schedule_erasure(ws, id, id, "admin", "retention: closed account", days, now)
            .unwrap()["request_id"]
            .as_i64()
            .unwrap()
    };
    let ada = queue(&mut c, "acme", "crm:1", 30);
    let bo = queue(&mut c, "acme", "crm:2", 5);
    let cy = queue(&mut c, "acme", "crm:3", 5);
    let dee = queue(&mut c, "globex", "crm:1", 5);
    let twice = c
        .schedule_erasure(
            "acme",
            "crm:1",
            "crm:1",
            "admin",
            "retention: closed account",
            10,
            now,
        )
        .unwrap_err();
    assert!(
        twice.message.contains("already queues"),
        "{}",
        twice.message
    );
    c.cancel_erasure_request("acme", cy, "admin", now).unwrap();
    assert_eq!(
        c.cancel_erasure_request("acme", cy, "admin", now)
            .unwrap_err()
            .code,
        "PLAT-ERA-002",
        "a cancelled request cannot be cancelled again"
    );
    assert_eq!(
        c.cancel_erasure_request("acme", 9999, "admin", now)
            .unwrap_err()
            .code,
        "PLAT-CTL-003"
    );
    // A workspace cannot see or cancel another's requests.
    assert_eq!(
        c.cancel_erasure_request("acme", dee, "admin", now)
            .unwrap_err()
            .code,
        "PLAT-CTL-003"
    );
    let listed = c.erasure_requests("acme", 50).unwrap();
    assert_eq!(listed.len(), 3, "{listed:?}");
    assert!(
        !serde_json::to_string(&listed).unwrap().contains("crm:"),
        "the id is never returned"
    );

    // Nothing is due yet.
    assert_eq!(
        c.run_due_erasures(now + Duration::days(1)).unwrap().len(),
        0
    );
    assert!(c.profile("acme", "crm:2").unwrap().is_some());

    // Six days on, bo and dee are due, in their own workspaces; ada (30 days) and cy (cancelled) stay.
    let ran = c.run_due_erasures(now + Duration::days(6)).unwrap();
    let mut ran: Vec<(String, i64, bool)> = ran
        .iter()
        .map(|r| (r.workspace.clone(), r.request, r.outcome.is_ok()))
        .collect();
    ran.sort();
    assert_eq!(
        ran,
        [("acme".into(), bo, true), ("globex".into(), dee, true)]
    );
    assert!(c.profile("acme", "crm:2").unwrap().is_none(), "bo is gone");
    assert!(
        c.profile("globex", "crm:1").unwrap().is_none(),
        "dee is gone"
    );
    assert!(c.profile("acme", "crm:1").unwrap().is_some(), "ada waits");
    assert!(
        c.profile("acme", "crm:3").unwrap().is_some(),
        "cy was cancelled"
    );
    // Running again does nothing more.
    assert_eq!(
        c.run_due_erasures(now + Duration::days(6)).unwrap().len(),
        0
    );

    let mut states: Vec<(i64, String, bool)> = c
        .erasure_requests("acme", 50)
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["id"].as_i64().unwrap(),
                r["state"].as_str().unwrap().to_owned(),
                r["erasure_id"].is_i64(),
            )
        })
        .collect();
    states.sort();
    assert_eq!(
        states,
        [
            (ada, "pending".into(), false),
            (bo, "done".into(), true),
            (cy, "cancelled".into(), false)
        ]
    );

    // The erasure is on the record under the scheduler's name, and the ids are gone from the request table.
    let log = c.erasures("acme", 10).unwrap();
    assert_eq!(log.len(), 1, "{log:?}");
    assert!(log[0]["actor"].as_str().unwrap().starts_with("scheduler:"));
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    let kept: i64 = raw
        .query_one(
            &format!("SELECT count(*) FROM {schema}.erasure_requests WHERE state <> 'pending' AND customer_id IS NOT NULL"),
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(kept, 0, "a finished request holds no customer id");

    // A customer erased by hand before the date: the request ends done, noting that.
    c.erase_customer(
        "acme",
        "crm:1",
        "crm:1",
        "admin",
        "asked by email, handled early",
    )
    .unwrap();
    let ran = c.run_due_erasures(now + Duration::days(31)).unwrap();
    assert_eq!(ran.len(), 1);
    let ada_row = c
        .erasure_requests("acme", 50)
        .unwrap()
        .into_iter()
        .find(|r| r["id"] == ada)
        .unwrap();
    assert_eq!(ada_row["state"], "done");
    assert_eq!(ada_row["note"], "the customer was already gone");

    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[test]
fn the_api_queues_lists_and_cancels_without_returning_the_id() {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_seraapi_{}", std::process::id());
    {
        let mut c = Control::connect(&url, &schema).unwrap();
        c.resolve_record("acme", "crm", "1", &attrs("ada@example.test"))
            .unwrap();
    }
    let mut child = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", &url)
        .env("CDP_CONTROL_SCHEMA", &schema)
        .env("CDP_API_TOKEN", "t0ken")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(child.stderr.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let a = line
        .trim()
        .strip_prefix("listening on http://")
        .unwrap_or_else(|| panic!("{line}"))
        .to_owned();
    let call = |method: &str, path: &str, body: Option<&str>| -> (u16, Value) {
        let r = ureq::request(method, &format!("http://{a}{path}"))
            .set("Authorization", "Bearer t0ken");
        let result = match body {
            Some(b) => r.send_string(b),
            None => r.call(),
        };
        let response = match result {
            Ok(r) | Err(ureq::Error::Status(_, r)) => r,
            Err(e) => panic!("{method} {path}: {e}"),
        };
        let status = response.status();
        let text = response.into_string().unwrap();
        (
            status,
            serde_json::from_str(&text).unwrap_or(Value::String(text)),
        )
    };
    let base = "/v1/customers/crm%3A1/erase/schedule?workspace=acme";
    let body = |days: i64| {
        json!({"confirm": "crm:1", "reason": "retention: closed account", "after_days": days})
            .to_string()
    };
    assert_eq!(call("POST", base, Some(&body(0))).0, 422);
    let (status, queued) = call("POST", base, Some(&body(30)));
    assert_eq!(status, 200, "{queued}");
    let request = queued["request_id"].as_i64().unwrap();
    assert_eq!(call("POST", base, Some(&body(30))).0, 422, "already queued");
    let (_, list) = call("GET", "/v1/erasure-requests?workspace=acme", None);
    assert_eq!(list["requests"][0]["state"], "pending", "{list}");
    assert!(!list.to_string().contains("crm:1"), "{list}");
    let cancel = format!("/v1/erasure-requests/{request}/cancel?workspace=acme");
    assert_eq!(call("POST", &cancel, None).0, 200);
    assert_eq!(call("POST", &cancel, None).0, 422);
    assert_eq!(
        call(
            "POST",
            "/v1/erasure-requests/9999/cancel?workspace=acme",
            None
        )
        .0,
        404
    );
    let _ = child.kill();
    let _ = child.wait();
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
