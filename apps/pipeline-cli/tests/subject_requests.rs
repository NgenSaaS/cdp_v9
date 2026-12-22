//! Data subject requests (E30-1 to E30-3): intake, approval by a second person, an access file
//! with a checksum, an erasure queued through the existing path, and deadlines.
#![cfg(feature = "it")]
use chrono::{Duration, Utc};
use control::Control;
use serde_json::{Map, Value, json};

fn attrs(email: &str) -> Map<String, Value> {
    [("email".to_owned(), json!(email))].into_iter().collect()
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn requests_are_approved_answered_with_evidence_and_tracked_by_deadline() {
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
    let schema = format!("cdp_it_subj_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let now = Utc::now();
    for (ws, id, email) in [
        ("acme", "1", "ada@example.test"),
        ("acme", "2", "bo@example.test"),
        ("globex", "1", "dee@example.test"),
    ] {
        c.resolve_record(ws, "crm", id, &attrs(email)).unwrap();
    }

    // Careless requests are refused.
    let new = |c: &mut Control, ws: &str, kind: &str, id: &str, reason: &str, days: Option<i64>| {
        c.create_subject_request(ws, kind, id, "clerk", reason, days, now)
    };
    let why = "email from the customer";
    assert_eq!(
        new(&mut c, "acme", "export", "crm:1", why, None)
            .unwrap_err()
            .code,
        "PLAT-SUBJ-001"
    );
    assert_eq!(
        new(&mut c, "acme", "access", "crm:1", "short", None)
            .unwrap_err()
            .code,
        "PLAT-SUBJ-001"
    );
    assert_eq!(
        new(&mut c, "acme", "access", "crm:1", why, Some(0))
            .unwrap_err()
            .code,
        "PLAT-SUBJ-001"
    );
    assert_eq!(
        new(&mut c, "acme", "access", "crm:1", why, Some(91))
            .unwrap_err()
            .code,
        "PLAT-SUBJ-001"
    );
    assert_eq!(
        new(&mut c, "acme", "access", "nobody", why, None)
            .unwrap_err()
            .code,
        "PLAT-CTL-003"
    );

    // An access request: due in 30 days by default, one open request per person and kind.
    let a = new(&mut c, "acme", "access", "crm:1", why, None).unwrap();
    let a_id = a["id"].as_i64().unwrap();
    assert_eq!(
        new(&mut c, "acme", "access", "crm:1", why, None)
            .unwrap_err()
            .code,
        "PLAT-SUBJ-001"
    );
    let listed = c.subject_requests("acme", 50, now).unwrap();
    assert_eq!(listed["open"], 1);
    assert_eq!(listed["overdue"], 0);
    assert_eq!(
        listed["requests"][0]["days_left"],
        29.max(listed["requests"][0]["days_left"].as_i64().unwrap())
    );
    assert!(
        !listed.to_string().contains("crm:1"),
        "the customer id must not be listed"
    );
    // Other workspaces see nothing.
    assert_eq!(c.subject_requests("globex", 50, now).unwrap()["open"], 0);

    // No file before approval; the requester cannot approve where a second person is needed.
    assert_eq!(
        c.subject_access_file("acme", a_id, "dpo", now)
            .unwrap_err()
            .code,
        "PLAT-SUBJ-001"
    );
    let own = c
        .decide_subject_request("acme", a_id, true, "clerk", None, true, now)
        .unwrap_err();
    assert_eq!(own.code, "PLAT-SUBJ-001");
    c.decide_subject_request(
        "acme",
        a_id,
        true,
        "dpo",
        Some("identity checked"),
        true,
        now,
    )
    .unwrap();
    assert_eq!(
        c.decide_subject_request("acme", a_id, true, "dpo", None, true, now)
            .unwrap_err()
            .code,
        "PLAT-SUBJ-001"
    );

    // The access file holds what is held about the person, and only its checksum is kept.
    let out = c.subject_access_file("acme", a_id, "dpo", now).unwrap();
    let file = &out["file"];
    assert_eq!(file["profile"]["attributes"]["email"], "ada@example.test");
    assert_eq!(file["source_records"][0]["source"], "crm");
    assert!(file["events"]["items"].is_array());
    assert!(!file.to_string().contains("bo@example.test"));
    let checksum = out["checksum"].as_str().unwrap().to_owned();
    assert_eq!(checksum.len(), 64);
    let done = &c.subject_requests("acme", 50, now).unwrap()["requests"][0];
    assert_eq!(done["state"], "done");
    assert_eq!(done["evidence_checksum"], checksum.as_str());
    assert!(!done.to_string().contains("ada@example.test"));
    assert_eq!(
        c.subject_access_file("acme", a_id, "dpo", now)
            .unwrap_err()
            .code,
        "PLAT-SUBJ-001"
    );

    // A rejected request is closed and holds no id; the person may ask again.
    let r = new(&mut c, "acme", "access", "crm:1", why, None).unwrap()["id"]
        .as_i64()
        .unwrap();
    c.decide_subject_request("acme", r, false, "dpo", Some("not verified"), true, now)
        .unwrap();
    assert_eq!(
        c.subject_access_file("acme", r, "dpo", now)
            .unwrap_err()
            .code,
        "PLAT-SUBJ-001"
    );

    // An approved erasure queues the scheduled erasure; cancelling the request cancels it.
    let e = new(&mut c, "acme", "erasure", "crm:2", why, Some(10)).unwrap()["id"]
        .as_i64()
        .unwrap();
    let ok = c
        .decide_subject_request("acme", e, true, "dpo", None, true, now)
        .unwrap();
    let queued = ok["erasure_request_id"].as_i64().unwrap();
    let row = &c.subject_requests("acme", 50, now).unwrap()["requests"][0];
    assert_eq!(row["state"], "approved");
    assert_eq!(row["erasure_state"], "pending");
    c.cancel_subject_request("acme", e, "dpo", now).unwrap();
    let after = c.erasure_requests("acme", 50).unwrap();
    assert_eq!(
        after.iter().find(|r| r["id"] == queued).unwrap()["state"],
        "cancelled"
    );
    assert_eq!(
        c.cancel_subject_request("acme", e, "dpo", now)
            .unwrap_err()
            .code,
        "PLAT-SUBJ-001"
    );

    // An approved erasure that is left to run erases the customer.
    let e2 = new(&mut c, "acme", "erasure", "crm:2", why, None).unwrap()["id"]
        .as_i64()
        .unwrap();
    c.decide_subject_request("acme", e2, true, "dpo", None, false, now)
        .unwrap();
    let ran = c.run_due_erasures(now + Duration::days(2)).unwrap();
    assert_eq!(ran.len(), 1);
    assert!(c.profile("acme", "crm:2").unwrap().is_none());
    assert_eq!(
        c.profile("globex", "crm:1").unwrap().map(|p| p.id),
        Some("crm:1".to_owned())
    );

    // A request left open past its due date is flagged without opening it.
    let late = new(&mut c, "acme", "access", "crm:1", why, Some(5)).unwrap()["id"]
        .as_i64()
        .unwrap();
    let list = c
        .subject_requests("acme", 50, now + Duration::days(8))
        .unwrap();
    assert_eq!(list["overdue"], 1);
    let row = list["requests"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == late)
        .unwrap();
    assert_eq!(row["overdue"], true);
    assert_eq!(row["days_left"], -3);
}
