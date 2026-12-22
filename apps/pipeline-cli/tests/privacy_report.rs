//! The privacy report (E30-7): counts by purpose and channel, withdrawals in the period,
//! requests by state with the overdue count, and nothing that names a customer.
#![cfg(feature = "it")]
use chrono::{Duration, Utc};
use control::Control;
use serde_json::{Map, Value, json};

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn the_report_counts_consent_withdrawals_and_requests_without_naming_anyone() {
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
    let schema = format!("cdp_it_priv_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let now = Utc::now();
    let attrs = |email: &str| -> Map<String, Value> {
        [("email".to_owned(), json!(email))].into_iter().collect()
    };
    for (ws, id, email) in [
        ("acme", "p1", "ada@example.test"),
        ("acme", "p2", "bo@example.test"),
        ("acme", "p3", "cy@example.test"),
        ("globex", "p1", "ada@example.test"),
    ] {
        c.put_profile(ws, id, &attrs(email)).unwrap();
    }
    for (who, purpose, status) in [
        ("p1", "marketing", "granted"),
        ("p1", "marketing:email", "granted"),
        ("p2", "marketing:email", "granted"),
        ("p3", "marketing:email", "granted"),
        ("p3", "marketing:email", "withdrawn"),
        ("p2", "analytics", "granted"),
    ] {
        c.set_consent("acme", who, purpose, status, "ana", None)
            .unwrap();
    }
    c.set_consent("globex", "p1", "marketing", "granted", "ana", None)
        .unwrap();

    let a = c
        .create_subject_request(
            "acme",
            "access",
            "p1",
            "clerk",
            "email from the customer",
            Some(5),
            now,
        )
        .unwrap();
    c.create_subject_request(
        "acme",
        "erasure",
        "p2",
        "clerk",
        "email from the customer",
        None,
        now,
    )
    .unwrap();
    c.decide_subject_request(
        "acme",
        a["id"].as_i64().unwrap(),
        true,
        "dpo",
        None,
        false,
        now,
    )
    .unwrap();

    let later = now + Duration::days(8);
    let r = c.privacy_report("acme", 30, later).unwrap();
    let find = |purpose: &str| {
        r["consent"]
            .as_array()
            .unwrap()
            .iter()
            .find(|x| x["purpose"] == purpose)
            .unwrap()
            .clone()
    };
    assert_eq!(
        (
            find("marketing:email")["granted"].as_i64(),
            find("marketing:email")["withdrawn"].as_i64()
        ),
        (Some(2), Some(1))
    );
    assert_eq!(find("marketing:email")["channel"], "email");
    assert_eq!(find("marketing:email")["base"], "marketing");
    assert_eq!(find("marketing")["channel"], Value::Null);
    assert_eq!(find("analytics")["granted"], 1);
    assert_eq!(r["withdrawals"][0]["purpose"], "marketing:email");
    assert_eq!(r["withdrawals"][0]["withdrawals"], 1);
    assert_eq!(
        r["requests"]["overdue"], 1,
        "the access request is 3 days late, the erasure is not"
    );
    let states: Vec<String> = r["requests"]["by_state"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| {
            format!(
                "{}:{}:{}",
                x["kind"].as_str().unwrap(),
                x["state"].as_str().unwrap(),
                x["count"]
            )
        })
        .collect();
    assert_eq!(states, ["access:approved:1", "erasure:pending:1"]);
    assert_eq!(r["erasures"], 0);
    assert_eq!(r["retention"]["classes"].as_array().unwrap().len(), 4);
    let text = r.to_string();
    assert!(
        !text.contains("p1") && !text.contains("ada@example.test"),
        "no customer in the report: {text}"
    );

    // A short period leaves out old withdrawals; other workspaces are separate; Overview counts.
    let short = c
        .privacy_report("acme", 1, now + Duration::days(2))
        .unwrap();
    assert_eq!(short["withdrawals"].as_array().unwrap().len(), 0);
    assert_eq!(
        c.privacy_report("globex", 30, later).unwrap()["requests"]["by_state"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(c.open_requests("acme", later).unwrap(), (2, 1));
    assert_eq!(c.open_requests("globex", later).unwrap(), (0, 0));
}
