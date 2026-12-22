//! Retention policies (E30-5): a policy per data class, a dry run that counts, a run that removes
//! only what is older and only in its own workspace, and a report with no values.
#![cfg(feature = "it")]
use chrono::{Duration, Utc};
use control::Control;
use control::events::EventInput;
use serde_json::{Map, Value, json};

fn event(profile: &str, id: &str, days_ago: i64) -> EventInput {
    EventInput {
        id: Some(id.to_owned()),
        profile_id: profile.to_owned(),
        kind: "visit".to_owned(),
        ts: Some(Utc::now() - Duration::days(days_ago)),
        properties: json!({"page": format!("/{id}")}),
        source: Some("web".to_owned()),
    }
}

fn count(url: &str, schema: &str, ws: &str, table: &str) -> i64 {
    let (mut db, _) = connectors::pg::connect(url, &Value::Null).unwrap();
    db.batch_execute(&format!(
        "SELECT set_config('cdp.workspace', '{ws}', false)"
    ))
    .unwrap();
    db.query_one(
        &format!("SELECT count(*) FROM {schema}.{table} WHERE workspace = '{ws}'"),
        &[],
    )
    .unwrap()
    .get(0)
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_policy_removes_only_what_is_older_in_its_own_workspace_and_reports_counts() {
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
    let schema = format!("cdp_it_ret_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let now = Utc::now();
    let attrs: Map<String, Value> = [("email".to_owned(), json!("ada@example.test"))]
        .into_iter()
        .collect();
    for ws in ["acme", "globex"] {
        c.resolve_record(ws, "crm", "1", &attrs).unwrap();
        c.append_events(
            ws,
            &[
                event("crm:1", "old", 100),
                event("crm:1", "mid", 40),
                event("crm:1", "new", 1),
            ],
        )
        .unwrap();
    }
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    for ws in ["acme", "globex"] {
        raw.batch_execute(&format!(
            "SELECT set_config('cdp.workspace', '{ws}', false);
             INSERT INTO {schema}.customer_rejects (workspace, source, profile_id, reasons, row_data, at)
             VALUES ('{ws}', 'crm', 'x1', '[]', '{{}}', now() - interval '90 days'), ('{ws}', 'crm', 'x2', '[]', '{{}}', now());
             INSERT INTO {schema}.event_stream_rejects (workspace, stream, position, reason, at)
             VALUES ('{ws}', 's', '1', 'bad', now() - interval '90 days')"
        ))
        .unwrap();
    }

    // Careless policies are refused.
    let bad = |c: &mut Control, class: &str, days: i64| {
        c.set_retention("acme", class, days, "admin", now)
            .unwrap_err()
            .code
    };
    assert_eq!(bad(&mut c, "audit_log", 30), "PLAT-RET-001");
    assert_eq!(bad(&mut c, "events", 0), "PLAT-RET-001");
    assert_eq!(bad(&mut c, "events", 3651), "PLAT-RET-001");
    assert_eq!(
        c.clear_retention("acme", "events").unwrap_err().code,
        "PLAT-RET-001"
    );

    // With no policy a run removes nothing and records nothing.
    assert_eq!(
        c.run_retention("acme", false, "manual", "admin", now)
            .unwrap()
            .len(),
        0
    );

    c.set_retention("acme", "events", 60, "admin", now).unwrap();
    c.set_retention("acme", "failed_rows", 30, "admin", now)
        .unwrap();

    // A dry run counts and removes nothing.
    let dry = c
        .run_retention("acme", true, "manual", "admin", now)
        .unwrap();
    let removed = |report: &[Value], class: &str| {
        report.iter().find(|r| r["class"] == class).unwrap()["removed"]
            .as_i64()
            .unwrap()
    };
    assert_eq!(removed(&dry, "events"), 1);
    assert_eq!(removed(&dry, "failed_rows"), 2);
    assert_eq!(count(&url, &schema, "acme", "customer_events"), 3);

    // A real run removes the old events and failed rows of acme only.
    let run = c
        .run_retention("acme", false, "manual", "admin", now)
        .unwrap();
    assert_eq!(removed(&run, "events"), 1);
    assert_eq!(removed(&run, "failed_rows"), 2);
    assert_eq!(count(&url, &schema, "acme", "customer_events"), 2);
    assert_eq!(count(&url, &schema, "acme", "customer_rejects"), 1);
    assert_eq!(count(&url, &schema, "globex", "customer_events"), 3);
    assert_eq!(count(&url, &schema, "globex", "customer_rejects"), 2);

    // The report holds counts and cutoffs, not values, and a second run finds nothing more.
    let view = c.retention("acme", 50).unwrap();
    assert_eq!(view["classes"].as_array().unwrap().len(), 4);
    let events = view["classes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["class"] == "events")
        .unwrap();
    assert_eq!(events["days"], 60);
    assert_eq!(events["last_run"]["removed"], 1);
    assert!(!view.to_string().contains("ada@example.test"));
    let again = c
        .run_retention("acme", false, "manual", "admin", now)
        .unwrap();
    assert_eq!(removed(&again, "events"), 0);
    assert_eq!(
        c.retention("globex", 50).unwrap()["runs"]
            .as_array()
            .unwrap()
            .len(),
        0
    );

    // The scheduler runs a workspace's policy once a day: the first call removes, the next does not.
    c.set_retention("globex", "events", 60, "admin", now)
        .unwrap();
    let first = c.run_scheduled_retention(now).unwrap();
    assert!(
        first
            .iter()
            .any(|(w, r)| w == "globex" && matches!(r, Ok(1)))
    );
    assert_eq!(count(&url, &schema, "globex", "customer_events"), 2);
    let second = c.run_scheduled_retention(now + Duration::hours(1)).unwrap();
    assert_eq!(second.iter().filter(|(w, _)| w == "globex").count(), 0);
    let later = c
        .run_scheduled_retention(now + Duration::hours(25))
        .unwrap();
    assert_eq!(later.iter().filter(|(w, _)| w == "globex").count(), 1);

    // Clearing a policy keeps the class without limit again.
    c.clear_retention("acme", "events").unwrap();
    let last = c
        .run_retention("acme", false, "manual", "admin", now + Duration::days(900))
        .unwrap();
    assert_eq!(last.iter().filter(|r| r["class"] == "events").count(), 0);
    assert_eq!(count(&url, &schema, "acme", "customer_events"), 2);
}
