//! Scheduled refresh of segments and audiences against `PostgreSQL`: a due
//! schedule evaluates the segment or syncs the audience once, records the
//! result, fails visibly, is refused when it is too frequent, and one
//! workspace never sees another's schedules.
#![cfg(feature = "it")]
use chrono::{Duration, DurationRound, Utc};
use control::Control;
use serde_json::{Map, Value, json};

fn put(c: &mut Control, ws: &str, id: &str, city: &str) {
    let map: Map<String, Value> = json!({"city": city}).as_object().unwrap().clone();
    c.put_profile(ws, id, &map)
        .unwrap_or_else(|e| panic!("{e:?}"));
}

fn schedule(c: &mut Control, ws: &str, kind: &str, name: &str) -> Value {
    c.refresh_schedules(ws)
        .unwrap()
        .into_iter()
        .find(|s| s["kind"] == kind && s["name"] == name)
        .unwrap_or_else(|| panic!("no schedule {kind}/{name}"))
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn due_schedules_refresh_segments_and_audiences_once() {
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
    let schema = format!("cdp_it_refresh_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for id in ["a", "b", "c"] {
        put(&mut c, "acme", id, "Pune");
    }
    put(&mut c, "acme", "d", "Oslo");
    c.put_segment(
        "acme",
        "pune",
        "ana",
        None,
        &json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}}),
    )
    .unwrap();
    c.put_segment("acme", "draft", "ana", None, &json!({}))
        .unwrap();
    c.publish_segment("acme", "pune", "ana", None).unwrap();
    c.put_audience(
        "acme",
        "mail",
        "ana",
        None,
        "pune",
        "marketing_email",
        &json!({"kind": "pull"}),
    )
    .unwrap();

    // Refusals: bad cron, unknown time zone, too frequent, unknown kind, unknown segment.
    let put_sched = |c: &mut Control, kind: &str, name: &str, cron: &str, tz: &str| {
        c.put_refresh_schedule("acme", kind, name, cron, tz, true)
    };
    assert!(put_sched(&mut c, "segment", "pune", "not a cron", "UTC").is_err());
    assert!(put_sched(&mut c, "segment", "pune", "0 * * * *", "Mars/Base").is_err());
    let e = put_sched(&mut c, "segment", "pune", "* * * * *", "UTC").unwrap_err();
    assert_eq!(e.code, "PLAT-SCH-001", "{e:?}");
    assert!(put_sched(&mut c, "report", "pune", "0 * * * *", "UTC").is_err());
    let e = put_sched(&mut c, "segment", "nope", "0 * * * *", "UTC").unwrap_err();
    assert_eq!(e.code, "PLAT-CTL-003");

    // Schedule three: a good segment, a draft (cannot be evaluated), an audience.
    for (kind, name) in [
        ("segment", "pune"),
        ("segment", "draft"),
        ("audience", "mail"),
    ] {
        let s = put_sched(&mut c, kind, name, "0 * * * *", "Asia/Kolkata").unwrap();
        assert_eq!(s["enabled"], true, "{s}");
        assert!(s["last_run_at"].is_null());
    }
    // The scheduler runs scoped to no workspace in particular: start from another one.
    c.refresh_schedules("globex").unwrap();
    // Nothing is due yet.
    assert_eq!(c.run_due_refreshes(Utc::now()).unwrap(), Vec::new());

    // An hour on, all three are due: one run each, and the next fire moves past that time.
    let later = Utc::now() + Duration::hours(2);
    c.refresh_schedules("globex").unwrap();
    let mut runs = c.run_due_refreshes(later).unwrap();
    runs.sort_by(|a, b| a.name.cmp(&b.name));
    let seen: Vec<(&str, &str, bool)> = runs
        .iter()
        .map(|r| (r.kind.as_str(), r.name.as_str(), r.error.is_none()))
        .collect();
    assert_eq!(
        seen,
        [
            ("segment", "draft", false),
            ("audience", "mail", true),
            ("segment", "pune", true)
        ],
        "{runs:?}"
    );
    assert!(runs[0].error.as_deref().unwrap().contains("draft"));
    // Again at the same time: nothing is due, so nothing runs twice.
    assert_eq!(c.run_due_refreshes(later).unwrap(), Vec::new());

    assert_eq!(
        schedule(&mut c, "acme", "segment", "pune")["last_status"],
        "succeeded"
    );
    let failed = schedule(&mut c, "acme", "segment", "draft");
    assert_eq!(failed["last_status"], "failed");
    assert!(failed["last_error"].as_str().unwrap().contains("draft"));
    let next: chrono::DateTime<Utc> = schedule(&mut c, "acme", "segment", "pune")["next_fire_at"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(next > later, "{next} after {later}");

    // The segment really was evaluated and the audience really synced.
    let members = c
        .segment_members("acme", "pune", 100, None)
        .unwrap()
        .unwrap();
    assert_eq!(members["members"].as_array().unwrap().len(), 3, "{members}");
    let syncs = c.audience_syncs("acme", "mail", 10).unwrap().unwrap();
    assert_eq!(syncs.len(), 1, "{syncs:?}");

    // A paused schedule does not run; another workspace sees none of these.
    c.refresh_schedules("globex").unwrap();
    c.put_refresh_schedule("acme", "segment", "pune", "0 * * * *", "UTC", false)
        .unwrap();
    assert!(
        c.run_due_refreshes(later + Duration::hours(5))
            .unwrap()
            .iter()
            .all(|r| r.name != "pune")
    );
    assert_eq!(c.refresh_schedules("globex").unwrap(), Vec::<Value>::new());
    assert_eq!(c.refresh_schedules("acme").unwrap().len(), 3);

    // Deleting removes it; deleting again is a not-found.
    c.delete_refresh_schedule("acme", "segment", "draft")
        .unwrap();
    assert_eq!(
        c.delete_refresh_schedule("acme", "segment", "draft")
            .unwrap_err()
            .code,
        "PLAT-CTL-003"
    );

    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[test]
fn a_refresh_lost_to_a_crash_is_run_again_after_the_grace_period() {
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
    let schema = format!("cdp_it_refresh_crash_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    put(&mut c, "acme", "a", "Pune");
    c.put_segment(
        "acme",
        "pune",
        "ana",
        None,
        &json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}}),
    )
    .unwrap();
    c.publish_segment("acme", "pune", "ana", None).unwrap();
    c.put_refresh_schedule("acme", "segment", "pune", "0 * * * *", "UTC", true)
        .unwrap();
    // Five past an hour, so the hourly schedule's next fire is outside the 41 minutes below
    // whatever the clock says now.
    let t1 = (Utc::now() + Duration::hours(2))
        .duration_trunc(Duration::hours(1))
        .unwrap()
        + Duration::minutes(5);
    assert_eq!(c.run_due_refreshes(t1).unwrap().len(), 1);
    assert!(
        schedule(&mut c, "acme", "segment", "pune")["last_run_at"]
            .as_str()
            .is_some()
    );

    // Simulate a crash after the claim: the run started but never recorded an end.
    let mut raw = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    raw.batch_execute(&format!(
        "SELECT set_config('cdp.workspace', 'acme', false);
         UPDATE {schema}.refresh_schedules SET running_since = '{}' WHERE name = 'pune'",
        t1.to_rfc3339()
    ))
    .unwrap();
    // Within the grace period nothing runs again; after it, the refresh does.
    assert_eq!(
        c.run_due_refreshes(t1 + Duration::minutes(10)).unwrap(),
        Vec::new()
    );
    let runs = c.run_due_refreshes(t1 + Duration::minutes(40)).unwrap();
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(
        c.run_due_refreshes(t1 + Duration::minutes(41)).unwrap(),
        Vec::new()
    );

    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
