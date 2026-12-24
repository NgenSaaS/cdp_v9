//! Quality history (E22-2): a snapshot keeps the scores at a moment, the scheduler takes one
//! per source per day, workspaces stay apart, and nothing personal is stored.
#![cfg(feature = "it")]
use control::Control;
use control::sources::SourceInput;
use serde_json::{Map, Value, json};

fn attrs(pairs: &[(&str, &str)]) -> Map<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), json!(v)))
        .collect()
}

fn input() -> SourceInput {
    SourceInput {
        connector: "postgresql".to_owned(),
        config: json!({ "url": "secret://crm", "table": "public.people" }),
        description: None,
        owner: None,
    }
}

#[test]
#[allow(clippy::too_many_lines)] // one scenario, read top to bottom
fn scores_are_kept_over_time_once_a_day_per_source() {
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
    let schema = format!("cdp_it_qhist_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for ws in ["acme", "other"] {
        c.put_source(ws, "crm", &input()).unwrap();
    }
    c.resolve_record(
        "acme",
        "crm",
        "1",
        &attrs(&[("email", "ada@example.test"), ("first_name", "Ada")]),
    )
    .unwrap();

    // The scheduler snapshots both sources once; a second pass in the same day does nothing.
    let mut done = c.snapshot_due_quality().unwrap();
    done.sort();
    assert_eq!(
        done,
        [
            ("acme".to_owned(), "crm".to_owned()),
            ("other".to_owned(), "crm".to_owned())
        ]
    );
    assert_eq!(
        c.snapshot_due_quality().unwrap(),
        Vec::<(String, String)>::new()
    );

    let first = c.quality_history("acme", "crm", 10).unwrap();
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(first[0]["completeness"], 1.0);
    assert_eq!(first[0]["validity"], 1.0);

    // A second record with less filled in, a snapshot on request: the trend shows the drop.
    c.resolve_record("acme", "crm", "2", &attrs(&[("email", "bob@example.test")]))
        .unwrap();
    c.snapshot_quality("acme", "crm").unwrap();
    let history = c.quality_history("acme", "crm", 10).unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(
        history[0]["completeness"], 0.75,
        "newest first: {history:?}"
    );
    assert_eq!(history[1]["completeness"], 1.0);
    assert!(history[0]["overall"].as_f64().unwrap() < history[1]["overall"].as_f64().unwrap());
    // The fall from 100% to 75% completeness is an alert on that snapshot, is in the audit log,
    // and the first snapshot (nothing to compare with) has none.
    let alerts = history[0]["alerts"].as_array().unwrap();
    assert!(
        alerts
            .iter()
            .any(|a| a["dimension"] == "completeness" && a["from"] == 1.0 && a["to"] == 0.75),
        "{alerts:?}"
    );
    assert_eq!(history[1]["alerts"], json!([]));
    let logged = c
        .audit_log(&control::audit::AuditQuery {
            actor: None,
            action: Some("quality.drop".to_owned()),
            workspace: None,
            limit: 10,
        })
        .unwrap();
    assert_eq!(logged.len(), 1);
    assert!(
        logged[0]
            .detail
            .as_deref()
            .unwrap()
            .contains("completeness 100% to 75%")
    );
    // Snapshotting again with nothing changed raises nothing.
    c.snapshot_quality("acme", "crm").unwrap();
    assert_eq!(
        c.quality_history("acme", "crm", 1).unwrap()[0]["alerts"],
        json!([])
    );
    // `limit` caps the answer, and another workspace sees only its own.
    assert_eq!(c.quality_history("acme", "crm", 1).unwrap().len(), 1);
    assert_eq!(c.quality_history("other", "crm", 10).unwrap().len(), 1);
    assert!(
        !history
            .iter()
            .any(|h| h.to_string().contains("example.test")),
        "no customer value is stored"
    );

    // Old snapshots are dropped past the cap.
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "SELECT set_config('cdp.workspace', 'acme', false);
         INSERT INTO {schema}.quality_history (workspace, source, overall, scores)
           SELECT 'acme', 'crm', 0.5, '{{}}' FROM generate_series(1, 450);"
    ))
    .unwrap();
    c.snapshot_quality("acme", "crm").unwrap();
    let kept: i64 = raw
        .query_one(
            &format!("SELECT count(*) FROM {schema}.quality_history WHERE workspace = 'acme'"),
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(kept, 400);
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
