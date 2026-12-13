//! A failed ingestion run shows its reason in source health until a later run succeeds (E18-6).
#![cfg(feature = "it")]

use control::Control;
use control::sources::SourceInput;
use serde_json::{Value, json};

#[test]
fn a_failed_run_shows_its_reason_until_a_later_run_succeeds() {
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
    let schema = format!("cdp_it_shf_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    c.put_source(
        ws,
        "crm",
        &SourceInput {
            connector: "postgresql".into(),
            config: json!({"url": "secret://env/SHF_CRM_URL", "table": "customers"}),
            description: None,
            owner: None,
        },
    )
    .unwrap();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "INSERT INTO {schema}.pipelines (name, version, hash) VALUES ('ingest-acme-crm', 1, 'h');
         INSERT INTO {schema}.jobs (pipeline, version, scheduled_for, reason, state, max_attempts, error, finished_at)
         VALUES ('ingest-acme-crm', 1, now() - interval '1 hour', 'test', 'failed', 3,
                 'PLAT-DSRC-103: relation \"customers\" does not exist', now() - interval '1 hour')"
    ))
    .unwrap();
    let health = c.source_health(ws).unwrap();
    assert_eq!(health[0]["state"], "failing", "{health:?}");
    assert_eq!(health[0]["failure"]["source"], "run", "{health:?}");
    let message = health[0]["failure"]["message"].as_str().unwrap();
    assert!(
        message.contains("customers"),
        "the reason is shown: {message}"
    );

    // A run that succeeds afterwards clears the failure.
    raw.batch_execute(&format!(
        "INSERT INTO {schema}.jobs (pipeline, version, scheduled_for, reason, state, max_attempts, finished_at)
         VALUES ('ingest-acme-crm', 1, now(), 'test', 'succeeded', 3, now())"
    ))
    .unwrap();
    let health = c.source_health(ws).unwrap();
    assert_ne!(health[0]["state"], "failing", "{health:?}");
    assert!(health[0]["failure"].is_null(), "{health:?}");
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
