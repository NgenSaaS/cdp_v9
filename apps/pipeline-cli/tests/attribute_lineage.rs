//! Per-attribute lineage (E24-9): an attribute that came from a source names
//! the run that loaded it, so the console can open that run.
#![cfg(feature = "it")]
use control::Control;
use serde_json::Value;

#[test]
fn an_attribute_names_the_run_that_loaded_its_record() {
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
    let schema = format!("cdp_it_lin_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    // The generated pipeline's newest succeeded run is the one behind the landed rows.
    raw.batch_execute(&format!(
        "INSERT INTO {schema}.pipelines (name, version, hash) VALUES ('ingest-acme-crm', 1, 'h');
         INSERT INTO {schema}.jobs (pipeline, version, scheduled_for, reason, state, max_attempts) VALUES
           ('ingest-acme-crm', 1, now() - interval '2 hours', 'test', 'failed', 3),
           ('ingest-acme-crm', 1, now() - interval '1 hour', 'test', 'succeeded', 3)"
    ))
    .unwrap();
    let expected: i64 = raw
        .query_one(
            &format!("SELECT max(id) FROM {schema}.jobs WHERE state = 'succeeded'"),
            &[],
        )
        .unwrap()
        .get(0);

    let table = c.ensure_landing(ws, "crm").unwrap();
    raw.batch_execute(&format!(
        "INSERT INTO {table} (profile_id, email, city) VALUES ('1', 'ada@mail.org', 'Oslo')"
    ))
    .unwrap();
    let done = c.promote_landing(ws, "crm", true).unwrap();
    assert_eq!(done.created, 1, "{done:?}");

    let agg = c.customer_aggregate(ws, "crm:1").unwrap().unwrap();
    let city = agg["attributes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["name"] == "city")
        .unwrap();
    assert_eq!(city["provenance"]["source"], "crm", "{city}");
    assert_eq!(city["provenance"]["job_id"], expected, "{city}");

    // A second promotion with nothing changed keeps the run that last changed the record.
    raw.batch_execute(&format!(
        "INSERT INTO {schema}.jobs (pipeline, version, scheduled_for, reason, state, max_attempts)
           VALUES ('ingest-acme-crm', 1, now(), 'test', 'succeeded', 3);
         INSERT INTO {table} (profile_id, email, city) VALUES ('1', 'ada@mail.org', 'Oslo')"
    ))
    .unwrap();
    c.promote_landing(ws, "crm", true).unwrap();
    let agg = c.customer_aggregate(ws, "crm:1").unwrap().unwrap();
    let city = agg["attributes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["name"] == "city")
        .unwrap();
    assert_eq!(city["provenance"]["job_id"], expected, "unchanged: {city}");

    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
