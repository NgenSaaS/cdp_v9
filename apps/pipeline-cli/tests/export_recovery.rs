//! An export interrupted by a restart is found by the scheduler and run again (E23-5): one that
//! was `running` for too long, and one still `queued` whose thread died with the server.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Value, json};

fn status(raw: &mut postgres::Client, schema: &str, id: i64) -> String {
    raw.query_one(
        &format!("SELECT status FROM {schema}.exports WHERE id = $1"),
        &[&id],
    )
    .unwrap()
    .get(0)
}

#[test]
fn interrupted_exports_are_run_again_and_recent_ones_are_left_alone() {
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
    let schema = format!("cdp_it_exrec_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    c.put_profile("acme", "c1", json!({"city": "Pune"}).as_object().unwrap())
        .unwrap();
    let cols = vec!["city".to_owned()];
    let make = |c: &mut Control| {
        c.create_export(
            "acme",
            "ana",
            &Value::Null,
            &cols,
            "csv",
            false,
            "monthly report",
        )
        .unwrap()["id"]
            .as_i64()
            .unwrap()
    };
    let (stuck, orphan, fresh) = (make(&mut c), make(&mut c), make(&mut c));

    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute("SELECT set_config('cdp.workspace', 'acme', false)")
        .unwrap();
    // `stuck` began an hour ago and never finished; `orphan` was queued ten minutes ago and
    // never got a thread; `fresh` was just queued.
    raw.batch_execute(&format!(
        "UPDATE {schema}.exports SET status = 'running', started_at = now() - interval '1 hour' WHERE id = {stuck};
         UPDATE {schema}.exports SET created_at = now() - interval '10 minutes' WHERE id = {orphan};"
    ))
    .unwrap();

    let again = c.recover_exports().unwrap();
    let mut ids: Vec<i64> = again.iter().map(|(_, id)| *id).collect();
    ids.sort_unstable();
    assert_eq!(ids, [stuck, orphan], "{again:?}");
    assert_eq!(status(&mut raw, &schema, stuck), "done");
    assert_eq!(status(&mut raw, &schema, orphan), "done");
    assert_eq!(status(&mut raw, &schema, fresh), "queued");
    // A second pass finds nothing to do.
    assert_eq!(c.recover_exports().unwrap(), Vec::<(String, i64)>::new());

    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
