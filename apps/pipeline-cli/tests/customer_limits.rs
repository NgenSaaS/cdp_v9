//! A customer's share of the workers (E36-8): runs of a suspended customer wait, and a customer
//! at its concurrency limit leaves its other runs queued while other customers still run.
#![cfg(feature = "it")]
use chrono::Utc;
use control::Control;
use control::accounts::Status;
use pipeline_cli::validate_yaml;

fn doc(name: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '/tmp/in.csv' }} }}\n  sink: {{ connector: parquet, config: {{ path: '/tmp/out.parquet' }} }}\n"
    )
}

#[test]
fn the_queue_respects_a_customers_status_and_limit() {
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
    let schema = format!("cdp_it_limits_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for id in ["acme", "globex"] {
        c.create_account(id, id, "test").unwrap();
    }
    let now = Utc::now();
    let mut keys = Vec::new();
    for (ws, name) in [
        ("acme", "a1"),
        ("acme", "a2"),
        ("acme", "a3"),
        ("globex", "g1"),
    ] {
        let yaml = doc(name);
        let pipeline = validate_yaml(&yaml).unwrap_or_else(|e| panic!("{e:?}"));
        c.register_in(ws, &pipeline, &yaml, now, None).unwrap();
        let key = control::pipeline_key(ws, name);
        c.trigger(&key, now).unwrap();
        keys.push(key);
    }

    // acme may have one run going: its first run is claimed, its others wait, globex's still runs.
    c.set_account_limit("acme", Some(1)).unwrap();
    let first = c.claim("w1", 60).unwrap().expect("a run");
    assert_eq!(first.pipeline, "acme/a1");
    let second = c.claim("w2", 60).unwrap().expect("globex runs");
    assert_eq!(second.pipeline, "globex/g1");
    assert!(c.claim("w3", 60).unwrap().is_none(), "acme is at its limit");

    // Raising the limit lets the next one go; a suspended customer's runs wait.
    c.set_account_limit("acme", None).unwrap();
    c.set_account_status("acme", Status::Suspended).unwrap();
    assert!(c.claim("w3", 60).unwrap().is_none(), "acme is suspended");
    c.set_account_status("acme", Status::Active).unwrap();
    assert_eq!(c.claim("w3", 60).unwrap().unwrap().pipeline, "acme/a2");

    // A limit below one is refused and an unknown customer is reported.
    assert!(c.set_account_limit("acme", Some(0)).is_err());
    assert!(c.set_account_limit("nobody", Some(2)).is_err());
    assert_eq!(
        c.account("acme").unwrap().unwrap().max_concurrent_runs,
        None
    );
}
