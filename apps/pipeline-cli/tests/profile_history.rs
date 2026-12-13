//! Profile history (E22-7): a snapshot keeps the shape of the attributes, the scheduler takes one
//! per workspace per day, drift shows between two snapshots, and no value is stored.
#![cfg(feature = "it")]
use control::Control;
use control::sources::SourceInput;
use serde_json::{Value, json};

fn put(c: &mut Control, ws: &str, id: &str, attrs: &Value) {
    c.put_profile(ws, id, attrs.as_object().unwrap()).unwrap();
}

#[test]
fn profile_snapshots_are_kept_once_a_day_and_show_drift() {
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
    let schema = format!("cdp_it_phist_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    c.put_source(
        "acme",
        "crm",
        &SourceInput {
            connector: "postgresql".to_owned(),
            config: json!({ "url": "secret://crm", "table": "public.people" }),
            description: None,
            owner: None,
        },
    )
    .unwrap();
    for i in 0..10 {
        put(
            &mut c,
            "acme",
            &format!("p{i}"),
            &json!({"city": "Pune", "country": "IN"}),
        );
    }

    // The scheduler profiles the workspace once; the same day it does nothing more.
    assert_eq!(c.snapshot_due_profiles().unwrap(), ["acme"]);
    assert_eq!(c.snapshot_due_profiles().unwrap(), Vec::<String>::new());
    let first = c.profile_history("acme", 10).unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0]["profiles"], 10);
    assert_eq!(first[0]["drift"], json!([]), "nothing to compare with yet");

    // Ten more profiles with no city: the fill rate of city halves, which is drift.
    for i in 10..20 {
        put(&mut c, "acme", &format!("p{i}"), &json!({"country": "IN"}));
    }
    c.snapshot_profile("acme", 1000).unwrap();
    let history = c.profile_history("acme", 10).unwrap();
    assert_eq!(history.len(), 2);
    let drift = history[0]["drift"].as_array().unwrap();
    assert!(
        drift
            .iter()
            .any(|d| d["attribute"] == "city" && d["from"] == 1.0 && d["to"] == 0.5),
        "{drift:?}"
    );
    assert!(
        !drift.iter().any(|d| d["attribute"] == "country"),
        "country did not move"
    );
    // Shape only: nothing a customer holds is in the snapshot, and another workspace sees none.
    assert!(!history[0].to_string().contains("Pune"));
    assert_eq!(c.profile_history("other", 10).unwrap().len(), 0);
    assert_eq!(c.profile_history("acme", 1).unwrap().len(), 1);

    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
