//! Survivorship (E21-4): the "complete" strategy takes a value from the record that fills the
//! most attributes, and a changed rule reaches profiles resolved earlier when it is applied.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};

fn attrs(pairs: &[(&str, &str)]) -> Map<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), json!(v)))
        .collect()
}

#[test]
fn a_changed_rule_reaches_existing_profiles_when_applied() {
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
    let schema = format!("cdp_it_surv_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    // The crm record fills four attributes; the web record, newer, fills two and disagrees on city.
    c.resolve_record(
        ws,
        "crm",
        "1",
        &attrs(&[
            ("email", "ada@example.test"),
            ("first_name", "Ada"),
            ("last_name", "Lovelace"),
            ("city", "London"),
        ]),
    )
    .unwrap();
    let joined = c
        .resolve_record(
            ws,
            "web",
            "9",
            &attrs(&[("email", "ada@example.test"), ("city", "Oslo")]),
        )
        .unwrap();
    let id = joined.profile_id;
    // A profile written directly has no records, so no rule can rebuild it.
    let direct = attrs(&[("city", "Rome")]);
    c.put_profile(ws, "direct-1", &direct).unwrap();

    let city = |c: &mut Control| c.provenance(ws, &id).unwrap()["city"].clone();
    assert_eq!(
        city(&mut c)["source"],
        "web",
        "the newest record wins by default"
    );

    // A rule saved now changes nothing until it is applied.
    c.put_survivorship(ws, &[("city".to_owned(), "complete".to_owned(), vec![])])
        .unwrap();
    assert_eq!(city(&mut c)["source"], "web");
    let (looked_at, changed) = c.apply_survivorship(ws).unwrap();
    assert_eq!(
        (looked_at, changed),
        (1, 1),
        "one profile has records, and it changed"
    );
    let after = city(&mut c);
    assert_eq!(after["source"], "crm", "{after}");
    assert_eq!(after["rule"], "complete");
    assert_eq!(
        c.profile(ws, &id).unwrap().unwrap().attributes["city"],
        "London"
    );
    assert_eq!(
        c.profile(ws, "direct-1").unwrap().unwrap().attributes["city"],
        "Rome",
        "a profile with no records is left as written"
    );
    // Applying again changes nothing; a bad strategy is still refused.
    assert_eq!(c.apply_survivorship(ws).unwrap(), (1, 0));
    assert!(
        c.put_survivorship(ws, &[("city".to_owned(), "best".to_owned(), vec![])])
            .is_err()
    );
    // Another workspace is untouched.
    assert_eq!(c.apply_survivorship("other").unwrap(), (0, 0));
    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
