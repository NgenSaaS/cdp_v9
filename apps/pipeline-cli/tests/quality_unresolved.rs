//! Quality scores cover rows promoted without identity resolution (E22-2): they have no customer
//! record and no identity keys, so they are counted through `source_profiles`.
#![cfg(feature = "it")]
use control::Control;
use serde_json::Value;

#[test]
fn rows_landed_without_resolution_are_scored_and_erased_with_the_customer() {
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
    let schema = format!("cdp_it_qunres_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    let table = c.ensure_landing(ws, "shop").unwrap();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "INSERT INTO {table} (profile_id, email, phone) VALUES
           ('1', 'ada@mail.org', '+44 20 7946 0958'),
           ('2', 'ada@mail.org', NULL),
           ('3', 'bob@mail.org', NULL)"
    ))
    .unwrap();
    let done = c.promote_landing(ws, "shop", false).unwrap();
    assert_eq!(done.created, 3, "{done:?}");

    let q = c.quality(ws, "shop").unwrap();
    let d = &q["dimensions"];
    assert_eq!(q["records"], 3, "{q}");
    assert_eq!(q["records_without_resolution"], 3, "{q}");
    // email 3/3, phone 1/3 -> completeness 2/3.
    assert_eq!(d["completeness"]["score"], 0.6667, "{q}");
    // keys: email x3 (2 distinct) + phone x1 (1 distinct): 3 of 4.
    assert_eq!(d["uniqueness"]["score"], 0.75, "{q}");
    assert_eq!(d["freshness"]["score"], 1.0, "{q}");
    assert!(q["overall"].as_f64().is_some(), "{q}");
    let text = q.to_string();
    assert!(
        !text.contains("mail.org"),
        "no customer value in the answer"
    );

    // Another source and another workspace see none of it.
    assert_eq!(c.quality(ws, "crm").unwrap()["records"], 0);
    assert_eq!(c.quality("other", "shop").unwrap()["records"], 0);

    // Erasing a customer takes the source note with it.
    c.erase_customer(ws, "2", "2", "ops", "customer asked to be forgotten")
        .unwrap();
    let q = c.quality(ws, "shop").unwrap();
    assert_eq!(q["records"], 2, "{q}");
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
