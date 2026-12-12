//! Quality scores (E22-2): each dimension is reproducible from the counts
//! it reports, and no customer value leaves the database.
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
fn scores_follow_their_documented_definitions() {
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
    let schema = format!("cdp_it_qual_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";

    // Nothing landed yet: nothing to measure.
    let empty = c.quality(ws, "crm").unwrap();
    assert!(empty["overall"].is_null(), "{empty}");
    assert!(empty["dimensions"]["validity"]["score"].is_null());

    // Three records: two share an e-mail (a repeat inside the source).
    for (id, pairs) in [
        (
            "1",
            vec![("email", "ada@example.test"), ("first_name", "Ada")],
        ),
        (
            "2",
            vec![("email", "ada@example.test"), ("phone", "+44 20 7946 0958")],
        ),
        (
            "3",
            vec![("email", "bob@example.test"), ("first_name", "Bob")],
        ),
    ] {
        c.resolve_record(ws, "crm", id, &attrs(&pairs)).unwrap();
    }
    // One row was rejected at promotion.
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "SELECT set_config('cdp.workspace', '{ws}', false);
         INSERT INTO {schema}.customer_rejects (workspace, source, profile_id, reasons, row_data)
         VALUES ('{ws}', 'crm', '4', '[\"email: bad\"]', '{{}}')"
    ))
    .unwrap();

    let q = c.quality(ws, "crm").unwrap();
    let d = &q["dimensions"];
    assert_eq!(q["records"], 3);
    assert_eq!(d["validity"]["score"], 0.75, "3 of 4 rows");
    // email filled 3/3, first_name 2/3, phone 1/3 -> mean 2/3.
    assert_eq!(d["completeness"]["score"], 0.6667, "{q}");
    // keys: email x3 (2 distinct), phone x1 -> 3 distinct of 4.
    assert_eq!(d["uniqueness"]["score"], 0.75, "{q}");
    assert_eq!(d["consistency"]["score"], 1.0);
    assert_eq!(d["freshness"]["score"], 1.0);
    let overall = q["overall"].as_f64().unwrap();
    assert!(
        (overall - (0.75 + 0.6667 + 0.75 + 1.0 + 1.0) / 5.0).abs() < 1e-3,
        "{q}"
    );
    // Nothing personal in the answer.
    let text = q.to_string();
    assert!(
        !text.contains("example.test") && !text.contains("Ada"),
        "{text}"
    );

    // Another workspace and another source see nothing of it.
    assert!(c.quality("other", "crm").unwrap()["overall"].is_null());
    assert!(c.quality(ws, "shop").unwrap()["overall"].is_null());
    assert_eq!(c.quality(ws, "Bad Name").unwrap_err().code, "PLAT-DSRC-001");

    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
