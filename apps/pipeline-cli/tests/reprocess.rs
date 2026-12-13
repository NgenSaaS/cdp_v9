//! Reprocess (E22-6): failed records are read again from the source, so a fix made there is
//! picked up without the platform ever keeping the raw value. Rows that are now valid land and
//! their failed records resolve; rows that still fail stay open with their new reasons.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};

fn row(id: &str, email: &str) -> (String, Map<String, Value>) {
    let mut m = Map::new();
    m.insert("email".to_owned(), json!(email));
    (id.to_owned(), m)
}

#[test]
fn rows_fixed_at_the_source_land_and_the_rest_stay_open() {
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
    let schema = format!("cdp_it_reproc_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    let table = c.ensure_landing(ws, "crm").unwrap();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "INSERT INTO {table} (profile_id, email) VALUES ('1', 'not-an-email'), ('2', 'also bad'), ('3', 'gone address')"
    ))
    .unwrap();
    let first = c.promote_landing(ws, "crm", false).unwrap();
    assert_eq!(first.rejected, 3, "{first:?}");
    assert_eq!(
        c.open_reject_ids(ws, "crm", 100).unwrap(),
        vec!["1", "2", "3"]
    );

    // At the source: row 1 was corrected, row 2 still has a bad value, row 3 was deleted.
    let rows = vec![row("1", "ada@mail.org"), row("2", "still bad")];
    let done = c.reprocess_rows(ws, "crm", false, &rows).unwrap();
    assert_eq!(
        (done.read, done.created, done.rejected),
        (2, 1, 1),
        "{done:?}"
    );

    let open = c.failed_records(ws, Some("crm"), "open", 10, 0).unwrap();
    assert_eq!(open["counts"]["open"], 2, "{open}");
    assert_eq!(open["counts"]["resolved"], 1, "{open}");
    assert_eq!(c.open_reject_ids(ws, "crm", 100).unwrap(), vec!["2", "3"]);
    // The profile exists, and the open failure shows no clear value.
    assert!(c.profile(ws, "1").unwrap().is_some());
    let text = open["records"].to_string();
    assert!(
        !text.contains("still bad") && !text.contains("not-an-email"),
        "{text}"
    );

    // Another workspace sees none of it.
    assert_eq!(
        c.open_reject_ids("other", "crm", 100).unwrap(),
        Vec::<String>::new()
    );

    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
