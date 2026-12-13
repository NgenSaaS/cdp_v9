//! A source can map a column onto a workspace's own custom attribute (E20-7):
//! the mapping is accepted only once the attribute is defined, the landing
//! table gets its column, a promotion types and stores the value, and a bad
//! value is quarantined with a masked copy when the attribute is personal.
#![cfg(feature = "it")]
use control::Control;
use control::sources::SourceInput;
use serde_json::{Map, Value, json};

#[test]
fn a_source_column_maps_onto_a_custom_attribute() {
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
    let schema = format!("cdp_it_custmap_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    c.put_source(
        ws,
        "crm",
        &SourceInput {
            connector: "postgresql".to_owned(),
            config: json!({"url": "secret://crm", "table": "customers"}),
            description: None,
            owner: None,
        },
    )
    .unwrap();
    let mapping =
        |attr: &str| -> Map<String, Value> { json!({ attr: "col" }).as_object().unwrap().clone() };

    // Not defined yet: refused. Defined: accepted. Another workspace: still refused.
    let err = c
        .put_mapping(ws, "crm", "id", &mapping("x_score"))
        .unwrap_err();
    assert!(err[0].message.contains("x_score"), "{err:?}");
    c.define_custom_attribute(ws, "ana", "x_score", "number", None)
        .unwrap();
    c.define_custom_attribute(ws, "ana", "xp_nick", "text", None)
        .unwrap();
    let both: Map<String, Value> = json!({"x_score": "score", "xp_nick": "nick", "city": "city"})
        .as_object()
        .unwrap()
        .clone();
    let (saved, created) = c.put_mapping(ws, "crm", "id", &both).unwrap();
    assert!(created && saved.version == 1);
    c.put_source(
        "other",
        "crm",
        &SourceInput {
            connector: "postgresql".to_owned(),
            config: json!({"url": "secret://crm", "table": "customers"}),
            description: None,
            owner: None,
        },
    )
    .unwrap();
    assert!(
        c.put_mapping("other", "crm", "id", &mapping("x_score"))
            .is_err()
    );

    // The landing table has the custom columns; rows promote with typed values.
    let table = c.ensure_landing(ws, "crm").unwrap();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "INSERT INTO {table} (profile_id, city, x_score, xp_nick) VALUES
           ('1', 'Pune', '42.5', 'ace'),
           ('2', 'Pune', 'lots', 'bad-value-nick')"
    ))
    .unwrap();
    let done = c.promote_landing(ws, "crm", false).unwrap();
    assert_eq!((done.created, done.rejected), (1, 1), "{done:?}");
    let p = c.profile(ws, "1").unwrap().unwrap();
    assert_eq!(p.attributes["x_score"], json!(42.5), "{:?}", p.attributes);
    assert_eq!(p.attributes["xp_nick"], "ace");

    // The bad row names the attribute, and the personal one is never shown raw.
    let failed = c.failed_records(ws, Some("crm"), "open", 10, 0).unwrap();
    let text = failed["records"].to_string();
    assert!(text.contains("x_score"), "{text}");
    assert!(!text.contains("bad-value-nick"), "{text}");

    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
