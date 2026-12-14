//! Rules written as expressions (E22-3): a workspace names a condition in the segment filter
//! language, switches it on for a source like a template, and a row that breaks it is rejected
//! (or warned about) with the rule's name and never a value.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Value, json};

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn an_expression_rule_is_enforced_or_warned_like_a_template() {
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
    let schema = format!("cdp_it_exprules_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    let names = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();

    // Refused: a template's name, a bad expression, an unknown field, an event condition.
    let ok_rule = json!({"or": [{"field": "country", "op": "ne", "value": "IN"},
                                {"field": "phone", "op": "starts_with", "value": "+91"}]});
    assert!(
        c.put_custom_rule(ws, "email_valid", "", &ok_rule, "ops")
            .is_err()
    );
    assert!(
        c.put_custom_rule(ws, "Bad Name", "", &ok_rule, "ops")
            .is_err()
    );
    for bad in [
        json!({"field": "nope", "op": "eq", "value": 1}),
        json!({"event": {"type": "order", "within_days": 7}}),
        Value::Null,
    ] {
        assert!(
            c.put_custom_rule(ws, "indian_phone", "", &bad, "ops")
                .is_err(),
            "{bad}"
        );
    }
    // A source cannot switch on a rule that does not exist.
    assert!(
        c.put_source_rules_modes(ws, "crm", &names(&["indian_phone"]), &[])
            .is_err()
    );

    c.put_custom_rule(
        ws,
        "indian_phone",
        "An Indian customer has an Indian number",
        &ok_rule,
        "ops",
    )
    .unwrap();
    c.put_custom_rule(
        ws,
        "adult",
        "Born before 2008",
        &json!({"field": "birth_date", "op": "lt", "value": "2008-01-01"}),
        "ops",
    )
    .unwrap();
    let listed = c.custom_rules(ws).unwrap();
    assert_eq!(listed.len(), 2, "{listed:?}");
    assert_eq!(
        c.custom_rules("other").unwrap().len(),
        0,
        "another workspace sees none"
    );

    // indian_phone is enforced, adult only warns.
    let (fail, warn) = c
        .put_source_rules_modes(ws, "crm", &names(&["indian_phone"]), &names(&["adult"]))
        .unwrap();
    assert_eq!(
        (fail.as_slice(), warn.as_slice()),
        (&["indian_phone".to_owned()][..], &["adult".to_owned()][..])
    );
    assert_eq!(c.custom_rules(ws).unwrap()[1]["used_by"], json!(["crm"]));
    assert!(c.delete_custom_rule(ws, "adult").is_err(), "in use");

    let table = c.ensure_landing(ws, "crm").unwrap();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "INSERT INTO {table} (profile_id, email, phone, country, birth_date) VALUES
           ('1', 'a@mail.org', '+91 98765 43210', 'IN', '1990-01-01'),
           ('2', 'b@mail.org', '+44 20 7946 0958', 'IN', '1990-01-01'),
           ('3', 'c@mail.org', '+44 20 7946 0958', 'GB', '2015-01-01')"
    ))
    .unwrap();
    let done = c.promote_landing(ws, "crm", false).unwrap();
    // 1 passes, 2 breaks the enforced rule, 3 lands but warns (born 2015).
    assert_eq!(
        (done.created, done.rejected, done.warned),
        (2, 1, 1),
        "{done:?}"
    );
    let failed = c.failed_records(ws, Some("crm"), "open", 10, 0).unwrap();
    let text = failed.to_string();
    assert!(text.contains("breaks rule indian_phone"), "{text}");
    assert!(
        !text.contains("98765") && !text.contains("7946"),
        "no value in a reason: {text}"
    );
    let warnings = c.source_warnings(ws, "crm", 10).unwrap();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(warnings[0]["record"], "3");
    assert!(warnings[0].to_string().contains("breaks rule adult"));
    assert!(!warnings[0].to_string().contains("2015"));

    // Switched off, the rule can go.
    c.put_source_rules_modes(ws, "crm", &[], &[]).unwrap();
    c.delete_custom_rule(ws, "adult").unwrap();
    assert!(c.delete_custom_rule(ws, "adult").is_err(), "already gone");
    assert_eq!(c.custom_rules(ws).unwrap().len(), 1);
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
