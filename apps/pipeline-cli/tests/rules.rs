//! The rule library (E22-3): switched on for a source in one step, applied
//! at promotion, failures quarantined with the rule's name.
#![cfg(feature = "it")]
use control::Control;
use serde_json::Value;

#[test]
fn a_bundle_switched_on_for_a_source_quarantines_the_rows_that_break_it() {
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
    let schema = format!("cdp_it_rules_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";

    // Bad requests are refused; a bundle expands to its rules.
    let err = c
        .put_source_rules(ws, "crm", &["nope".to_owned()])
        .unwrap_err();
    assert_eq!(err.code, "PLAT-DSRC-001");
    assert_eq!(c.source_rules(ws, "crm").unwrap(), Vec::<String>::new());
    let on = c
        .put_source_rules(ws, "crm", &["customer_basics".to_owned()])
        .unwrap();
    assert_eq!(
        on,
        [
            "birth_date_plausible",
            "country_known",
            "email_valid",
            "phone_valid"
        ]
    );
    assert_eq!(
        c.source_rules("other", "crm").unwrap(),
        Vec::<String>::new()
    );

    // Three landed rows: one good, one with an unreal country and a
    // future birth date, one with a placeholder phone.
    let table = c.ensure_landing(ws, "crm").unwrap();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "INSERT INTO {table} (profile_id, email, phone, country, birth_date) VALUES
           ('1', 'ada@mail.org', '+44 20 7946 0958', 'GB', '1990-01-02'),
           ('2', 'bob@mail.org', NULL, 'ZZ', '2999-01-01'),
           ('3', 'cy@mail.org', '12345', 'GB', '1991-03-04')"
    ))
    .unwrap();
    let done = c.promote_landing(ws, "crm", false).unwrap();
    assert_eq!((done.created, done.rejected), (1, 2), "{done:?}");

    let failed = c.failed_records(ws, Some("crm"), "open", 10, 0).unwrap();
    let text = failed["records"].to_string();
    assert!(text.contains("breaks rule country_known"), "{text}");
    assert!(text.contains("breaks rule birth_date_plausible"), "{text}");
    assert!(text.contains("breaks rule phone_valid"), "{text}");
    // Reasons name rules, never values.
    assert!(
        !text.contains("2999-01-01") && !text.contains("12345"),
        "{text}"
    );

    // Switching the rules off lets the same rows through the next time.
    c.put_source_rules(ws, "crm", &[]).unwrap();
    raw.batch_execute(&format!(
        "INSERT INTO {table} (profile_id, email, country) VALUES ('2', 'bob@mail.org', 'ZZ')"
    ))
    .unwrap();
    let done = c.promote_landing(ws, "crm", false).unwrap();
    assert_eq!((done.created, done.rejected), (1, 0), "{done:?}");
    let open = c.failed_records(ws, Some("crm"), "open", 10, 0).unwrap();
    assert_eq!(open["counts"]["open"], 1, "record 3 still failed: {open}");
    assert_eq!(
        open["counts"]["resolved"], 1,
        "record 2 is resolved: {open}"
    );

    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
