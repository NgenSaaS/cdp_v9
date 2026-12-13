//! Rule modes (E22-3): a rule in warn mode lets the row land and keeps a warning with the rule's
//! name; a rule that is enforced rejects the row. A later clean row clears the warning.
#![cfg(feature = "it")]
use control::Control;
use serde_json::Value;

#[test]
fn a_warn_rule_lets_the_row_land_and_keeps_only_a_warning() {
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
    let schema = format!("cdp_it_rmodes_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    let names = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();

    // phone_valid is enforced, country_known only warns. A rule named twice is enforced.
    let (fail, warn) = c
        .put_source_rules_modes(
            ws,
            "crm",
            &names(&["phone_valid", "email_valid"]),
            &names(&["country_known", "email_valid"]),
        )
        .unwrap();
    assert_eq!(fail, ["email_valid", "phone_valid"]);
    assert_eq!(warn, ["country_known"]);
    assert_eq!(c.source_rules(ws, "crm").unwrap(), fail);
    assert_eq!(c.source_warn_rules(ws, "crm").unwrap(), warn);
    assert!(
        c.put_source_rules_modes(ws, "crm", &[], &names(&["nope"]))
            .is_err()
    );
    c.put_source_rules_modes(
        ws,
        "crm",
        &names(&["phone_valid"]),
        &names(&["country_known"]),
    )
    .unwrap();

    let table = c.ensure_landing(ws, "crm").unwrap();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "INSERT INTO {table} (profile_id, email, phone, country) VALUES
           ('1', 'ada@mail.org', '+44 20 7946 0958', 'GB'),
           ('2', 'bob@mail.org', '+44 20 7946 0958', 'ZZ'),
           ('3', 'cy@mail.org', '12345', 'ZZ')"
    ))
    .unwrap();
    let done = c.promote_landing(ws, "crm", false).unwrap();
    // 1 is clean, 2 lands with a warning, 3 breaks the enforced rule and is rejected.
    assert_eq!(
        (done.created, done.rejected, done.warned),
        (2, 1, 1),
        "{done:?}"
    );
    let warnings = c.source_warnings(ws, "crm", 10).unwrap();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(warnings[0]["record"], "2");
    assert!(
        warnings[0]["reasons"][0]
            .as_str()
            .unwrap()
            .contains("breaks rule country_known")
    );
    assert!(
        !warnings[0].to_string().contains("ZZ"),
        "a warning names the rule, never the value"
    );
    assert_eq!(
        c.source_warnings("other", "crm", 10).unwrap().len(),
        0,
        "another workspace sees none"
    );
    assert_eq!(
        c.failed_records(ws, Some("crm"), "open", 10, 0).unwrap()["counts"]["open"],
        1,
        "only the enforced failure is a failed record"
    );

    // The same record arriving clean clears its warning.
    raw.batch_execute(&format!(
        "INSERT INTO {table} (profile_id, email, phone, country) VALUES ('2', 'bob@mail.org', '+44 20 7946 0958', 'GB')"
    ))
    .unwrap();
    let done = c.promote_landing(ws, "crm", false).unwrap();
    assert_eq!(done.warned, 0);
    assert_eq!(c.source_warnings(ws, "crm", 10).unwrap().len(), 0);

    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
