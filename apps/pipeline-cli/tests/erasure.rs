//! Erasure (E16-9): one customer, and everyone merged into them, leave every
//! store; the rest stay; the record of it holds a hash, never the id.
#![cfg(feature = "it")]
use control::Control;
use control::events::EventInput;
use serde_json::{Map, Value, json};

fn attrs(pairs: &[(&str, &str)]) -> Map<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), json!(v)))
        .collect()
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn erasing_a_customer_removes_them_everywhere_and_leaves_everyone_else() {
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
    let schema = format!("cdp_it_era_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    // Ada is in two sources and merges into one profile; Bo is someone else.
    c.resolve_record(
        ws,
        "crm",
        "1",
        &attrs(&[("email", "ada@example.test"), ("first_name", "Ada")]),
    )
    .unwrap();
    let r = c
        .resolve_record(ws, "shop", "9", &attrs(&[("email", "ada@example.test")]))
        .unwrap();
    assert_eq!(r.profile_id, "crm:1");
    c.resolve_record(ws, "crm", "2", &attrs(&[("email", "bo@example.test")]))
        .unwrap();
    let landing = c.ensure_landing(ws, "crm").unwrap();
    let event = |profile: &str, id: &str| EventInput {
        id: Some(id.to_owned()),
        profile_id: profile.to_owned(),
        kind: "visit".to_owned(),
        ts: Some(chrono::Utc::now()),
        properties: json!({"note": "x"}),
        source: None,
    };
    c.append_events(ws, &[event("crm:1", "e1"), event("crm:2", "e2")])
        .unwrap();

    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "SELECT set_config('cdp.workspace', '{ws}', false);
         INSERT INTO {schema}.consent_records (workspace, profile_id, purpose, status) VALUES ('{ws}', 'crm:1', 'email', 'granted'), ('{ws}', 'crm:2', 'email', 'granted');
         INSERT INTO {schema}.consent_history (workspace, profile_id, purpose, status, actor) VALUES ('{ws}', 'crm:1', 'email', 'granted', 'x');
         INSERT INTO {schema}.segments (workspace, name, owner, version, member_count) VALUES ('{ws}', 's', 'x', 1, 2);
         INSERT INTO {schema}.segment_members (workspace, segment, profile_id) VALUES ('{ws}', 's', 'crm:1'), ('{ws}', 's', 'crm:2');
         INSERT INTO {schema}.audience_members (workspace, audience, profile_id) VALUES ('{ws}', 'a', 'crm:1'), ('{ws}', 'a', 'crm:2');
         INSERT INTO {schema}.customer_rejects (workspace, source, profile_id, reasons, row_data) VALUES ('{ws}', 'crm', '1', '[]', '{{\"email\":\"ada@example.test\"}}');
         INSERT INTO {schema}.exports (workspace, requested_by, filter, columns, format, reason, status, content, finished_at)
           VALUES ('{ws}', 'x', 'null', '[]', 'csv', 'monthly report', 'done', 'id,email\ncrm:1,a***@e***\ncrm:2,b***@e***\n', now()),
                  ('{ws}', 'x', 'null', '[]', 'csv', 'other report', 'done', 'id\ncrm:2\n', now());
         INSERT INTO {landing} (profile_id, email) VALUES ('1', 'ada@example.test'), ('2', 'bo@example.test');"
    ))
    .unwrap();
    let count =
        |raw: &mut postgres::Client, sql: &str| -> i64 { raw.query_one(sql, &[]).unwrap().get(0) };

    // Careless requests change nothing.
    let e = c
        .erase_customer(ws, "crm:1", "crm:2", "admin", "a long enough reason")
        .unwrap_err();
    assert_eq!(e.code, "PLAT-ERA-001");
    let e = c
        .erase_customer(ws, "crm:1", "crm:1", "admin", "short")
        .unwrap_err();
    assert_eq!(e.code, "PLAT-ERA-001");
    let e = c
        .erase_customer(ws, "nobody", "nobody", "admin", "a long enough reason")
        .unwrap_err();
    assert_eq!(e.code, "PLAT-CTL-003");
    assert!(c.profile(ws, "crm:1").unwrap().is_some());

    // Erased: the profile and both of its records go.
    let out = c
        .erase_customer(ws, "crm:1", "crm:1", "admin", "data subject request 42")
        .unwrap();
    let erased = &out["erased"];
    assert_eq!(erased["profiles"], 1, "{out}");
    assert_eq!(erased["events"], 1, "{out}");
    assert_eq!(erased["records"], 2, "{out}");
    assert_eq!(erased["consent"], 1, "{out}");
    assert_eq!(erased["segment_members"], 1, "{out}");
    assert_eq!(
        count(
            &mut raw,
            &format!("SELECT member_count::bigint FROM {schema}.segments WHERE name = 's'")
        ),
        1,
        "the cached member count no longer includes her"
    );
    assert_eq!(erased["audience_members"], 1, "{out}");
    assert_eq!(erased["rejected_rows"], 1, "{out}");
    assert_eq!(erased["landing_rows"], 1, "{out}");
    assert_eq!(erased["exports_cleared"], 1, "{out}");
    assert!(out["not_covered"].as_array().unwrap().len() >= 2);

    // Nothing of hers is left; Bo is untouched.
    for table in [
        "customer_profiles",
        "customer_events",
        "consent_records",
        "consent_history",
        "segment_members",
        "audience_members",
    ] {
        let n = count(
            &mut raw,
            &format!("SELECT count(*) FROM {schema}.{table} WHERE profile_id = 'crm:1'"),
        );
        assert_eq!(n, 0, "{table}");
    }
    assert_eq!(
        count(
            &mut raw,
            &format!("SELECT count(*) FROM {schema}.customer_records WHERE profile_id = 'crm:1'")
        ),
        0
    );
    assert_eq!(
        count(
            &mut raw,
            &format!("SELECT count(*) FROM {schema}.customer_rejects WHERE profile_id = '1'")
        ),
        0
    );
    assert_eq!(
        count(
            &mut raw,
            &format!("SELECT count(*) FROM {landing} WHERE profile_id = '1'")
        ),
        0
    );
    assert_eq!(
        count(
            &mut raw,
            &format!(
                "SELECT count(*) FROM {schema}.identity_keys WHERE source IN ('crm','shop') AND record_id IN ('1','9')"
            )
        ),
        0
    );
    assert_eq!(
        count(
            &mut raw,
            &format!("SELECT count(*) FROM {schema}.exports WHERE content LIKE '%crm:1%'")
        ),
        0
    );
    assert_eq!(
        count(
            &mut raw,
            &format!(
                "SELECT count(*) FROM {schema}.exports WHERE status = 'done' AND content LIKE '%crm:2%'"
            )
        ),
        1,
        "the other export is untouched"
    );
    assert_eq!(
        count(
            &mut raw,
            &format!(
                "SELECT count(*) FROM {schema}.identity_merges WHERE survivor = 'crm:1' OR absorbed = 'crm:1'"
            )
        ),
        0
    );
    assert!(c.profile(ws, "crm:1").unwrap().is_none());
    assert!(c.profile(ws, "crm:2").unwrap().is_some());

    // A cluster built by a merge is erased through the id that was merged in.
    let phone = "+1 415 555 2671";
    c.resolve_record(ws, "crm", "3", &attrs(&[("email", "cy@example.test")]))
        .unwrap();
    c.resolve_record(ws, "shop", "3", &attrs(&[("phone", phone)]))
        .unwrap();
    let r = c
        .resolve_record(
            ws,
            "web",
            "3",
            &attrs(&[("email", "cy@example.test"), ("phone", phone)]),
        )
        .unwrap();
    assert_eq!(
        (r.profile_id.as_str(), r.merged.len()),
        ("crm:3", 1),
        "{r:?}"
    );
    let out = c
        .erase_customer(ws, "shop:3", "shop:3", "admin", "data subject request 43")
        .unwrap();
    assert_eq!(out["erased"]["records"], 3, "{out}");
    assert_eq!(out["erased"]["aliases"], 1, "{out}");
    assert!(c.profile(ws, "crm:3").unwrap().is_none());
    assert!(c.resolve_alias(ws, "shop:3").unwrap().is_none());
    assert_eq!(
        count(
            &mut raw,
            &format!(
                "SELECT count(*) FROM {schema}.identity_merges WHERE survivor = 'crm:3' OR absorbed = 'shop:3'"
            )
        ),
        0
    );
    assert!(
        count(
            &mut raw,
            &format!("SELECT count(*) FROM {schema}.identity_merges WHERE survivor = '[erased]'")
        ) >= 1,
        "the decision stays, redacted"
    );
    assert_eq!(
        count(
            &mut raw,
            &format!("SELECT count(*) FROM {schema}.customer_events WHERE profile_id = 'crm:2'")
        ),
        1
    );
    assert_eq!(
        count(
            &mut raw,
            &format!("SELECT count(*) FROM {landing} WHERE profile_id = '2'")
        ),
        1
    );

    // The decision log is still append-only outside an erasure.
    let refused = raw.batch_execute(&format!("UPDATE {schema}.identity_merges SET rule = 'x'"));
    assert!(refused.is_err(), "the log must stay append-only");

    // The record of the erasure holds a hash, not the id; asking again finds nobody.
    let log = c.erasures(ws, 10).unwrap();
    assert_eq!(log.len(), 2);
    let text = serde_json::to_string(&log).unwrap();
    assert!(
        !text.contains("crm:1") && !text.contains("shop:9") && !text.contains("ada"),
        "{text}"
    );
    assert_eq!(log[0]["subject"].as_str().unwrap().len(), 64);
    assert_eq!(
        c.erase_customer(ws, "crm:1", "crm:1", "admin", "data subject request 42")
            .unwrap_err()
            .code,
        "PLAT-CTL-003"
    );

    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[test]
fn a_bulk_erasure_erases_each_customer_and_reports_the_rest() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_erab_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    for (id, mail) in [("a", "a@x.test"), ("b", "b@x.test"), ("c", "c@x.test")] {
        c.resolve_record(ws, "crm", id, &attrs(&[("email", mail)]))
            .unwrap();
    }
    let ids = |list: &[&str]| list.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
    // Nothing, a short reason or too many are refused before anything is erased.
    assert!(
        c.erase_customers(ws, &[], "admin", "data subject request")
            .is_err()
    );
    assert!(
        c.erase_customers(ws, &ids(&["crm:a"]), "admin", "short")
            .is_err()
    );
    assert!(c.profile(ws, "crm:a").unwrap().is_some());
    let too_many: Vec<String> = (0..201).map(|i| format!("x{i}")).collect();
    assert!(
        c.erase_customers(ws, &too_many, "admin", "data subject request")
            .is_err()
    );

    // Two real ids (one repeated), one that does not exist.
    let out = c
        .erase_customers(
            ws,
            &ids(&["crm:a", "crm:b", "crm:a", "crm:nobody"]),
            "admin",
            "data subject request 77",
        )
        .unwrap();
    assert_eq!(out["erased"], 2, "{out}");
    assert_eq!(out["not_found"], json!(["crm:nobody"]), "{out}");
    assert_eq!(out["failed"], json!([]), "{out}");
    assert!(c.profile(ws, "crm:a").unwrap().is_none());
    assert!(c.profile(ws, "crm:b").unwrap().is_none());
    assert!(c.profile(ws, "crm:c").unwrap().is_some(), "others stay");
    let log = c.erasures(ws, 10).unwrap();
    assert_eq!(log.len(), 2);
    assert!(!serde_json::to_string(&log).unwrap().contains("crm:a"));
    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
