//! The customer query model (E23-1) against `PostgreSQL`: filters count the
//! right profiles, stay inside their workspace, and every filter the compiler
//! accepts is valid SQL.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};

fn put(c: &mut Control, ws: &str, id: &str, attrs: &Value) {
    let map: Map<String, Value> = attrs.as_object().unwrap().clone();
    c.put_profile(ws, id, &map)
        .unwrap_or_else(|e| panic!("{e:?}"));
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn filters_count_the_right_profiles_and_stay_in_their_workspace() {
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
    let schema = format!("cdp_it_qry_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    put(
        &mut c,
        "acme",
        "a",
        &json!({"country": "IN", "lifetime_value": 900, "loyalty_tier": "gold", "city": "Pune", "email": "a@mail.org", "birth_date": "1990-05-01"}),
    );
    put(
        &mut c,
        "acme",
        "b",
        &json!({"country": "IN", "lifetime_value": 100, "loyalty_tier": "silver", "city": "100% Chennai"}),
    );
    put(
        &mut c,
        "acme",
        "c",
        &json!({"country": "GB", "lifetime_value": 700, "loyalty_tier": "platinum", "email_verified": true}),
    );
    put(
        &mut c,
        "other",
        "z",
        &json!({"country": "IN", "lifetime_value": 5000}),
    );

    let n = |c: &mut Control, f: Value, reveal: bool| {
        c.count_customers("acme", &f, reveal)
            .unwrap_or_else(|e| panic!("{f}: {e:?}"))
    };
    let leaf =
        |field: &str, op: &str, value: Value| json!({"field": field, "op": op, "value": value});
    assert_eq!(n(&mut c, leaf("country", "eq", json!("IN")), false), 2);
    assert_eq!(
        n(&mut c, leaf("country", "ne", json!("IN")), false),
        1,
        "ne counts a missing value as different"
    );
    assert_eq!(
        n(&mut c, leaf("lifetime_value", "gte", json!(700)), false),
        2
    );
    assert_eq!(
        n(
            &mut c,
            leaf("loyalty_tier", "in", json!(["gold", "platinum"])),
            false
        ),
        2
    );
    assert_eq!(
        n(&mut c, leaf("city", "contains", json!("100%")), false),
        1,
        "% is matched literally"
    );
    assert_eq!(
        n(&mut c, leaf("city", "starts_with", json!("pun")), false),
        1,
        "case-insensitive"
    );
    assert_eq!(
        n(&mut c, leaf("email_verified", "eq", json!(true)), false),
        1
    );
    assert_eq!(n(&mut c, leaf("email", "is_null", json!(true)), false), 2);
    assert_eq!(
        n(&mut c, leaf("birth_date", "lt", json!("2000-01-01")), true),
        1
    );
    assert_eq!(
        n(&mut c, leaf("email", "eq", json!("A@mail.org")), true),
        1,
        "email compares lower-cased"
    );
    assert_eq!(
        n(
            &mut c,
            json!({"and": [leaf("country", "eq", json!("IN")), {"not": leaf("loyalty_tier", "eq", json!("gold"))}]}),
            false
        ),
        1
    );
    assert_eq!(
        n(
            &mut c,
            json!({"or": [leaf("country", "eq", json!("GB")), leaf("city", "eq", json!("Pune"))]}),
            false
        ),
        2
    );
    assert!(
        c.count_customers("acme", &leaf("email", "eq", json!("a@mail.org")), false)
            .is_err(),
        "no reveal, no guessing"
    );
    assert_eq!(
        c.count_customers("other", &leaf("country", "eq", json!("IN")), false)
            .unwrap(),
        1
    );
    assert_eq!(
        c.count_customers("nobody", &leaf("country", "eq", json!("IN")), false)
            .unwrap(),
        0
    );

    // Whatever the compiler accepts, the database accepts.
    let injection = leaf("city", "eq", json!("x'); DROP TABLE x; --"));
    assert_eq!(n(&mut c, injection, false), 0);
    let mut state = 0x2545_F491_4F6C_DD1D_u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let fields = [
        ("country", json!("IN")),
        ("lifetime_value", json!(300)),
        ("birth_date", json!("1999-01-01")),
        ("email_verified", json!(true)),
        ("city", json!("a_b")),
        ("loyalty_tier", json!("gold")),
    ];
    for _ in 0..300 {
        let mut parts = Vec::new();
        for _ in 0..=next() % 3 {
            let (field, value) = &fields[usize::try_from(next() % 6).unwrap()];
            let ops: &[&str] = match field {
                &"lifetime_value" | &"birth_date" => &["eq", "ne", "gt", "gte", "lt", "lte"],
                &"email_verified" => &["eq", "ne"],
                _ => &["eq", "ne", "contains", "starts_with"],
            };
            let op = ops[usize::try_from(next() % ops.len() as u64).unwrap()];
            let value = if matches!(op, "contains" | "starts_with") {
                json!("a")
            } else {
                value.clone()
            };
            parts.push(leaf(field, op, value));
        }
        let f = match next() % 3 {
            0 => json!({"and": parts}),
            1 => json!({"or": parts}),
            _ => json!({"not": {"or": parts}}),
        };
        n(&mut c, f, true);
    }

    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

fn sorted_ids(
    c: &mut Control,
    sort: &control::query::Sort,
    filter: Option<&Value>,
    size: i64,
) -> Vec<String> {
    let mut seen = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let page = c
            .search_customers("acme", filter, sort, size, cursor.as_deref(), false)
            .unwrap_or_else(|e| panic!("{e:?}"));
        seen.extend(page.profiles.iter().map(|p| p.id.clone()));
        match page.next {
            Some(n) => cursor = Some(n),
            None => return seen,
        }
    }
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn search_pages_in_a_stable_order_with_nulls_and_ties() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_srch_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    // 30 profiles: values repeat (ties), every fifth has no lifetime value.
    for i in 0..30 {
        let mut a = json!({"city": format!("city{}", i % 4), "country": "IN"});
        if i % 5 != 0 {
            a["lifetime_value"] = json!((i % 7) * 100);
        }
        put(&mut c, "acme", &format!("p{i:02}"), &a);
    }
    put(&mut c, "other", "zz", &json!({"city": "x"}));
    let asc = control::query::Sort {
        field: "lifetime_value".into(),
        descending: false,
    };
    let desc = control::query::Sort {
        field: "lifetime_value".into(),
        descending: true,
    };
    let by_id = control::query::Sort {
        field: "profile_id".into(),
        descending: false,
    };

    // Whatever the page size, paging returns every profile once, in one order.
    let whole = sorted_ids(&mut c, &asc, None, 500);
    assert_eq!(whole.len(), 30);
    for size in [1, 4, 7, 29, 30] {
        assert_eq!(
            sorted_ids(&mut c, &asc, None, size),
            whole,
            "asc, pages of {size}"
        );
    }
    let whole_desc = sorted_ids(&mut c, &desc, None, 500);
    for size in [1, 3, 8] {
        assert_eq!(
            sorted_ids(&mut c, &desc, None, size),
            whole_desc,
            "desc, pages of {size}"
        );
    }
    // Missing values come last in both directions; ties break on the id.
    assert!(
        whole[24..]
            .iter()
            .all(|id| id[1..].parse::<u32>().unwrap() % 5 == 0),
        "nulls last: {whole:?}"
    );
    assert!(
        whole_desc[24..]
            .iter()
            .all(|id| id[1..].parse::<u32>().unwrap() % 5 == 0)
    );
    assert_eq!(
        sorted_ids(&mut c, &by_id, None, 7)[..3],
        ["p00", "p01", "p02"]
    );

    // A filter narrows it, and the total is exact and ignores paging.
    let f = json!({"field": "city", "op": "eq", "value": "city1"});
    let page = c
        .search_customers("acme", Some(&f), &by_id, 2, None, true)
        .unwrap();
    assert_eq!((page.profiles.len(), page.total), (2, Some(8)));
    assert_eq!(sorted_ids(&mut c, &asc, Some(&f), 3).len(), 8);

    // The start of an id finds profiles; % and _ are literal; nothing else rides along.
    let by_prefix = |c: &mut Control, text: &str| {
        c.search_customers(
            "acme",
            Some(&json!({"id_starts_with": text})),
            &by_id,
            50,
            None,
            true,
        )
    };
    let two = by_prefix(&mut c, "p00").unwrap();
    assert_eq!(two.total, Some(1));
    assert!(by_prefix(&mut c, "p").unwrap().total.unwrap() >= 20);
    assert_eq!(by_prefix(&mut c, "p%").unwrap().total, Some(0));
    assert_eq!(by_prefix(&mut c, "nobody").unwrap().total, Some(0));
    assert!(by_prefix(&mut c, "").is_err());
    assert!(
        c.search_customers(
            "acme",
            Some(&json!({"id_starts_with": "p", "field": "city"})),
            &by_id,
            5,
            None,
            false
        )
        .is_err()
    );

    // A cursor belongs to its sort; nonsense is refused; PII cannot be sorted on.
    let first = c
        .search_customers("acme", None, &asc, 2, None, false)
        .unwrap();
    let cursor = first.next.unwrap();
    assert!(
        c.search_customers("acme", None, &desc, 2, Some(&cursor), false)
            .is_err()
    );
    assert!(
        c.search_customers("acme", None, &asc, 2, Some("not-hex"), false)
            .is_err()
    );
    assert!(
        c.search_customers(
            "acme",
            None,
            &control::query::Sort {
                field: "email".into(),
                descending: false
            },
            2,
            None,
            false
        )
        .is_err()
    );
    assert!(
        c.search_customers(
            "acme",
            None,
            &control::query::Sort {
                field: "nope".into(),
                descending: false
            },
            2,
            None,
            false
        )
        .is_err()
    );

    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

/// Saved searches: private until shared, owner-only changes, checked on save.
#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn saved_searches_are_private_until_shared_and_kept_by_their_owner() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_saved_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    put(
        &mut c,
        "acme",
        "p1",
        &json!({"city": "Pune", "lifetime_value": 300}),
    );
    put(
        &mut c,
        "acme",
        "p2",
        &json!({"city": "Leeds", "lifetime_value": 900}),
    );
    let def = json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}, "sort": {"field": "lifetime_value", "direction": "desc"}});

    let (made, created) = c
        .put_search("acme", "pune", "ana", false, false, Some("Pune"), &def)
        .unwrap();
    assert!(created);
    assert_eq!(made.owner, "ana");
    // Private: only the owner sees it, lists it and runs it.
    assert!(c.search("acme", "pune", "bo").unwrap().is_none());
    assert!(c.searches("acme", "bo").unwrap().is_empty());
    assert_eq!(c.searches("acme", "ana").unwrap().len(), 1);
    // Shared: visible to others, who cannot change or delete it; an admin can.
    c.put_search("acme", "pune", "ana", false, true, None, &def)
        .unwrap();
    let seen = c.search("acme", "pune", "bo").unwrap().unwrap();
    assert!(seen.shared);
    let (filter, sort) = seen.plan().unwrap();
    let page = c
        .search_customers("acme", filter.as_ref(), &sort, 10, None, true)
        .unwrap();
    assert_eq!((page.profiles.len(), page.total), (1, Some(1)));
    let refused = c
        .put_search("acme", "pune", "bo", false, true, None, &def)
        .unwrap_err();
    assert_eq!(refused.code, "PLAT-API-403");
    assert!(c.delete_search("acme", "pune", "bo", false).is_err());
    let (kept, again) = c
        .put_search("acme", "pune", "root", true, true, Some("fixed"), &def)
        .unwrap();
    assert!(!again);
    assert_eq!(kept.owner, "ana", "an admin's edit keeps the owner");
    // A bad definition is not kept; other workspaces see nothing.
    assert!(
        c.put_search(
            "acme",
            "bad",
            "ana",
            false,
            false,
            None,
            &json!({"filter": {"field": "email", "op": "eq", "value": "a@b.org"}})
        )
        .is_err()
    );
    assert!(c.searches("other", "ana").unwrap().is_empty());
    // Folders and tags (E23-3).
    let filed = json!({"folder": "Sales", "tags": ["weekly", "pune"],
        "filter": {"field": "city", "op": "eq", "value": "Pune"}});
    c.put_search("acme", "filed", "ana", false, true, None, &filed)
        .unwrap();
    let names = |v: Vec<control::searches::SavedSearch>| -> Vec<String> {
        v.into_iter().map(|s| s.name).collect()
    };
    assert_eq!(
        names(c.searches_in("acme", "ana", Some("Sales"), None).unwrap()),
        ["filed"]
    );
    assert_eq!(
        names(c.searches_in("acme", "ana", None, Some("weekly")).unwrap()),
        ["filed"]
    );
    assert_eq!(
        names(c.searches_in("acme", "ana", Some("Ops"), None).unwrap()),
        Vec::<String>::new()
    );
    assert_eq!(
        names(
            c.searches_in("acme", "ana", Some("Sales"), Some("nope"))
                .unwrap()
        ),
        Vec::<String>::new()
    );
    for bad in [
        json!({"folder": ""}),
        json!({"tags": ["a", "a"]}),
        json!({"tags": "x"}),
        json!({"folder": 3}),
    ] {
        assert!(
            c.put_search("acme", "badfolder", "ana", false, false, None, &bad)
                .is_err(),
            "{bad}"
        );
    }
    c.delete_search("acme", "filed", "ana", false).unwrap();
    assert!(c.delete_search("acme", "pune", "ana", false).unwrap());
    assert!(!c.delete_search("acme", "pune", "ana", false).unwrap());

    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

/// Consent: changes are kept, repeats are not, and a withdrawal leaves a
/// segment (a consent filter) at once.
#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn consent_is_kept_with_history_and_honoured_by_filters() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_cons_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for id in ["a", "b", "c"] {
        put(&mut c, "acme", id, &json!({"city": "Pune"}));
    }
    let granted = json!({"consent": {"purpose": "marketing_email", "status": "granted"}});
    let withdrawn = json!({"consent": {"purpose": "marketing_email", "status": "withdrawn"}});
    let count = |c: &mut Control, f: &Value| c.count_customers("acme", f, false).unwrap();

    assert!(
        c.set_consent(
            "acme",
            "a",
            "marketing_email",
            "granted",
            "ana",
            Some("signed up")
        )
        .unwrap()
    );
    assert!(
        c.set_consent("acme", "b", "marketing_email", "granted", "ana", None)
            .unwrap()
    );
    assert!(
        !c.set_consent("acme", "a", "marketing_email", "granted", "bo", None)
            .unwrap(),
        "same status writes nothing"
    );
    assert_eq!(
        count(&mut c, &granted),
        2,
        "c was never asked, so is not consent"
    );
    assert_eq!(
        count(
            &mut c,
            &json!({"and": [granted.clone(), {"field": "city", "op": "eq", "value": "Pune"}]})
        ),
        2
    );

    // A withdrawal leaves the segment at once.
    assert!(
        c.set_consent(
            "acme",
            "a",
            "marketing_email",
            "withdrawn",
            "ana",
            Some("asked to stop")
        )
        .unwrap()
    );
    assert_eq!(count(&mut c, &granted), 1);
    assert_eq!(count(&mut c, &withdrawn), 1);
    let found = c.consent_of("acme", "a").unwrap().unwrap();
    assert_eq!(found["purposes"][0]["status"], "withdrawn");
    let history = found["history"].as_array().unwrap();
    assert_eq!(
        history.len(),
        2,
        "grant then withdrawal; the repeat left nothing: {found}"
    );
    assert_eq!(
        (history[0]["status"].as_str(), history[0]["reason"].as_str()),
        (Some("withdrawn"), Some("asked to stop"))
    );
    assert_eq!(history[1]["actor"], "ana");

    // Bad input, other workspaces, and a history nobody can edit.
    assert!(
        c.set_consent("acme", "a", "Bad Purpose", "granted", "ana", None)
            .is_err()
    );
    assert!(
        c.set_consent("acme", "a", "sms", "maybe", "ana", None)
            .is_err()
    );
    assert!(
        c.set_consent("acme", "nobody", "sms", "granted", "ana", None)
            .is_err()
    );
    assert!(c.consent_of("other", "a").unwrap().is_none());
    assert!(
        c.count_customers(
            "acme",
            &json!({"consent": {"purpose": "x", "status": "granted", "extra": 1}}),
            false
        )
        .is_ok(),
        "extra keys inside the spec are ignored"
    );
    assert!(
        c.count_customers("acme", &json!({"consent": {"purpose": "x"}}), false)
            .is_err()
    );
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    assert!(
        raw.batch_execute(&format!(
            "SELECT set_config('cdp.workspace', 'acme', false); DELETE FROM {schema}.consent_history"
        ))
            .is_err()
    );
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

/// Behaviour: did, or did not do, something N times in the last N days,
/// checked against a reference worked out by hand.
#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn behaviour_conditions_match_a_hand_counted_reference() {
    use chrono::{Duration, Utc};
    use control::events::EventInput;
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_beh_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for id in ["a", "b", "c", "d"] {
        put(&mut c, "acme", id, &json!({"city": "Pune"}));
    }
    put(&mut c, "other", "a", &json!({"city": "Pune"}));
    let now = Utc::now();
    let mut n = 0;
    let mut ev = |c: &mut Control, ws: &str, who: &str, kind: &str, days_ago: i64| {
        n += 1;
        c.append_events(
            ws,
            &[EventInput {
                id: Some(format!("e{n}")),
                profile_id: who.to_owned(),
                kind: kind.to_owned(),
                ts: Some(now - Duration::days(days_ago) - Duration::minutes(5)),
                properties: json!({}),
                source: None,
            }],
        )
        .unwrap_or_else(|e| panic!("{e:?}"));
    };
    // a: orders 1, 5, 40 days ago.  b: orders 2 and 3 days ago.
    // c: one login and one order 20 days ago.  d: nothing.
    for d in [1, 5, 40] {
        ev(&mut c, "acme", "a", "order", d);
    }
    for d in [2, 3] {
        ev(&mut c, "acme", "b", "order", d);
    }
    ev(&mut c, "acme", "c", "login", 20);
    ev(&mut c, "acme", "c", "order", 20);
    ev(&mut c, "other", "a", "order", 1);
    let ids = |c: &mut Control, f: &Value| -> Vec<String> {
        c.search_customers(
            "acme",
            Some(f),
            &control::query::Sort::by_id(),
            50,
            None,
            false,
        )
        .unwrap()
        .profiles
        .iter()
        .map(|p| p.id.clone())
        .collect()
    };
    let did = |days: i64, op: &str, v: i64| json!({"event": {"type": "order", "within_days": days, "count": {"op": op, "value": v}}});
    assert_eq!(
        ids(
            &mut c,
            &json!({"event": {"type": "order", "within_days": 30}})
        ),
        ["a", "b", "c"]
    );
    assert_eq!(
        ids(&mut c, &did(30, "gte", 2)),
        ["a", "b"],
        "a: 1 and 5 days ago; the 40-day-old order is outside"
    );
    assert_eq!(
        ids(&mut c, &did(7, "eq", 0)),
        ["c", "d"],
        "did not order in a week"
    );
    assert_eq!(ids(&mut c, &did(365, "gte", 3)), ["a"]);
    assert_eq!(ids(&mut c, &did(30, "lt", 2)), ["c", "d"]);
    assert_eq!(
        ids(
            &mut c,
            &json!({"and": [did(30, "gte", 1), {"not": {"event": {"type": "login", "within_days": 30}}}]})
        ),
        ["a", "b"]
    );
    assert_eq!(
        c.count_customers("acme", &did(3, "gte", 1), false).unwrap(),
        2,
        "a (1 day) and b (2 days); b's 3-day-old order is outside"
    );
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

/// Estimates: exact for a small workspace; for a larger one, a sampled
/// answer whose 95% interval holds the true count.
#[test]
#[allow(clippy::too_many_lines)] // one scenario, read top to bottom
fn audience_estimates_are_exact_when_small_and_bracket_the_truth_when_sampled() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_est_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for i in 0..4000 {
        let city = if i % 4 == 0 { "Pune" } else { "Chennai" };
        put(
            &mut c,
            "acme",
            &format!("p{i:05}"),
            &json!({"city": city, "country": "IN"}),
        );
    }
    put(&mut c, "small", "x", &json!({"city": "Pune"}));
    let pune = json!({"field": "city", "op": "eq", "value": "Pune"});
    let truth = c.count_customers("acme", &pune, false).unwrap();
    assert_eq!(truth, 1000);

    let small = c.estimate_customers("small", &pune, None, None).unwrap();
    assert!(small.exact && (small.estimate, small.low, small.high) == (1, 1, 1));
    let whole = c
        .estimate_customers("acme", &pune, Some(5000), None)
        .unwrap();
    assert!(
        whole.exact && whole.estimate == 1000,
        "a sample as big as the workspace is a count"
    );

    // One sample can land outside its own 95% interval about 1 time in 20, so
    // judge the method over many seeded samples: coverage near 95%, and the
    // middle of the estimates close to the truth.
    let mut covered = 0;
    let mut estimates = Vec::new();
    for seed in 1..=30 {
        let est = c
            .estimate_customers("acme", &pune, Some(500), Some(seed))
            .unwrap();
        assert!(!est.exact && est.total == 4000);
        assert!(
            (300..=700).contains(&est.sampled),
            "about 500 rows read: {}",
            est.sampled
        );
        covered += i32::from(est.low <= truth && truth <= est.high);
        estimates.push(est.estimate);
    }
    assert!(
        covered >= 26,
        "the interval held the truth in {covered} of 30 samples"
    );
    estimates.sort_unstable();
    assert!(
        (estimates[15] - truth).abs() * 10 <= truth,
        "median {} should be near {truth}",
        estimates[15]
    );
    let everyone = c
        .estimate_customers("acme", &Value::Null, Some(500), Some(7))
        .unwrap();
    assert!(everyone.low <= 4000 && 4000 <= everyone.high);
    let none = c
        .estimate_customers(
            "acme",
            &json!({"field": "city", "op": "eq", "value": "Oslo"}),
            Some(500),
            Some(7),
        )
        .unwrap();
    assert_eq!((none.estimate, none.low), (0, 0));
    assert!(
        none.high > 0 && none.high < 40,
        "zero matches still leaves an upper bound: {none:?}"
    );

    // Asking for 5% precision grows the sample until the interval is that narrow (here the
    // workspace is small enough that it ends as an exact count).
    let (precise, met) = c
        .estimate_customers_to("acme", &pune, Some(500), Some(3), 0.05)
        .unwrap();
    assert!(met && precise.sampled > 500, "the sample grew: {precise:?}");
    assert!(
        precise.exact || control::query::relative_half_width(&precise).is_some_and(|w| w <= 0.05)
    );
    assert!(precise.low <= truth && truth <= precise.high);
    assert!(
        c.estimate_customers_to("acme", &pune, None, None, 0.0)
            .is_err()
    );
    assert!(c.estimate_customers("acme", &pune, Some(5), None).is_err());
    assert!(
        c.estimate_customers("acme", &pune, Some(10_000_000), None)
            .is_err()
    );
    assert!(
        c.estimate_customers(
            "acme",
            &json!({"field": "email", "op": "eq", "value": "a@b.c"}),
            None,
            None
        )
        .is_err()
    );
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

/// The read-only SQL view is the query that runs: executing the text it
/// shows, with the values it lists, gives the count the API gives.
#[test]
fn the_sql_shown_is_the_sql_that_runs() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_sql_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for (id, city) in [("a", "Pune"), ("b", "Pune"), ("c", "Delhi")] {
        put(&mut c, "acme", id, &json!({"city": city}));
    }
    c.set_consent("acme", "a", "sms", "granted", "ana", None)
        .unwrap();
    let filter = json!({"and": [
        {"field": "city", "op": "eq", "value": "Pune"},
        {"consent": {"purpose": "sms", "status": "granted"}}
    ]});
    let (sql, params) = control::query::explain(&filter).unwrap();
    assert!(
        !sql.contains("Pune") && !sql.contains("sms"),
        "values are bound, not written: {sql}"
    );
    assert_eq!(params.len(), 3);
    assert_eq!(params[0], json!({"type": "text", "value": "Pune"}));
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute("SELECT set_config('cdp.workspace', 'acme', false)")
        .unwrap();
    let text = sql.replace("{s}", &schema);
    let values: Vec<String> = params
        .iter()
        .map(|p| p["value"].as_str().unwrap().to_owned())
        .collect();
    let workspace = "acme".to_owned();
    let mut args: Vec<&(dyn postgres::types::ToSql + Sync)> = vec![&workspace];
    args.extend(
        values
            .iter()
            .map(|v| v as &(dyn postgres::types::ToSql + Sync)),
    );
    let shown: i64 = raw.query_one(&text, &args).unwrap().get(0);
    assert_eq!(shown, c.count_customers("acme", &filter, false).unwrap());
    assert_eq!(shown, 1);
    assert!(control::query::explain(&json!({"field": "nope", "op": "eq", "value": 1})).is_err());
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
