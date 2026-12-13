//! Indexed attributes (E23-7): an attribute can be given a stored, indexed
//! column; filters, sorts, paging and writes give the same answers before and
//! after, and attributes that must not be indexed are refused.
#![cfg(feature = "it")]
use control::Control;
use control::query::Sort;
use serde_json::{Map, Value, json};

fn attrs(v: Value) -> Map<String, Value> {
    v.as_object().unwrap().clone()
}

fn ids(c: &mut Control, ws: &str, filter: Option<&Value>, sort: &Value, size: i64) -> Vec<String> {
    let sort = Sort::parse(Some(sort)).unwrap();
    let (mut out, mut cursor) = (Vec::new(), None::<String>);
    loop {
        let page = c
            .search_customers(ws, filter, &sort, size, cursor.as_deref(), false)
            .unwrap();
        out.extend(page.profiles.iter().map(|p| p.id.clone()));
        match page.next {
            Some(next) => cursor = Some(next),
            None => return out,
        }
    }
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn an_indexed_attribute_answers_exactly_as_before() {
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
    let schema = format!("cdp_it_pix_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    // Twelve profiles: repeated values, a gap (no value) and a number attribute.
    for i in 0..12 {
        let city = ["Oslo", "Rome", "Lima"][i % 3];
        let mut a = attrs(json!({"city": city, "email_verified": i % 2 == 0}));
        if i % 5 != 4 {
            a.insert("lifetime_value".into(), json!((i * 37) % 11));
        }
        c.put_profile(ws, &format!("p{i:02}"), &a).unwrap();
    }
    let by_ltv_desc = json!({"field": "lifetime_value", "direction": "desc"});
    let by_ltv_asc = json!({"field": "lifetime_value"});
    let by_city = json!({"field": "city"});
    let rome = json!({"field": "city", "op": "eq", "value": "Rome"});
    let many = json!({"field": "lifetime_value", "op": "gte", "value": 4});
    let verified = json!({"field": "email_verified", "op": "eq", "value": true});
    let starts = |v: &str| json!({"field": "city", "op": "starts_with", "value": v});
    let (ro, upper_o, one, none) = (starts("ro"), starts("O"), starts("l"), starts("zz"));
    let before: Vec<Vec<String>> = vec![
        ids(&mut c, ws, Some(&ro), &by_city, 10),
        ids(&mut c, ws, Some(&upper_o), &by_city, 10),
        ids(&mut c, ws, Some(&one), &by_city, 10),
        ids(&mut c, ws, Some(&none), &by_city, 10),
        ids(&mut c, ws, None, &by_ltv_desc, 5),
        ids(&mut c, ws, None, &by_ltv_asc, 3),
        ids(&mut c, ws, None, &by_city, 4),
        ids(&mut c, ws, Some(&rome), &by_ltv_desc, 2),
        ids(&mut c, ws, Some(&many), &by_ltv_asc, 100),
        ids(&mut c, ws, Some(&verified), &by_city, 3),
    ];
    assert_eq!(before[0].len(), 4, "{before:?}");
    assert_eq!(before[2].len(), 4, "{before:?}");
    assert_eq!(before[4].len(), 12, "{before:?}");

    // Refused: not in the model, personal, a date.
    for (name, why) in [
        ("nope", "model"),
        ("email", "personal"),
        ("birth_date", "personal"),
    ] {
        let e = c.index_attribute(ws, name).unwrap_err();
        assert_eq!(e.code, "PLAT-QRY-001", "{name}: {why}");
    }
    let e = c.index_attribute(ws, "lifetime_value").map(|_| ()).err();
    assert!(e.is_none());
    for name in ["city", "email_verified"] {
        let out = c.index_attribute(ws, name).unwrap();
        assert_eq!(out["created"], true, "{out}");
    }
    assert_eq!(c.index_attribute(ws, "city").unwrap()["created"], false);
    assert_eq!(c.prefix_indexed_attributes().unwrap(), ["city"]);
    assert_eq!(
        c.indexed_attributes().unwrap(),
        ["city", "email_verified", "lifetime_value"]
    );

    // The same questions give the same answers, page by page.
    let after: Vec<Vec<String>> = vec![
        ids(&mut c, ws, Some(&ro), &by_city, 10),
        ids(&mut c, ws, Some(&upper_o), &by_city, 10),
        ids(&mut c, ws, Some(&one), &by_city, 10),
        ids(&mut c, ws, Some(&none), &by_city, 10),
        ids(&mut c, ws, None, &by_ltv_desc, 5),
        ids(&mut c, ws, None, &by_ltv_asc, 3),
        ids(&mut c, ws, None, &by_city, 4),
        ids(&mut c, ws, Some(&rome), &by_ltv_desc, 2),
        ids(&mut c, ws, Some(&many), &by_ltv_asc, 100),
        ids(&mut c, ws, Some(&verified), &by_city, 3),
    ];
    assert_eq!(before, after);

    // Writes after the column exists still work, and the new value is found.
    c.put_profile(
        ws,
        "p99",
        &attrs(json!({"city": "Lima", "lifetime_value": 1000})),
    )
    .unwrap();
    let top = ids(&mut c, ws, None, &by_ltv_desc, 1);
    assert_eq!(top[0], "p99");
    c.put_profile(
        ws,
        "p99",
        &attrs(json!({"city": "Oslo", "lifetime_value": 1})),
    )
    .unwrap();
    let rome_now = ids(
        &mut c,
        ws,
        Some(&json!({"field": "city", "op": "eq", "value": "Oslo"})),
        &by_city,
        50,
    );
    assert!(rome_now.contains(&"p99".to_owned()));

    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[test]
fn a_big_table_warns_about_filters_and_sorts_nobody_indexed() {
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
    let schema = format!("cdp_it_warn_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    c.put_profile(
        ws,
        "first",
        &attrs(json!({"city": "Oslo", "lifetime_value": 1})),
    )
    .unwrap();
    let city = json!({"field": "city", "op": "eq", "value": "Oslo"});
    let both = json!({"and": [city, {"field": "lifetime_value", "op": "gte", "value": 0}]});
    let unindexed = |c: &mut Control, f: &Value, sort: &Value| {
        let s = Sort::parse(Some(sort)).unwrap();
        c.search_customers(ws, Some(f), &s, 5, None, false)
            .unwrap()
            .unindexed
    };
    let by_id = json!({"field": "profile_id"});

    // A small table never warns.
    assert_eq!(unindexed(&mut c, &city, &by_id), Vec::<String>::new());

    // Past the threshold it names what is unindexed, and only that.
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "SELECT set_config('cdp.workspace', 'acme', false);
         INSERT INTO {schema}.customer_profiles (workspace, profile_id, attributes)
           SELECT 'acme', 'g' || g, jsonb_build_object('city', 'c' || (g % 50), 'lifetime_value', g % 100)
           FROM generate_series(1, 120000) g;
         ANALYZE {schema}.customer_profiles"
    ))
    .unwrap();
    assert_eq!(unindexed(&mut c, &city, &by_id), ["city"]);
    assert_eq!(
        unindexed(&mut c, &both, &json!({"field": "country"})),
        ["city", "lifetime_value", "country"]
    );
    // Once an attribute is indexed it drops off the list.
    c.index_attribute(ws, "city").unwrap();
    assert_eq!(unindexed(&mut c, &both, &by_id), ["lifetime_value"]);

    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
