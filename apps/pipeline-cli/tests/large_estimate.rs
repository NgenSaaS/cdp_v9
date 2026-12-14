//! The estimated count past its exact range (E23-2): above 10,000 matches a search reports the
//! planner's estimate and says it is not exact; at or below it, the count is exact.
#![cfg(feature = "it")]
use control::Control;
use control::query::{Count, EXACT_UP_TO, Sort};
use serde_json::{Value, json};

#[test]
fn a_big_match_set_gets_the_planner_estimate_and_a_small_one_the_exact_count() {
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
    let schema = format!("cdp_it_bigest_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    // 60,000 profiles: half in Pune (30,000), one in ten in India (6,000, all of them in Pune),
    // and a hundred in a rare city.
    raw.batch_execute(&format!(
        "SELECT set_config('cdp.workspace', '{ws}', false);
         INSERT INTO {schema}.customer_profiles (workspace, profile_id, attributes)
         SELECT '{ws}', 'p' || g,
                jsonb_build_object('city', CASE WHEN g % 600 = 1 THEN 'Rareville' WHEN g % 2 = 0 THEN 'Pune' ELSE 'Oslo' END,
                                   'country', CASE WHEN g % 10 = 0 THEN 'IN' ELSE 'NO' END)
         FROM generate_series(1, 60000) g;
         ANALYZE {schema}.customer_profiles"
    ))
    .unwrap();
    let search = |c: &mut Control, filter: &Value, count: Count| {
        c.search_customers_counting(ws, Some(filter), &Sort::by_id(), 1, None, count)
            .unwrap()
    };

    let pune = json!({"field": "city", "op": "eq", "value": "Pune"});
    let exact = search(&mut c, &pune, Count::Exact);
    assert_eq!((exact.total, exact.total_exact), (Some(30_000), true));
    let estimated = search(&mut c, &pune, Count::Estimate);
    assert!(
        !estimated.total_exact,
        "past {EXACT_UP_TO} matches the count is an estimate"
    );
    let guess = estimated.total.unwrap();
    assert!(
        (24_000..=36_000).contains(&guess),
        "the planner's estimate is near the true 30,000: {guess}"
    );

    // Up to the limit the estimated count is the exact one.
    for (filter, want) in [
        (
            json!({"field": "country", "op": "eq", "value": "IN"}),
            6_000,
        ),
        (
            json!({"field": "city", "op": "eq", "value": "Rareville"}),
            100,
        ),
    ] {
        let page = search(&mut c, &filter, Count::Estimate);
        assert_eq!(
            (page.total, page.total_exact),
            (Some(want), true),
            "{filter}"
        );
    }

    // A filter nothing matches is exactly zero.
    let none = search(
        &mut c,
        &json!({"field": "city", "op": "eq", "value": "Nowhere"}),
        Count::Estimate,
    );
    assert_eq!((none.total, none.total_exact), (Some(0), true));

    // The estimate is only a count: the page itself is the same either way.
    assert_eq!(estimated.profiles.len(), exact.profiles.len());
    assert_eq!(estimated.profiles[0].id, exact.profiles[0].id);
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
