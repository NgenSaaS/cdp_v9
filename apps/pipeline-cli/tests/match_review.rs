//! Scored matching and its review queue (E21-5, E21-6, E21-8): look-alike profiles are
//! queued with evidence that holds no personal value, approving merges and can be unmerged,
//! rejecting keeps the pair apart, thresholds can be previewed before they are saved, an
//! auto threshold merges without review only when asked, and a scan after nothing changed
//! compares nothing.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};

fn attrs(v: Value) -> Map<String, Value> {
    v.as_object().unwrap().clone()
}

fn record(c: &mut Control, ws: &str, source: &str, id: &str, v: Value) -> String {
    c.resolve_record(ws, source, id, &attrs(v))
        .unwrap_or_else(|e| panic!("{e:?}"))
        .profile_id
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn look_alike_profiles_are_queued_reviewed_merged_and_unmerged() {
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
    let schema = format!("cdp_it_match_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";

    // Robert Johnson in two sources, sharing no email or phone, so exact keys do not link them.
    let crm = record(
        &mut c,
        ws,
        "crm",
        "r1",
        json!({"first_name": "Robert", "last_name": "Johnson", "birth_date": "1985-03-02", "email": "robert.j@one.example", "postal_code": "N1 9GU", "address_line": "4 Mill Road"}),
    );
    let shop = record(
        &mut c,
        ws,
        "shop",
        "s1",
        json!({"first_name": "Bob", "last_name": "Jonhson", "birth_date": "1985-03-02", "email": "bobj@two.example", "postal_code": "n19gu", "address_line": "4 Mill Rd"}),
    );
    assert_ne!(crm, shop, "exact keys must not have linked them");
    // A household member: same surname, address and postcode, other first name and birth date.
    let wife = record(
        &mut c,
        ws,
        "crm",
        "r2",
        json!({"first_name": "Alice", "last_name": "Johnson", "birth_date": "1987-11-20", "email": "alice.j@one.example", "postal_code": "N1 9GU", "address_line": "4 Mill Road"}),
    );
    // Another pair that is not the same person, and one that is, in a second source.
    let ana = record(
        &mut c,
        ws,
        "crm",
        "r3",
        json!({"first_name": "Ana", "last_name": "Silva", "birth_date": "1990-05-05", "email": "ana@one.example", "postal_code": "1000-001", "address_line": "9 Rua Nova"}),
    );
    let ana2 = record(
        &mut c,
        ws,
        "shop",
        "s3",
        json!({"first_name": "Ana", "last_name": "Silva", "birth_date": "1990-05-05", "email": "ana.s@two.example", "postal_code": "1000-001", "address_line": "9 Rua Nova"}),
    );

    // Defaults: review only. Saving a bad configuration is refused.
    assert_eq!(c.match_config(ws).unwrap().auto, None);
    assert!(
        c.put_match_config(ws, "ana", 0.3, None, &Map::new())
            .is_err()
    );
    assert!(
        c.put_match_config(ws, "ana", 0.8, Some(0.7), &Map::new())
            .is_err()
    );
    assert!(
        c.put_match_config(ws, "ana", 0.8, None, &attrs(json!({"shoe": 1})))
            .is_err()
    );

    let scan = c.scan_matches(ws, "ana", false).unwrap();
    assert_eq!((scan.queued, scan.merged), (2, 0), "{scan:?}");
    // Nothing changed since: nothing is compared.
    let again = c.scan_matches(ws, "ana", false).unwrap();
    assert_eq!((again.pairs_compared, again.queued), (0, 0), "{again:?}");

    let (queue, next) = c.match_candidates(ws, "pending", 10, None).unwrap();
    assert_eq!(queue.len(), 2, "{queue:?}");
    assert_eq!(next, None);
    assert!(
        queue[0]["score"].as_f64() >= queue[1]["score"].as_f64(),
        "best first"
    );
    let text = serde_json::to_string(&queue).unwrap();
    for raw in [
        "robert.j@one.example",
        "bobj@two.example",
        "ana.s@two.example",
    ] {
        assert!(
            !text.contains(raw),
            "a personal value is in the queue: {text}"
        );
    }
    let ids: Vec<(String, String)> = queue
        .iter()
        .map(|q| {
            (
                q["a"].as_str().unwrap().to_owned(),
                q["b"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let pair = |x: &str, y: &str| {
        ids.iter()
            .any(|(a, b)| (a == x && b == y) || (a == y && b == x))
    };
    assert!(pair(&crm, &shop) && pair(&ana, &ana2), "{ids:?}");
    assert!(
        !pair(&crm, &wife),
        "the household member must not be queued: {ids:?}"
    );

    // Previewing a stricter threshold shows the effect without saving anything.
    let strict = control::matching::Config {
        review: 0.99,
        ..control::matching::Config::default()
    };
    let preview = c.match_preview(ws, &strict, 1000).unwrap();
    assert!(
        preview["no_longer_queued"].as_i64().unwrap() >= 1,
        "{preview}"
    );
    assert!((c.match_config(ws).unwrap().review - 0.75).abs() < f64::EPSILON);

    // Approve one: the profiles merge, the older one survives, and it is a logged merge.
    let johnson = queue.iter().find(|q| pair_is(q, &crm, &shop)).unwrap()["id"]
        .as_i64()
        .unwrap();
    // A segment that holds everyone: the profile merged away leaves it with the merge (E25-2).
    c.put_segment(ws, "everyone", "ana", None, &json!({}))
        .unwrap();
    c.publish_segment(ws, "everyone", "ana", None).unwrap();
    let everyone = c.evaluate_segment(ws, "everyone").unwrap()["members"]
        .as_i64()
        .unwrap();
    let done = c
        .decide_candidate(ws, johnson, true, "ana", Some("same address and birthday"))
        .unwrap();
    let merge_id = done["merge_id"].as_i64().unwrap();
    let seg = c.segment(ws, "everyone").unwrap().unwrap();
    assert_eq!(seg["member_count"].as_i64(), Some(everyone - 1), "{seg}");
    let again = c.evaluate_segment(ws, "everyone").unwrap();
    assert_eq!(
        (
            again["mode"].clone(),
            again["exited"].clone(),
            again["members"].as_i64()
        ),
        (json!("incremental"), json!(0), Some(everyone - 1)),
        "{again}"
    );
    let log = c
        .segment_history(ws, "everyone", 10, None)
        .unwrap()
        .unwrap();
    assert!(
        log["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|x| x["change"] == "exited"),
        "{log}"
    );
    // The graph shows the merge at the score the pair was queued with, not as a certainty.
    let queued_score = queue.iter().find(|q| pair_is(q, &crm, &shop)).unwrap()["score"]
        .as_f64()
        .unwrap();
    let graph = c.identity_graph(ws, &crm, 1).unwrap().unwrap();
    let edge = graph["edges"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["merge_id"].as_i64() == Some(merge_id))
        .expect("the merge is an edge");
    assert!(
        (edge["confidence"].as_f64().unwrap() - queued_score).abs() < 0.0015,
        "{edge} vs {queued_score}"
    );
    assert!(edge["confidence"].as_f64().unwrap() < 1.0);
    assert!(
        edge["explanation"]
            .as_str()
            .unwrap()
            .contains("approved by a person"),
        "{edge}"
    );
    let id_of = |c: &mut Control, p: &str| c.profile(ws, p).unwrap().unwrap().id;
    assert_eq!(
        id_of(&mut c, &crm),
        id_of(&mut c, &shop),
        "one profile after the merge"
    );
    assert!(
        c.decide_candidate(ws, johnson, true, "ana", None).is_err(),
        "decided twice"
    );
    assert_eq!(
        c.decide_candidate(ws, 99_999, true, "ana", None)
            .unwrap_err()[0]
            .code,
        "PLAT-CTL-003"
    );
    // Unmerging restores both, and the pair is never queued again.
    c.unmerge(ws, merge_id, "ana", "they are two different customers")
        .unwrap();
    assert_ne!(
        id_of(&mut c, &crm),
        id_of(&mut c, &shop),
        "two profiles again"
    );

    // Reject the other: kept apart for good, and labelled.
    let silva = queue.iter().find(|q| pair_is(q, &ana, &ana2)).unwrap()["id"]
        .as_i64()
        .unwrap();
    c.decide_candidate(ws, silva, false, "ana", Some("a different Ana"))
        .unwrap();
    let rescan = c.scan_matches(ws, "ana", true).unwrap();
    assert_eq!(
        rescan.queued, 0,
        "decided pairs are never queued again: {rescan:?}"
    );
    let stats = c.match_stats(ws).unwrap();
    assert_eq!(
        (
            stats["approved"].as_i64(),
            stats["rejected"].as_i64(),
            stats["pending"].as_i64()
        ),
        (Some(1), Some(1), Some(0)),
        "{stats}"
    );

    // The two decisions are labels, so quality can be read off them.
    let q = c.match_quality(ws).unwrap();
    assert_eq!(q["labels"], 2, "{q}");
    assert_eq!(
        q["at_review_threshold"]["precision"].as_f64(),
        Some(0.5),
        "{q}"
    );

    // Another workspace sees none of it.
    let (other, _) = c.match_candidates("globex", "pending", 10, None).unwrap();
    assert_eq!(other, Vec::<Value>::new());

    // With an auto threshold, a new look-alike pair merges without a person, and is logged.
    c.put_match_config(ws, "ana", 0.75, Some(0.9), &Map::new())
        .unwrap();
    let li = record(
        &mut c,
        ws,
        "crm",
        "r4",
        json!({"first_name": "Li", "last_name": "Chen", "birth_date": "1979-09-09", "email": "li@one.example", "postal_code": "2000", "address_line": "1 High St", "phone": ""}),
    );
    let li2 = record(
        &mut c,
        ws,
        "shop",
        "s4",
        json!({"first_name": "Li", "last_name": "Chen", "birth_date": "1979-09-09", "email": "li.chen@two.example", "postal_code": "2000", "address_line": "1 High St"}),
    );
    assert_ne!(li, li2);
    let auto = c.scan_matches(ws, "scheduler", false).unwrap();
    assert_eq!(auto.merged, 1, "{auto:?}");
    let (merged, _) = c.match_candidates(ws, "merged_auto", 10, None).unwrap();
    assert_eq!(merged.len(), 1);
    assert!(merged[0]["merge_id"].as_i64().is_some());
    let graph = c.identity_graph(ws, &li, 1).unwrap().unwrap();
    let auto_edge = graph["edges"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["merge_id"].as_i64() == merged[0]["merge_id"].as_i64())
        .expect("the automatic merge is an edge");
    assert!(
        auto_edge["confidence"].as_f64().unwrap() >= 0.9,
        "{auto_edge}"
    );
    assert!(
        auto_edge["explanation"]
            .as_str()
            .unwrap()
            .contains("without review"),
        "{auto_edge}"
    );

    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

fn pair_is(q: &Value, first: &str, second: &str) -> bool {
    let (left, right) = (q["a"].as_str().unwrap(), q["b"].as_str().unwrap());
    (left == first && right == second) || (left == second && right == first)
}
