//! Identity resolution (E21-3, ADR-0014): records that share a normalised key
//! become one profile; the guards keep strangers apart; every decision is
//! explained and the log cannot be rewritten.
#![cfg(feature = "it")]
use control::Control;
use control::identity::MAX_KEY_SHARE;
use serde_json::{Map, Value, json};

fn database() -> Option<String> {
    let url = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
    }
    url
}

fn attrs(pairs: &[(&str, &str)]) -> Map<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), json!(v)))
        .collect()
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn records_that_share_a_key_become_one_profile_and_the_guards_hold() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_idn_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";

    // Ada appears in three sources under three ids, written differently.
    let r = c
        .resolve_record(
            ws,
            "crm",
            "1",
            &attrs(&[
                ("email", "Ada@Example.test"),
                ("phone", "+44 20 7946 0958"),
                ("first_name", "Ada"),
                ("birth_date", "1990-01-02"),
            ]),
        )
        .unwrap();
    assert_eq!(
        (r.profile_id.as_str(), r.record_new, r.merged.len()),
        ("crm:1", true, 0)
    );
    let r = c
        .resolve_record(
            ws,
            "shop",
            "77",
            &attrs(&[
                ("email", " ada@example.test "),
                ("first_name", "Adaline"),
                ("city", "London"),
            ]),
        )
        .unwrap();
    assert_eq!(r.profile_id, "crm:1", "the shared email joins the cluster");
    let r = c
        .resolve_record(
            ws,
            "web",
            "9",
            &attrs(&[
                ("phone", "020 7946 0958"),
                ("country", "GB"),
                ("last_name", "Lovelace"),
            ]),
        )
        .unwrap();
    assert_eq!(
        r.profile_id, "crm:1",
        "the same phone, written nationally, joins it too"
    );
    let ada = c.profile(ws, "crm:1").unwrap().unwrap();
    assert_eq!(
        ada.attributes["first_name"], "Adaline",
        "the most recent record wins an attribute"
    );
    assert_eq!(ada.attributes["last_name"], "Lovelace");
    assert_eq!(ada.attributes["city"], "London");
    assert_eq!(
        ada.attributes["birth_date"], "1990-01-02",
        "nothing is lost"
    );

    // Resolving the same record again changes nothing.
    let version = ada.version;
    let again = c
        .resolve_record(
            ws,
            "crm",
            "1",
            &attrs(&[
                ("email", "Ada@Example.test"),
                ("phone", "+44 20 7946 0958"),
                ("first_name", "Ada"),
                ("birth_date", "1990-01-02"),
            ]),
        )
        .unwrap();
    assert_eq!((again.record_new, again.record_changed), (false, false));
    assert_eq!(c.profile(ws, "crm:1").unwrap().unwrap().version, version);

    // Two profiles that a new record bridges are merged; the oldest id survives.
    c.resolve_record(ws, "crm", "3", &attrs(&[("email", "cy@example.test")]))
        .unwrap();
    c.resolve_record(ws, "shop", "3", &attrs(&[("phone", "+1 415 555 2671")]))
        .unwrap();
    assert!(c.profile(ws, "shop:3").unwrap().is_some());
    let r = c
        .resolve_record(
            ws,
            "web",
            "3",
            &attrs(&[
                ("email", "CY@example.test"),
                ("phone", "(415) 555-2671"),
                ("country", "US"),
            ]),
        )
        .unwrap();
    assert_eq!(r.profile_id, "crm:3");
    assert_eq!(r.merged, ["shop:3"]);
    let via_alias = c.profile(ws, "shop:3").unwrap().unwrap();
    assert_eq!(via_alias.id, "crm:3", "a merged id still resolves");
    assert_eq!(
        c.resolve_alias(ws, "shop:3").unwrap().as_deref(),
        Some("crm:3")
    );
    // The graph hands the console the merge's id, so it can offer an unmerge.
    let graph = c.identity_graph(ws, "crm:3", 1).unwrap().unwrap();
    let merge_edges: Vec<_> = graph["edges"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["rule"] != "record")
        .collect();
    assert!(!merge_edges.is_empty(), "{graph}");
    assert!(
        merge_edges.iter().all(|e| e["merge_id"].is_i64()),
        "{graph}"
    );
    let why = c.identity_of(ws, "crm:3").unwrap().unwrap();
    assert_eq!(why["records"].as_array().unwrap().len(), 3);
    assert_eq!(why["aliases"], json!(["shop:3"]));
    let rules: Vec<_> = why["decisions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["rule"].as_str().unwrap().to_owned())
        .collect();
    assert!(
        rules.iter().any(|r| r == "phone" || r == "email"),
        "{rules:?}"
    );
    assert!(
        // The phone number in full, in the forms it is written in: "415" alone matched the
        // milliseconds of a timestamp now and then.
        !why.to_string().contains("example.test")
            && !why.to_string().contains("4155552671")
            && !why.to_string().contains("555 2671")
            && !why.to_string().contains("555-2671"),
        "no value is returned"
    );

    // Different birth dates keep two people apart even with a shared email.
    c.resolve_record(
        ws,
        "crm",
        "4",
        &attrs(&[("email", "dan@example.test"), ("birth_date", "1970-01-01")]),
    )
    .unwrap();
    let r = c
        .resolve_record(
            ws,
            "shop",
            "4",
            &attrs(&[("email", "dan@example.test"), ("birth_date", "1999-09-09")]),
        )
        .unwrap();
    assert_eq!(r.profile_id, "shop:4");
    assert_eq!(r.blocked.len(), 1, "{r:?}");

    // A key shared too widely links nobody.
    let share = usize::try_from(MAX_KEY_SHARE).unwrap();
    let over = MAX_KEY_SHARE + 1;
    for n in 1..=share + 1 {
        let r = c
            .resolve_record(
                ws,
                "office",
                &n.to_string(),
                &attrs(&[("phone", "+44 20 7946 0001")]),
            )
            .unwrap();
        if n <= share {
            assert_eq!(r.profile_id, "office:1", "record {n} joins the first");
        } else {
            assert_eq!(
                r.profile_id,
                format!("office:{n}"),
                "the record over the limit stays alone"
            );
            assert_eq!(r.oversized, ["phone"]);
        }
    }

    // Placeholders and names never link.
    c.resolve_record(
        ws,
        "crm",
        "p1",
        &attrs(&[("email", "noreply@shop.test"), ("first_name", "Sam")]),
    )
    .unwrap();
    let r = c
        .resolve_record(
            ws,
            "crm",
            "p2",
            &attrs(&[("email", "noreply@shop.test"), ("first_name", "Sam")]),
        )
        .unwrap();
    assert_eq!(r.profile_id, "crm:p2");

    // A second workspace shares nothing.
    c.resolve_record(
        "globex",
        "crm",
        "1",
        &attrs(&[("email", "ada@example.test")]),
    )
    .unwrap();
    assert_eq!(c.identity_stats("globex").unwrap().records, 1);
    assert_eq!(
        c.profile("globex", "crm:1")
            .unwrap()
            .unwrap()
            .attributes
            .len(),
        1
    );

    let stats = c.identity_stats(ws).unwrap();
    assert_eq!(stats.records, 3 + 3 + 2 + over + 2, "{stats:?}");
    assert_eq!(stats.clusters_with_many, 3, "Ada, Cy and the office phone");
    assert_eq!(stats.blocked, 1);
    assert_eq!(stats.oversized_keys, 1);
    assert_eq!(stats.merges, 2 + 2 + (MAX_KEY_SHARE - 1), "{stats:?}");
    assert_eq!(stats.profiles, 1 + 1 + 2 + 2 + 2, "{stats:?}");

    // The decision log cannot be rewritten.
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    for statement in [
        format!("UPDATE {schema}.identity_merges SET rule = 'x'"),
        format!("DELETE FROM {schema}.identity_merges"),
        format!("TRUNCATE {schema}.identity_merges"),
    ] {
        let err = raw.batch_execute(&statement).unwrap_err();
        let message = err
            .as_db_error()
            .map_or_else(|| err.to_string(), |d| d.message().to_owned());
        assert!(message.contains("append-only"), "{statement}: {message}");
    }
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[test]
fn survivorship_rules_pick_each_attribute_and_record_where_it_came_from() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_surv_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    let both = |c: &mut Control| {
        c.resolve_record(
            ws,
            "crm",
            "1",
            &attrs(&[("email", "ada@example.test"), ("city", "London")]),
        )
        .unwrap();
        // The shop record is newer and shares the email.
        c.resolve_record(
            ws,
            "shop",
            "9",
            &attrs(&[("email", "ada@example.test"), ("city", "Leeds")]),
        )
        .unwrap()
    };
    let r = both(&mut c);
    let id = r.profile_id;
    let city = |c: &mut Control| {
        let p = c.identity_of(ws, &id).unwrap().unwrap();
        p["provenance"]["city"].clone()
    };
    // No rules: the newest record wins, and the source is recorded.
    assert_eq!(city(&mut c)["source"], "shop");
    assert_eq!(city(&mut c)["rule"], "recent");

    // The graph explains the links: two records, one profile, no clear key.
    let graph = c.identity_graph(ws, &id, 1).unwrap().unwrap();
    let nodes = graph["nodes"].as_array().unwrap();
    assert_eq!(
        nodes.iter().filter(|n| n["type"] == "record").count(),
        2,
        "{graph}"
    );
    let edges = graph["edges"].as_array().unwrap();
    assert!(
        edges
            .iter()
            .all(|e| e["confidence"] == 1.0 && e["explanation"].is_string()),
        "{graph}"
    );
    assert!(
        !graph.to_string().contains("ada@example.test"),
        "no clear key: {graph}"
    );
    assert!(c.identity_graph(ws, "nobody", 1).unwrap().is_none());

    // Bad rules are refused with a clear code.
    for rules in [
        vec![("nonsense".to_owned(), "recent".to_owned(), vec![])],
        vec![("city".to_owned(), "best".to_owned(), vec![])],
        vec![("city".to_owned(), "trusted".to_owned(), vec![])],
    ] {
        let err = c.put_survivorship(ws, &rules).unwrap_err();
        assert_eq!(err.code, "PLAT-ID-001", "{err:?}");
    }

    // Trust the CRM for city; the next resolve applies it.
    c.put_survivorship(
        ws,
        &[(
            "city".to_owned(),
            "trusted".to_owned(),
            vec!["crm".to_owned()],
        )],
    )
    .unwrap();
    assert_eq!(
        c.survivorship(ws).unwrap()["city"]["sources"],
        json!(["crm"])
    );
    both(&mut c);
    assert_eq!(city(&mut c)["source"], "crm");
    assert_eq!(city(&mut c)["rule"], "trusted");
    let profile = c.profile(ws, &id).unwrap().unwrap();
    assert_eq!(profile.attributes["city"], "London");

    // A trusted source with no value falls back to the newest record.
    c.put_survivorship(
        ws,
        &[(
            "city".to_owned(),
            "trusted".to_owned(),
            vec!["ghost".to_owned()],
        )],
    )
    .unwrap();
    both(&mut c);
    assert_eq!(city(&mut c)["rule"], "recent");

    // Another workspace sees none of these rules.
    assert_eq!(c.survivorship("other").unwrap(), json!({}));

    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_merge_can_be_undone_and_stays_undone() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_unm_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    c.resolve_record(
        ws,
        "crm",
        "1",
        &attrs(&[("email", "a@x.test"), ("city", "Rome")]),
    )
    .unwrap();
    c.resolve_record(
        ws,
        "shop",
        "2",
        &attrs(&[("phone", "+44 20 7946 0958"), ("city", "Oslo")]),
    )
    .unwrap();
    assert_eq!(c.identity_stats(ws).unwrap().profiles, 2);
    // A third record carries both keys and joins the two.
    let bridge = attrs(&[
        ("email", "a@x.test"),
        ("phone", "020 7946 0958"),
        ("country", "GB"),
    ]);
    c.resolve_record(ws, "web", "3", &bridge).unwrap();
    assert_eq!(c.identity_stats(ws).unwrap().profiles, 1);
    let who = c.identity_of(ws, "crm:1").unwrap().unwrap();
    let merge = who["decisions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["action"] == "merge" && d["absorbed"] == "shop:2")
        .expect("the merge is logged");
    let id = merge["id"].as_i64().unwrap();

    // Events recorded under either id are on the survivor's timeline (read through the alias),
    // and each profile gets its own back after an unmerge.
    let event = |profile: &str, id: &str| control::events::EventInput {
        id: Some(id.to_owned()),
        profile_id: profile.to_owned(),
        kind: "visit".to_owned(),
        ts: Some(chrono::Utc::now()),
        properties: json!({}),
        source: None,
    };
    c.append_events(ws, &[event("crm:1", "own"), event("shop:2", "absorbed")])
        .unwrap();
    let timeline = |c: &mut Control, who: &str| -> Vec<String> {
        let q = control::events::EventQuery {
            limit: 50,
            ..Default::default()
        };
        let mut ids: Vec<String> = c
            .profile_events(ws, who, &q)
            .unwrap()
            .into_iter()
            .map(|e| e.id)
            .collect();
        ids.sort();
        ids
    };
    assert_eq!(timeline(&mut c, "crm:1"), ["absorbed", "own"]);

    // A short reason and an unknown merge are refused.
    assert!(c.unmerge(ws, id, "ops", "no").is_err());
    assert!(
        c.unmerge(ws, 999_999, "ops", "wrong customer merged")
            .is_err()
    );

    let out = c.unmerge(ws, id, "ops", "wrong customer merged").unwrap();
    assert_eq!(out["restored"], "shop:2");
    // The original profile of the shop record is back, with its own values.
    let shop = c.profile(ws, "shop:2").unwrap().unwrap();
    assert_eq!(shop.attributes["city"], "Oslo");
    let crm = c.profile(ws, "crm:1").unwrap().unwrap();
    assert_eq!(crm.attributes["city"], "Rome");
    assert_eq!(timeline(&mut c, "crm:1"), ["own"]);
    assert_eq!(timeline(&mut c, "shop:2"), ["absorbed"]);
    assert_eq!(c.identity_stats(ws).unwrap().profiles, 2);
    // The decision log says so, and it cannot be done twice.
    let who = c.identity_of(ws, "crm:1").unwrap().unwrap();
    assert!(
        who["decisions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["action"] == "unmerge")
    );
    assert!(c.unmerge(ws, id, "ops", "wrong customer merged").is_err());
    // The graph no longer draws the merge that was undone, while merges that stand stay.
    let graph = c.identity_graph(ws, "crm:1", 3).unwrap().unwrap();
    let edges = graph["edges"].as_array().unwrap();
    assert!(edges.iter().all(|e| e["from"] != "alias:shop:2"), "{graph}");
    assert!(
        graph["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .all(|n| n["id"] != "alias:shop:2"),
        "{graph}"
    );
    assert!(edges.iter().any(|e| e["from"] == "alias:web:3"), "{graph}");
    // Matching does not put them back together.
    let r = c.resolve_record(ws, "web", "3", &bridge).unwrap();
    assert_eq!(r.profile_id, "crm:1");
    assert!(r.merged.is_empty(), "{:?}", r.merged);
    assert!(
        r.blocked.iter().any(|b| b.contains("separated")),
        "{:?}",
        r.blocked
    );
    assert_eq!(c.identity_stats(ws).unwrap().profiles, 2);
    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn unmerge_hands_back_the_aliases_the_absorbed_profile_held() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_alias_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    c.resolve_record(ws, "crm", "1", &attrs(&[("email", "a@x.test")]))
        .unwrap();
    c.resolve_record(ws, "shop", "2", &attrs(&[("phone", "+44 20 7946 0958")]))
        .unwrap();
    // web:4 is its own profile until web:5 joins it to shop:2, so web:4 becomes an alias of shop:2.
    c.resolve_record(ws, "web", "4", &attrs(&[("email", "b@x.test")]))
        .unwrap();
    c.resolve_record(
        ws,
        "web",
        "5",
        &attrs(&[("email", "b@x.test"), ("phone", "+44 20 7946 0958")]),
    )
    .unwrap();
    // Then a bridge joins that cluster to crm:1; the first cluster is absorbed.
    let r = c
        .resolve_record(
            ws,
            "web",
            "3",
            &attrs(&[
                ("email", "a@x.test"),
                ("phone", "020 7946 0958"),
                ("country", "GB"),
            ]),
        )
        .unwrap();
    assert_eq!(c.identity_stats(ws).unwrap().profiles, 1, "{r:?}");
    let who = c.identity_of(ws, "crm:1").unwrap().unwrap();
    let merge = who["decisions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["action"] == "merge" && d["absorbed"] == "shop:2")
        .expect("shop:2 is absorbed by the bridge")
        .clone();
    let absorbed = merge["absorbed"].as_str().unwrap().to_owned();
    let id = merge["id"].as_i64().unwrap();
    let held: Vec<String> = who["aliases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a.as_str().unwrap().to_owned())
        .collect();
    assert!(held.contains(&absorbed), "{held:?}");
    c.unmerge(ws, id, "ops", "wrong customer merged").unwrap();
    // Every alias that pointed at the absorbed profile before the merge points at it again.
    let back = c.identity_of(ws, &absorbed).unwrap().unwrap();
    let back_aliases = back["aliases"].as_array().unwrap();
    assert!(
        back_aliases.iter().any(|a| a == "web:4"),
        "the absorbed profile has its aliases back: {back:?}"
    );
    for a in back_aliases {
        let a = a.as_str().unwrap();
        assert_eq!(
            c.resolve_alias(ws, a).unwrap().as_deref(),
            Some(absorbed.as_str())
        );
    }
    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

#[test]
fn the_graph_follows_merges_back_as_far_as_asked() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_REQUIRE_ALL is set but CDP_IT_PG_URL is not"
        );
        return;
    };
    let schema = format!("cdp_it_hops_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    let rec = |c: &mut Control, source: &str, id: &str, emails: &[&str]| {
        // Records carry one e-mail; extra keys come from the phone and external id.
        let mut a = serde_json::Map::new();
        a.insert("email".into(), json!(emails[0]));
        if let Some(p) = emails.get(1) {
            a.insert("phone".into(), json!(p));
        }
        c.resolve_record(ws, source, id, &a).unwrap().profile_id
    };
    // p1 (email e1, phone-less), p2 (e2), p3 (e3); then a record linking p2 and p3 (survivor
    // p2, the older), then one linking p1 and p2 (survivor p1).
    let p1 = rec(&mut c, "a", "1", &["e1@example.test"]);
    let p2 = rec(&mut c, "a", "2", &["e2@example.test", "+442079460001"]);
    let p3 = rec(&mut c, "a", "3", &["e3@example.test", "+442079460002"]);
    assert!(p1 != p2 && p2 != p3);
    // Same phone as p2 and p3 would need two phones: link through a record per key instead.
    let mut link = serde_json::Map::new();
    link.insert("email".into(), json!("e3@example.test"));
    link.insert("phone".into(), json!("+442079460001"));
    // (e3's e-mail ties it to p3 and the phone to p2.)
    c.resolve_record(ws, "b", "23", &link).unwrap();
    let mut top = serde_json::Map::new();
    top.insert("email".into(), json!("e1@example.test"));
    top.insert("phone".into(), json!("+442079460001"));
    let survivor = c.resolve_record(ws, "b", "12", &top).unwrap().profile_id;
    assert_eq!(survivor, p1, "the oldest profile survives");

    let one = c.identity_graph(ws, &p1, 1).unwrap().unwrap();
    let labels = |g: &serde_json::Value| -> Vec<String> {
        g["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|n| n["type"] == "merged_profile")
            .map(|n| n["label"].as_str().unwrap().to_owned())
            .collect()
    };
    let first = labels(&one);
    assert!(first.contains(&p2), "p2 merged into p1: {first:?}");
    assert!(
        !first.contains(&p3),
        "p3 merged into p2, one hop further: {first:?}"
    );
    let two = c.identity_graph(ws, &p1, 2).unwrap().unwrap();
    assert!(labels(&two).contains(&p3), "two hops reach p3: {two}");
    let deeper = two["edges"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["hop"] == 2 && e["from"] == format!("alias:{p3}"))
        .expect("an edge from p3 on the second hop");
    assert_eq!(deeper["to"], format!("alias:{p2}"));
    assert!(
        one["edges"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["hop"] != 2),
        "one hop adds no second-hop edge"
    );
    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &serde_json::Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
