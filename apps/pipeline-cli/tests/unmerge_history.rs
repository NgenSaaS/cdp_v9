//! Unmerging a whole history (E21-7): every merge that formed a profile is undone, newest first,
//! all or nothing, and the log replays to where the records are.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};

fn attrs(pairs: &[(&str, &str)]) -> Map<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), json!(v)))
        .collect()
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_nested_history_is_undone_in_one_go_and_the_log_replays_to_the_records() {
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
    let schema = format!("cdp_it_hist_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    // Four separate people in four sources.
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
    c.resolve_record(
        ws,
        "web",
        "4",
        &attrs(&[("email", "b@x.test"), ("city", "Lyon")]),
    )
    .unwrap();
    c.resolve_record(
        ws,
        "app",
        "6",
        &attrs(&[("email", "c@x.test"), ("city", "Graz")]),
    )
    .unwrap();
    assert_eq!(c.identity_stats(ws).unwrap().profiles, 4);
    // web:5 joins web:4 to shop:2, then web:3 joins that cluster to crm:1, then app:7 joins app:6.
    c.resolve_record(
        ws,
        "web",
        "5",
        &attrs(&[("email", "b@x.test"), ("phone", "+44 20 7946 0958")]),
    )
    .unwrap();
    c.resolve_record(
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
    c.resolve_record(
        ws,
        "web",
        "8",
        &attrs(&[("email", "a@x.test"), ("country", "GB")]),
    )
    .unwrap();
    c.resolve_record(
        ws,
        "app",
        "7",
        &attrs(&[("email", "c@x.test"), ("city", "Graz")]),
    )
    .unwrap();
    let stats = c.identity_stats(ws).unwrap();
    assert_eq!(
        stats.profiles, 2,
        "one cluster of three originals, and app:6 with app:7"
    );

    // The log, replayed from the start, puts every record it names where it is now.
    let replay = c.replay_identity(ws).unwrap();
    assert_eq!(replay["consistent"], true, "{replay}");
    assert!(replay["merges"].as_u64().unwrap() >= 2, "{replay}");
    assert!(replay["records_checked"].as_u64().unwrap() >= 2, "{replay}");

    // Careless requests change nothing.
    let bad = c.unmerge_history(ws, "crm:1", "ops", "short").unwrap_err();
    assert!(bad[0].message.contains("reason"), "{bad:?}");
    let none = c
        .unmerge_history(ws, "app:6", "ops", "undo the whole history")
        .unwrap();
    assert_eq!(
        none["undone"].as_array().unwrap().len(),
        1,
        "app:6 absorbed app:7 once: {none}"
    );
    assert_eq!(c.identity_stats(ws).unwrap().profiles, 3);
    assert!(
        c.unmerge_history(ws, "app:6", "ops", "undo the whole history")
            .is_err(),
        "nothing left to undo"
    );

    // The big cluster: all the merges that formed it, newest first, in one call.
    let who = c.identity_of(ws, "crm:1").unwrap().unwrap();
    let merges_before: Vec<i64> = who["decisions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|d| d["action"] == "merge")
        .map(|d| d["id"].as_i64().unwrap())
        .collect();
    assert!(merges_before.len() >= 2, "a nested history: {who}");
    let out = c
        .unmerge_history(ws, "crm:1", "ops", "wrong people were merged")
        .unwrap();
    let undone: Vec<i64> = out["undone"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_i64().unwrap())
        .collect();
    assert!(
        undone.windows(2).all(|w| w[0] > w[1]),
        "newest first: {undone:?}"
    );
    assert_eq!(undone.len(), out["restored"].as_array().unwrap().len());
    // The original profiles are back, each with its own values.
    assert_eq!(
        c.identity_stats(ws).unwrap().profiles,
        8,
        "every record that arrived is its own profile again"
    );
    assert_eq!(
        c.profile(ws, "crm:1").unwrap().unwrap().attributes["city"],
        "Rome"
    );
    assert_eq!(
        c.profile(ws, "shop:2").unwrap().unwrap().attributes["city"],
        "Oslo"
    );
    assert_eq!(
        c.profile(ws, "web:4").unwrap().unwrap().attributes["city"],
        "Lyon"
    );
    // Each undone merge is in the log, and the log still replays to where the records are.
    let who = c.identity_of(ws, "crm:1").unwrap().unwrap();
    let unmerges = who["decisions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|d| d["action"] == "unmerge")
        .count();
    assert!(unmerges >= 1, "{who}");
    let replay = c.replay_identity(ws).unwrap();
    assert_eq!(replay["consistent"], true, "{replay}");
    assert!(replay["unmerges"].as_u64().unwrap() >= 3, "{replay}");
    // A record moved without a log line shows up as a difference.
    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "SELECT set_config('cdp.workspace', '{ws}', false);
         UPDATE {schema}.customer_records SET profile_id = 'crm:1' WHERE source = 'shop' AND record_id = '2'"
    ))
    .unwrap();
    let mut c = Control::connect(&url, &schema).unwrap();
    let replay = c.replay_identity(ws).unwrap();
    assert_eq!(replay["consistent"], false, "{replay}");
    assert_eq!(replay["differences"], 1, "{replay}");
    assert!(
        !replay.to_string().contains("record_id"),
        "no record id in the answer"
    );
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
