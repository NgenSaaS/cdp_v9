//! Audiences (E26) against `PostgreSQL`: only customers who granted the
//! purpose are sent, differences only, replays change nothing, withdrawals
//! become removals, and the destination's count is reconciled.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};

fn put(c: &mut Control, id: &str, city: &str) {
    let map: Map<String, Value> = json!({"city": city}).as_object().unwrap().clone();
    c.put_profile("acme", id, &map)
        .unwrap_or_else(|e| panic!("{e:?}"));
}

fn changes(c: &mut Control, name: &str, id: i64) -> Vec<(String, String)> {
    c.sync_changes("acme", name, id, 100, None)
        .unwrap()
        .unwrap()["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| {
            (
                x["id"].as_str().unwrap().into(),
                x["change"].as_str().unwrap().into(),
            )
        })
        .collect()
}

fn n(v: &Value, key: &str) -> i64 {
    v[key].as_i64().unwrap_or_else(|| panic!("{key} in {v}"))
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn an_audience_sends_only_consenting_customers_and_only_the_differences() {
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
    let schema = format!("cdp_it_aud_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for id in ["a", "b", "c", "d"] {
        put(&mut c, id, "Pune");
    }
    let pull = json!({"kind": "pull"});
    c.put_segment(
        "acme",
        "pune",
        "ana",
        None,
        &json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}}),
    )
    .unwrap();
    c.put_segment("acme", "idea", "ana", None, &json!({}))
        .unwrap();

    // Refusals: unknown segment, bad purpose, a destination that does not exist yet.
    assert!(
        c.put_audience(
            "acme",
            "mail",
            "ana",
            None,
            "nope",
            "marketing_email",
            &pull
        )
        .is_err()
    );
    assert!(
        c.put_audience("acme", "mail", "ana", None, "pune", "Bad Purpose", &pull)
            .is_err()
    );
    assert!(
        c.put_audience(
            "acme",
            "mail",
            "ana",
            None,
            "pune",
            "marketing_email",
            &json!({"kind": "rest"})
        )
        .is_err()
    );
    let (made, created) = c
        .put_audience(
            "acme",
            "mail",
            "ana",
            Some("Email list"),
            "pune",
            "marketing_email",
            &pull,
        )
        .unwrap();
    assert!(created && n(&made, "version") == 1);

    // A draft segment cannot be synced; the failure is kept with its reason.
    assert!(c.sync_audience("acme", "mail", "eve", None).is_err());
    let history = c.audience_syncs("acme", "mail", 10).unwrap().unwrap();
    assert_eq!(history[0]["status"], "failed");
    assert!(
        history[0]["error"].as_str().unwrap().contains("draft"),
        "{history:?}"
    );

    // a and b grant, c withdrew, d was never asked.
    c.publish_segment("acme", "pune", "eve", None).unwrap();
    for (who, status) in [("a", "granted"), ("b", "granted"), ("c", "withdrawn")] {
        c.set_consent("acme", who, "marketing_email", status, "ana", None)
            .unwrap();
    }
    let first = c.sync_audience("acme", "mail", "eve", None).unwrap();
    assert_eq!(
        (
            n(&first, "in_segment"),
            n(&first, "eligible"),
            n(&first, "excluded_no_consent"),
            n(&first, "added"),
            n(&first, "removed"),
            n(&first, "held")
        ),
        (4, 2, 2, 2, 0, 2),
        "withdrawn and never-asked customers are counted, not sent: {first}"
    );
    let id1 = n(&first, "id");
    assert_eq!(
        changes(&mut c, "mail", id1),
        [("a".into(), "add".into()), ("b".into(), "add".into())]
    );

    // Syncing again changes nothing. The same key replays the first answer.
    let again = c.sync_audience("acme", "mail", "eve", None).unwrap();
    assert_eq!(
        (n(&again, "added"), n(&again, "removed"), n(&again, "held")),
        (0, 0, 2)
    );
    c.set_consent(
        "acme",
        "c",
        "marketing_email",
        "granted",
        "ana",
        Some("opted in again"),
    )
    .unwrap();
    let keyed = c
        .sync_audience("acme", "mail", "eve", Some("run-1"))
        .unwrap();
    assert_eq!((n(&keyed, "added"), n(&keyed, "held")), (1, 3));
    let replay = c
        .sync_audience("acme", "mail", "eve", Some("run-1"))
        .unwrap();
    assert_eq!(
        (n(&replay, "id"), replay["replayed"].as_bool()),
        (n(&keyed, "id"), Some(true))
    );
    assert_eq!(
        n(
            &c.audience_syncs("acme", "mail", 50).unwrap().unwrap()[0],
            "id"
        ),
        n(&keyed, "id"),
        "the replay wrote no new sync"
    );

    // A withdrawal becomes a removal; leaving the segment does too.
    c.set_consent("acme", "b", "marketing_email", "withdrawn", "ana", None)
        .unwrap();
    put(&mut c, "a", "Delhi");
    let out = c.sync_audience("acme", "mail", "eve", None).unwrap();
    assert_eq!(
        (n(&out, "added"), n(&out, "removed"), n(&out, "held")),
        (0, 2, 1)
    );
    assert_eq!(
        changes(&mut c, "mail", n(&out, "id")),
        [("a".into(), "remove".into()), ("b".into(), "remove".into())]
    );

    // Reconciliation: the destination's count is kept with the run.
    let ok = c
        .acknowledge_sync("acme", "mail", n(&out, "id"), 1)
        .unwrap();
    assert_eq!(
        (n(&ok, "received"), ok["reconciled"].as_bool()),
        (1, Some(true))
    );
    let off = c
        .acknowledge_sync("acme", "mail", n(&keyed, "id"), 5)
        .unwrap();
    assert_eq!(
        off["reconciled"].as_bool(),
        Some(false),
        "5 received, 3 held"
    );
    assert!(
        c.acknowledge_sync("acme", "mail", n(&out, "id"), -1)
            .is_err()
    );
    assert!(c.acknowledge_sync("acme", "mail", 99_999, 1).is_err());

    // Changing the audience makes a version; other workspaces see nothing.
    let (v2, created) = c
        .put_audience(
            "acme",
            "mail",
            "ana",
            None,
            "idea",
            "marketing_email",
            &pull,
        )
        .unwrap();
    assert!(!created && n(&v2, "version") == 2 && v2["versions"].as_array().unwrap().len() == 2);
    assert_eq!(c.audiences("other").unwrap(), Vec::<Value>::new());
    assert!(c.audience("other", "mail").unwrap().is_none());
    assert!(
        c.sync_changes("other", "mail", n(&out, "id"), 10, None)
            .unwrap()
            .is_none()
    );
    assert!(c.sync_audience("acme", "ghost", "eve", None).is_err());

    // The record of versions and of changes cannot be edited.
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    for table in ["audience_versions", "audience_changes"] {
        assert!(
            raw.batch_execute(&format!(
                "SELECT set_config('cdp.workspace', 'acme', false); DELETE FROM {schema}.{table}"
            ))
            .is_err(),
            "{table} must be append-only"
        );
    }
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
