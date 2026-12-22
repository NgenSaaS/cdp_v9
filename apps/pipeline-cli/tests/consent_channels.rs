//! Consent by purpose and channel (E30-6): a channel purpose needs its own grant, an audience on
//! a channel sends only to people who agreed on that channel, and withdrawing the general purpose
//! withdraws every channel under it.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};

fn put(c: &mut Control, id: &str) {
    let map: Map<String, Value> = json!({"city": "Pune"}).as_object().unwrap().clone();
    c.put_profile("acme", id, &map).unwrap();
}

fn members(c: &mut Control, sync: &Value) -> Vec<String> {
    let id = sync["id"].as_i64().unwrap();
    let mut out: Vec<String> = c
        .sync_changes("acme", "mail", id, 100, None)
        .unwrap()
        .unwrap()["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| {
            format!(
                "{}:{}",
                x["change"].as_str().unwrap(),
                x["id"].as_str().unwrap()
            )
        })
        .collect();
    out.sort();
    out
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_channel_needs_its_own_grant_and_a_general_withdrawal_reaches_every_channel() {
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
    let schema = format!("cdp_it_chan_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for id in ["ada", "bo", "cy", "dee"] {
        put(&mut c, id);
    }
    // Badly formed channel purposes are refused.
    for bad in ["marketing:", ":email", "a:b:c", "Marketing:email"] {
        assert!(
            c.set_consent("acme", "ada", bad, "granted", "ana", None)
                .is_err(),
            "{bad}"
        );
    }
    // ada: general only. bo: email only. cy: general and email. dee: email and sms.
    for (who, purpose) in [
        ("ada", "marketing"),
        ("bo", "marketing:email"),
        ("cy", "marketing"),
        ("cy", "marketing:email"),
        ("dee", "marketing:email"),
        ("dee", "marketing:sms"),
    ] {
        assert!(
            c.set_consent("acme", who, purpose, "granted", "ana", Some("form"))
                .unwrap()
        );
    }
    c.put_segment("acme", "everyone", "ana", None, &json!({}))
        .unwrap();
    c.publish_segment("acme", "everyone", "eve", None).unwrap();
    let pull = json!({"kind": "pull"});
    c.put_audience(
        "acme",
        "mail",
        "ana",
        None,
        "everyone",
        "marketing:email",
        &pull,
    )
    .unwrap();

    // Only people who agreed to email are sent the email audience.
    let first = c.sync_audience("acme", "mail", "eve", None).unwrap();
    assert_eq!(first["eligible"], 3, "{first}");
    assert_eq!(members(&mut c, &first), ["add:bo", "add:cy", "add:dee"]);

    // cy withdraws marketing in general: the email grant goes with it, and the history says why.
    assert!(
        c.set_consent(
            "acme",
            "cy",
            "marketing",
            "withdrawn",
            "ana",
            Some("asked to stop")
        )
        .unwrap()
    );
    let consent = c.consent_of("acme", "cy").unwrap().unwrap();
    let text = consent.to_string();
    assert!(text.contains("withdrawn with marketing"), "{text}");
    let second = c.sync_audience("acme", "mail", "eve", None).unwrap();
    assert_eq!(members(&mut c, &second), ["remove:cy"]);

    // Withdrawing one channel leaves the others: dee drops sms only.
    c.set_consent("acme", "dee", "marketing:sms", "withdrawn", "ana", None)
        .unwrap();
    let third = c.sync_audience("acme", "mail", "eve", None).unwrap();
    assert_eq!(members(&mut c, &third), Vec::<String>::new());

    // A segment filter can ask for the channel too.
    let hit = c.put_segment(
        "acme",
        "emailable",
        "ana",
        None,
        &json!({"filter": {"consent": {"purpose": "marketing:email", "status": "granted"}}}),
    );
    assert!(hit.is_ok(), "{hit:?}");
}
