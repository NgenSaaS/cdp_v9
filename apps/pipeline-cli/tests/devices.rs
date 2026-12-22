//! Devices and the people who share them (E33-3).
#![cfg(feature = "it")]
use control::Control;
use control::events::EventInput;
use serde_json::{Map, Value, json};

fn visit(id: &str, profile: &str, device: Option<&str>) -> EventInput {
    EventInput {
        id: Some(id.to_owned()),
        profile_id: profile.to_owned(),
        kind: "visit".to_owned(),
        ts: Some(chrono::Utc::now()),
        properties: device.map_or_else(|| json!({}), |d| json!({ "device_id": d })),
        source: None,
    }
}

fn person(c: &mut Control, ws: &str, id: &str, email: &str) {
    let m: Map<String, Value> = json!({ "email": email }).as_object().unwrap().clone();
    c.put_profile(ws, id, &m).unwrap();
}

#[test]
fn people_who_share_a_device_are_linked_and_a_crowded_device_links_nobody() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_dev_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for (id, mail) in [
        ("p1", "p1@x.test"),
        ("p2", "p2@x.test"),
        ("p3", "p3@x.test"),
    ] {
        person(&mut c, "acme", id, mail);
    }
    let mut events = vec![
        visit("e1", "p1", Some("phone-1")),
        visit("e2", "p1", Some("laptop-1")),
        visit("e3", "p1", None),
        visit("e4", "p2", Some("phone-1")),
        visit("e5", "p2", Some("phone-1")),
        visit("e6", "p3", Some("laptop-1")),
        visit("e7", "p1", Some("kiosk")),
    ];
    // A kiosk seen on many people links none of them.
    for i in 0..6 {
        let id = format!("k{i}");
        person(&mut c, "acme", &id, &format!("{id}@x.test"));
        events.push(visit(&format!("ke{i}"), &id, Some("kiosk")));
    }
    c.append_events("acme", &events).unwrap();

    let out = c.devices_of("acme", "p1", 90).unwrap();
    let devices = out["devices"].as_array().unwrap();
    assert_eq!(
        devices.len(),
        3,
        "phone, laptop and kiosk; the event without a device adds none"
    );
    let shared_widely: Vec<&Value> = devices
        .iter()
        .filter(|d| d["shared_widely"] == true)
        .collect();
    assert_eq!(shared_widely.len(), 1, "only the kiosk");
    assert!(
        !out.to_string().contains("phone-1"),
        "a device id is never returned"
    );
    assert!(!out.to_string().contains("laptop-1"));

    let linked = out["linked"].as_array().unwrap();
    let ids: Vec<&str> = linked
        .iter()
        .map(|l| l["profile_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids.len(),
        2,
        "p2 (phone) and p3 (laptop), none of the kiosk people: {ids:?}"
    );
    assert!(ids.contains(&"p2") && ids.contains(&"p3"));
    assert!(linked.iter().all(|l| l["shared_devices"] == 1));

    // Someone with no device events has none, and the window and workspace are respected.
    let k = c.devices_of("acme", "k0", 90).unwrap();
    assert_eq!(
        k["linked"].as_array().unwrap().len(),
        0,
        "a crowded device links nobody"
    );
    assert_eq!(
        c.devices_of("globex", "p1", 90).unwrap()["devices"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert!(c.devices_of("acme", "", 90).is_err());

    drop(c);
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
