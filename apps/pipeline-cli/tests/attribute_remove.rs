//! A custom attribute can be removed only when nothing uses it (decision 9: removal yes,
//! rename no). A value on a profile, or a saved search that names it, keeps it in place.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Value, json};

#[test]
fn an_unused_attribute_is_removed_and_a_used_one_is_refused() {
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
    let schema = format!("cdp_it_attr_rm_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    for name in ["x_unused", "x_held", "x_searched"] {
        c.define_custom_attribute(ws, "ana", name, "text", None)
            .unwrap();
    }

    c.remove_custom_attribute(ws, "x_unused").unwrap();
    let names: Vec<String> = c
        .custom_attributes(ws)
        .unwrap()
        .iter()
        .map(|a| a["name"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(names, vec!["x_held", "x_searched"]);
    let gone = c.remove_custom_attribute(ws, "x_unused").unwrap_err();
    assert_eq!(gone[0].code, "PLAT-CTL-003");

    // A profile holds a value.
    let record = json!({"first_name": "Ana", "x_held": "yes"});
    c.resolve_record(ws, "crm", "r1", record.as_object().unwrap())
        .unwrap_or_else(|e| panic!("{e:?}"));
    let held = c.remove_custom_attribute(ws, "x_held").unwrap_err();
    assert_eq!(held[0].code, "PLAT-CUST-002");
    assert!(
        held[0].message.contains("hold a value"),
        "{}",
        held[0].message
    );

    // Another workspace is not affected by this one's values.
    c.define_custom_attribute("globex", "bo", "x_held", "text", None)
        .unwrap();
    c.remove_custom_attribute("globex", "x_held").unwrap();
    let still: Vec<Value> = c.custom_attributes(ws).unwrap();
    assert_eq!(still.len(), 2);
}
