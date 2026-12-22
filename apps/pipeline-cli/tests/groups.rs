//! Groups above the person (E33-1): accounts and households read from an open attribute.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};

fn person(c: &mut Control, ws: &str, id: &str, attrs: Value) {
    let m: Map<String, Value> = attrs.as_object().unwrap().clone();
    c.put_profile(ws, id, &m).unwrap();
}

#[test]
fn people_are_grouped_by_an_open_attribute_and_only_that() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_grp_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    c.define_custom_attribute("acme", "ana", "x_company", "text", None)
        .unwrap();
    person(
        &mut c,
        "acme",
        "a1",
        json!({"email": "a1@x.test", "x_company": "initech"}),
    );
    person(
        &mut c,
        "acme",
        "a2",
        json!({"email": "a2@x.test", "x_company": "initech"}),
    );
    person(
        &mut c,
        "acme",
        "a3",
        json!({"email": "a3@x.test", "x_company": "hooli"}),
    );
    person(&mut c, "acme", "a4", json!({"email": "a4@x.test"}));
    person(
        &mut c,
        "globex",
        "g1",
        json!({"email": "g1@x.test", "city": "Oslo"}),
    );

    // Nothing is grouped until a kind is set.
    assert_eq!(c.group_kinds("acme").unwrap().len(), 0);
    assert!(c.groups("acme", "account", 10).is_err());

    // Personal and unknown attributes are refused, and so is an unknown kind.
    for (kind, attr) in [
        ("account", "email"),
        ("account", "address_line"),
        ("account", "nope"),
        ("team", "x_company"),
    ] {
        assert!(
            c.put_group_kind("acme", kind, attr, "eng").is_err(),
            "{kind} {attr}"
        );
    }

    c.put_group_kind("acme", "account", "x_company", "eng")
        .unwrap();
    let kinds = c.group_kinds("acme").unwrap();
    assert_eq!(
        (kinds[0]["groups"].as_i64(), kinds[0]["people"].as_i64()),
        (Some(2), Some(3))
    );

    let groups = c.groups("acme", "account", 10).unwrap();
    assert_eq!(groups[0], json!({"key": "initech", "size": 2}));
    assert_eq!(groups[1], json!({"key": "hooli", "size": 1}));
    assert_eq!(
        c.group_members("acme", "account", "initech", 10).unwrap(),
        ["a1", "a2"]
    );
    assert_eq!(
        c.group_members("acme", "account", "nobody", 10).unwrap(),
        Vec::<String>::new()
    );

    // A person's groups, with sizes; someone with no company has none.
    let of = c.groups_of("acme", "a1").unwrap();
    assert_eq!(
        of,
        [json!({"kind": "account", "attribute": "x_company", "key": "initech", "size": 2})]
    );
    assert_eq!(c.groups_of("acme", "a4").unwrap(), Vec::<Value>::new());

    // A household can use a model attribute that is open; moving company moves group at once.
    c.put_group_kind("acme", "household", "x_company", "eng")
        .unwrap();
    person(
        &mut c,
        "acme",
        "a2",
        json!({"email": "a2@x.test", "x_company": "hooli"}),
    );
    assert_eq!(
        c.group_members("acme", "account", "hooli", 10).unwrap(),
        ["a2", "a3"]
    );

    // Another workspace sees nothing of it.
    assert_eq!(c.group_kinds("globex").unwrap().len(), 0);
    assert_eq!(c.groups_of("globex", "g1").unwrap(), Vec::<Value>::new());

    assert!(c.remove_group_kind("acme", "household").unwrap());
    assert!(!c.remove_group_kind("acme", "household").unwrap());

    drop(c);
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
