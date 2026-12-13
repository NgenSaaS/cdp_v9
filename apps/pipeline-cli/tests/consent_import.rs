//! Consent import (E24-4): decisions from another system land row by row, a bad row is
//! reported without stopping the others, a repeat changes nothing, and each change keeps the
//! source as its reason in the history.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};

fn attrs(v: &Value) -> Map<String, Value> {
    v.as_object().unwrap().clone()
}

fn row(id: &str, purpose: &str, status: &str) -> (String, String, String) {
    (id.to_owned(), purpose.to_owned(), status.to_owned())
}

#[test]
fn rows_land_one_by_one_and_a_repeat_changes_nothing() {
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
    let schema = format!("cdp_it_cimp_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    for id in ["c1", "c2"] {
        c.put_profile(ws, id, &attrs(&json!({"city": "Pune"})))
            .unwrap();
    }
    let rows = vec![
        row("c1", "marketing_email", "granted"),
        row("c2", "marketing_email", "withdrawn"),
        row("nobody", "marketing_email", "granted"),
        row("c1", "Bad Purpose", "granted"),
        row("c1", "analytics", "maybe"),
        row("c1", "analytics", "granted"),
    ];
    let (changed, unchanged, errors) = c.import_consent(ws, "ana", "crm", &rows).unwrap();
    assert_eq!((changed, unchanged), (3, 0), "{errors:?}");
    let bad: Vec<usize> = errors.iter().map(|(n, _)| *n).collect();
    assert_eq!(bad, [3, 4, 5], "the refused rows, by number: {errors:?}");
    assert!(errors[0].1.contains("nobody"), "{errors:?}");

    let consent = c.consent_of(ws, "c1").unwrap().unwrap();
    let text = consent.to_string();
    assert!(
        text.contains("imported from crm"),
        "the source is the reason: {text}"
    );
    assert!(text.contains("marketing_email") && text.contains("analytics"));
    // The same file again: nothing changes and nothing new is written to the history.
    let before = c.consent_of(ws, "c1").unwrap().unwrap()["history"]
        .as_array()
        .unwrap()
        .len();
    let (changed, unchanged, errors) = c.import_consent(ws, "ana", "crm", &rows).unwrap();
    assert_eq!((changed, unchanged, errors.len()), (0, 3, 3));
    let after = c.consent_of(ws, "c1").unwrap().unwrap()["history"]
        .as_array()
        .unwrap()
        .len();
    assert_eq!(before, after);
    // A withdrawal in the file takes effect.
    let (changed, _, _) = c
        .import_consent(
            ws,
            "ana",
            "crm",
            &[row("c1", "marketing_email", "withdrawn")],
        )
        .unwrap();
    assert_eq!(changed, 1);
    // Empty, oversized and badly named imports are refused whole.
    assert!(c.import_consent(ws, "ana", "crm", &[]).is_err());
    let many = vec![row("c1", "analytics", "granted"); control::consent::MAX_IMPORT + 1];
    assert!(c.import_consent(ws, "ana", "crm", &many).is_err());
    assert!(c.import_consent(ws, "ana", "Bad Source!", &rows).is_err());
    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
