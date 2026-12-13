//! Fitting the match weights to labelled pairs (E21-5): a field that agrees as often in
//! non-matches as in matches earns no weight, the fit is a proposal until applied, and
//! applying keeps the thresholds.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};

fn attrs(v: &Value) -> Map<String, Value> {
    v.as_object().unwrap().clone()
}

const FIRST: [&str; 12] = [
    "Alice", "Bernard", "Chloe", "Dmitri", "Elena", "Farid", "Greta", "Hamid", "Ingrid", "Jorge",
    "Katya", "Lucas",
];
const LAST: [&str; 12] = [
    "Abbott",
    "Brandt",
    "Castillo",
    "Dvorak",
    "Eriksen",
    "Faulkner",
    "Grimaldi",
    "Haddad",
    "Ivanova",
    "Jankowski",
    "Kowalczyk",
    "Lindqvist",
];

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn weights_are_fitted_to_the_labels_and_applied_only_when_asked() {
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
    let schema = format!("cdp_it_fit_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";

    // Too few labels: refused with the counts.
    let err = c.fit_match_weights(ws, "ana", false).unwrap_err();
    assert!(err.message.contains("0 and 0"), "{}", err.message);

    // Twelve people each held twice (same birth date, e-mail, phone, address) and twelve
    // different people from one street who share a surname and a postcode. Everyone is in
    // the same postcode, so it says nothing about who is who.
    let mut labels = Vec::new();
    for i in 0..12 {
        let day = format!("19{:02}-0{}-1{}", 60 + i, 1 + i % 9, i % 10);
        let person = json!({
            "first_name": FIRST[i], "last_name": LAST[i], "birth_date": day,
            "email": format!("person{i}@example.test"), "phone": format!("+4420790{i:05}"),
            "postal_code": "N1 9GU", "city": "London",
        });
        c.put_profile(ws, &format!("m{i}a"), &attrs(&person))
            .unwrap();
        c.put_profile(ws, &format!("m{i}b"), &attrs(&person))
            .unwrap();
        labels.push((format!("m{i}a"), format!("m{i}b"), true));

        let relative = json!({
            "first_name": FIRST[(i + 5) % 12], "last_name": LAST[i],
            "birth_date": format!("19{:02}-1{}-2{}", 80 + i, i % 3, i % 8),
            "email": format!("relative{i}@example.test"), "phone": format!("+4420791{i:05}"),
            "postal_code": "N1 9GU", "city": "London",
        });
        c.put_profile(ws, &format!("n{i}a"), &attrs(&person))
            .unwrap();
        c.put_profile(ws, &format!("n{i}b"), &attrs(&relative))
            .unwrap();
        labels.push((format!("n{i}a"), format!("n{i}b"), false));
    }
    c.put_match_labels(ws, "ana", &labels).unwrap();
    let before = c.match_config_view(ws).unwrap();

    let report = c.fit_match_weights(ws, "ana", false).unwrap();
    assert_eq!(report["labels_used"], 24, "{report}");
    assert_eq!(report["applied"], false);
    let w = |field: &str| report["weights"][field]["fitted"].as_f64().unwrap();
    assert!(w("email") > w("postal_code"), "{report}");
    assert!(
        w("postal_code").abs() < f64::EPSILON,
        "agrees everywhere: {report}"
    );
    assert!(w("city").abs() < f64::EPSILON, "{report}");
    assert!(w("birth_date") > 0.0 && w("phone") > 0.0);
    // Both sets separate these pairs; the fit is never worse on them.
    let f1 = |k: &str| {
        let (p, r) = (
            report[k]["precision"].as_f64().unwrap(),
            report[k]["recall"].as_f64().unwrap(),
        );
        2.0 * p * r / (p + r)
    };
    assert!(f1("fitted") + 1e-9 >= f1("current"), "{report}");
    // A report holds weights and scores, never a value.
    let text = report.to_string();
    assert!(
        !text.contains("example.test") && !text.contains("Abbott"),
        "{text}"
    );
    // Nothing was saved.
    assert_eq!(c.match_config_view(ws).unwrap(), before);

    // Applying saves the weights, keeps the thresholds and re-scores the labels.
    let applied = c.fit_match_weights(ws, "ana", true).unwrap();
    assert_eq!(applied["applied"], true);
    let after = c.match_config_view(ws).unwrap();
    assert_eq!(after["review_threshold"], before["review_threshold"]);
    assert_eq!(after["auto_threshold"], before["auto_threshold"]);
    assert_eq!(after["weights"]["postal_code"], 0.0, "{after}");
    assert_ne!(after["weights"], before["weights"]);
    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
