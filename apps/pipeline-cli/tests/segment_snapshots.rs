//! E25-8: a snapshot of a segment is reconciled against its entry and exit log.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};

fn put(c: &mut Control, id: &str, city: &str) {
    let attrs: Map<String, Value> = json!({ "city": city }).as_object().unwrap().clone();
    c.put_profile("acme", id, &attrs).unwrap();
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_snapshot_is_reconciled_against_the_log_and_erasure_is_explained() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_snap_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for n in 0..6 {
        put(
            &mut c,
            &format!("p{n}"),
            if n < 4 { "Pune" } else { "Oslo" },
        );
    }
    let def = json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}});
    c.put_segment("acme", "pune", "ana", None, &def).unwrap();
    c.publish_segment("acme", "pune", "ana", None).unwrap();
    c.evaluate_segment("acme", "pune").unwrap();

    assert!(c.snapshot_segment("acme", "nope", "ana").is_err());
    assert!(c.segment_snapshots("acme", "nope", 10).unwrap().is_none());
    // Before any snapshot there is nothing to reconcile.
    let none = c.segment_snapshots("acme", "pune", 10).unwrap().unwrap();
    assert_eq!(none["snapshots"], json!([]));
    assert!(none["reconciliation"].is_null());

    let first = c.snapshot_segment("acme", "pune", "ana").unwrap();
    assert_eq!(first["member_count"], 4);
    let list = c.segment_snapshots("acme", "pune", 10).unwrap().unwrap();
    let rec = &list["reconciliation"];
    assert_eq!(
        (rec["consistent"].clone(), rec["digest_matches"].clone()),
        (json!(true), json!(true)),
        "{rec}"
    );

    // Two enter, one leaves: the log explains the new size.
    put(&mut c, "p4", "Pune");
    put(&mut c, "p5", "Pune");
    put(&mut c, "p0", "Oslo");
    c.evaluate_segment("acme", "pune").unwrap();
    let rec = c.segment_snapshots("acme", "pune", 10).unwrap().unwrap()["reconciliation"].clone();
    assert_eq!(
        (
            rec["entered_since"].clone(),
            rec["exited_since"].clone(),
            rec["expected"].clone(),
            rec["actual"].clone()
        ),
        (json!(2), json!(1), json!(5), json!(5)),
        "{rec}"
    );
    assert_eq!(rec["consistent"], true);
    assert!(
        rec["digest_matches"].is_null(),
        "members changed, so the digest is not compared"
    );

    // A new snapshot becomes the reference; erasing a member is explained, not drift.
    let second = c.snapshot_segment("acme", "pune", "ana").unwrap();
    assert_eq!(second["member_count"], 5);
    c.erase_customer("acme", "p1", "p1", "root", "erasure test reason")
        .unwrap();
    let rec = c.segment_snapshots("acme", "pune", 10).unwrap().unwrap()["reconciliation"].clone();
    assert_eq!(
        (rec["drift"].clone(), rec["explained_by_erasure"].clone()),
        (json!(-1), json!(true)),
        "{rec}"
    );
    assert_eq!(rec["consistent"], false);
    let list = c.segment_snapshots("acme", "pune", 10).unwrap().unwrap();
    assert_eq!(list["snapshots"].as_array().unwrap().len(), 2);
    assert!(
        !list.to_string().contains("p1"),
        "no customer id is kept: {list}"
    );

    // Overlap of two segments, from their member lists.
    let rest = json!({"filter": {"not": {"or": [{"field": "city", "op": "eq", "value": "Pune"}]}}});
    c.put_segment("acme", "rest", "ana", None, &rest).unwrap();
    c.publish_segment("acme", "rest", "ana", None).unwrap();
    c.evaluate_segment("acme", "rest").unwrap();
    let o = c.segment_overlap("acme", "pune", "rest").unwrap().unwrap();
    assert_eq!(
        (o["both"].clone(), o["either"].clone()),
        (json!(0), json!(5)),
        "{o}"
    );
    c.put_segment("acme", "every", "ana", None, &json!({}))
        .unwrap();
    c.publish_segment("acme", "every", "ana", None).unwrap();
    c.evaluate_segment("acme", "every").unwrap();
    let o = c.segment_overlap("acme", "pune", "every").unwrap().unwrap();
    assert_eq!(
        (o["only_a"].clone(), o["both"].clone(), o["only_b"].clone()),
        (json!(0), json!(4), json!(1)),
        "{o}"
    );
    assert!(c.segment_overlap("acme", "pune", "nope").unwrap().is_none());

    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
