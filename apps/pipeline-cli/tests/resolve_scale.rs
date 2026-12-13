//! How fast identity resolution takes records in (E21-3). Ignored by default:
//! `cargo test --release -p pipeline-cli --features it --test resolve_scale -- --ignored --nocapture`.
//! Prints records per second for new people, for duplicates that merge into an existing profile,
//! and for the same record arriving again unchanged.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Map, Value, json};
use std::time::Instant;

fn attrs(email: &str, name: &str) -> Map<String, Value> {
    json!({"email": email, "first_name": name, "city": "Pune"})
        .as_object()
        .unwrap()
        .clone()
}

#[test]
#[ignore = "a measurement, not a check"]
fn resolution_throughput() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let n: usize = std::env::var("RESOLVE_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20_000);
    let schema = format!("cdp_it_rscale_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";

    let t = Instant::now();
    for i in 0..n {
        c.resolve_record(
            ws,
            "crm",
            &format!("c{i}"),
            &attrs(&format!("user{i}@example.test"), "A"),
        )
        .unwrap();
    }
    let new = t.elapsed();

    // The same people again from another source: each record shares an email with an existing
    // profile, so each one joins a cluster.
    let t = Instant::now();
    let mut merged = 0;
    for i in 0..n / 2 {
        let r = c
            .resolve_record(
                ws,
                "web",
                &format!("w{i}"),
                &attrs(&format!("user{i}@example.test"), "A"),
            )
            .unwrap();
        merged += r.merged.len();
    }
    let dup = t.elapsed();

    // The same record arriving unchanged.
    let t = Instant::now();
    for i in 0..n / 2 {
        c.resolve_record(
            ws,
            "crm",
            &format!("c{i}"),
            &attrs(&format!("user{i}@example.test"), "A"),
        )
        .unwrap();
    }
    let again = t.elapsed();

    #[allow(clippy::cast_precision_loss)] // counts are small
    let rate = |count: usize, d: std::time::Duration| (count as f64 / d.as_secs_f64()).round();
    println!(
        "resolve_record, {n} new people:           {:>7.0} records/s ({:.1?})",
        rate(n, new),
        new
    );
    println!(
        "resolve_record, {} joining a cluster:  {:>7.0} records/s ({:.1?}, {merged} merges)",
        n / 2,
        rate(n / 2, dup),
        dup
    );
    println!(
        "resolve_record, {} unchanged again:    {:>7.0} records/s ({:.1?})",
        n / 2,
        rate(n / 2, again),
        again
    );

    drop(c);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
