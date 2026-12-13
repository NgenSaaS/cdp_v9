//! Scale measurement for scored matching (E21-10). Ignored by default: it builds
//! `CDP_SCALE_PROFILES` synthetic profiles (default 200000, one in ten has a misspelt twin),
//! then times a full scan, an incremental scan with nothing changed, and one with a few
//! hundred new profiles. Run it with `--ignored --nocapture`; the numbers are printed.
#![cfg(feature = "it")]
use control::Control;
use std::time::Instant;

#[test]
#[ignore = "a measurement, not a check"]
fn scan_time_at_scale() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let n: i64 = std::env::var("CDP_SCALE_PROFILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200_000);
    let schema = format!("cdp_scale_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "scale";
    let (mut db, _) = connectors::pg::connect(&url, &serde_json::Value::Null).unwrap();
    let load = |db: &mut postgres::Client, from: i64, to: i64| {
        // Profile i has a surname and birth date drawn from a few thousand values and a
        // postcode from a few hundred, so blocks are realistically crowded. Every tenth
        // profile gets a twin with a misspelt surname and a different email.
        let sql = format!(
            "SELECT set_config('cdp.workspace', '{ws}', false);
             WITH base AS (
               SELECT i, 'sur' || (i * 7919 % 4001) AS sur, 'fn' || (i % 97) AS fnm,
                      (date '1960-01-01' + (i * 31 % 18000)::int)::text AS dob,
                      'PC' || (i % 700) AS pc FROM generate_series({from}::bigint, {to}::bigint) i),
             rows AS (
               SELECT 'p' || i AS id, jsonb_build_object('first_name', fnm, 'last_name', sur,
                      'birth_date', dob, 'postal_code', pc, 'email', 'e' || i || '@a.example') AS a FROM base
               UNION ALL
               SELECT 't' || i, jsonb_build_object('first_name', fnm, 'last_name', sur || 'x',
                      'birth_date', dob, 'postal_code', pc, 'email', 'e' || i || '@b.example') FROM base WHERE i % 10 = 0),
             p AS (INSERT INTO {schema}.customer_profiles (workspace, profile_id, attributes)
                   SELECT '{ws}', id, a FROM rows RETURNING 1)
             INSERT INTO {schema}.customer_records (workspace, source, record_id, profile_id, attributes)
             SELECT '{ws}', 'gen', id, id, a FROM rows;"
        );
        db.batch_execute(&sql).unwrap();
    };
    let t = Instant::now();
    let mut from = 1;
    while from <= n {
        let to = (from + 49_999).min(n);
        load(&mut db, from, to);
        from = to + 1;
    }
    println!("loaded {} profiles in {:?}", n + n / 10, t.elapsed());
    db.batch_execute(&format!(
        "ANALYZE {schema}.customer_profiles; ANALYZE {schema}.customer_records;"
    ))
    .unwrap();

    let t = Instant::now();
    let full = c.scan_matches(ws, "scale", true).unwrap();
    println!("full scan: {:?}  {full:?}", t.elapsed());
    let t = Instant::now();
    let again = c.scan_matches(ws, "scale", false).unwrap();
    println!("incremental, nothing new: {:?}  {again:?}", t.elapsed());
    load(&mut db, n + 1, n + 300);
    let t = Instant::now();
    let few = c.scan_matches(ws, "scale", false).unwrap();
    println!("incremental, 300 new: {:?}  {few:?}", t.elapsed());
    // Peak resident memory of this process (the scan runs in it); Linux only.
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status.lines().filter(|l| l.starts_with("VmHWM")) {
            println!("peak memory of the scanning process: {line}");
        }
    }
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
