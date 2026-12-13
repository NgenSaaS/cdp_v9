//! Collection counters and the retention of the per-minute table (E19-5).
#![cfg(feature = "it")]

use control::Control;
use control::ingestlog::Delta;
use serde_json::Value;

fn database() -> Option<String> {
    std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
}

#[test]
fn old_minutes_fold_into_totals_and_the_counters_never_drop() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_ingret_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let delta = Delta {
        batches: 1,
        accepted: 5,
        duplicates: 2,
        invalid_batches: 0,
        rate_limited: 1,
        refused_events: 0,
    };
    c.record_ingest("acme", "http", "key-1", delta).unwrap();
    c.record_ingest("beta", "http", "key-2", delta).unwrap();
    // An old minute for acme, as if the table had been collecting for two months.
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "SELECT set_config('cdp.workspace', 'acme', false);
         INSERT INTO {schema}.ingest_stats (workspace, minute, channel, actor, batches, accepted, duplicates, invalid_batches, rate_limited, refused_events, last_at)
         VALUES ('acme', now() - interval '60 days', 'http', 'key-1', 1, 7, 0, 1, 0, 3, now() - interval '60 days')"
    ))
    .unwrap();
    let totals = |c: &mut Control| -> Vec<(String, i64, i64, i64, i64)> {
        c.ingest_totals()
            .unwrap()
            .into_iter()
            .map(|t| {
                (
                    t.workspace,
                    t.accepted,
                    t.duplicates,
                    t.invalid_batches,
                    t.rate_limited,
                )
            })
            .collect()
    };
    let before = totals(&mut c);
    assert_eq!(
        before,
        [("acme".into(), 12, 2, 1, 1), ("beta".into(), 5, 2, 0, 1)],
        "every workspace is counted, whatever the caller's scope"
    );
    assert!(c.prune_ingest_stats(0).is_err());
    assert_eq!(
        c.prune_ingest_stats(30).unwrap(),
        1,
        "one old minute folded"
    );
    assert_eq!(totals(&mut c), before, "totals do not change");
    assert_eq!(c.prune_ingest_stats(30).unwrap(), 0, "nothing more to fold");
    // The monitor window sees only the recent minute, not the rolled-up history.
    let monitor = c.ingestion_monitor("acme", 1440).unwrap();
    assert_eq!(monitor["totals"]["accepted"], 5, "{monitor}");
    drop(c);
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
