//! Backfill (E6-5) refuses ranges that would lose or duplicate loaded rows,
//! before connecting to anything.

use pipeline_cli::{Backfill, RunOptions, StateLocation, run_yaml_with};

fn attempt(source: &str, sink: &str) -> String {
    let dir = std::env::temp_dir().join(format!("cdp-backfill-{}", std::process::id()));
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: bf }}\nspec:\n  lifecycle: one_time\n  source: {source}\n  sink: {sink}\n"
    );
    let options = RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        backfill: Some(Backfill {
            from: "2026-11-01".into(),
            to: None,
        }),
        ..RunOptions::default()
    };
    let errors = run_yaml_with(&yaml, &options).expect_err("refused");
    errors[0].code.clone()
}

const INCREMENTAL: &str = "{ connector: postgresql, config: { url: 'postgres://u@localhost/db', table: orders, incremental: { column: updated_at } } }";

#[test]
fn backfills_that_would_lose_or_duplicate_rows_are_refused() {
    assert_eq!(
        attempt(
            "{ connector: csv, config: { path: x.csv } }",
            "{ connector: parquet, config: { path: out.parquet } }"
        ),
        "PLAT-BKF-001",
        "the range is over an incremental cursor"
    );
    assert_eq!(
        attempt(
            INCREMENTAL,
            "{ connector: postgresql, config: { url: 'postgres://u@localhost/db', table: t, keys: [id], mode: replace } }"
        ),
        "PLAT-BKF-002",
        "replace would empty the table"
    );
    assert_eq!(
        attempt(
            INCREMENTAL,
            "{ connector: mysql, config: { url: 'mysql://u@localhost/db', table: t } }"
        ),
        "PLAT-BKF-002",
        "appending would duplicate rows already loaded"
    );
}
