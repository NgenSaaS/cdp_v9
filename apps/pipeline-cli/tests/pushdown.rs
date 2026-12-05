//! Pushdown equivalence (E3-4): with and without pushdown, the same pipeline
//! writes the same rows. Pushdown reads fewer rows where it applies.
#![cfg(feature = "it")]

use connectors::formats::ParquetReader;
use data_batch::arrow::array::{Array, StringArray};
use data_batch::arrow::compute::cast;
use data_batch::arrow::datatypes::DataType;
use pipeline_cli::{RunOptions, StateLocation, run_yaml_with};
use std::path::Path;

fn database() -> Option<String> {
    let url = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
    }
    url
}

/// Every output row as text, sorted, so read order does not matter.
fn rows(path: &Path) -> Vec<String> {
    let mut out = Vec::new();
    for batch in ParquetReader::open(path, &serde_json::Value::Null).unwrap() {
        let batch = batch.unwrap();
        let columns: Vec<StringArray> = batch
            .columns()
            .iter()
            .map(|c| {
                cast(c, &DataType::Utf8)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .clone()
            })
            .collect();
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = columns
                .iter()
                .map(|c| {
                    if c.is_null(row) {
                        "∅".into()
                    } else {
                        c.value(row).to_owned()
                    }
                })
                .collect();
            out.push(cells.join("|"));
        }
    }
    out.sort();
    out
}

const CASES: [(&str, &str); 10] = [
    ("number range", "amount >= 100"),
    (
        "text equality and IN, case-sensitive",
        "region = 'North' or region in ('south', 'East')",
    ),
    (
        "integer, boolean and null test",
        "qty > 2 and active = true and shipped is not null",
    ),
    (
        "timestamp range",
        "created >= '2026-12-01 12:00:00' and created < '2026-12-03'",
    ),
    (
        "date bound and null",
        "shipped <= '2026-12-02' and note is null",
    ),
    (
        "partly pushable (function)",
        "upper(region) = 'NORTH' and amount > 10",
    ),
    (
        "NOT is kept in the pipeline",
        "not (qty = 1) and ratio < 0.5",
    ),
    (
        "varchar inequality and flipped literal",
        "code <> 'A1' and -5 < qty",
    ),
    ("column against column is not pushed", "amount > qty"),
    (
        "float equality and IN on numbers",
        "ratio = 0.25 or qty in (1, 3)",
    ),
];

#[test]
fn pushed_and_unpushed_plans_write_the_same_rows() {
    let Some(url) = database() else {
        return;
    };
    let mut admin = connectors::pg::connect(&url, &serde_json::Value::Null)
        .unwrap()
        .0;
    let table = format!("pushdown_{}", std::process::id());
    admin
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS {table};
             CREATE TABLE {table} (id int8, region text, code varchar(5), amount numeric(10,2),
               qty int4, ratio float8, active bool, shipped date, created timestamp, note text);
             INSERT INTO {table}
             SELECT g,
                    (ARRAY['North','north','NORTH','South','south','East',NULL])[1 + g % 7],
                    (ARRAY['A1','a1','B2',NULL])[1 + g % 4],
                    CASE WHEN g % 9 = 0 THEN NULL ELSE (g * 13.37)::numeric(10,2) END,
                    g % 5,
                    (g % 4) * 0.25,
                    CASE WHEN g % 6 = 0 THEN NULL ELSE g % 2 = 0 END,
                    CASE WHEN g % 8 = 0 THEN NULL ELSE DATE '2026-11-28' + g % 7 END,
                    TIMESTAMP '2026-11-30 06:00:00' + g * INTERVAL '3 hours 7 minutes',
                    CASE WHEN g % 3 = 0 THEN 'gift' END
             FROM generate_series(1, 60) g;"
        ))
        .unwrap();
    let dir = std::env::temp_dir().join(format!("cdp-pushdown-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let options = RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    };
    let mut fewer_rows = 0;
    for (index, (case, expression)) in CASES.iter().enumerate() {
        let mut outputs = Vec::new();
        let mut read = Vec::new();
        for pushdown in [true, false] {
            let out = dir.join(format!("case{index}-{pushdown}.parquet"));
            let project = if index == 0 {
                "\n    - { type: project, mapping: { id: id, amount: amount } }"
            } else {
                ""
            };
            let yaml = format!(
                "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: pd-{index}-{pushdown} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: postgresql, config: {{ url: secret://env/CDP_IT_PG_URL, table: {table}, pushdown: {pushdown} }} }}\n  transformations:\n    - {{ type: filter, expression: \"{expression}\" }}{project}\n  sink: {{ connector: parquet, config: {{ path: '{}' }} }}\n",
                out.display()
            );
            let report = run_yaml_with(&yaml, &options).unwrap_or_else(|e| panic!("{case}: {e:?}"));
            read.push(report.rows_read);
            outputs.push(rows(&out));
        }
        assert!(
            !outputs[1].is_empty() || *case == "column against column is not pushed",
            "{case}: the case selects rows"
        );
        assert_eq!(outputs[0], outputs[1], "{case}: pushed and unpushed differ");
        assert!(read[0] <= read[1], "{case}: pushdown never reads more");
        if read[0] < read[1] {
            fewer_rows += 1;
        }
    }
    assert!(
        fewer_rows >= 7,
        "pushdown should cut the read in most cases: {fewer_rows}"
    );
    admin.batch_execute(&format!("DROP TABLE {table}")).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn explain_shows_the_offer_and_pushdown_false_turns_it_off() {
    let yaml = |pushdown: &str| {
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: pd }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: postgresql, config: {{ url: secret://env/X, table: t{pushdown} }} }}\n  transformations:\n    - {{ type: filter, expression: \"amount > 1 and region = 'N'\" }}\n    - {{ type: project, mapping: {{ id: id }} }}\n  sink: {{ connector: parquet, config: {{ path: out.parquet }} }}\n"
        )
    };
    let planned = pipeline_cli::plan_yaml(&yaml("")).unwrap();
    let text = pipeline_cli::explain::explain_text(&planned);
    assert!(
        text.contains(
            "Pushdown: 2 filter clause(s) offered to the source; columns read: amount, id, region"
        ),
        "{text}"
    );
    assert!(planned.plan.pushed_down);
    let off = pipeline_cli::plan_yaml(&yaml(", pushdown: false")).unwrap();
    assert!(!off.plan.pushed_down);
    assert!(!pipeline_cli::explain::explain_text(&off).contains("Pushdown:"));
}
