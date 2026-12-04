//! End-to-end pipelines on the `DataFusion` executor (E4-1, E4-2): the planner
//! picks it for relational operators, references come through the
//! platform's connectors, and the run commits like any other.
#![cfg(feature = "datafusion")]

use connectors::formats::ParquetReader;
use data_batch::arrow::compute::concat_batches;
use datafusion::arrow::util::pretty::pretty_format_batches;
use pipeline_cli::{RunOptions, StateLocation, explain_text_yaml, plan_yaml, run_yaml_with};
use std::path::{Path, PathBuf};

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-df-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn path(p: &Path) -> String {
    p.display().to_string().replace('\\', "/")
}

fn pipeline(dir: &Path, profile: &str, transformations: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: regional-sales }}\nspec:\n  profile: {profile}\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations: {transformations}\n  sink: {{ connector: parquet, config: {{ path: '{}' }} }}\n",
        path(&dir.join("orders.csv")),
        path(&dir.join("out.parquet")),
    )
}

#[test]
fn lookup_and_aggregate_run_on_datafusion_and_commit() {
    let dir = scratch("sales");
    std::fs::write(
        dir.join("orders.csv"),
        "order_id,customer,amount\n1,c1,10.50\n2,c2,4.00\n3,c1,1.25\n4,c9,7.00\n5,c3,2.00\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("customers.csv"),
        "id,region,secret_note\nc1,north,x\nc2,south,y\nc3,north,z\n",
    )
    .unwrap();
    let transformations = format!(
        "[{{ type: lookup, with: {{ connector: csv, config: {{ path: '{}' }} }}, key: {{ customer: id }}, fields: [region] }}, {{ type: cast, field: amount, to: float }}, {{ type: aggregate, group_by: [region], measures: [{{ name: orders, function: count }}, {{ name: total, function: sum, field: amount }}] }}]",
        path(&dir.join("customers.csv"))
    );
    let yaml = pipeline(&dir, "standard", &transformations);

    let explain = explain_text_yaml(&yaml).unwrap();
    assert!(explain.contains("Executor: DataFusion"), "{explain}");
    assert!(explain.contains("rejected NativeRust"), "{explain}");

    let options = RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    };
    let report = run_yaml_with(&yaml, &options).unwrap();
    assert_eq!((report.rows_read, report.rows_affected), (5, 3));
    let batches: Vec<_> = ParquetReader::open(&dir.join("out.parquet"), &serde_json::Value::Null)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(
        pretty_format_batches(&[batch]).unwrap().to_string(),
        [
            "+--------+--------+-------+",
            "| region | orders | total |",
            "+--------+--------+-------+",
            "| north  | 3      | 13.75 |",
            "| south  | 1      | 4.0   |",
            "|        | 1      | 7.0   |",
            "+--------+--------+-------+",
        ]
        .join("\n"),
        "the unmatched customer lands in the null region, ordered last"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_lean_profile_refuses_relational_operators_before_reading() {
    let dir = scratch("lean");
    let yaml = pipeline(
        &dir,
        "lean",
        "[{ type: aggregate, group_by: [customer], measures: [{ name: n, function: count }] }]",
    );
    let errors = plan_yaml(&yaml).err().unwrap();
    assert_eq!(errors[0].code, "PLAT-PLAN-004");
    assert!(
        errors[0]
            .message
            .contains("not offered in the lean profile"),
        "{}",
        errors[0].message
    );
    std::fs::remove_dir_all(dir).unwrap();
}
