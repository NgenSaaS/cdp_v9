//! Partitioned Parquet datasets (E12-1) end to end: two runs append to a
//! Hive-partitioned dataset that a query engine reads, each committed by a
//! manifest, with no staging left for readers to see.

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use std::path::{Path, PathBuf};
use std::process::Command;

fn run(dir: &Path, name: &str, csv: &str, lake: &Path) {
    let input = dir.join(format!("{name}.csv"));
    std::fs::write(&input, csv).unwrap();
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations:\n    - {{ type: derive, fields: {{ amount: 'cast(amount as integer)' }} }}\n  sink: {{ connector: parquet, config: {{ path: '{}', partition_by: [region], max_file_rows: 2 }} }}\n",
        input.display(),
        lake.display()
    );
    let file = dir.join(format!("{name}.yaml"));
    std::fs::write(&file, yaml).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .arg("run")
        .arg(&file)
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .env("CDP_STATE_DIR", dir.join("state"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn listing(root: &Path) -> Vec<String> {
    fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(root, &path, out);
            } else {
                out.push(path.strip_prefix(root).unwrap().display().to_string());
            }
        }
    }
    let mut out = Vec::new();
    walk(root, root, &mut out);
    out.sort();
    out
}

#[test]
fn runs_append_partitioned_files_that_a_query_engine_reads() {
    let dir: PathBuf = std::env::temp_dir().join(format!("cdp-dataset-it-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let lake = dir.join("lake/orders");
    run(
        &dir,
        "first",
        "id,region,amount\n1,North,10\n2,South,20\n3,North,30\n4,North,40\n",
        &lake,
    );
    run(
        &dir,
        "second",
        "id,region,amount\n5,South,50\n6,East,60\n",
        &lake,
    );

    let files = listing(&lake);
    assert_eq!(
        files
            .iter()
            .filter(|f| f.starts_with("_manifests/"))
            .count(),
        2,
        "{files:?}"
    );
    assert_eq!(
        files.iter().filter(|f| f.ends_with(".parquet")).count(),
        5,
        "{files:?}"
    );
    assert!(
        files.iter().all(|f| !f.starts_with("_staging")),
        "nothing staged is left"
    );
    assert!(files.iter().any(|f| f.starts_with("region=East/")));

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let rows = runtime.block_on(async {
        let ctx = SessionContext::new();
        let options = ParquetReadOptions::default()
            .table_partition_cols(vec![("region".to_owned(), DataType::Utf8)]);
        ctx.register_parquet("orders", lake.display().to_string(), options)
            .await
            .unwrap();
        ctx.table("orders").await.unwrap().collect().await.unwrap()
    });
    let mut totals = std::collections::BTreeMap::<String, i64>::new();
    for batch in &rows {
        let schema = batch.schema();
        let column = |name: &str| batch.column(schema.index_of(name).unwrap()).clone();
        let regions = datafusion::arrow::compute::cast(&column("region"), &DataType::Utf8).unwrap();
        let regions = regions.as_any().downcast_ref::<StringArray>().unwrap();
        let amounts = column("amount");
        let amounts = amounts.as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..batch.num_rows() {
            *totals.entry(regions.value(i).to_owned()).or_default() += amounts.value(i);
        }
    }
    assert_eq!(
        totals.into_iter().collect::<Vec<_>>(),
        [
            ("East".into(), 60),
            ("North".into(), 80),
            ("South".into(), 70)
        ],
        "region comes from the folder names"
    );
    let _ = std::fs::remove_dir_all(dir);
}
