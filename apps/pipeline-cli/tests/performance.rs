//! R1 performance acceptance (E1-5, E5-1), run by the `performance` CI job in
//! release mode with `CDP_PERF=1`:
//!
//! * **Bounded memory:** a CSV feed ten times larger must not need
//!   materially more memory (peak RSS from each run's evidence bundle).
//! * **Bulk load:** the `PostgreSQL` COPY sink must load at least five times
//!   faster than row-by-row inserts, measured on the same service.
//!
//! The figures are written to `perf-report.json` in `CDP_PERF_REPORT_DIR`
//! (default: the target temporary directory) for the build's artifacts.
#![cfg(feature = "it")]

use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

fn enabled() -> Option<String> {
    if std::env::var("CDP_PERF").as_deref() != Ok("1") {
        eprintln!("skipping: set CDP_PERF=1 (and build with --release) to run the benchmarks");
        return None;
    }
    Some(std::env::var("CDP_IT_PG_URL").expect("CDP_IT_PG_URL is required"))
}

fn rows() -> usize {
    std::env::var("CDP_PERF_ROWS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(1_000_000)
}

fn write_csv(path: &Path, rows: usize) {
    let mut out = std::io::BufWriter::new(std::fs::File::create(path).unwrap());
    writeln!(out, "id,name,amount,note").unwrap();
    for i in 0..rows {
        writeln!(
            out,
            "{i},customer-{},{}.{:02},\"text, with a comma {i}\"",
            i % 9973,
            i % 100_000,
            i % 100
        )
        .unwrap();
    }
}

/// One run of the CLI in its own process; returns the evidence bundle.
fn run(dir: &Path, name: &str, csv: &Path, table: &str) -> serde_json::Value {
    let yaml = dir.join(format!("{name}.yaml"));
    std::fs::write(
        &yaml,
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations: [{{ type: cast, field: id, to: integer }}, {{ type: cast, field: amount, to: float }}]\n  sink: {{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {table} }} }}\n",
            csv.display()
        ),
    )
    .unwrap();
    let evidence = dir.join(format!("evidence-{name}"));
    let status = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .arg("run")
        .arg(&yaml)
        .env("CDP_EVIDENCE_DIR", &evidence)
        .env("CDP_STATE_DIR", dir.join(format!("state-{name}")))
        .status()
        .unwrap();
    assert!(status.success(), "{name} failed");
    let bundle = walk(&evidence)
        .into_iter()
        .find(|p| p.ends_with("evidence.json"))
        .expect("an evidence bundle");
    serde_json::from_str(&std::fs::read_to_string(bundle).unwrap()).unwrap()
}

fn walk(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.extend(walk(&path));
        } else {
            out.push(path);
        }
    }
    out
}

/// Rows per second for prepared single-row inserts in one transaction.
fn row_insert_rate(db: &mut postgres::Client, table: &str, rows: usize) -> f64 {
    let mut tx = db.transaction().unwrap();
    let insert = tx
        .prepare(&format!(
            "INSERT INTO {table} (id, name, amount, note) VALUES ($1, $2, $3, $4)"
        ))
        .unwrap();
    let started = Instant::now();
    for i in 0..rows {
        let id = i64::try_from(i).unwrap();
        let name = format!("customer-{}", i % 9973);
        #[allow(clippy::cast_precision_loss)]
        let amount = (i % 100_000) as f64 + 0.5;
        let note = format!("text, with a comma {i}");
        tx.execute(&insert, &[&id, &name, &amount, &note]).unwrap();
    }
    tx.commit().unwrap();
    #[allow(clippy::cast_precision_loss)]
    let rate = rows as f64 / started.elapsed().as_secs_f64();
    rate
}

#[test]
fn bounded_memory_and_bulk_load_speed() {
    let Some(url) = enabled() else {
        return;
    };
    let large = rows();
    let small = large / 10;
    let dir = std::env::temp_dir().join(format!("cdp-perf-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut db = connectors::pg::connect(&url, &serde_json::Value::Null)
        .expect("connect")
        .0;
    let tables = ["perf_small", "perf_large", "perf_rows"];
    for table in tables {
        db.batch_execute(&format!(
            "DROP TABLE IF EXISTS {table}; CREATE TABLE {table} (id bigint, name text, amount double precision, note text)"
        ))
        .unwrap();
    }

    let (small_csv, large_csv) = (dir.join("small.csv"), dir.join("large.csv"));
    write_csv(&small_csv, small);
    write_csv(&large_csv, large);
    let small_run = run(&dir, "perf-small", &small_csv, "perf_small");
    let large_run = run(&dir, "perf-large", &large_csv, "perf_large");
    let figure = |e: &serde_json::Value, key: &str| e["resources"][key].as_u64().expect(key);
    assert_eq!(
        large_run["counts"]["written"].as_u64(),
        Some(u64::try_from(large).unwrap())
    );
    let (small_peak, large_peak) = (
        figure(&small_run, "peak_rss_bytes"),
        figure(&large_run, "peak_rss_bytes"),
    );
    let copy_rate = figure(&large_run, "rows_per_second");
    let baseline_rows = (large / 50).clamp(5_000, 50_000);
    let baseline = row_insert_rate(&mut db, "perf_rows", baseline_rows);
    #[allow(clippy::cast_precision_loss)]
    let speedup = copy_rate as f64 / baseline;

    let mut report = String::new();
    let _ = write!(
        report,
        "{{\n  \"rows\": {large},\n  \"small_rows\": {small},\n  \"peak_rss_small_mib\": {},\n  \"peak_rss_large_mib\": {},\n  \"copy_rows_per_second\": {copy_rate},\n  \"row_insert_rows_per_second\": {baseline:.0},\n  \"speedup\": {speedup:.1}\n}}\n",
        small_peak >> 20,
        large_peak >> 20,
    );
    let report_dir = std::env::var("CDP_PERF_REPORT_DIR").map_or_else(
        |_| PathBuf::from(env!("CARGO_TARGET_TMPDIR")),
        PathBuf::from,
    );
    std::fs::create_dir_all(&report_dir).unwrap();
    std::fs::write(report_dir.join("perf-report.json"), &report).unwrap();
    eprintln!("{report}");

    for table in tables {
        db.batch_execute(&format!("DROP TABLE {table}")).unwrap();
    }
    let _ = std::fs::remove_dir_all(&dir);

    // Ten times the rows may cost a little more (allocator, Arrow buffers),
    // never ten times the memory.
    assert!(
        large_peak <= small_peak + small_peak / 2 + (32 << 20),
        "peak memory grew with the input: {report}"
    );
    // E1-6: the run stays inside its profile's memory policy, which its
    // evidence records, and so raises no PLAT-MEM-001 warning.
    let policy = &large_run["resources"]["memory_policy"];
    let limit = policy["memory_limit_mb"]
        .as_u64()
        .expect("memory policy in evidence");
    assert_eq!(
        limit,
        pipeline_model::Profile::Lean
            .memory_policy()
            .memory_limit_mb
    );
    assert!(
        large_peak < limit << 20,
        "peak memory above the Lean profile's {limit} MiB: {report}"
    );
    let warned = large_run["diagnostics"]
        .as_array()
        .is_some_and(|d| d.iter().any(|d| d["code"] == "PLAT-MEM-001"));
    assert!(!warned, "the run was flagged as over its memory budget");
    assert!(speedup >= 5.0, "COPY is less than 5x row inserts: {report}");
}
