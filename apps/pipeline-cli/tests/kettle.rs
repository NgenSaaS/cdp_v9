//! `convert-kettle` end to end: the sample estate converts, and the
//! converted pipelines run against `PostgreSQL` with the results Kettle would
//! have produced.

use std::path::{Path, PathBuf};
use std::process::Command;

fn estate() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/kettle/tests/fixtures/estate")
        .canonicalize()
        .unwrap()
}

fn convert(out: &Path) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["convert-kettle", "--timezone", "Asia/Kolkata", "--out"])
        .arg(out)
        .arg(estate())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn converts_the_estate_and_writes_the_report() {
    let out = std::env::temp_dir().join(format!("cdp-kettle-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&out);
    let summary = convert(&out);
    assert!(
        summary.contains("transformations: 3/4 converted without edits (75%)"),
        "{summary}"
    );
    assert!(summary.contains("jobs: 0/1"), "{summary}");
    for file in [
        "load-orders.yaml",
        "daily-sales.yaml",
        "customers.yaml",
        "legacy-scoring.yaml",
        "conversion-report.md",
        "conversion-report.json",
    ] {
        assert!(out.join(file).exists(), "{file}");
    }
    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("conversion-report.json")).unwrap())
            .unwrap();
    assert_eq!(json["transformations"]["converted"], 3);
    assert_eq!(json["blockers"][0][0], "MAIL");
    let missing = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["convert-kettle", "--out"])
        .arg(&out)
        .arg(out.join("conversion-report.md"))
        .output()
        .unwrap();
    assert!(!missing.status.success(), "no Kettle files is an error");
    let _ = std::fs::remove_dir_all(out);
}

#[test]
fn assesses_the_estate_without_converting_it() {
    let out = std::env::temp_dir().join(format!("cdp-kettle-assess-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&out);
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["assess-kettle", "--hours-per-point", "1", "--out"])
        .arg(&out)
        .arg(estate())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let summary = String::from_utf8(output.stdout).unwrap();
    assert!(summary.starts_with("5 files: "), "{summary}");
    for file in ["assessment.md", "assessment.json", "assessment.csv"] {
        assert!(out.join(file).exists(), "{file}");
    }
    assert!(
        !out.join("load-orders.yaml").exists(),
        "an assessment writes no pipelines"
    );
    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("assessment.json")).unwrap())
            .unwrap();
    assert_eq!(json["files"].as_array().unwrap().len(), 5);
    assert_eq!(json["hours_per_point"], 1.0);
    let (hours, score) = (
        json["total_hours"].as_f64().unwrap(),
        json["total_score"].as_f64().unwrap(),
    );
    assert!(
        (hours - score).abs() < 1e-9,
        "{hours} hours for {score} points"
    );
    let scoring = json["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["file"].as_str().unwrap().ends_with("legacy_scoring.ktr"))
        .unwrap();
    assert_eq!(scoring["conversion"], "needs_edits");
    let _ = std::fs::remove_dir_all(out);
}

#[cfg(feature = "it")]
#[test]
fn converted_pipelines_run_against_postgresql() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        eprintln!("skipping: CDP_IT_PG_URL is not set");
        return;
    };
    let mut admin = connectors::pg::connect(&url, &serde_json::Value::Null)
        .unwrap()
        .0;
    admin
        .batch_execute(
            "DROP SCHEMA IF EXISTS sales CASCADE;
             CREATE SCHEMA sales;
             CREATE TABLE sales.orders (order_id bigint PRIMARY KEY, region text,
               ordered_on date, total numeric(14,2), total_with_tax numeric(14,4));
             INSERT INTO sales.orders VALUES (99, 'Old', '2026-01-01', 1, 1);
             CREATE TABLE sales.daily_sales (region text, sale_date date, orders bigint,
               revenue numeric(14,2), PRIMARY KEY (region, sale_date));
             INSERT INTO sales.daily_sales VALUES ('North', '2026-12-05', 7, 70);",
        )
        .unwrap();
    let dir = std::env::temp_dir().join(format!("cdp-kettle-run-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    convert(&dir);
    // The job runs load-orders, then daily-sales.
    for pipeline in ["load-orders", "daily-sales"] {
        let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
            .arg("run")
            .arg(dir.join(format!("{pipeline}.yaml")))
            .env("CDP_SECRET_KETTLE_DWH", &url)
            .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
            .env("CDP_STATE_DIR", dir.join("state"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{pipeline}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let orders: Vec<(i64, String, String, String, String)> = admin
        .query(
            "SELECT order_id, region, ordered_on::text, total::text, total_with_tax::text
             FROM sales.orders ORDER BY order_id",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4)))
        .collect();
    let row = |id: i64, region: &str, total: &str, taxed: &str| {
        (
            id,
            region.to_owned(),
            if id == 4 { "2026-12-04" } else { "2026-12-05" }.to_owned(),
            total.to_owned(),
            taxed.to_owned(),
        )
    };
    assert_eq!(
        orders,
        [
            row(1, "North", "21.00", "24.7800"),
            row(2, "South", "99.99", "117.9882"),
            row(4, "Unknown", "6.00", "7.0800"),
        ],
        "truncate-and-load; CLOSED and zero-quantity rows filtered; unknown region defaulted"
    );
    let daily: Vec<(String, String, i64, String)> = admin
        .query(
            "SELECT region, sale_date::text, orders, revenue::text FROM sales.daily_sales
             ORDER BY region, sale_date",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect();
    assert_eq!(
        daily,
        [
            ("North".into(), "2026-12-05".into(), 1, "21.00".into()),
            ("South".into(), "2026-12-05".into(), 1, "99.99".into()),
            ("Unknown".into(), "2026-12-04".into(), 1, "6.00".into()),
        ],
        "the existing North row is updated, not duplicated"
    );
    admin.batch_execute("DROP SCHEMA sales CASCADE").unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
