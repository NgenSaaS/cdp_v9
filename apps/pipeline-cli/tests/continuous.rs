//! Continuous runner (E11-1): polls, resumes, stops cleanly, and does not grow.

use pipeline_cli::continuous::{ContinuousOptions, Ended, run_continuous};
use pipeline_cli::{RunOptions, StateLocation};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Duration;

fn document(dir: &Path, lifecycle: &str) -> String {
    format!(
        "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: poller }}
spec:
  lifecycle: {lifecycle}
  execution: batch
  poll_interval: 1s
  source: {{ connector: csv, config: {{ path: '{dir}/in.csv' }} }}
  sink: {{ connector: parquet, config: {{ path: '{dir}/out.parquet' }} }}
",
        dir = dir.display()
    )
}

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-cont-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("in.csv"), "id,v\n1,a\n2,b\n3,c\n").unwrap();
    dir
}

fn options(dir: &Path) -> ContinuousOptions {
    ContinuousOptions {
        run: RunOptions {
            state: StateLocation::Directory(dir.join("state")),
            evidence_dir: dir.join("evidence"),
            ..RunOptions::default()
        },
        interval: Some(Duration::from_millis(1)),
        ..ContinuousOptions::default()
    }
}

/// Resident memory of this process in KiB.
fn rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))
        .and_then(|v| v.split_whitespace().next()?.parse().ok())
        .unwrap_or(0)
}

#[test]
fn polls_the_given_number_of_times() {
    let dir = scratch("poll");
    let mut seen = Vec::new();
    let report = run_continuous(
        &document(&dir, "continuous"),
        &ContinuousOptions {
            max_cycles: Some(3),
            ..options(&dir)
        },
        |c| seen.push(c.number),
    )
    .unwrap();
    assert_eq!((report.cycles, report.failed_cycles), (3, 0));
    assert_eq!(report.ended, Ended::MaxCycles);
    assert_eq!(seen, [1, 2, 3]);
    assert_eq!(report.rows_written, 9);
}

#[test]
fn a_stop_request_lets_the_cycle_in_flight_finish() {
    let dir = scratch("stop");
    let opts = options(&dir);
    let stop = opts.stop.clone();
    let report = run_continuous(&document(&dir, "continuous"), &opts, |c| {
        if c.number == 2 {
            stop.store(true, Ordering::Relaxed);
        }
    })
    .unwrap();
    assert_eq!(report.cycles, 2);
    assert_eq!(report.ended, Ended::Stopped);
    assert!(dir.join("out.parquet").exists());
}

#[test]
fn only_continuous_pipelines_run_forever() {
    let dir = scratch("kind");
    let scheduled = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: p }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '*/5 * * * *' }}\n  source: {{ connector: csv, config: {{ path: '{dir}/in.csv' }} }}\n  sink: {{ connector: parquet, config: {{ path: '{dir}/out.parquet' }} }}\n",
        dir = dir.display()
    );
    let error = run_continuous(&scheduled, &options(&dir), |_| {}).unwrap_err();
    assert_eq!(error[0].code, "PLAT-CONFIG-020", "{error:?}");
}

#[test]
fn sigterm_ends_the_process_cleanly_after_the_run_in_flight() {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    let dir = scratch("sigterm");
    let file = dir.join("poller.yaml");
    std::fs::write(&file, document(&dir, "continuous")).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .arg("run-continuous")
        .arg(&file)
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let first = lines.next().unwrap().unwrap();
    assert!(first.starts_with("run 1:"), "{first}");
    let sent = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(sent.success());
    let rest: Vec<String> = lines.map(Result::unwrap).collect();
    let status = child.wait().unwrap();
    assert_eq!(status.code(), Some(0), "{rest:?}");
    assert!(
        rest.last().is_some_and(|l| l.starts_with("stopped after")),
        "{rest:?}"
    );
}

#[test]
fn a_broken_source_stops_at_once_instead_of_retrying_forever() {
    let dir = scratch("broken");
    std::fs::remove_file(dir.join("in.csv")).unwrap();
    let mut cycles = 0;
    let error = run_continuous(&document(&dir, "continuous"), &options(&dir), |_| {
        cycles += 1
    })
    .unwrap_err();
    assert!(
        error
            .first()
            .is_some_and(platform_core::Diagnostic::is_error),
        "{error:?}"
    );
    assert!(cycles <= 10, "{cycles}");
}

#[test]
fn memory_stays_flat_over_many_cycles() {
    let dir = scratch("soak");
    let warm = ContinuousOptions {
        max_cycles: Some(60),
        ..options(&dir)
    };
    run_continuous(&document(&dir, "continuous"), &warm, |_| {}).unwrap();
    let before = rss_kib();
    let long = ContinuousOptions {
        max_cycles: Some(400),
        ..options(&dir)
    };
    run_continuous(&document(&dir, "continuous"), &long, |_| {}).unwrap();
    let grown = rss_kib().saturating_sub(before);
    assert!(grown < 20 * 1024, "grew {grown} KiB over 400 cycles");
}
