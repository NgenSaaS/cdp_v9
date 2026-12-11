//! Continuous lifecycle runner (E11-1): `lifecycle: continuous` with
//! `execution: batch` polls an incremental source every `poll_interval`.
//!
//! Each cycle is an ordinary run, so it resumes from the committed cursor,
//! writes evidence and obeys every guarantee a scheduled run has. The loop
//! adds what a long-running process needs:
//!
//! - **Graceful shutdown:** when `stop` is set, the cycle in flight finishes
//!   and the loop returns; nothing is abandoned half-written.
//! - **Steady cadence:** the next cycle starts one interval after the last one
//!   *started*, so a slow run does not stretch the cadence, and a run longer
//!   than the interval is followed straight away.
//! - **Failure handling:** a source that is unavailable (exit code 4), busy or
//!   an internal error backs off (the interval doubled each time, up to
//!   `backoff_max`) and is retried; after `max_failures` in a row the loop
//!   stops with the last error. A configuration or data problem (exit codes 3
//!   and 5) would repeat forever, so it stops at once.
//! - **No growth:** nothing is carried from one cycle to the next except
//!   counters.

use crate::{RunOptions, exit, validate_yaml_with_params};
use platform_core::Diagnostic;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Raised when a document cannot run continuously.
pub const NOT_CONTINUOUS: &str = "PLAT-CONFIG-020";

/// How the loop is run.
#[derive(Clone)]
pub struct ContinuousOptions {
    pub run: RunOptions,
    /// Set to finish the cycle in flight and return.
    pub stop: Arc<AtomicBool>,
    /// Stop after this many cycles (a test and rehearsal aid).
    pub max_cycles: Option<u64>,
    /// Failed cycles in a row before giving up.
    pub max_failures: u32,
    /// Longest wait after failures.
    pub backoff_max: Duration,
    /// Overrides the document's `poll_interval`.
    pub interval: Option<Duration>,
}

impl Default for ContinuousOptions {
    fn default() -> Self {
        Self {
            run: RunOptions::default(),
            stop: Arc::new(AtomicBool::new(false)),
            max_cycles: None,
            max_failures: 10,
            backoff_max: Duration::from_secs(300),
            interval: None,
        }
    }
}

/// One poll.
#[derive(Clone, Debug, serde::Serialize)]
pub struct Cycle {
    pub number: u64,
    pub rows_read: usize,
    pub rows_written: usize,
    pub checkpoint: Option<String>,
    pub run_id: Option<String>,
    /// The first error's code and message, when the cycle failed.
    pub error: Option<String>,
    pub millis: u128,
}

/// Why the loop ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Ended {
    Stopped,
    MaxCycles,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct ContinuousReport {
    pub cycles: u64,
    pub failed_cycles: u64,
    pub rows_written: u64,
    pub checkpoint: Option<String>,
    pub ended: Ended,
}

fn not_continuous(message: &str) -> Vec<Diagnostic> {
    vec![
        Diagnostic::invalid("spec.lifecycle", message)
            .with_code(NOT_CONTINUOUS)
            .with_remediation(
                "use lifecycle: continuous, execution: batch and a poll_interval such as 30s",
            ),
    ]
}

/// The document's poll interval, or why it cannot run continuously.
fn interval_of(yaml: &str, options: &ContinuousOptions) -> Result<Duration, Vec<Diagnostic>> {
    let (pipeline, _) = validate_yaml_with_params(yaml, &options.run.parameters)?;
    let spec = &pipeline.spec;
    if !matches!(spec.lifecycle, pipeline_model::Lifecycle::Continuous) {
        return Err(not_continuous("run-continuous needs lifecycle: continuous"));
    }
    if matches!(
        spec.execution,
        Some(pipeline_model::ExecutionMode::Streaming)
    ) {
        return Err(not_continuous(
            "streaming execution is served by a CDC or message-bus source, not by polling",
        ));
    }
    if let Some(interval) = options.interval {
        return Ok(interval);
    }
    spec.poll_interval
        .as_deref()
        .and_then(pipeline_model::validation::parse_duration_seconds)
        .map(Duration::from_secs)
        .ok_or_else(|| not_continuous("a continuous batch pipeline needs a poll_interval"))
}

/// Sleeps until `until`, waking often enough to notice a stop request.
fn wait(until: Instant, stop: &AtomicBool) {
    while !stop.load(Ordering::Relaxed) {
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        std::thread::sleep(left.min(Duration::from_millis(100)));
    }
}

/// Runs the pipeline every interval until stopped.
///
/// `on_cycle` sees each cycle as it finishes.
///
/// # Errors
/// Returns the diagnostics when the document cannot run continuously, when a
/// configuration or data error would repeat forever, or when `max_failures`
/// cycles fail in a row.
pub fn run_continuous(
    yaml: &str,
    options: &ContinuousOptions,
    mut on_cycle: impl FnMut(&Cycle),
) -> Result<ContinuousReport, Vec<Diagnostic>> {
    let interval = interval_of(yaml, options)?;
    let mut report = ContinuousReport {
        cycles: 0,
        failed_cycles: 0,
        rows_written: 0,
        checkpoint: None,
        ended: Ended::Stopped,
    };
    let mut failures = 0_u32;
    while !options.stop.load(Ordering::Relaxed) {
        if options.max_cycles.is_some_and(|max| report.cycles >= max) {
            report.ended = Ended::MaxCycles;
            break;
        }
        let started = Instant::now();
        report.cycles += 1;
        let result = crate::run_yaml_with(yaml, &options.run);
        let mut cycle = Cycle {
            number: report.cycles,
            rows_read: 0,
            rows_written: 0,
            checkpoint: None,
            run_id: None,
            error: None,
            millis: started.elapsed().as_millis(),
        };
        let mut delay = interval;
        match result {
            Ok(run) => {
                failures = 0;
                cycle.rows_read = run.rows_read;
                cycle.rows_written = run.rows_written;
                cycle.checkpoint.clone_from(&run.checkpoint);
                cycle.run_id = Some(run.run_id);
                report.rows_written += run.rows_written as u64;
                if run.checkpoint.is_some() {
                    report.checkpoint = run.checkpoint;
                }
            }
            Err(diagnostics) => {
                report.failed_cycles += 1;
                failures += 1;
                cycle.error = diagnostics
                    .iter()
                    .find(|d| d.is_error())
                    .map(|d| format!("{}: {}", d.code, d.message));
                on_cycle(&cycle);
                let code = exit::code(&diagnostics);
                let retryable = matches!(code, exit::UNAVAILABLE | exit::BUSY | exit::INTERNAL);
                if !retryable || failures >= options.max_failures {
                    return Err(diagnostics);
                }
                delay = interval
                    .saturating_mul(1_u32 << failures.min(10))
                    .min(options.backoff_max);
                wait(started + delay, &options.stop);
                continue;
            }
        }
        on_cycle(&cycle);
        wait(started + delay, &options.stop);
    }
    Ok(report)
}
