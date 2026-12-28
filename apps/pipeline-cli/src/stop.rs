//! Stopping a run that is going (E37-1).
//!
//! A run stops at its next batch, before its sink commits, when someone cancels its job
//! (`POST /v1/runs/{id}/cancel`, `pipeline-cli cancel`) or when it passes its time limit.
//! Nothing is committed and the checkpoint does not move, so the next run reads the same
//! range again, exactly as after a worker crash. A read that is still waiting for its first
//! rows (a long query, an empty topic) is stopped when it returns them.
//!
//! The time limit is `spec.timeout` (`30m`, `6h`), else the worker's `CDP_MAX_RUN_SECONDS`
//! (default a day; `0` sets no default). The worker's value is also the ceiling: a pipeline
//! cannot ask for longer. A streaming pipeline without a `timeout` has no default limit.
use platform_core::Diagnostic;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

/// The code of a run stopped because its job was cancelled.
pub const STOPPED: &str = "PLAT-CTL-006";
/// The code of a run stopped at its time limit.
pub const TIMED_OUT: &str = "PLAT-CTL-007";

/// The worker's default and ceiling, in seconds, when `CDP_MAX_RUN_SECONDS` is not set.
pub const DEFAULT_MAX_RUN_SECONDS: u64 = 86_400;

/// Asks a run to stop. Shared between the run and whoever watches it; the first reason wins.
#[derive(Clone, Debug, Default)]
pub struct StopSignal(Arc<OnceLock<(&'static str, String)>>, Arc<AtomicBool>);

impl StopSignal {
    /// Asks the run to stop, with the code and the reason its error will carry.
    pub fn stop(&self, code: &'static str, reason: impl Into<String>) {
        let _ = self.0.set((code, reason.into()));
        self.1.store(true, Ordering::Relaxed);
    }

    /// A flag that is set when the run is asked to stop, for a source that waits on its reader
    /// (`platform_core::cancel`, E37-7).
    #[must_use]
    pub fn flag(&self) -> Arc<AtomicBool> {
        self.1.clone()
    }

    /// Why the run was asked to stop, if it was.
    #[must_use]
    pub fn reason(&self) -> Option<&str> {
        self.0.get().map(|(_, reason)| reason.as_str())
    }

    /// Fails once the run has been asked to stop.
    ///
    /// # Errors
    /// The stop, as a diagnostic with its code.
    pub fn check(&self) -> Result<(), Diagnostic> {
        match self.0.get() {
            Some((code, reason)) => {
                Err(Diagnostic::invalid("run", reason.clone()).with_code(*code))
            }
            None => Ok(()),
        }
    }
}

/// The worker's ceiling from `CDP_MAX_RUN_SECONDS`; `None` when it is `0`.
#[must_use]
pub fn ceiling() -> Option<Duration> {
    let seconds = std::env::var("CDP_MAX_RUN_SECONDS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_MAX_RUN_SECONDS);
    (seconds > 0).then(|| Duration::from_secs(seconds))
}

/// How long a run of this document may take: its `spec.timeout`, no more than `ceiling`.
#[must_use]
pub fn time_limit(yaml: &str, ceiling: Option<Duration>) -> Option<Duration> {
    let document = serde_yaml_ng::from_str::<serde_json::Value>(yaml).ok();
    let spec = document.as_ref().and_then(|d| d.get("spec"));
    let own = spec
        .and_then(|s| s.get("timeout"))
        .and_then(serde_json::Value::as_str)
        .and_then(pipeline_model::validation::parse_duration_seconds)
        .map(Duration::from_secs);
    let streaming = spec
        .and_then(|s| s.get("execution"))
        .and_then(serde_json::Value::as_str)
        == Some("streaming");
    match (own, ceiling) {
        (Some(own), Some(ceiling)) => Some(own.min(ceiling)),
        (Some(own), None) => Some(own),
        (None, _) if streaming => None,
        (None, ceiling) => ceiling,
    }
}

/// Stops `signal` once `limit` has passed since `started`. Called from a heartbeat loop.
pub fn enforce(signal: &StopSignal, started: Instant, limit: Option<Duration>) {
    if let Some(limit) = limit
        && started.elapsed() >= limit
    {
        signal.stop(
            TIMED_OUT,
            format!(
                "the run passed its time limit of {}s and was stopped before its sink committed",
                limit.as_secs()
            ),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc(extra: &str) -> String {
        format!("apiVersion: platform/v1\nkind: Pipeline\nspec:\n{extra}")
    }

    #[test]
    fn the_pipeline_limit_is_capped_by_the_worker() {
        let day = Some(Duration::from_secs(86_400));
        assert_eq!(
            time_limit(&doc("  timeout: 30m\n"), day),
            Some(Duration::from_secs(1800))
        );
        assert_eq!(
            time_limit(&doc("  timeout: 48h\n"), day),
            day,
            "a pipeline cannot ask for more than the worker allows"
        );
        assert_eq!(time_limit(&doc("  lifecycle: one_time\n"), day), day);
        assert_eq!(time_limit(&doc("  lifecycle: one_time\n"), None), None);
        assert_eq!(
            time_limit(&doc("  execution: streaming\n"), day),
            None,
            "streaming runs have no default limit"
        );
        assert_eq!(
            time_limit(&doc("  execution: streaming\n  timeout: 2h\n"), day),
            Some(Duration::from_secs(7200))
        );
    }

    #[test]
    fn the_first_reason_wins_and_fails_the_check() {
        let signal = StopSignal::default();
        assert!(signal.check().is_ok());
        signal.stop(STOPPED, "cancelled by alice");
        signal.stop(TIMED_OUT, "later");
        let error = signal.check().unwrap_err();
        assert_eq!(error.code, STOPPED);
        assert_eq!(signal.reason(), Some("cancelled by alice"));
        let clone = signal.clone();
        assert!(clone.check().is_err(), "clones share the signal");
    }

    #[test]
    fn a_run_past_its_limit_is_stopped() {
        let signal = StopSignal::default();
        enforce(&signal, Instant::now(), Some(Duration::from_secs(3600)));
        assert!(signal.check().is_ok());
        enforce(&signal, Instant::now(), None);
        assert!(signal.check().is_ok());
        let long_ago = Instant::now()
            .checked_sub(Duration::from_secs(5))
            .unwrap_or_else(Instant::now);
        enforce(&signal, long_ago, Some(Duration::from_secs(1)));
        assert_eq!(signal.check().unwrap_err().code, TIMED_OUT);
    }
}
