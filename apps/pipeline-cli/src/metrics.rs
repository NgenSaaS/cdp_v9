//! Prometheus metrics (E10-2), served by `pipeline serve` at `/metrics`.
//!
//! | Metric | Type | Labels | Meaning |
//! | --- | --- | --- | --- |
//! | `cdp_up` | gauge | | 1 when the control database answered |
//! | `cdp_runs_total` | counter | pipeline, outcome | finished runs: succeeded, failed, cancelled |
//! | `cdp_rows_read_total` | counter | pipeline | rows read by succeeded runs |
//! | `cdp_rows_written_total` | counter | pipeline | rows written by succeeded runs |
//! | `cdp_bytes_written_total` | counter | pipeline | in-memory bytes of the batches written |
//! | `cdp_run_duration_seconds` | histogram | pipeline | run time of finished runs |
//! | `cdp_last_success_timestamp_seconds` | gauge | pipeline | when the last run succeeded |
//! | `cdp_freshness_lag_seconds` | gauge | pipeline | seconds since the last success |
//! | `cdp_schedule_overdue_seconds` | gauge | pipeline | seconds past the next fire time (enabled schedules) |
//! | `cdp_schedule_enabled` | gauge | pipeline | 1 enabled, 0 paused |
//! | `cdp_jobs` | gauge | state | queued and running jobs |
//! | `cdp_queue_lag_seconds` | gauge | | how long the oldest runnable job has waited |
//! | `cdp_checkpoint_age_seconds` | gauge | pipeline | seconds since the last checkpoint (`PostgreSQL` state store) |
//! | `cdp_audit_denied_total` | counter | | refused API requests |
//! | `cdp_ingest_accepted_total` | counter | workspace, channel | events collection stored |
//! | `cdp_ingest_duplicates_total` | counter | workspace, channel | events collection skipped as already stored |
//! | `cdp_ingest_invalid_batches_total` | counter | workspace, channel | batches collection refused as invalid |
//! | `cdp_ingest_rate_limited_total` | counter | workspace, channel | batches collection refused for rate |
//! | `cdp_stream_lag` | gauge | workspace, stream | messages the broker holds beyond an event stream's checkpoint |
//! | `cdp_worker_slots` | gauge | state | worker slots alive (`total`) and running a job (`busy`) |
//! | `cdp_lease_reaps_total` | counter | | jobs reclaimed because their worker's lease ran out |
//! | `cdp_control_connections` | gauge | | connections to the control database's database |
//! | `cdp_control_connections_max` | gauge | | the database server's `max_connections` |
//! | `cdp_control_database_bytes` | gauge | | size of the control database's database |
//! | `cdp_secret_store_sealed` | gauge | | 1 when the secret store at `VAULT_ADDR` is sealed |
//! | `cdp_audit_unshipped_age_seconds` | gauge | | age of the oldest audit entry not yet archived (only once archiving has run) |
use control::metrics::{DURATION_BUCKETS, Snapshot};
use std::fmt::Write;

/// Every metric name this module writes; alert rules and dashboards may
/// only use these (tested).
pub const NAMES: [&str; 26] = [
    "cdp_up",
    "cdp_runs_total",
    "cdp_rows_read_total",
    "cdp_rows_written_total",
    "cdp_bytes_written_total",
    "cdp_run_duration_seconds",
    "cdp_last_success_timestamp_seconds",
    "cdp_freshness_lag_seconds",
    "cdp_schedule_overdue_seconds",
    "cdp_schedule_enabled",
    "cdp_jobs",
    "cdp_queue_lag_seconds",
    "cdp_checkpoint_age_seconds",
    "cdp_audit_denied_total",
    "cdp_ingest_accepted_total",
    "cdp_ingest_duplicates_total",
    "cdp_ingest_invalid_batches_total",
    "cdp_ingest_rate_limited_total",
    "cdp_stream_lag",
    "cdp_worker_slots",
    "cdp_lease_reaps_total",
    "cdp_control_connections",
    "cdp_control_connections_max",
    "cdp_control_database_bytes",
    "cdp_audit_unshipped_age_seconds",
    "cdp_secret_store_sealed",
];

/// Escapes a label value.
fn label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn header(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
}

fn number(value: f64) -> String {
    if value.is_infinite() {
        "+Inf".into()
    } else {
        format!("{value}")
    }
}

/// Checkpoint ages by pipeline, from the `PostgreSQL` state store.
pub type CheckpointAges = Vec<(String, f64)>;

/// Reads checkpoint ages from `CDP_STATE_URL`, when the state store is
/// `PostgreSQL`; `None` otherwise or when it cannot be read.
#[must_use]
pub fn checkpoint_ages() -> Option<CheckpointAges> {
    let url = std::env::var("CDP_STATE_URL")
        .ok()
        .filter(|u| !u.is_empty())?;
    let (mut client, _) = connectors::pg::connect(&url, &serde_json::Value::Null).ok()?;
    let rows = client
        .query(
            "SELECT pipeline, extract(epoch FROM now() - committed_at)::float8
             FROM cdp_state.checkpoints ORDER BY pipeline",
            &[],
        )
        .ok()?;
    Some(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
}

/// The Prometheus text exposition of a snapshot.
#[must_use]
#[allow(clippy::too_many_lines)] // one block per metric family
pub fn render(snapshot: Option<&Snapshot>, checkpoints: Option<&CheckpointAges>) -> String {
    let mut out = String::new();
    // Asked of the store itself, so it shows even when the control database is down (E39-3).
    header(
        &mut out,
        "cdp_secret_store_sealed",
        "gauge",
        "1 when the secret store at VAULT_ADDR is sealed; absent without VAULT_ADDR or an answer.",
    );
    if let Some(sealed) = connectors::vault_ops::sealed_now() {
        let _ = writeln!(out, "cdp_secret_store_sealed {}", u8::from(sealed));
    }
    header(
        &mut out,
        "cdp_up",
        "gauge",
        "1 when the control database answered the scrape.",
    );
    let _ = writeln!(out, "cdp_up {}", u8::from(snapshot.is_some()));
    let Some(snapshot) = snapshot else {
        return out;
    };
    header(
        &mut out,
        "cdp_runs_total",
        "counter",
        "Finished runs by outcome.",
    );
    for p in &snapshot.pipelines {
        let name = label(&p.pipeline);
        for (outcome, count) in [
            ("succeeded", p.succeeded),
            ("failed", p.failed),
            ("cancelled", p.cancelled),
        ] {
            let _ = writeln!(
                out,
                "cdp_runs_total{{pipeline=\"{name}\",outcome=\"{outcome}\"}} {count}"
            );
        }
    }
    for (metric, help, value) in [
        (
            "cdp_rows_read_total",
            "Rows read by succeeded runs.",
            (|p: &control::metrics::PipelineTotals| p.rows_read)
                as fn(&control::metrics::PipelineTotals) -> i64,
        ),
        (
            "cdp_rows_written_total",
            "Rows written by succeeded runs.",
            |p| p.rows_written,
        ),
        (
            "cdp_bytes_written_total",
            "In-memory bytes of the batches succeeded runs wrote.",
            |p| p.bytes_written,
        ),
    ] {
        header(&mut out, metric, "counter", help);
        for p in &snapshot.pipelines {
            let _ = writeln!(
                out,
                "{metric}{{pipeline=\"{}\"}} {}",
                label(&p.pipeline),
                value(p)
            );
        }
    }
    header(
        &mut out,
        "cdp_run_duration_seconds",
        "histogram",
        "Run time of finished runs.",
    );
    for p in &snapshot.pipelines {
        let name = label(&p.pipeline);
        for (bound, count) in DURATION_BUCKETS.iter().zip(&p.duration_buckets) {
            let _ = writeln!(
                out,
                "cdp_run_duration_seconds_bucket{{pipeline=\"{name}\",le=\"{}\"}} {count}",
                number(*bound)
            );
        }
        let _ = writeln!(
            out,
            "cdp_run_duration_seconds_bucket{{pipeline=\"{name}\",le=\"+Inf\"}} {}",
            p.duration_count
        );
        let _ = writeln!(
            out,
            "cdp_run_duration_seconds_sum{{pipeline=\"{name}\"}} {}",
            number(p.duration_sum)
        );
        let _ = writeln!(
            out,
            "cdp_run_duration_seconds_count{{pipeline=\"{name}\"}} {}",
            p.duration_count
        );
    }
    header(
        &mut out,
        "cdp_last_success_timestamp_seconds",
        "gauge",
        "When the pipeline last succeeded (Unix time).",
    );
    for p in &snapshot.pipelines {
        if let Some(at) = p.last_success {
            let _ = writeln!(
                out,
                "cdp_last_success_timestamp_seconds{{pipeline=\"{}\"}} {}",
                label(&p.pipeline),
                number(at)
            );
        }
    }
    header(
        &mut out,
        "cdp_freshness_lag_seconds",
        "gauge",
        "Seconds since the pipeline last succeeded.",
    );
    for p in &snapshot.pipelines {
        if let Some(at) = p.last_success {
            let _ = writeln!(
                out,
                "cdp_freshness_lag_seconds{{pipeline=\"{}\"}} {}",
                label(&p.pipeline),
                number((snapshot.now - at).max(0.0))
            );
        }
    }
    header(
        &mut out,
        "cdp_schedule_overdue_seconds",
        "gauge",
        "Seconds an enabled schedule is past its next fire time.",
    );
    header(
        &mut out,
        "cdp_schedule_enabled",
        "gauge",
        "1 for an enabled schedule, 0 for a paused one.",
    );
    for p in &snapshot.pipelines {
        let name = label(&p.pipeline);
        if let Some(overdue) = p.schedule_overdue {
            let _ = writeln!(
                out,
                "cdp_schedule_overdue_seconds{{pipeline=\"{name}\"}} {}",
                number(overdue)
            );
        }
        if let Some(enabled) = p.schedule_enabled {
            let _ = writeln!(
                out,
                "cdp_schedule_enabled{{pipeline=\"{name}\"}} {}",
                u8::from(enabled)
            );
        }
    }
    header(&mut out, "cdp_jobs", "gauge", "Jobs by state.");
    let _ = writeln!(out, "cdp_jobs{{state=\"queued\"}} {}", snapshot.queued);
    let _ = writeln!(out, "cdp_jobs{{state=\"running\"}} {}", snapshot.running);
    header(
        &mut out,
        "cdp_queue_lag_seconds",
        "gauge",
        "How long the oldest runnable queued job has waited.",
    );
    let _ = writeln!(out, "cdp_queue_lag_seconds {}", number(snapshot.queue_lag));
    if let Some(checkpoints) = checkpoints {
        header(
            &mut out,
            "cdp_checkpoint_age_seconds",
            "gauge",
            "Seconds since the pipeline's last committed checkpoint.",
        );
        for (pipeline, age) in checkpoints {
            let _ = writeln!(
                out,
                "cdp_checkpoint_age_seconds{{pipeline=\"{}\"}} {}",
                label(pipeline),
                number(*age)
            );
        }
    }
    header(
        &mut out,
        "cdp_audit_denied_total",
        "counter",
        "API requests refused for authentication or role.",
    );
    let _ = writeln!(out, "cdp_audit_denied_total {}", snapshot.denied);
    for (metric, help, value) in [
        (
            "cdp_ingest_accepted_total",
            "Events collection stored.",
            (|t: &control::metrics::IngestTotals| t.accepted)
                as fn(&control::metrics::IngestTotals) -> i64,
        ),
        (
            "cdp_ingest_duplicates_total",
            "Events collection skipped because they were already stored.",
            |t| t.duplicates,
        ),
        (
            "cdp_ingest_invalid_batches_total",
            "Batches collection refused as invalid.",
            |t| t.invalid_batches,
        ),
        (
            "cdp_ingest_rate_limited_total",
            "Batches collection refused for rate.",
            |t| t.rate_limited,
        ),
    ] {
        header(&mut out, metric, "counter", help);
        for t in &snapshot.ingest {
            let _ = writeln!(
                out,
                "{metric}{{workspace=\"{}\",channel=\"{}\"}} {}",
                label(&t.workspace),
                label(&t.channel),
                value(t)
            );
        }
    }
    header(
        &mut out,
        "cdp_stream_lag",
        "gauge",
        "Messages the broker holds beyond an event stream's checkpoint.",
    );
    for (workspace, stream, lag) in &snapshot.stream_lags {
        let _ = writeln!(
            out,
            "cdp_stream_lag{{workspace=\"{}\",stream=\"{}\"}} {lag}",
            label(workspace),
            label(stream)
        );
    }
    saturation(&mut out, snapshot);
    out
}

/// Worker slots, lease reaps and the control database's connections and size (E39-1).
fn saturation(out: &mut String, snapshot: &Snapshot) {
    header(
        out,
        "cdp_worker_slots",
        "gauge",
        "Worker slots alive (polled in the last two minutes or holding a lease) and busy.",
    );
    let _ = writeln!(
        out,
        "cdp_worker_slots{{state=\"total\"}} {}",
        snapshot.slots_total
    );
    let _ = writeln!(
        out,
        "cdp_worker_slots{{state=\"busy\"}} {}",
        snapshot.slots_busy
    );
    for (name, kind, help, value) in [
        (
            "cdp_lease_reaps_total",
            "counter",
            "Jobs reclaimed because their worker stopped renewing its lease.",
            snapshot.lease_reaps,
        ),
        (
            "cdp_control_connections",
            "gauge",
            "Connections to the control database's database.",
            snapshot.connections,
        ),
        (
            "cdp_control_connections_max",
            "gauge",
            "The database server's max_connections.",
            snapshot.connections_max,
        ),
        (
            "cdp_control_database_bytes",
            "gauge",
            "Size of the control database's database on disk.",
            snapshot.database_bytes,
        ),
    ] {
        header(out, name, kind, help);
        let _ = writeln!(out, "{name} {value}");
    }
    header(
        out,
        "cdp_audit_unshipped_age_seconds",
        "gauge",
        "Age of the oldest audit entry not yet in the archive; absent until archiving has run.",
    );
    if let Some(age) = snapshot.audit_unshipped_age {
        let _ = writeln!(out, "cdp_audit_unshipped_age_seconds {}", number(age));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use control::metrics::PipelineTotals;

    #[test]
    fn renders_every_family_with_escaped_labels() {
        let snapshot = Snapshot {
            pipelines: vec![PipelineTotals {
                pipeline: "orders\"x".into(),
                succeeded: 3,
                failed: 1,
                rows_written: 10,
                duration_buckets: vec![1, 2, 3, 4, 4, 4, 4, 4, 4],
                duration_count: 4,
                duration_sum: 70.5,
                last_success: Some(1000.0),
                schedule_overdue: Some(0.0),
                schedule_enabled: Some(true),
                ..PipelineTotals::default()
            }],
            queued: 2,
            queue_lag: 12.0,
            now: 1060.0,
            ingest: vec![control::metrics::IngestTotals {
                workspace: "acme".into(),
                channel: "http".into(),
                accepted: 9,
                rate_limited: 2,
                ..control::metrics::IngestTotals::default()
            }],
            stream_lags: vec![("acme".into(), "web".into(), 42)],
            slots_total: 8,
            slots_busy: 6,
            lease_reaps: 3,
            connections: 40,
            connections_max: 100,
            database_bytes: 1024,
            audit_unshipped_age: Some(90.0),
            ..Snapshot::default()
        };
        let text = render(Some(&snapshot), Some(&vec![("orders\"x".into(), 30.0)]));
        for line in [
            "cdp_up 1",
            "cdp_runs_total{pipeline=\"orders\\\"x\",outcome=\"succeeded\"} 3",
            "cdp_rows_written_total{pipeline=\"orders\\\"x\"} 10",
            "cdp_run_duration_seconds_bucket{pipeline=\"orders\\\"x\",le=\"5\"} 2",
            "cdp_run_duration_seconds_bucket{pipeline=\"orders\\\"x\",le=\"+Inf\"} 4",
            "cdp_run_duration_seconds_sum{pipeline=\"orders\\\"x\"} 70.5",
            "cdp_freshness_lag_seconds{pipeline=\"orders\\\"x\"} 60",
            "cdp_jobs{state=\"queued\"} 2",
            "cdp_queue_lag_seconds 12",
            "cdp_checkpoint_age_seconds{pipeline=\"orders\\\"x\"} 30",
            "cdp_ingest_accepted_total{workspace=\"acme\",channel=\"http\"} 9",
            "cdp_ingest_rate_limited_total{workspace=\"acme\",channel=\"http\"} 2",
            "cdp_stream_lag{workspace=\"acme\",stream=\"web\"} 42",
            "cdp_worker_slots{state=\"total\"} 8",
            "cdp_worker_slots{state=\"busy\"} 6",
            "cdp_lease_reaps_total 3",
            "cdp_control_connections_max 100",
            "cdp_control_database_bytes 1024",
            "cdp_audit_unshipped_age_seconds 90",
        ] {
            assert!(text.lines().any(|l| l == line), "{line} in\n{text}");
        }
        for name in NAMES {
            assert!(text.contains(&format!("# TYPE {name} ")), "{name}");
        }
        assert_eq!(
            render(None, None).trim_end().lines().last(),
            Some("cdp_up 0")
        );
    }
}
