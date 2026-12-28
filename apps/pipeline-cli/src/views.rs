//! The JSON documents the CLI's `--json` output and the REST API share, so
//! both give the same answer to the same question (E9-2).
use control::audit::AuditRecord;
use control::queue::JobRow;
use control::registry::Registered;
use control::runs::{ArtifactRow, PipelineRow, VersionRow};
use pipeline_model::Pipeline;
use platform_core::Diagnostic;
use serde_json::{Value, json};

fn diagnostic(d: &Diagnostic) -> Value {
    let d = d.redacted();
    json!({
        "code": d.code,
        "severity": if d.is_error() { "error" } else { "warning" },
        "message": d.message,
        "path": d.path,
        "remediation": d.remediation,
    })
}

/// A failed command: its exit code and diagnostics (redacted).
#[must_use]
pub fn failed(diagnostics: &[Diagnostic]) -> Value {
    let code = crate::exit::code(diagnostics);
    json!({
        "status": "failed",
        "exit_code": code,
        "diagnostics": diagnostics.iter().map(diagnostic).collect::<Vec<_>>(),
    })
}

/// A valid pipeline and any warnings.
#[must_use]
pub fn validated(pipeline: &Pipeline, warnings: &[Diagnostic]) -> Value {
    let spec = &pipeline.spec;
    json!({
        "status": "valid",
        "pipeline": pipeline.metadata.name.as_str(),
        "profile": format!("{:?}", spec.profile),
        "lifecycle": format!("{:?}", spec.lifecycle),
        "execution": spec.execution.map_or_else(|| "inferred".to_owned(), |e| format!("{e:?}")),
        "warnings": warnings.iter().map(diagnostic).collect::<Vec<_>>(),
    })
}

/// A finished in-process run.
#[must_use]
pub fn run_report(report: &crate::RunReport) -> Value {
    json!({
        "status": "succeeded",
        "exit_code": 0,
        "run_id": report.run_id,
        "rows_read": report.rows_read,
        "rows_written": report.rows_written,
        "bytes_written": report.bytes_written,
        "rows_affected": report.rows_affected,
        "quarantined": report.quarantined,
        "checkpoint": report.checkpoint,
        "evidence": report.evidence,
    })
}

/// The outcome of a registration.
#[must_use]
pub fn registered(r: &Registered) -> Value {
    json!({
        "name": r.name,
        "version": r.version,
        "hash": r.hash,
        "changed": r.changed,
        "next_fire_at": r.next_fire_at.map(|t| t.to_rfc3339()),
    })
}

/// A registered pipeline; with `versions`, its version history too.
#[must_use]
pub fn pipeline(p: &PipelineRow, versions: Option<&[VersionRow]>) -> Value {
    let mut value = json!({
        "name": p.name,
        "version": p.version,
        "hash": p.hash,
        "registered_at": p.registered_at.to_rfc3339(),
        "schedule": p.schedule.as_ref().map(|s| json!({
            "cron": s.cron,
            "timezone": s.timezone,
            "misfire": s.misfire,
            "depends_on": s.depends_on,
            "enabled": s.enabled,
            "next_fire_at": s.next_fire_at.to_rfc3339(),
        })),
    });
    if let Some(versions) = versions {
        value["versions"] = versions
            .iter()
            .map(|v| {
                json!({
                    "version": v.version,
                    "hash": v.hash,
                    "registered_at": v.registered_at.to_rfc3339(),
                })
            })
            .collect();
    }
    value
}

/// Adds what the pipeline list shows (E36-27): what it reads and writes, how it writes, where it
/// runs and its latest run. A document that cannot be read leaves the fields out.
pub fn add_summary(value: &mut Value, summary: &control::runs::PipelineSummary) {
    let end = |doc: &Value, side: &str| {
        let part = &doc["spec"][side];
        let name = part["ref"].as_str().or_else(|| part["connector"].as_str());
        json!({
            "ref": part["ref"].as_str(),
            "connector": part["connector"].as_str(),
            "name": name,
            "table": part["config"]["table"].as_str().or_else(|| part["config"]["path"].as_str()),
        })
    };
    if let Ok(doc) = serde_yaml_ng::from_str::<Value>(&summary.yaml) {
        value["from"] = end(&doc, "source");
        value["to"] = end(&doc, "sink");
        value["mode"] = json!(
            doc["spec"]["sink"]["config"]["mode"]
                .as_str()
                .unwrap_or("append")
        );
    }
    value["runs_on"] = json!(summary.agent.as_ref().map(|a| format!("agent:{a}")));
    value["last_run"] = summary.last_run.as_ref().map_or(Value::Null, |(id, state, at, rows)| {
        json!({ "id": id, "state": state, "at": at.to_rfc3339(), "rows_written": rows })
    });
}

/// A job (a queued, running or finished run); with `artifacts`, what it kept.
#[must_use]
pub fn job(j: &JobRow, artifacts: Option<&[ArtifactRow]>) -> Value {
    let mut value = json!({
        "id": j.id,
        "pipeline": j.pipeline,
        "version": j.version,
        "scheduled_for": j.scheduled_for.to_rfc3339(),
        "reason": j.reason,
        "state": j.state,
        "attempts": j.attempts,
        "max_attempts": j.max_attempts,
        "run_id": j.run_id,
        "rows_read": j.rows_read,
        "rows_written": j.rows_written,
        "bytes_written": j.bytes_written,
        "error": j.error,
        "created_at": j.created_at.to_rfc3339(),
        "started_at": j.started_at.map(|t| t.to_rfc3339()),
        "finished_at": j.finished_at.map(|t| t.to_rfc3339()),
        "ran_on": j.ran_on,
        "stop_requested_at": j.stop_requested_at.map(|t| t.to_rfc3339()),
        "stop_requested_by": j.stop_requested_by,
    });
    let mut parameters = j.parameters.clone();
    if let Some(range) = crate::Backfill::take_from(&mut parameters) {
        value["backfill"] = json!({ "from": range.from, "to": range.to });
    }
    if !parameters.is_empty() {
        value["parameters"] = json!(parameters);
    }
    if let Some(artifacts) = artifacts {
        value["artifacts"] = artifacts
            .iter()
            .map(|a| json!({ "name": a.name, "media_type": a.media_type, "bytes": a.bytes }))
            .collect();
    }
    value
}

/// An audit-log entry.
#[must_use]
pub fn audit(r: &AuditRecord) -> Value {
    json!({
        "id": r.id,
        "at": r.at.to_rfc3339(),
        "actor": r.actor,
        "role": r.role,
        "action": r.action,
        "resource": r.resource,
        "outcome": r.outcome,
        "detail": r.detail,
        "source": r.source,
        "hash": r.hash,
    })
}

/// A catalogued dataset.
#[must_use]
pub fn dataset(d: &control::catalog::Dataset) -> Value {
    serde_json::to_value(d).unwrap_or_default()
}

/// A dataset with its recent runs, its direct upstream and downstream
/// datasets, and where its columns came from.
///
/// # Errors
/// Returns `PLAT-CTL-005` when there is no such dataset, or a database
/// diagnostic.
pub fn dataset_detail(c: &mut control::Control, id: i64) -> Result<Value, Diagnostic> {
    let graph = c.lineage(id, 1)?;
    let runs = c.dataset_runs(id, 20)?;
    let columns = c.column_lineage(id)?;
    let named = |other: i64| {
        graph
            .datasets
            .iter()
            .find(|d| d.id == other)
            .map(|d| json!({ "id": d.id, "namespace": d.namespace, "name": d.name }))
    };
    let mut value = graph
        .datasets
        .iter()
        .find(|d| d.id == id)
        .map(dataset)
        .unwrap_or_default();
    value["upstream"] = graph
        .edges
        .iter()
        .filter(|e| e.output == id)
        .filter_map(|e| {
            named(e.input).map(|mut d| {
                d["pipeline"] = e.pipeline.clone().into();
                d
            })
        })
        .collect();
    value["downstream"] = graph
        .edges
        .iter()
        .filter(|e| e.input == id)
        .filter_map(|e| {
            named(e.output).map(|mut d| {
                d["pipeline"] = e.pipeline.clone().into();
                d
            })
        })
        .collect();
    value["runs"] = serde_json::to_value(&runs).unwrap_or_default();
    value["columns"] = serde_json::to_value(&columns).unwrap_or_default();
    Ok(value)
}

/// The lineage graph around a dataset.
#[must_use]
pub fn graph(g: &control::catalog::Graph) -> Value {
    serde_json::to_value(g).unwrap_or_default()
}
