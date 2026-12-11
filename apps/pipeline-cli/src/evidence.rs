//! Run evidence bundle v1 (E7-1): `evidence.json` and a readable
//! `evidence.html` for every run, successful or not, in
//! `<evidence dir>/<pipeline>/<run id>/`.
//!
//! The bundle holds counts, timings, the plan hash and explain, quality
//! results, checkpoints, the sink outcome, reconciliation and diagnostics.
//! It never holds row values or connection settings.
use executor_native::quality::RuleReport;
use serde::Serialize;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

pub const EVIDENCE_VERSION: &str = "platform/evidence/v1";

#[derive(Clone, Debug, Default, Serialize)]
pub struct Counts {
    pub read: u64,
    pub skipped_by_reader: u64,
    pub quarantined_by_reader: u64,
    pub quarantined_by_rules: u64,
    pub written: u64,
    pub affected: u64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct DiagnosticRecord {
    pub code: String,
    pub severity: String,
    pub path: Option<String>,
    pub message: String,
}

impl From<&platform_core::Diagnostic> for DiagnosticRecord {
    fn from(d: &platform_core::Diagnostic) -> Self {
        Self {
            code: d.code.clone(),
            severity: format!("{:?}", d.severity).to_lowercase(),
            path: d.path.as_deref().map(platform_core::redact),
            message: platform_core::redact(&d.message),
        }
    }
}

/// One key range of a reconciliation.
#[derive(Clone, Debug, Default, Serialize)]
pub struct RangeCheck {
    pub range: String,
    pub source_rows: i64,
    pub target_rows: i64,
    pub sums: BTreeMap<String, (String, String)>,
    pub source_hash: String,
    pub target_hash: String,
    pub matches: bool,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct Reconciliation {
    pub keys: Vec<String>,
    pub sums: Vec<String>,
    pub hashed: Vec<String>,
    pub ranges: Vec<RangeCheck>,
    pub passed: bool,
}

/// What the run cost.
#[derive(Clone, Debug, Default, Serialize)]
pub struct Resources {
    /// Rows read per second over the read, transform and write phase.
    pub rows_per_second: Option<u64>,
    /// Peak resident memory of the process (`VmHWM`, Linux only).
    pub peak_rss_bytes: Option<u64>,
    /// The profile's memory policy the run used (E1-6).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_policy: Option<pipeline_model::MemoryPolicy>,
}

impl Resources {
    /// The process's peak resident memory so far, where the OS reports it.
    #[must_use]
    pub fn peak_rss_bytes() -> Option<u64> {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let kib: u64 = status
            .lines()
            .find_map(|l| l.strip_prefix("VmHWM:"))?
            .trim()
            .trim_end_matches("kB")
            .trim()
            .parse()
            .ok()?;
        Some(kib * 1024)
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct Evidence {
    pub version: String,
    pub run_id: String,
    pub pipeline: String,
    /// The control-plane job, when a worker ran it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_id: Option<i64>,
    /// `succeeded` or `failed`.
    pub status: String,
    pub started_at: String,
    pub finished_at: String,
    pub timings_ms: BTreeMap<String, u64>,
    /// Throughput and memory, for capacity planning and the R1 benchmarks.
    pub resources: Resources,
    pub counts: Counts,
    pub executor: String,
    pub plan_hash: String,
    /// The environment overlay applied to the document, and its hash (E9-6).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overlay_hash: Option<String>,
    /// The hash of the registered document the run executed, before any
    /// overlay or parameters (E9-6): identical in every environment the
    /// same version was promoted to.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub document_hash: Option<String>,
    /// The run parameter values the document was rendered with (E2-6).
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub parameters: BTreeMap<String, String>,
    /// The explain document of the plan this run executed, kept as
    /// `plan.json` beside the bundle (E3-6). Its `plan` hashes to `plan_hash`.
    #[serde(skip)]
    pub plan: Option<serde_json::Value>,
    pub explain: String,
    pub quality: Vec<RuleReport>,
    pub quarantine: Vec<String>,
    pub previous_checkpoint: Option<String>,
    pub committed_checkpoint: Option<String>,
    /// Columns that differ from the last committed run, and what was done.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub schema_changes: Vec<crate::drift::SchemaChange>,
    /// The range of a backfill run; its cursor is never committed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backfill: Option<crate::Backfill>,
    pub sink_mode: String,
    pub sink_tls: Option<String>,
    pub reconciliation: Option<Reconciliation>,
    /// Source files moved to the archive after the commit.
    pub archived: Vec<String>,
    /// The datasets read and written, with column lineage (E7-4).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lineage: Option<control::catalog::RunLineage>,
    pub diagnostics: Vec<DiagnosticRecord>,
    /// Stage timings with their start and end, for the trace (E10-1).
    #[serde(skip)]
    pub spans: Vec<crate::telemetry::StageSpan>,
    /// The plan's operators, `node kind (provenance)`, for the trace.
    #[serde(skip)]
    pub operators: Vec<String>,
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

impl Evidence {
    /// The run directory under `root`.
    #[must_use]
    pub fn directory(&self, root: &Path) -> PathBuf {
        root.join(&self.pipeline).join(&self.run_id)
    }

    /// Writes `evidence.json`, `evidence.html` and, once the run was planned,
    /// `plan.json`; returns the directory.
    ///
    /// # Errors
    /// Returns the I/O error text.
    pub fn write(&self, root: &Path) -> Result<PathBuf, String> {
        let directory = self.directory(root);
        std::fs::create_dir_all(&directory).map_err(|e| e.to_string())?;
        // Defence in depth (E8-3): scrub every registered secret from both files.
        let json = serde_json::to_string_pretty(self).map_err(|e| e.to_string())?;
        std::fs::write(
            directory.join("evidence.json"),
            platform_core::redact(&json),
        )
        .map_err(|e| e.to_string())?;
        std::fs::write(
            directory.join("evidence.html"),
            platform_core::redact(&self.html()),
        )
        .map_err(|e| e.to_string())?;
        if let Some(plan) = &self.plan {
            let json = serde_json::to_string_pretty(plan).map_err(|e| e.to_string())?;
            std::fs::write(directory.join("plan.json"), platform_core::redact(&json))
                .map_err(|e| e.to_string())?;
        }
        Ok(directory)
    }

    /// A self-contained page for the client.
    #[must_use]
    #[allow(clippy::too_many_lines)]
    pub fn html(&self) -> String {
        let mut out = String::new();
        let ok = self.status == "succeeded";
        let _ = write!(
            out,
            "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\"><title>Run {run} - {pipe}</title>\
             <style>body{{font:15px/1.5 system-ui,sans-serif;max-width:960px;margin:2rem auto;padding:0 1rem;color:#1d1d1f}}\
             h1{{font-size:1.5rem;margin:0}}h2{{font-size:1.1rem;margin-top:2rem;border-bottom:1px solid #ddd}}\
             table{{border-collapse:collapse;width:100%}}td,th{{text-align:left;padding:.35rem .5rem;border-bottom:1px solid #eee;vertical-align:top}}\
             th{{color:#555;font-weight:600}}.pass{{color:#1a7f37}}.fail{{color:#c62828}}.num{{text-align:right;font-variant-numeric:tabular-nums}}\
             pre{{background:#f6f8fa;padding:1rem;overflow:auto;font-size:13px}}.badge{{display:inline-block;padding:.1rem .6rem;border-radius:1rem;color:#fff;background:{color}}}</style></head><body>",
            run = escape(&self.run_id),
            pipe = escape(&self.pipeline),
            color = if ok { "#1a7f37" } else { "#c62828" },
        );
        let _ = write!(
            out,
            "<h1>{}</h1><p><span class=\"badge\">{}</span> run {} &middot; {} to {} &middot; plan sha256:{}</p>",
            escape(&self.pipeline),
            escape(&self.status),
            escape(&self.run_id),
            escape(&self.started_at),
            escape(&self.finished_at),
            escape(&self.plan_hash),
        );
        let c = &self.counts;
        out.push_str("<h2>Rows</h2><table>");
        for (label, value) in [
            ("Read from the source", c.read),
            ("Skipped as unreadable", c.skipped_by_reader),
            ("Quarantined by the reader", c.quarantined_by_reader),
            ("Quarantined by quality rules", c.quarantined_by_rules),
            ("Written to the sink", c.written),
            ("Inserted or changed in the target", c.affected),
        ] {
            let _ = write!(
                out,
                "<tr><td>{label}</td><td class=\"num\">{value}</td></tr>"
            );
        }
        out.push_str("</table>");
        if !self.quality.is_empty() {
            out.push_str("<h2>Quality rules</h2><table><tr><th>Rule</th><th>On failure</th><th class=\"num\">Checked</th><th class=\"num\">Failed</th></tr>");
            for rule in &self.quality {
                let _ = write!(
                    out,
                    "<tr><td>{}</td><td>{}</td><td class=\"num\">{}</td><td class=\"num {}\">{}</td></tr>",
                    escape(&rule.name),
                    rule.on_fail
                        .map_or_else(String::new, |o| format!("{o:?}").to_lowercase()),
                    rule.checked,
                    if rule.failed == 0 { "pass" } else { "fail" },
                    rule.failed
                );
            }
            out.push_str("</table>");
            for target in &self.quarantine {
                let _ = write!(out, "<p>Quarantined rows: {}</p>", escape(target));
            }
        }
        if let Some(recon) = &self.reconciliation {
            let _ = write!(
                out,
                "<h2>Reconciliation <span class=\"{}\">{}</span></h2><p>Keys: {}. Sums: {}. Hashed: {}.</p>\
                 <table><tr><th>Key range</th><th class=\"num\">Source rows</th><th class=\"num\">Target rows</th><th>Sums (source / target)</th><th>Hash</th></tr>",
                if recon.passed { "pass" } else { "fail" },
                if recon.passed { "matched" } else { "MISMATCH" },
                escape(&recon.keys.join(", ")),
                escape(&recon.sums.join(", ")),
                escape(&recon.hashed.join(", ")),
            );
            for range in &recon.ranges {
                let sums = range
                    .sums
                    .iter()
                    .map(|(k, (a, b))| format!("{}: {} / {}", escape(k), escape(a), escape(b)))
                    .collect::<Vec<_>>()
                    .join("<br>");
                let _ = write!(
                    out,
                    "<tr><td>{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td>{}</td><td class=\"{}\">{}</td></tr>",
                    escape(&range.range),
                    range.source_rows,
                    range.target_rows,
                    sums,
                    if range.matches { "pass" } else { "fail" },
                    if range.matches { "match" } else { "differs" }
                );
            }
            out.push_str("</table>");
        }
        out.push_str("<h2>Run</h2><table>");
        for (label, value) in [
            ("Executor", self.executor.clone()),
            ("Sink mode", self.sink_mode.clone()),
            (
                "Connection security",
                self.sink_tls.clone().unwrap_or_else(|| "n/a".into()),
            ),
            (
                "Resumed from cursor",
                self.previous_checkpoint
                    .clone()
                    .unwrap_or_else(|| "none".into()),
            ),
            (
                "Committed cursor",
                self.committed_checkpoint
                    .clone()
                    .unwrap_or_else(|| "none".into()),
            ),
        ] {
            let _ = write!(out, "<tr><td>{label}</td><td>{}</td></tr>", escape(&value));
        }
        for c in &self.schema_changes {
            let detail = match (&c.from, &c.to) {
                (Some(from), Some(to)) => format!("{from} → {to}"),
                (Some(t), None) | (None, Some(t)) => t.clone(),
                (None, None) => String::new(),
            };
            let _ = write!(
                out,
                "<tr><td>Schema: {} {}</td><td>{} ({})</td></tr>",
                escape(&c.column),
                escape(&c.change),
                escape(&c.action),
                escape(&detail)
            );
        }
        if let Some(range) = &self.backfill {
            let _ = write!(
                out,
                "<tr><td>Backfill range</td><td>from {} to {} (live cursor untouched)</td></tr>",
                escape(&range.from),
                escape(range.to.as_deref().unwrap_or("the latest row"))
            );
        }
        if let Some(rate) = self.resources.rows_per_second {
            let _ = write!(out, "<tr><td>Rows per second</td><td>{rate}</td></tr>");
        }
        if let Some(bytes) = self.resources.peak_rss_bytes {
            let limit = self
                .resources
                .memory_policy
                .map(|p| format!(" of {} MiB", p.memory_limit_mb))
                .unwrap_or_default();
            let _ = write!(
                out,
                "<tr><td>Peak memory</td><td>{} MiB{limit}</td></tr>",
                bytes / (1024 * 1024)
            );
        }
        for (phase, ms) in &self.timings_ms {
            let _ = write!(
                out,
                "<tr><td>Time: {}</td><td>{ms} ms</td></tr>",
                escape(phase)
            );
        }
        out.push_str("</table>");
        if !self.archived.is_empty() {
            let _ = write!(
                out,
                "<h2>Archived files</h2><p>{} file(s):</p><ul>",
                self.archived.len()
            );
            for file in &self.archived {
                let _ = write!(out, "<li>{}</li>", escape(file));
            }
            out.push_str("</ul>");
        }
        if !self.diagnostics.is_empty() {
            out.push_str(
                "<h2>Diagnostics</h2><table><tr><th>Code</th><th>Where</th><th>Message</th></tr>",
            );
            for d in &self.diagnostics {
                let _ = write!(
                    out,
                    "<tr><td class=\"{}\">{}</td><td>{}</td><td>{}</td></tr>",
                    if d.severity == "error" { "fail" } else { "" },
                    escape(&d.code),
                    escape(d.path.as_deref().unwrap_or("")),
                    escape(&d.message)
                );
            }
            out.push_str("</table>");
        }
        let _ = write!(
            out,
            "<h2>Plan</h2><pre>{}</pre></body></html>",
            escape(&self.explain)
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_json_and_escaped_html() {
        let evidence = Evidence {
            version: EVIDENCE_VERSION.into(),
            run_id: "r1".into(),
            pipeline: "orders".into(),
            status: "failed".into(),
            explain: "<script>".into(),
            diagnostics: vec![DiagnosticRecord {
                code: "PLAT-X".into(),
                severity: "error".into(),
                path: None,
                message: "a & b".into(),
            }],
            ..Evidence::default()
        };
        let root = std::env::temp_dir().join(format!("cdp-evidence-{}", std::process::id()));
        let directory = evidence.write(&root).unwrap();
        let html = std::fs::read_to_string(directory.join("evidence.html")).unwrap();
        assert!(html.contains("&lt;script&gt;") && !html.contains("<script>"));
        assert!(html.contains("a &amp; b"));
        let json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(directory.join("evidence.json")).unwrap())
                .unwrap();
        assert_eq!(json["status"], "failed");
        std::fs::remove_dir_all(root).unwrap();
    }
}
