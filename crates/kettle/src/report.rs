//! The conversion report: how much converted, what needs edits and why.

use crate::{Conversion, Severity, Status};
use std::collections::BTreeMap;
use std::fmt::Write;

/// Counts for one kind of file.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct Tally {
    pub total: usize,
    pub converted: usize,
    pub needs_edits: usize,
    pub not_converted: usize,
}

impl Tally {
    /// Share converted without manual edits, in percent.
    #[must_use]
    pub fn percent(&self) -> usize {
        (self.converted * 100).checked_div(self.total).unwrap_or(0)
    }
}

/// Counts by kind of file.
#[must_use]
pub fn tally(conversion: &Conversion, kind: &str) -> Tally {
    let mut t = Tally::default();
    for outcome in conversion.outcomes.iter().filter(|o| o.kind == kind) {
        t.total += 1;
        match outcome.status {
            Status::Converted => t.converted += 1,
            Status::NeedsEdits => t.needs_edits += 1,
            Status::NotConverted => t.not_converted += 1,
        }
    }
    t
}

/// Step types and job entries that needed manual edits, with the number of
/// files each one blocked, most first.
#[must_use]
pub fn blockers(conversion: &Conversion) -> Vec<(String, usize)> {
    let mut files: BTreeMap<String, std::collections::BTreeSet<&str>> = BTreeMap::new();
    for finding in conversion
        .findings
        .iter()
        .filter(|f| f.severity == Severity::Manual)
    {
        let key = finding
            .step_type
            .clone()
            .unwrap_or_else(|| "(whole file)".into());
        files.entry(key).or_default().insert(&finding.file);
    }
    let mut out: Vec<(String, usize)> = files.into_iter().map(|(k, v)| (k, v.len())).collect();
    out.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    out
}

fn status_text(status: Status) -> &'static str {
    match status {
        Status::Converted => "converted",
        Status::NeedsEdits => "needs edits",
        Status::NotConverted => "not converted",
    }
}

fn cell(text: &str) -> String {
    text.replace('|', "\\|").replace('\n', " ")
}

/// The report as Markdown.
#[must_use]
pub fn markdown(conversion: &Conversion) -> String {
    let mut out = String::from("# Kettle conversion report\n\n");
    for (kind, label) in [("transformation", "Transformations"), ("job", "Jobs")] {
        let t = tally(conversion, kind);
        if t.total > 0 {
            let _ = writeln!(
                out,
                "- **{label}:** {} of {} converted without manual edits ({}%); {} need edits; {} not converted.",
                t.converted,
                t.total,
                t.percent(),
                t.needs_edits,
                t.not_converted
            );
        }
    }
    let _ = writeln!(
        out,
        "- **Pipelines generated:** {}\n",
        conversion.pipelines.len()
    );
    let blockers = blockers(conversion);
    if !blockers.is_empty() {
        out.push_str("## What blocks conversion\n\n| Step or entry | Files |\n| --- | --- |\n");
        for (kind, files) in blockers {
            let _ = writeln!(out, "| {} | {files} |", cell(&kind));
        }
        out.push('\n');
    }
    out.push_str("## Files\n\n| File | Kind | Status | Pipelines |\n| --- | --- | --- | --- |\n");
    for o in &conversion.outcomes {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} |",
            cell(&o.file),
            o.kind,
            status_text(o.status),
            cell(&o.pipelines.join(", "))
        );
    }
    out.push_str("\n## Findings\n");
    let mut by_file: BTreeMap<&str, Vec<&crate::Finding>> = BTreeMap::new();
    for finding in &conversion.findings {
        by_file.entry(&finding.file).or_default().push(finding);
    }
    for (file, mut findings) in by_file {
        findings.sort_by_key(|f| std::cmp::Reverse(f.severity));
        let _ = write!(out, "\n### {file}\n\n");
        for f in findings {
            let label = match f.severity {
                Severity::Manual => "**Manual edit**",
                Severity::Warning => "Check",
                Severity::Info => "Note",
            };
            let place = match (&f.step, &f.step_type) {
                (Some(step), Some(kind)) => format!(" `{step}` ({kind}):"),
                (Some(step), None) => format!(" `{step}`:"),
                _ => ":".into(),
            };
            let _ = writeln!(out, "- {label}{place} {}", f.message);
        }
    }
    out
}
