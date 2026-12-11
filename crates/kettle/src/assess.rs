//! Migration assessment (E14-3): an inventory of a Kettle estate and a
//! complexity score for every file, so the migration can be sized before
//! anything is converted.
//!
//! The score adds up what a person would have to look at: each step or job
//! entry weighs by how hard it is to reproduce, and variables, database
//! connections, branching and long SQL add to it. The weights are in
//! [`step_weight`] and [`entry_weight`]. Effort is `score × hours_per_point`;
//! the default is a starting point to calibrate against the first migrated
//! files, not a quote.

use crate::steps::SUPPORTED;
use crate::xml::{list, text};
use crate::{Conversion, Input, Severity, Status};
use roxmltree::{Document, Node};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

/// How a step or entry is handled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Class {
    /// Converted by `convert-kettle`.
    Supported,
    /// Runs a script or Java code: the logic has to be rewritten.
    Script,
    /// Talks to something outside the pipeline: a shell, a web service, mail.
    External,
    /// Not known to the converter.
    Unknown,
}

/// Settings for the estimate.
#[derive(Clone, Debug)]
pub struct Options {
    /// Hours of work per complexity point.
    pub hours_per_point: f64,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            hours_per_point: 0.5,
        }
    }
}

/// The size of a file's migration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Band {
    Low,
    Medium,
    High,
    VeryHigh,
}

impl Band {
    #[must_use]
    pub fn of(score: u32) -> Self {
        match score {
            0..=14 => Self::Low,
            15..=39 => Self::Medium,
            40..=99 => Self::High,
            _ => Self::VeryHigh,
        }
    }

    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::VeryHigh => "very high",
        }
    }
}

/// A step type or job entry type and how often it is used.
#[derive(Clone, Debug, Serialize)]
pub struct Usage {
    pub kind: String,
    pub class: Class,
    pub count: usize,
    pub files: usize,
}

/// A database connection a file defines. Passwords are never read.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct Connection {
    pub name: String,
    pub database: String,
    pub host: String,
    pub schema: String,
}

/// One file's assessment.
#[derive(Clone, Debug, Serialize)]
pub struct FileAssessment {
    pub file: String,
    /// `transformation`, `job`, or `unreadable`.
    pub kind: String,
    pub name: String,
    pub steps: usize,
    pub hops: usize,
    pub connections: Vec<String>,
    pub variables: Vec<String>,
    pub score: u32,
    pub band: Band,
    pub hours: f64,
    /// What drives the score, largest first.
    pub reasons: Vec<String>,
    /// From the conversion, when one was run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conversion: Option<Status>,
}

/// The assessment of an estate.
#[derive(Clone, Debug, Serialize)]
pub struct Assessment {
    pub files: Vec<FileAssessment>,
    pub usage: Vec<Usage>,
    pub connections: Vec<Connection>,
    pub total_score: u32,
    pub total_hours: f64,
    pub by_band: BTreeMap<String, usize>,
    pub hours_per_point: f64,
}

/// What a step type costs to migrate, in points.
#[must_use]
pub fn step_weight(kind: &str) -> (Class, u32) {
    if SUPPORTED.contains(&kind) {
        let weight = match kind {
            "StreamLookup" | "DBLookup" | "MergeJoin" | "GroupBy" | "MemoryGroupBy" => 3,
            "Calculator" | "ValueMapper" | "StringOperations" | "InsertUpdate" => 2,
            _ => 1,
        };
        return (Class::Supported, weight);
    }
    match kind {
        "ScriptValueMod"
        | "UserDefinedJavaClass"
        | "JavaScript"
        | "Janino"
        | "FormulaStep"
        | "Formula"
        | "RegexEval"
        | "ExecSQLRow" => (Class::Script, 8),
        "ExecProcess" | "Shell" | "HTTP" | "HTTPPost" | "Rest" | "WebServiceLookup" | "Mail"
        | "SFTPPut" | "SSH" | "MailValidator" | "TableOutputBulk" | "DBProc" | "ExecSQL" => {
            (Class::External, 5)
        }
        _ => (Class::Unknown, 6),
    }
}

/// What a job entry type costs to migrate, in points.
#[must_use]
pub fn entry_weight(kind: &str) -> (Class, u32) {
    match kind {
        "SPECIAL" | "SUCCESS" | "DUMMY" | "TRANS" | "JOB" | "WRITE_TO_LOG" | "ABORT" => {
            (Class::Supported, u32::from(kind == "JOB"))
        }
        "EVAL" | "SIMPLE_EVAL" | "SET_VARIABLES" | "FILE_EXISTS" | "TABLE_EXISTS" => {
            (Class::Script, 6)
        }
        "SHELL" | "SQL" | "MAIL" | "FTP" | "SFTP" | "HTTP" | "COPY_FILES" | "DELETE_FILES"
        | "MOVE_FILES" | "WAIT_FOR_FILE" | "ZIP_FILE" | "UNZIP" => (Class::External, 4),
        _ => (Class::Unknown, 5),
    }
}

fn is_variable(name: &str) -> bool {
    !name.starts_with("Internal.")
}

fn variables_in(text: &str, found: &mut BTreeSet<String>) {
    for name in crate::expr::variables(text) {
        if is_variable(&name) {
            found.insert(name);
        }
    }
}

fn connections_of(root: Node<'_, '_>) -> Vec<Connection> {
    list(root, "connection")
        .into_iter()
        .map(|c| Connection {
            name: text(c, "name"),
            database: text(c, "type"),
            host: text(c, "server"),
            schema: text(c, "database"),
        })
        .collect()
}

#[derive(Default)]
struct Tally {
    score: u32,
    reasons: BTreeMap<String, u32>,
}

impl Tally {
    fn add(&mut self, reason: impl Into<String>, points: u32) {
        if points > 0 {
            self.score += points;
            *self.reasons.entry(reason.into()).or_default() += points;
        }
    }
}

fn assess_transformation(
    root: Node<'_, '_>,
    usage: &mut BTreeMap<String, (Class, usize, BTreeSet<String>)>,
    file: &str,
    out: &mut FileAssessment,
) {
    let steps = list(root, "step");
    let mut tally = Tally::default();
    let mut variables = BTreeSet::new();
    out.steps = steps.len();
    out.hops = list(root, "order/hop").len();
    for step in &steps {
        let kind = text(*step, "type");
        let (class, weight) = step_weight(&kind);
        let entry = usage
            .entry(kind.clone())
            .or_insert((class, 0, BTreeSet::new()));
        entry.1 += 1;
        entry.2.insert(file.to_owned());
        let label = match class {
            Class::Supported => format!("{kind} steps"),
            Class::Script => format!("{kind}: script logic to rewrite"),
            Class::External => format!("{kind}: external call"),
            Class::Unknown => format!("{kind}: not known to the converter"),
        };
        tally.add(label, weight);
        // Long SQL is where the surprises are.
        let sql = text(*step, "sql");
        tally.add(
            "long SQL",
            u32::try_from(sql.len() / 400).unwrap_or(u32::MAX).min(6),
        );
        for node in step.descendants().filter(Node::is_text) {
            variables_in(node.text().unwrap_or_default(), &mut variables);
        }
    }
    // A step with several outputs is a branch: each is a path to check.
    let mut fan_out: BTreeMap<String, u32> = BTreeMap::new();
    for hop in list(root, "order/hop") {
        *fan_out.entry(text(hop, "from")).or_default() += 1;
    }
    tally.add(
        "branching",
        fan_out.values().map(|n| n.saturating_sub(1) * 2).sum(),
    );
    tally.add(
        "variables",
        2 * u32::try_from(variables.len()).unwrap_or(u32::MAX),
    );
    let connections = connections_of(root);
    tally.add(
        "database connections",
        3 * u32::try_from(connections.len()).unwrap_or(u32::MAX),
    );
    out.connections = connections.into_iter().map(|c| c.name).collect();
    out.variables = variables.into_iter().collect();
    finish(out, tally);
}

fn assess_job(
    root: Node<'_, '_>,
    usage: &mut BTreeMap<String, (Class, usize, BTreeSet<String>)>,
    file: &str,
    out: &mut FileAssessment,
) {
    let entries = list(root, "entries/entry");
    let mut tally = Tally::default();
    let mut variables = BTreeSet::new();
    out.steps = entries.len();
    out.hops = list(root, "hops/hop").len();
    for entry in &entries {
        let kind = text(*entry, "type");
        let (class, weight) = entry_weight(&kind);
        let slot = usage
            .entry(format!("job entry {kind}"))
            .or_insert((class, 0, BTreeSet::new()));
        slot.1 += 1;
        slot.2.insert(file.to_owned());
        tally.add(
            match class {
                Class::Supported => format!("{kind} entries"),
                Class::Script => format!("{kind}: logic to rewrite"),
                Class::External => format!("{kind}: external action"),
                Class::Unknown => format!("{kind}: not known to the converter"),
            },
            weight,
        );
        for node in entry.descendants().filter(Node::is_text) {
            variables_in(node.text().unwrap_or_default(), &mut variables);
        }
    }
    // Conditional hops encode error handling and branching.
    let conditional = list(root, "hops/hop")
        .into_iter()
        .filter(|h| text(*h, "unconditional").eq_ignore_ascii_case("N"))
        .count();
    tally.add(
        "conditional hops",
        2 * u32::try_from(conditional).unwrap_or(u32::MAX),
    );
    tally.add(
        "variables",
        2 * u32::try_from(variables.len()).unwrap_or(u32::MAX),
    );
    out.variables = variables.into_iter().collect();
    finish(out, tally);
}

fn finish(out: &mut FileAssessment, tally: Tally) {
    out.score = tally.score;
    out.band = Band::of(tally.score);
    let mut reasons: Vec<(String, u32)> = tally.reasons.into_iter().collect();
    reasons.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    out.reasons = reasons
        .into_iter()
        .take(5)
        .map(|(reason, points)| format!("{reason} ({points})"))
        .collect();
}

/// Assesses Kettle files. A conversion, when given, adds each file's status.
#[must_use]
pub fn assess(inputs: &[Input], options: &Options, conversion: Option<&Conversion>) -> Assessment {
    let mut files = Vec::new();
    let mut usage: BTreeMap<String, (Class, usize, BTreeSet<String>)> = BTreeMap::new();
    let mut connections = BTreeSet::new();
    for input in inputs {
        let file = input.path.display().to_string();
        let mut out = FileAssessment {
            file: file.clone(),
            kind: "unreadable".into(),
            name: String::new(),
            steps: 0,
            hops: 0,
            connections: Vec::new(),
            variables: Vec::new(),
            score: 0,
            band: Band::Low,
            hours: 0.0,
            reasons: Vec::new(),
            conversion: conversion
                .and_then(|c| c.outcomes.iter().find(|o| o.file == file).map(|o| o.status)),
        };
        match Document::parse(&input.text) {
            Ok(document) => {
                let root = document.root_element();
                out.name = Some(text(root, "name"))
                    .filter(|n| !n.is_empty())
                    .unwrap_or_else(|| text(root, "info/name"));
                if root.has_tag_name("transformation") {
                    "transformation".clone_into(&mut out.kind);
                    connections.extend(connections_of(root));
                    assess_transformation(root, &mut usage, &file, &mut out);
                } else if root.has_tag_name("job") {
                    "job".clone_into(&mut out.kind);
                    connections.extend(connections_of(root));
                    assess_job(root, &mut usage, &file, &mut out);
                } else {
                    out.reasons
                        .push("not a Kettle transformation or job".into());
                }
            }
            Err(error) => out.reasons.push(format!("not readable XML: {error}")),
        }
        // A conversion that still needs edits costs more than one that does not.
        if let Some(conversion) = conversion {
            let manual = conversion
                .findings
                .iter()
                .filter(|f| f.file == file && f.severity == Severity::Manual)
                .count();
            let extra = 2 * u32::try_from(manual).unwrap_or(u32::MAX);
            if extra > 0 {
                out.score += extra;
                out.band = Band::of(out.score);
                out.reasons.push(format!(
                    "{manual} manual edit(s) after conversion ({extra})"
                ));
            }
        }
        out.hours = (f64::from(out.score) * options.hours_per_point * 10.0).round() / 10.0;
        files.push(out);
    }
    let mut by_band: BTreeMap<String, usize> = BTreeMap::new();
    for band in [Band::Low, Band::Medium, Band::High, Band::VeryHigh] {
        by_band.insert(
            band.label().to_owned(),
            files.iter().filter(|f| f.band == band).count(),
        );
    }
    let mut usage: Vec<Usage> = usage
        .into_iter()
        .map(|(kind, (class, count, in_files))| Usage {
            kind,
            class,
            count,
            files: in_files.len(),
        })
        .collect();
    usage.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.kind.cmp(&b.kind)));
    let total_score = files.iter().map(|f| f.score).sum();
    Assessment {
        total_hours: files.iter().map(|f| f.hours).sum::<f64>(),
        files,
        usage,
        connections: connections.into_iter().collect(),
        total_score,
        by_band,
        hours_per_point: options.hours_per_point,
    }
}

fn cell(text: &str) -> String {
    text.replace('|', "\\|").replace('\n', " ")
}

/// The assessment as Markdown.
#[must_use]
pub fn markdown(a: &Assessment) -> String {
    let mut out = String::from("# Kettle migration assessment\n\n");
    let transformations = a
        .files
        .iter()
        .filter(|f| f.kind == "transformation")
        .count();
    let jobs = a.files.iter().filter(|f| f.kind == "job").count();
    let _ = writeln!(
        out,
        "- **Inventory:** {transformations} transformations, {jobs} jobs, {} step and entry types, {} database connections.",
        a.usage.len(),
        a.connections.len()
    );
    let _ = writeln!(
        out,
        "- **Complexity:** {} points in total. Estimated effort: **{:.0} hours** at {} h per point; calibrate this against the first files migrated.",
        a.total_score, a.total_hours, a.hours_per_point
    );
    let unsupported: usize = a
        .usage
        .iter()
        .filter(|u| u.class != Class::Supported)
        .map(|u| u.count)
        .sum();
    let total: usize = a.usage.iter().map(|u| u.count).sum();
    let _ = writeln!(
        out,
        "- **Converter coverage:** {} of {total} steps and entries are of a kind `convert-kettle` handles.\n",
        total - unsupported
    );
    out.push_str("## Files by size\n\n| Size | Files |\n| --- | --- |\n");
    for (band, count) in [Band::Low, Band::Medium, Band::High, Band::VeryHigh]
        .iter()
        .map(|b| (b.label(), a.by_band.get(b.label()).copied().unwrap_or(0)))
    {
        let _ = writeln!(out, "| {band} | {count} |");
    }
    out.push_str("\n## Most complex files\n\n| File | Kind | Steps | Score | Size | Hours | Main drivers |\n| --- | --- | --- | --- | --- | --- | --- |\n");
    let mut ranked: Vec<&FileAssessment> = a.files.iter().collect();
    ranked.sort_by(|x, y| y.score.cmp(&x.score).then_with(|| x.file.cmp(&y.file)));
    for f in ranked.iter().take(15) {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {} | {:.1} | {} |",
            cell(&f.file),
            f.kind,
            f.steps,
            f.score,
            f.band.label(),
            f.hours,
            cell(&f.reasons.join("; "))
        );
    }
    out.push_str("\n## Steps and entries in use\n\n| Type | Handling | Uses | Files |\n| --- | --- | --- | --- |\n");
    for u in &a.usage {
        let handling = match u.class {
            Class::Supported => "converted",
            Class::Script => "rewrite (script)",
            Class::External => "rebuild (external)",
            Class::Unknown => "unknown",
        };
        let _ = writeln!(
            out,
            "| {} | {handling} | {} | {} |",
            cell(&u.kind),
            u.count,
            u.files
        );
    }
    if !a.connections.is_empty() {
        out.push_str("\n## Database connections\n\nPasswords are never read. Each becomes a `secret://kettle-<name>` reference to fill in.\n\n| Name | Database | Host | Schema |\n| --- | --- | --- | --- |\n");
        for c in &a.connections {
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} |",
                cell(&c.name),
                cell(&c.database),
                cell(&c.host),
                cell(&c.schema)
            );
        }
    }
    let with_variables: Vec<&FileAssessment> =
        a.files.iter().filter(|f| !f.variables.is_empty()).collect();
    if !with_variables.is_empty() {
        out.push_str("\n## Variables\n\nFiles that read Kettle variables, which become run parameters.\n\n| File | Variables |\n| --- | --- |\n");
        for f in with_variables {
            let _ = writeln!(
                out,
                "| {} | {} |",
                cell(&f.file),
                cell(&f.variables.join(", "))
            );
        }
    }
    out
}

/// One row per file, for a spreadsheet.
#[must_use]
pub fn csv(a: &Assessment) -> String {
    fn field(text: &str) -> String {
        if text.contains([',', '"', '\n']) {
            format!("\"{}\"", text.replace('"', "\"\""))
        } else {
            text.to_owned()
        }
    }
    let mut out = String::from(
        "file,kind,name,steps,hops,connections,variables,score,size,hours,conversion,drivers\n",
    );
    for f in &a.files {
        let conversion = match f.conversion {
            Some(Status::Converted) => "converted",
            Some(Status::NeedsEdits) => "needs edits",
            Some(Status::NotConverted) => "not converted",
            None => "",
        };
        let _ = writeln!(
            out,
            "{},{},{},{},{},{},{},{},{},{:.1},{conversion},{}",
            field(&f.file),
            f.kind,
            field(&f.name),
            f.steps,
            f.hops,
            f.connections.len(),
            field(&f.variables.join(" ")),
            f.score,
            f.band.label(),
            f.hours,
            field(&f.reasons.join("; "))
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bands_and_weights() {
        assert_eq!(Band::of(14), Band::Low);
        assert_eq!(Band::of(15), Band::Medium);
        assert_eq!(Band::of(40), Band::High);
        assert_eq!(Band::of(100), Band::VeryHigh);
        assert_eq!(step_weight("TableInput"), (Class::Supported, 1));
        assert_eq!(step_weight("GroupBy").1, 3);
        assert_eq!(step_weight("ScriptValueMod").0, Class::Script);
        assert_eq!(step_weight("SomePlugin").0, Class::Unknown);
        assert_eq!(entry_weight("TRANS"), (Class::Supported, 0));
        assert_eq!(entry_weight("SHELL").0, Class::External);
    }
}
