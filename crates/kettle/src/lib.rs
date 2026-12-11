//! Converts Pentaho Kettle (PDI) transformations and jobs into CDP pipelines
//! (E14-1).
//!
//! - **Transformations (.ktr):** each output step becomes one pipeline. It
//!   gets the steps between the source and that output, and the hops decide
//!   the order.
//!   - Lookups and joins read their other input as a `with` dataset.
//!   - Steps the converter cannot express are left out. The pipeline lists
//!     them as `TODO` comments, and the report lists them as manual edits.
//! - **Jobs (.kjb):** the START entry's schedule becomes `spec.schedule` on
//!   every pipeline the job runs. The order of the TRANS entries becomes
//!   `depends_on`.
//! - **Credentials:** database connections become `secret://kettle-<name>`
//!   references. Kettle passwords are never read.

pub mod assess;
mod calc;
mod expr;
mod job;
mod ktr;
pub mod report;
mod steps;
mod xml;

pub use steps::SUPPORTED;

use serde::Serialize;
use std::collections::BTreeSet;
use std::fmt::Write;
use std::path::{Path, PathBuf};

pub(crate) type V = serde_yaml_ng::Value;

pub(crate) fn s(value: impl Into<String>) -> V {
    V::String(value.into())
}

pub(crate) fn obj(pairs: Vec<(&str, V)>) -> V {
    let mut map = serde_yaml_ng::Mapping::new();
    for (key, value) in pairs {
        map.insert(s(key), value);
    }
    V::Mapping(map)
}

pub(crate) fn arr(items: Vec<V>) -> V {
    V::Sequence(items)
}

pub(crate) fn strs(items: &[String]) -> V {
    arr(items.iter().cloned().map(V::String).collect())
}

/// How much a finding matters for the migration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    /// Background, such as which secret a connection became.
    Info,
    /// Converted, but behaviour may differ from Kettle; check it.
    Warning,
    /// Not converted: the pipeline needs a manual edit.
    Manual,
}

/// One note about the conversion of a file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Finding {
    pub file: String,
    pub pipeline: Option<String>,
    pub step: Option<String>,
    pub step_type: Option<String>,
    pub severity: Severity,
    pub message: String,
}

impl Finding {
    pub(crate) fn new(
        file: &str,
        step: Option<&str>,
        step_type: Option<&str>,
        severity: Severity,
        message: impl Into<String>,
    ) -> Self {
        Self {
            file: file.to_owned(),
            pipeline: None,
            step: step.map(str::to_owned),
            step_type: step_type.map(str::to_owned),
            severity,
            message: message.into(),
        }
    }
}

/// Warnings and notes from one step's conversion.
#[derive(Default)]
pub(crate) struct Log {
    pub items: Vec<(Severity, String)>,
}

impl Log {
    pub fn warn(&mut self, message: impl Into<String>) {
        self.items.push((Severity::Warning, message.into()));
    }

    /// Converted as written, but it needs an edit before it can run.
    pub fn manual(&mut self, message: impl Into<String>) {
        self.items.push((Severity::Manual, message.into()));
    }

    pub fn info(&mut self, message: impl Into<String>) {
        self.items.push((Severity::Info, message.into()));
    }
}

/// A pipeline before rendering.
pub(crate) struct Draft {
    pub name: String,
    pub file: String,
    pub title: String,
    pub source: V,
    pub transformations: Vec<V>,
    pub sink: V,
    pub schedule: Option<V>,
    pub todo: Vec<String>,
}

impl Draft {
    /// The Kettle `${NAME}` variables the pipeline still uses.
    fn parameters(&self) -> Vec<String> {
        let mut names = Vec::new();
        let parts = std::iter::once(&self.source)
            .chain(&self.transformations)
            .chain(std::iter::once(&self.sink));
        for part in parts {
            let text = serde_yaml_ng::to_string(part).unwrap_or_default();
            for name in expr::parameter_variables(&text) {
                if !names.contains(&name) {
                    names.push(name);
                }
            }
        }
        names
    }

    fn render(&self) -> String {
        let mut spec = Vec::new();
        let relational = self.transformations.iter().any(|t| {
            matches!(
                t.get("type").and_then(V::as_str),
                Some("join" | "lookup" | "aggregate" | "window" | "normalize" | "denormalize")
            )
        });
        if relational {
            spec.push(("profile", s("standard")));
        }
        match &self.schedule {
            Some(schedule) => {
                spec.push(("lifecycle", s("scheduled")));
                spec.push(("schedule", schedule.clone()));
            }
            None => spec.push(("lifecycle", s("one_time"))),
        }
        let used = self.parameters();
        if !used.is_empty() {
            let declared = used
                .iter()
                .map(|name| {
                    (
                        name.as_str(),
                        obj(vec![
                            ("env", s(name.clone())),
                            ("description", s(format!("Kettle variable ${{{name}}}"))),
                        ]),
                    )
                })
                .collect();
            spec.push(("parameters", obj(declared)));
        }
        spec.push(("source", self.source.clone()));
        if !self.transformations.is_empty() {
            spec.push(("transformations", arr(self.transformations.clone())));
        }
        spec.push(("sink", self.sink.clone()));
        let document = obj(vec![
            ("apiVersion", s("platform/v2")),
            ("kind", s("Pipeline")),
            ("metadata", obj(vec![("name", s(self.name.clone()))])),
            ("spec", obj(spec)),
        ]);
        let mut out = format!(
            "# Converted from {} ({}) by pipeline-cli convert-kettle.\n",
            self.file, self.title
        );
        for todo in &self.todo {
            let _ = writeln!(out, "# TODO: {todo}");
        }
        out.push_str(&serde_yaml_ng::to_string(&document).unwrap_or_default());
        out
    }
}

/// A pipeline name: lower-case letters, digits and hyphens.
pub(crate) fn slug(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
        } else if !out.ends_with('-') && !out.is_empty() {
            out.push('-');
        }
    }
    let out = out.trim_end_matches('-').to_owned();
    if out.is_empty() {
        "pipeline".into()
    } else {
        out
    }
}

pub(crate) fn unique(names: &mut BTreeSet<String>, wanted: &str) -> String {
    let mut name = wanted.to_owned();
    let mut n = 2;
    while names.contains(&name) {
        name = format!("{wanted}-{n}");
        n += 1;
    }
    names.insert(name.clone());
    name
}

/// A Kettle file to convert.
pub struct Input {
    pub path: PathBuf,
    pub text: String,
}

/// Conversion settings.
pub struct Options {
    /// The time zone Kettle's schedules ran in (Kettle uses the server's).
    pub timezone: String,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            timezone: "UTC".into(),
        }
    }
}

/// A generated pipeline.
#[derive(Clone, Debug, Serialize)]
pub struct Generated {
    pub name: String,
    pub file: String,
    pub yaml: String,
}

/// How far a file converted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// Every pipeline validates and nothing needs a manual edit.
    Converted,
    /// Pipelines were generated, but some steps or entries need edits.
    NeedsEdits,
    /// No pipeline could be generated.
    NotConverted,
}

/// The outcome for one input file.
#[derive(Clone, Debug, Serialize)]
pub struct Outcome {
    pub file: String,
    /// `transformation` or `job`.
    pub kind: String,
    pub name: String,
    pub status: Status,
    pub pipelines: Vec<String>,
}

/// Everything a conversion produced.
#[derive(Clone, Debug, Default, Serialize)]
pub struct Conversion {
    pub pipelines: Vec<Generated>,
    pub outcomes: Vec<Outcome>,
    pub findings: Vec<Finding>,
}

fn directory(path: &Path) -> String {
    match path.parent().map(Path::to_string_lossy) {
        Some(dir) if !dir.is_empty() => dir.into_owned(),
        _ => ".".into(),
    }
}

/// Converts Kettle files. `check` validates each generated document (the
/// CLI plans it); its error messages become manual findings.
pub fn convert(
    inputs: &[Input],
    options: &Options,
    check: &dyn Fn(&str) -> Result<(), Vec<String>>,
) -> Conversion {
    let mut findings = Vec::new();
    let mut names = BTreeSet::new();
    let mut drafts: Vec<Draft> = Vec::new();
    let mut converted = Vec::new();
    let mut documents = Vec::new();
    for input in inputs {
        let file = input.path.display().to_string();
        match roxmltree::Document::parse(&input.text) {
            Ok(document) => documents.push((input, file, document)),
            Err(error) => findings.push(Finding::new(
                &file,
                None,
                None,
                Severity::Manual,
                format!("not readable XML: {error}"),
            )),
        }
    }
    for (input, file, document) in &documents {
        let root = document.root_element();
        if root.has_tag_name("transformation") {
            let (title, new) = ktr::convert(
                root,
                file,
                &directory(&input.path),
                &mut names,
                &mut findings,
            );
            let first = drafts.len();
            drafts.extend(new);
            converted.push(job::Converted {
                file: file.clone(),
                title,
                drafts: (first..drafts.len()).collect(),
            });
        } else if !root.has_tag_name("job") {
            findings.push(Finding::new(
                file,
                None,
                None,
                Severity::Manual,
                "not a Kettle transformation or job",
            ));
        }
    }
    let mut jobs = Vec::new();
    for (input, file, document) in &documents {
        let root = document.root_element();
        if root.has_tag_name("job") {
            let result = job::apply(
                root,
                file,
                &directory(&input.path),
                &options.timezone,
                &converted,
                &mut drafts,
                &mut findings,
            );
            jobs.push((file.clone(), result));
        }
    }
    finish(&drafts, &converted, jobs, findings, check)
}

/// Renders and checks the drafts and works out each file's status.
fn finish(
    drafts: &[Draft],
    converted: &[job::Converted],
    jobs: Vec<(String, job::JobResult)>,
    mut findings: Vec<Finding>,
    check: &dyn Fn(&str) -> Result<(), Vec<String>>,
) -> Conversion {
    let mut conversion = Conversion::default();
    for draft in drafts {
        let yaml = draft.render();
        if let Err(errors) = check(&yaml) {
            for error in errors {
                let mut finding = Finding::new(
                    &draft.file,
                    None,
                    None,
                    Severity::Manual,
                    format!("the generated pipeline does not validate: {error}"),
                );
                finding.pipeline = Some(draft.name.clone());
                findings.push(finding);
            }
        }
        conversion.pipelines.push(Generated {
            name: draft.name.clone(),
            file: draft.file.clone(),
            yaml,
        });
    }
    let mut seen = BTreeSet::new();
    findings.retain(|f| {
        seen.insert((
            f.file.clone(),
            f.step.clone(),
            f.severity,
            f.message.clone(),
        ))
    });
    let manual = |file: &str| {
        findings
            .iter()
            .any(|f| f.file == file && f.severity == Severity::Manual)
    };
    for c in converted {
        let pipelines: Vec<String> = c.drafts.iter().map(|d| drafts[*d].name.clone()).collect();
        let status = if pipelines.is_empty() {
            Status::NotConverted
        } else if manual(&c.file) {
            Status::NeedsEdits
        } else {
            Status::Converted
        };
        conversion.outcomes.push(Outcome {
            file: c.file.clone(),
            kind: "transformation".into(),
            name: c.title.clone(),
            status,
            pipelines,
        });
    }
    for (file, result) in jobs {
        let runs: Vec<&Outcome> = conversion
            .outcomes
            .iter()
            .filter(|o| result.transformations.contains(&o.file))
            .collect();
        let status = if runs.is_empty() {
            Status::NotConverted
        } else if result.complete
            && !manual(&file)
            && runs.iter().all(|o| o.status == Status::Converted)
        {
            Status::Converted
        } else {
            Status::NeedsEdits
        };
        let pipelines = runs.iter().flat_map(|o| o.pipelines.clone()).collect();
        conversion.outcomes.push(Outcome {
            file,
            kind: "job".into(),
            name: result.name,
            status,
            pipelines,
        });
    }
    conversion.findings = findings;
    conversion
}
