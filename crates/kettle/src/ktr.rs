//! A Kettle transformation (.ktr) as one CDP pipeline per output step.

use crate::expr::variables;
use crate::steps::{self, Out};
use crate::xml::{flag, list, number, text};
use crate::{Draft, Finding, Log, Severity, V, s};
use roxmltree::Node;
use std::collections::BTreeSet;

pub(crate) struct Step<'a, 'i> {
    pub name: String,
    pub kind: String,
    pub node: Node<'a, 'i>,
}

struct Connection {
    name: String,
    kind: String,
}

pub(crate) struct Ctx<'a, 'i> {
    pub file: String,
    dir: String,
    steps: Vec<Step<'a, 'i>>,
    hops: Vec<(String, String)>,
    connections: Vec<Connection>,
    /// Notes about connections, reported once per transformation.
    pub connection_notes: std::cell::RefCell<BTreeSet<String>>,
}

impl<'a, 'i> Ctx<'a, 'i> {
    pub fn step(&self, name: &str) -> Option<&Step<'a, 'i>> {
        self.steps.iter().find(|s| s.name == name)
    }

    pub fn inputs(&self, name: &str) -> Vec<&str> {
        self.hops
            .iter()
            .filter(|(_, to)| to == name)
            .map(|(from, _)| from.as_str())
            .collect()
    }

    pub fn outputs(&self, name: &str) -> Vec<&str> {
        self.hops
            .iter()
            .filter(|(from, _)| from == name)
            .map(|(_, to)| to.as_str())
            .collect()
    }

    /// The connector and secret reference for a step's database connection.
    pub fn connection(&self, step: &Step, _log: &mut Log) -> Out<(&'static str, V)> {
        let name = text(step.node, "connection");
        let connection = self
            .connections
            .iter()
            .find(|c| c.name == name)
            .ok_or_else(|| format!("connection '{name}' is not defined in the file"))?;
        let connector = match connection.kind.to_ascii_uppercase().as_str() {
            "POSTGRESQL" | "GREENPLUM" => "postgresql",
            "MYSQL" | "MARIADB" => "mysql",
            "MSSQL" | "MSSQLNATIVE" => "sqlserver",
            _ => "odbc",
        };
        let secret = format!("kettle-{}", crate::slug(&name));
        let mut note = format!(
            "Kettle connection '{name}' ({}) is secret://{secret}; store its connection URL there",
            connection.kind
        );
        if connector == "odbc" {
            note.push_str(" as an ODBC connection string");
        }
        self.connection_notes.borrow_mut().insert(note);
        Ok((connector, s(format!("secret://{secret}"))))
    }

    /// A file path with Kettle's directory variables resolved.
    pub fn path(&self, raw: &str, log: &mut Log) -> Out<String> {
        let mut path = raw.trim().to_owned();
        for prefix in ["file:///", "file://"] {
            if let Some(rest) = path.strip_prefix(prefix) {
                path = if prefix == "file:///" {
                    format!("/{rest}")
                } else {
                    rest.to_owned()
                };
            }
        }
        for internal in [
            "${Internal.Transformation.Filename.Directory}",
            "${Internal.Entry.Current.Directory}",
            "${Internal.Job.Filename.Directory}",
        ] {
            path = path.replace(internal, &self.dir);
        }
        if path.is_empty() {
            return Err("no file is named".into());
        }
        no_variables(&path, "the path", log);
        Ok(path)
    }

    /// Inputs that carry the main stream; a lookup or join's reference
    /// branch is read separately.
    fn main_inputs(&self, step: &Step) -> Out<Vec<&str>> {
        let inputs = self.inputs(&step.name);
        let reference = match step.kind.as_str() {
            "StreamLookup" => Some(text(step.node, "from")),
            "MergeJoin" => Some(steps::join_reference(self, step)?.0),
            _ => None,
        };
        Ok(inputs
            .into_iter()
            .filter(|i| Some(*i) != reference.as_deref())
            .collect())
    }

    /// The steps from the source to `output`.
    fn chain(&self, output: &str) -> Out<Vec<String>> {
        let mut path = vec![output.to_owned()];
        let mut current = output.to_owned();
        loop {
            let step = self.step(&current).ok_or("a hop names a missing step")?;
            let inputs = self.main_inputs(step)?;
            match inputs.as_slice() {
                [] => break,
                [only] => {
                    if path.iter().any(|p| p == only) {
                        return Err("the hops form a loop".into());
                    }
                    current = (*only).to_owned();
                    path.push(current.clone());
                }
                many => {
                    return Err(format!(
                        "step '{current}' merges {} streams; CDP pipelines have one main stream",
                        many.len()
                    ));
                }
            }
        }
        path.reverse();
        Ok(path)
    }
}

/// Flags text that uses Kettle variables. A `${NAME}` variable becomes a
/// run parameter read from the environment variable of the same name, as
/// Kettle reads it; any other form needs an edit.
pub(crate) fn no_variables(value: &str, what: &str, log: &mut Log) {
    let parameters = crate::expr::parameter_variables(value);
    for name in &parameters {
        log.warn(format!(
            "{what} uses variable ${{{name}}}: it is a run parameter read from the {name} environment variable; set it or pass --param {name}=<value>"
        ));
    }
    let others: Vec<String> = variables(value)
        .into_iter()
        .filter(|v| !parameters.contains(v))
        .collect();
    if !others.is_empty() {
        log.manual(format!(
            "{what} uses variable {}; replace it with its value or a secret",
            others
                .iter()
                .map(|v| format!("${{{v}}}"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
}

fn parse<'a, 'i>(
    root: Node<'a, 'i>,
    file: &str,
    dir: &str,
    findings: &mut Vec<Finding>,
) -> Ctx<'a, 'i> {
    let steps: Vec<Step> = list(root, "step")
        .into_iter()
        .map(|node| Step {
            name: text(node, "name"),
            kind: text(node, "type"),
            node,
        })
        .collect();
    let mut hops: Vec<(String, String)> = list(root, "order/hop")
        .into_iter()
        .filter(|h| crate::xml::find(*h, "enabled").is_none() || flag(*h, "enabled"))
        .map(|h| (text(h, "from"), text(h, "to")))
        .collect();
    for error in list(root, "step_error_handling/error") {
        let source = text(error, "source_step");
        let target = text(error, "target_step");
        hops.retain(|(from, to)| !(from == &source && to == &target));
        if flag(error, "is_enabled") {
            findings.push(Finding::new(
                file,
                Some(&source),
                None,
                Severity::Warning,
                format!("error rows went to '{target}'; in CDP a bad row fails the run, or use quality rules"),
            ));
        }
    }
    let connections = list(root, "connection")
        .into_iter()
        .map(|c| Connection {
            name: text(c, "name"),
            kind: text(c, "type"),
        })
        .collect();
    Ctx {
        file: file.to_owned(),
        dir: dir.to_owned(),
        steps,
        hops,
        connections,
        connection_notes: std::cell::RefCell::default(),
    }
}

/// Converts one transformation. Pipeline names are made unique in `names`.
pub(crate) fn convert(
    root: Node<'_, '_>,
    file: &str,
    dir: &str,
    names: &mut BTreeSet<String>,
    findings: &mut Vec<Finding>,
) -> (String, Vec<Draft>) {
    let ctx = parse(root, file, dir, findings);
    let title = {
        let name = text(root, "info/name");
        if name.is_empty() {
            file.rsplit(['/', '\\'])
                .next()
                .unwrap_or(file)
                .trim_end_matches(".ktr")
                .to_owned()
        } else {
            name
        }
    };
    for step in &ctx.steps {
        if number(step.node, "copies", 1) > 1 {
            findings.push(Finding::new(
                file,
                Some(&step.name),
                Some(&step.kind),
                Severity::Info,
                "runs in parallel copies in Kettle; CDP plans parallelism itself",
            ));
        }
    }
    let outputs: Vec<&Step> = ctx
        .steps
        .iter()
        .filter(|st| ctx.outputs(&st.name).is_empty() && !ctx.inputs(&st.name).is_empty())
        .filter(|st| !matches!(st.kind.as_str(), "Dummy" | "BlockingStep"))
        .collect();
    if outputs.is_empty() {
        findings.push(Finding::new(
            file,
            None,
            None,
            Severity::Manual,
            "the transformation has no output step",
        ));
    }
    let base = crate::slug(&title);
    let mut drafts = Vec::new();
    for output in &outputs {
        let wanted = if outputs.len() == 1 {
            base.clone()
        } else {
            format!("{base}-{}", crate::slug(&output.name))
        };
        let name = crate::unique(names, &wanted);
        if let Some(draft) = pipeline(&ctx, output, &name, findings) {
            drafts.push(draft);
        }
    }
    if drafts.len() > 1 {
        findings.push(Finding::new(file, None, None, Severity::Info,
            format!("the transformation has {} outputs, so it became {} pipelines that each read the source", drafts.len(), drafts.len())));
    }
    for note in ctx.connection_notes.borrow().iter() {
        findings.push(Finding::new(file, None, None, Severity::Info, note.clone()));
    }
    (title, drafts)
}

/// Records a step's log; returns its manual edits as TODO lines.
fn record(
    ctx: &Ctx,
    step: &Step,
    pipeline: &str,
    log: Log,
    findings: &mut Vec<Finding>,
) -> Vec<String> {
    let todo = log
        .items
        .iter()
        .filter(|(severity, _)| *severity == Severity::Manual)
        .map(|(_, message)| format!("{} ({}): {message}", step.name, step.kind))
        .collect();
    for (severity, message) in log.items {
        let mut finding = Finding::new(
            &ctx.file,
            Some(&step.name),
            Some(&step.kind),
            severity,
            message,
        );
        finding.pipeline = Some(pipeline.to_owned());
        findings.push(finding);
    }
    todo
}

fn manual(ctx: &Ctx, step: &Step, pipeline: &str, message: String, findings: &mut Vec<Finding>) {
    let mut finding = Finding::new(
        &ctx.file,
        Some(&step.name),
        Some(&step.kind),
        Severity::Manual,
        message,
    );
    finding.pipeline = Some(pipeline.to_owned());
    findings.push(finding);
}

/// The pipeline that ends at `output`, if its source and sink convert.
fn pipeline(ctx: &Ctx, output: &Step, name: &str, findings: &mut Vec<Finding>) -> Option<Draft> {
    let chain = match ctx.chain(&output.name) {
        Ok(chain) => chain,
        Err(message) => {
            manual(ctx, output, name, message, findings);
            return None;
        }
    };
    let steps: Vec<&Step> = chain.iter().filter_map(|n| ctx.step(n)).collect();
    let (first, rest) = steps.split_first()?;
    let (last, middle) = rest.split_last()?;
    let mut log = Log::default();
    let source = steps::source(ctx, first, &mut log);
    let mut todo = record(ctx, first, name, log, findings);
    let (source, mut transformations) = match source {
        Ok(converted) => converted,
        Err(message) => {
            manual(ctx, first, name, message, findings);
            return None;
        }
    };
    for (index, step) in middle.iter().enumerate() {
        let next = middle.get(index + 1).unwrap_or(last);
        let fan_out = ctx.outputs(&step.name).len();
        if fan_out > 1 && step.kind != "FilterRows" && flag(step.node, "distribute") {
            let message = format!("rows are distributed round-robin between {fan_out} steps");
            todo.push(format!("{} ({}): {message}", step.name, step.kind));
            manual(ctx, step, name, message, findings);
            continue;
        }
        let mut log = Log::default();
        let converted = steps::transform(ctx, step, &next.name, &mut log);
        todo.extend(record(ctx, step, name, log, findings));
        match converted {
            Ok(fragments) => transformations.extend(fragments),
            Err(message) => {
                todo.push(format!("{} ({}): {message}", step.name, step.kind));
                manual(ctx, step, name, message, findings);
            }
        }
    }
    let mut log = Log::default();
    let sink = steps::sink(ctx, last, &mut log);
    todo.extend(record(ctx, last, name, log, findings));
    let (before, sink) = match sink {
        Ok(converted) => converted,
        Err(message) => {
            manual(ctx, last, name, message, findings);
            return None;
        }
    };
    transformations.extend(before);
    Some(Draft {
        name: name.to_owned(),
        file: ctx.file.clone(),
        title: format!("{} → {}", first.name, last.name),
        source,
        transformations,
        sink,
        schedule: None,
        todo,
    })
}
