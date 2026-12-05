//! A Kettle job (.kjb): its START schedule and the order of its
//! transformations become schedules with `depends_on` on their pipelines.

use crate::xml::{find, flag, list, number, text};
use crate::{Draft, Finding, Severity, V, arr, obj, s};
use roxmltree::Node;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

/// A converted transformation, as jobs find it.
pub(crate) struct Converted {
    pub file: String,
    pub title: String,
    /// Indexes into the drafts.
    pub drafts: Vec<usize>,
}

pub(crate) struct JobResult {
    pub name: String,
    /// Files of the transformations the job runs.
    pub transformations: Vec<String>,
    /// Whether every entry was resolved.
    pub complete: bool,
}

fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for part in path.components() {
        match part {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push("..");
                }
            }
            other => out.push(other),
        }
    }
    out
}

/// Kettle's START entry as a cron expression.
fn cron(start: Node<'_, '_>) -> Result<Option<String>, String> {
    if !flag(start, "repeat") {
        return Ok(None);
    }
    let minute = number(start, "minutes", 0);
    let hour = number(start, "hour", 0);
    Ok(Some(match number(start, "schedulerType", 0) {
        0 => return Ok(None),
        1 => {
            if number(start, "intervalSeconds", 0) > 0 {
                return Err(
                    "the job repeats every few seconds; cron runs at most every minute".into(),
                );
            }
            match number(start, "intervalMinutes", 0) {
                m if m > 0 && m < 60 && 60 % m == 0 => format!("*/{m} * * * *"),
                m if m > 0 && m % 60 == 0 && 24 % (m / 60) == 0 => format!("0 */{} * * *", m / 60),
                m => return Err(format!("an interval of {m} minutes has no cron equivalent")),
            }
        }
        2 => format!("{minute} {hour} * * *"),
        3 => format!("{minute} {hour} * * {}", number(start, "weekDay", 0)),
        4 => format!("{minute} {hour} {} * *", number(start, "DayOfMonth", 1)),
        other => return Err(format!("scheduler type {other} is not known")),
    }))
}

struct Entry<'a, 'i> {
    name: String,
    kind: String,
    node: Node<'a, 'i>,
}

/// Resolves a TRANS entry to a converted transformation.
fn resolve(entry: &Entry, dir: &str, converted: &[Converted]) -> Result<usize, String> {
    let filename = text(entry.node, "filename");
    if filename.is_empty() {
        let name = text(entry.node, "transname");
        return converted
            .iter()
            .position(|c| c.title == name)
            .ok_or_else(|| format!("transformation '{name}' is not among the converted files"));
    }
    let mut path = filename.trim_start_matches("file://").to_owned();
    for internal in [
        "${Internal.Entry.Current.Directory}",
        "${Internal.Job.Filename.Directory}",
    ] {
        path = path.replace(internal, dir);
    }
    let unresolved = crate::expr::variables(&path);
    if !unresolved.is_empty() {
        return Err(format!(
            "the transformation path uses variable ${{{}}}",
            unresolved[0]
        ));
    }
    let wanted = normalize(Path::new(&path));
    if let Some(index) = converted
        .iter()
        .position(|c| normalize(Path::new(&c.file)) == wanted)
    {
        return Ok(index);
    }
    let base = wanted.file_name();
    let same_name: Vec<usize> = converted
        .iter()
        .enumerate()
        .filter(|(_, c)| Path::new(&c.file).file_name() == base)
        .map(|(i, _)| i)
        .collect();
    match same_name.as_slice() {
        [only] => Ok(*only),
        _ => Err(format!("'{filename}' is not among the converted files")),
    }
}

/// Applies a job to the drafts of the transformations it runs.
pub(crate) fn apply(
    root: Node<'_, '_>,
    file: &str,
    dir: &str,
    timezone: &str,
    converted: &[Converted],
    drafts: &mut [Draft],
    findings: &mut Vec<Finding>,
) -> JobResult {
    let name = text(root, "name");
    let mut complete = true;
    let mut note = |step: Option<&str>, kind: Option<&str>, severity: Severity, message: String| {
        if severity == Severity::Manual {
            complete = false;
        }
        findings.push(Finding::new(file, step, kind, severity, message));
    };
    let entries: Vec<Entry> = list(root, "entries/entry")
        .into_iter()
        .map(|node| Entry {
            name: text(node, "name"),
            kind: text(node, "type"),
            node,
        })
        .collect();
    let mut schedule = None;
    let mut targets: BTreeMap<String, usize> = BTreeMap::new();
    for entry in &entries {
        let (step, kind) = (Some(entry.name.as_str()), Some(entry.kind.as_str()));
        match entry.kind.as_str() {
            "SPECIAL" if flag(entry.node, "start") => match cron(entry.node) {
                Ok(Some(expression)) => schedule = Some(expression),
                Ok(None) => note(step, kind, Severity::Manual,
                    "the job has no schedule of its own; add spec.schedule from whatever ran Kitchen".into()),
                Err(message) => note(step, kind, Severity::Manual, message),
            },
            "SPECIAL" | "SUCCESS" | "DUMMY" => {}
            "TRANS" => {
                if !list(entry.node, "parameters/parameter").is_empty() {
                    note(step, kind, Severity::Manual,
                        "passes parameters; CDP has no run parameters yet".into());
                }
                match resolve(entry, dir, converted) {
                    Ok(index) => {
                        targets.insert(entry.name.clone(), index);
                    }
                    Err(message) => note(step, kind, Severity::Manual, message),
                }
            }
            "JOB" => note(step, kind, Severity::Manual,
                "runs a sub-job; convert it as well and link the pipelines with depends_on".into()),
            other => note(step, kind, Severity::Manual, format!("job entry {other} is not supported")),
        }
    }
    let upstream = dependencies(root, &entries, &targets, &mut note);
    let timezone = timezone.to_owned();
    for (entry, index) in &targets {
        let depends_on: BTreeSet<String> = upstream
            .get(entry)
            .into_iter()
            .flatten()
            .filter_map(|u| targets.get(u))
            .flat_map(|i| converted[*i].drafts.iter().map(|d| drafts[*d].name.clone()))
            .collect();
        let Some(cron) = &schedule else { continue };
        for draft in &converted[*index].drafts {
            let draft = &mut drafts[*draft];
            if draft.schedule.is_some() {
                note(
                    Some(entry.as_str()),
                    Some("TRANS"),
                    Severity::Manual,
                    format!(
                        "pipeline {} is already scheduled by another job",
                        draft.name
                    ),
                );
                continue;
            }
            let mut fields = vec![("cron", s(cron.clone())), ("timezone", s(timezone.clone()))];
            if !depends_on.is_empty() {
                fields.push((
                    "depends_on",
                    arr(depends_on.iter().cloned().map(V::String).collect()),
                ));
            }
            draft.schedule = Some(obj(fields));
        }
    }
    JobResult {
        name,
        transformations: targets
            .values()
            .map(|i| converted[*i].file.clone())
            .collect(),
        complete,
    }
}

/// The TRANS entries that must succeed before each TRANS entry runs.
fn dependencies(
    root: Node<'_, '_>,
    entries: &[Entry],
    targets: &BTreeMap<String, usize>,
    note: &mut impl FnMut(Option<&str>, Option<&str>, Severity, String),
) -> BTreeMap<String, BTreeSet<String>> {
    let mut incoming: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for hop in list(root, "hops/hop") {
        if find(hop, "enabled").is_some() && !flag(hop, "enabled") {
            continue;
        }
        let (from, to) = (text(hop, "from"), text(hop, "to"));
        let from_special = entries
            .iter()
            .any(|e| e.name == from && matches!(e.kind.as_str(), "SPECIAL" | "DUMMY"));
        if flag(hop, "unconditional") && !from_special {
            note(
                Some(&to),
                None,
                Severity::Warning,
                format!("ran after '{from}' whatever its result; in CDP it waits for success"),
            );
        } else if !flag(hop, "evaluation") {
            note(
                Some(&from),
                None,
                Severity::Warning,
                format!("the failure path to '{to}' is not converted; use alerts (E10) instead"),
            );
            continue;
        }
        incoming.entry(to).or_default().push(from);
    }
    let trans: BTreeSet<&str> = entries
        .iter()
        .filter(|e| e.kind == "TRANS")
        .map(|e| e.name.as_str())
        .collect();
    let mut out = BTreeMap::new();
    for target in targets.keys() {
        let mut found = BTreeSet::new();
        let mut seen = BTreeSet::new();
        let mut queue: Vec<String> = incoming.get(target).cloned().unwrap_or_default();
        while let Some(current) = queue.pop() {
            if !seen.insert(current.clone()) {
                continue;
            }
            if trans.contains(current.as_str()) {
                found.insert(current);
            } else {
                queue.extend(incoming.get(&current).cloned().unwrap_or_default());
            }
        }
        out.insert(target.clone(), found);
    }
    out
}
