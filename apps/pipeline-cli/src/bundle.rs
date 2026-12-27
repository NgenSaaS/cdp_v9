//! Portable pipelines and jobs (E36-30): what a client downloads to run on a machine of its own
//! with `pipeline-cli run <file>`, with no platform involved.
//!
//! A portable pipeline is the registered document with each `ref` replaced by the connection it
//! names; its secrets stay `secret://` references, resolved on the machine that runs it (its
//! environment, or a vault it can read). A portable job is one file, `kind: JobBundle`, holding
//! the job's stages and each pipeline's portable document; `pipeline-cli run` runs the stages in
//! order, the pipelines of a stage one after another, and stops at the first failure.
use platform_core::Diagnostic;
use serde_yaml_ng::Value;
use std::collections::BTreeMap;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("bundle", message.into()).with_code("PLAT-BUNDLE-001")
}

/// A job, as one file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobBundle {
    /// The job's name.
    pub name: String,
    /// Stages in order, each with its pipelines.
    pub stages: Vec<Vec<String>>,
    /// Each pipeline's document, as YAML.
    pub pipelines: BTreeMap<String, String>,
}

/// The `secret://` references a document uses, each once, in order.
#[must_use]
pub fn secret_references(yaml: &str) -> Vec<String> {
    let mut found = Vec::new();
    for (i, _) in yaml.match_indices("secret://") {
        let reference: String = yaml[i..]
            .chars()
            .take_while(|c| !c.is_whitespace() && !matches!(c, '"' | '\'' | ',' | '}' | ']'))
            .collect();
        if !found.contains(&reference) {
            found.push(reference);
        }
    }
    found
}

/// Writes a job as one file.
///
/// # Errors
/// `PLAT-BUNDLE-001` when a document is not YAML.
pub fn write(bundle: &JobBundle) -> Result<String, Diagnostic> {
    let mut pipelines = serde_yaml_ng::Mapping::new();
    for (name, yaml) in &bundle.pipelines {
        let doc: Value = serde_yaml_ng::from_str(yaml).map_err(|e| bad(format!("{name}: {e}")))?;
        pipelines.insert(Value::from(name.clone()), doc);
    }
    let mut spec = serde_yaml_ng::Mapping::new();
    spec.insert(
        "stages".into(),
        serde_yaml_ng::to_value(&bundle.stages).map_err(|e| bad(e.to_string()))?,
    );
    spec.insert("pipelines".into(), Value::Mapping(pipelines));
    let mut metadata = serde_yaml_ng::Mapping::new();
    metadata.insert("name".into(), Value::from(bundle.name.clone()));
    let mut doc = serde_yaml_ng::Mapping::new();
    doc.insert("apiVersion".into(), "platform/v2".into());
    doc.insert("kind".into(), "JobBundle".into());
    doc.insert("metadata".into(), Value::Mapping(metadata));
    doc.insert("spec".into(), Value::Mapping(spec));
    let text = serde_yaml_ng::to_string(&Value::Mapping(doc)).map_err(|e| bad(e.to_string()))?;
    Ok(format!(
        "# A Zorvek job: run it with `pipeline-cli run <this file>` (--from-stage N to start later).\n# Secrets are references, read on the machine that runs it.\n{text}"
    ))
}

/// Reads a job file; `None` when the text is not one (a single pipeline, say).
#[must_use]
pub fn parse(text: &str) -> Option<Result<JobBundle, Diagnostic>> {
    let doc: Value = serde_yaml_ng::from_str(text).ok()?;
    if doc.get("kind").and_then(Value::as_str) != Some("JobBundle") {
        return None;
    }
    Some(read(&doc))
}

fn read(doc: &Value) -> Result<JobBundle, Diagnostic> {
    let name = doc
        .get("metadata")
        .and_then(|m| m.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("job")
        .to_owned();
    let spec = doc.get("spec").ok_or_else(|| bad("no spec"))?;
    let stages: Vec<Vec<String>> = spec
        .get("stages")
        .cloned()
        .and_then(|s| serde_yaml_ng::from_value(s).ok())
        .ok_or_else(|| bad("spec.stages: a list of lists of pipeline names"))?;
    let docs = spec
        .get("pipelines")
        .and_then(Value::as_mapping)
        .ok_or_else(|| bad("spec.pipelines: each pipeline's document by name"))?;
    let mut pipelines = BTreeMap::new();
    for (key, value) in docs {
        let key = key.as_str().ok_or_else(|| bad("a pipeline name is text"))?;
        pipelines.insert(
            key.to_owned(),
            serde_yaml_ng::to_string(value).map_err(|e| bad(e.to_string()))?,
        );
    }
    if stages.is_empty() {
        return Err(bad("the job has no stages"));
    }
    if let Some(missing) = stages
        .iter()
        .flatten()
        .find(|p| !pipelines.contains_key(*p))
    {
        return Err(bad(format!(
            "the job names {missing}, which the file does not hold"
        )));
    }
    Ok(JobBundle {
        name,
        stages,
        pipelines,
    })
}

/// How one pipeline of a job ended.
pub struct Step {
    /// The stage, counted from 1.
    pub stage: usize,
    /// The pipeline.
    pub pipeline: String,
    /// Its report, or why it failed.
    pub outcome: Result<crate::RunReport, Vec<Diagnostic>>,
}

/// Runs a job's stages in order from `from_stage` (counted from 1), the pipelines of a stage
/// one after another, stopping after the first failure. `each` sees every step as it ends.
///
/// # Errors
/// `PLAT-BUNDLE-001` for a stage past the end.
pub fn run(
    bundle: &JobBundle,
    from_stage: usize,
    options: &crate::RunOptions,
    mut each: impl FnMut(&Step),
) -> Result<Vec<Step>, Diagnostic> {
    if from_stage == 0 || from_stage > bundle.stages.len() {
        return Err(bad(format!(
            "{} has {} stage(s); there is no stage {from_stage}",
            bundle.name,
            bundle.stages.len()
        )));
    }
    let mut steps = Vec::new();
    for (index, stage) in bundle.stages.iter().enumerate().skip(from_stage - 1) {
        for pipeline in stage {
            let outcome = crate::run_yaml_with(&bundle.pipelines[pipeline], options);
            let step = Step {
                stage: index + 1,
                pipeline: pipeline.clone(),
                outcome,
            };
            each(&step);
            let failed = step.outcome.is_err();
            steps.push(step);
            if failed {
                return Ok(steps);
            }
        }
    }
    Ok(steps)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_job_file_round_trips_and_names_its_secrets() {
        let one = "apiVersion: platform/v2\nkind: Pipeline\nmetadata: { name: a }\nspec:\n  source: { connector: postgresql, config: { url: 'secret://env/SRC', table: t } }\n  sink: { connector: postgresql, config: { url: \"secret://vault/kv/acme/dw#url\", table: u } }\n";
        assert_eq!(
            secret_references(one),
            ["secret://env/SRC", "secret://vault/kv/acme/dw#url"]
        );
        let bundle = JobBundle {
            name: "nightly".into(),
            stages: vec![vec!["a".into()], vec!["b".into(), "c".into()]],
            pipelines: [("a", one), ("b", one), ("c", one)]
                .iter()
                .map(|(n, y)| ((*n).to_owned(), y.replace("name: a", &format!("name: {n}"))))
                .collect(),
        };
        let text = write(&bundle).unwrap();
        let back = parse(&text).unwrap().unwrap();
        assert_eq!(back.name, "nightly");
        assert_eq!(back.stages, bundle.stages);
        assert!(back.pipelines["c"].contains("name: c"));
        assert!(parse(one).is_none(), "a single pipeline is not a job file");
        let broken = text.replace("- c\n", "- d\n");
        assert!(
            parse(&broken).unwrap().is_err(),
            "a stage naming a pipeline the file lacks"
        );
        let none = crate::RunOptions::default();
        assert!(run(&back, 3, &none, |_| {}).is_err(), "no stage 3");
    }
}
