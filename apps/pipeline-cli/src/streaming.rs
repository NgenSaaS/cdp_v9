//! `streaming` commands (E11-5): deploy a pipeline to `RisingWave` as a source,
//! a materialized view and optionally a sink, and manage it there.
use crate::{config_string, validate_yaml_with_params};
use executor_risingwave::{Deployment, Plan, Status};
use pipeline_model::{Endpoint, Pipeline};
use platform_core::Diagnostic;
use serde::Serialize;
use serde_json::{Value, json};

/// What to do with the pipeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Print the SQL; connect to nothing.
    Explain,
    Deploy,
    Status,
    Pause,
    Resume,
    Drop,
    /// Replace the deployed definition (`from`) with this one.
    Update,
}

/// The result of an action.
#[derive(Debug, Serialize)]
pub struct Outcome {
    pub pipeline: String,
    pub action: String,
    pub statements: Vec<String>,
    pub status: Option<Status>,
}

fn load(document: &str) -> Result<Pipeline, Vec<Diagnostic>> {
    validate_yaml_with_params(document, &crate::RunParameters::default()).map(|(p, _)| p)
}

fn compile(pipeline: &Pipeline) -> Result<Plan, Vec<Diagnostic>> {
    let source = config_string(&pipeline.spec.source, "url").map_err(|d| vec![d])?;
    let sink = if pipeline.spec.sink.connector == "kafka" {
        Some(config_string(&pipeline.spec.sink, "url").map_err(|d| vec![d])?)
    } else {
        None
    };
    executor_risingwave::compile(pipeline, &source, sink.as_deref()).map_err(|d| vec![d])
}

/// `RisingWave`'s own address: a plain URL or a `secret://` reference.
fn address(value: &str) -> Result<String, Vec<Diagnostic>> {
    let endpoint = Endpoint {
        connector: "risingwave".into(),
        config: json!({ "url": value }),
        secret: None,
        catalog: None,
    };
    config_string(&endpoint, "url").map_err(|d| vec![d])
}

/// # Errors
/// The document's diagnostics, `PLAT-RW-001` or `-002` for what the executor
/// cannot compile, and `PLAT-RW-003` when `RisingWave` refuses a statement.
pub fn run(
    action: Action,
    document: &str,
    previous: Option<&str>,
    risingwave: Option<&str>,
) -> Result<Outcome, Vec<Diagnostic>> {
    let pipeline = load(document)?;
    let plan = compile(&pipeline)?;
    let name = pipeline.metadata.name.to_string();
    let label = format!("{action:?}").to_lowercase();
    let mut outcome = Outcome {
        pipeline: name,
        action: label,
        statements: plan.create.clone(),
        status: None,
    };
    if action == Action::Explain {
        return Ok(outcome);
    }
    let url = risingwave.ok_or_else(|| {
        vec![
            Diagnostic::invalid("risingwave", "give RisingWave's address")
                .with_code("PLAT-RW-003")
                .with_remediation(
                    "--risingwave postgres://root@host:4566/dev, or secret://env/VAR",
                ),
        ]
    })?;
    let mut deployment = Deployment::connect(&address(url)?).map_err(|d| vec![d])?;
    let fail = |d: Diagnostic| vec![d];
    match action {
        Action::Deploy => deployment.deploy(&plan).map_err(fail)?,
        Action::Explain | Action::Status => {}
        Action::Pause => deployment.pause(&plan).map_err(fail)?,
        Action::Resume => deployment.resume(&plan).map_err(fail)?,
        Action::Drop => {
            outcome.statements.clone_from(&plan.drop);
            deployment.remove(&plan).map_err(fail)?;
        }
        Action::Update => {
            let old = previous.ok_or_else(|| {
                vec![
                    Diagnostic::invalid("from", "update needs the definition now deployed")
                        .with_code("PLAT-RW-003")
                        .with_remediation("--from old-pipeline.yaml"),
                ]
            })?;
            let old_plan = compile(&load(old)?)?;
            outcome.statements = old_plan
                .drop
                .iter()
                .chain(plan.create.iter())
                .cloned()
                .collect();
            deployment.update(&old_plan, &plan).map_err(fail)?;
        }
    }
    outcome.status = Some(deployment.status(&plan).map_err(fail)?);
    Ok(outcome)
}

/// The outcome as JSON, for `--json`.
#[must_use]
pub fn as_json(outcome: &Outcome) -> Value {
    serde_json::to_value(outcome).unwrap_or(Value::Null)
}
