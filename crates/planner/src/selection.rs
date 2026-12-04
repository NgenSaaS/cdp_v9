//! Executor selection by operator coverage (E3-3).
//!
//! Every executor declares what it can run. The planner evaluates each
//! candidate in preference order, records why each one was rejected, and
//! picks the first that can run the whole plan. When none can, planning fails
//! with `PLAT-PLAN-004` and the reasons, before any data moves.
use crate::{ExecutorKind, PlannedOperator};
use pipeline_model::{ExecutionMode, Profile};
use platform_core::Diagnostic;
use serde::{Deserialize, Serialize};
use transformation::ir::Operator;

/// What an executor can run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ExecutorCapabilities {
    pub executor: ExecutorKind,
    pub operators: &'static [Operator],
    pub profiles: &'static [Profile],
    pub execution: &'static [ExecutionMode],
    /// `None` when this build ships the executor; otherwise why it does not.
    pub unavailable: Option<&'static str>,
}

const BASIC: &[Operator] = &[
    Operator::Filter,
    Operator::Project,
    Operator::Cast,
    Operator::Deduplicate,
    Operator::Sort,
    Operator::Quality,
];
const ALL: &[Operator] = &[
    Operator::Filter,
    Operator::Project,
    Operator::Cast,
    Operator::Join,
    Operator::Lookup,
    Operator::Normalize,
    Operator::Denormalize,
    Operator::Aggregate,
    Operator::Deduplicate,
    Operator::Sort,
    Operator::Window,
    Operator::Quality,
];
const STREAMING: &[Operator] = &[
    Operator::Filter,
    Operator::Project,
    Operator::Cast,
    Operator::Join,
    Operator::Lookup,
    Operator::Aggregate,
    Operator::Deduplicate,
    Operator::Window,
    Operator::Quality,
];
const ANY_PROFILE: &[Profile] = &[
    Profile::Lean,
    Profile::Standard,
    Profile::Analytical,
    Profile::Enterprise,
];

/// The executor catalogue, in no particular order.
#[must_use]
pub fn catalogue() -> Vec<ExecutorCapabilities> {
    vec![
        ExecutorCapabilities {
            executor: ExecutorKind::NativeRust,
            operators: BASIC,
            profiles: ANY_PROFILE,
            execution: &[ExecutionMode::Batch, ExecutionMode::Incremental],
            unavailable: None,
        },
        ExecutorCapabilities {
            executor: ExecutorKind::DataFusion,
            operators: ALL,
            profiles: &[Profile::Standard, Profile::Analytical, Profile::Enterprise],
            execution: &[ExecutionMode::Batch, ExecutionMode::Incremental],
            unavailable: if cfg!(feature = "datafusion") {
                None
            } else {
                Some("this build has no DataFusion executor (build with --features datafusion)")
            },
        },
        ExecutorCapabilities {
            executor: ExecutorKind::RisingWave,
            operators: STREAMING,
            profiles: &[Profile::Standard, Profile::Enterprise],
            execution: &[ExecutionMode::Streaming, ExecutionMode::Hybrid],
            unavailable: Some("the RisingWave adapter is not in this build yet (E11-5)"),
        },
    ]
}

/// One executor's verdict.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CandidateEvaluation {
    pub executor: ExecutorKind,
    pub accepted: bool,
    /// Why it was rejected; empty when accepted.
    #[serde(default)]
    pub reasons: Vec<String>,
}

/// The selection record kept in the physical plan and in run evidence.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutorSelection {
    /// How the candidates were ordered.
    pub basis: String,
    pub candidates: Vec<CandidateEvaluation>,
}

/// The execution mode a pipeline runs in: the declared one, else continuous
/// pipelines stream and everything else runs as batches.
#[must_use]
pub fn effective_execution(
    lifecycle: pipeline_model::Lifecycle,
    declared: Option<ExecutionMode>,
) -> ExecutionMode {
    declared.unwrap_or(match lifecycle {
        pipeline_model::Lifecycle::Continuous => ExecutionMode::Streaming,
        _ => ExecutionMode::Batch,
    })
}

fn preference(profile: Profile, execution: ExecutionMode) -> (Vec<ExecutorKind>, String) {
    use ExecutorKind as E;
    match (execution, profile) {
        (ExecutionMode::Streaming | ExecutionMode::Hybrid, _) => (
            vec![E::RisingWave],
            format!("{execution:?} execution runs on the streaming engine").to_lowercase(),
        ),
        (_, Profile::Analytical | Profile::Enterprise) => (
            vec![E::DataFusion, E::NativeRust],
            format!("{profile:?} profile prefers the analytical engine").to_lowercase(),
        ),
        _ => (
            vec![E::NativeRust, E::DataFusion],
            format!("{profile:?} profile prefers the native engine").to_lowercase(),
        ),
    }
}

fn evaluate(
    capabilities: &ExecutorCapabilities,
    operators: &[PlannedOperator],
    profile: Profile,
    execution: ExecutionMode,
    allowed: Option<&[ExecutorKind]>,
) -> CandidateEvaluation {
    let mut reasons = Vec::new();
    if let Some(reason) = capabilities.unavailable {
        reasons.push(reason.to_owned());
    }
    if !capabilities.profiles.contains(&profile) {
        reasons.push(format!("not offered in the {profile:?} profile").to_lowercase());
    }
    if !capabilities.execution.contains(&execution) {
        reasons.push(format!("does not run {execution:?} execution").to_lowercase());
    }
    let unsupported: Vec<String> = operators
        .iter()
        .filter(|o| !capabilities.operators.contains(&o.operator))
        .map(|o| {
            format!(
                "{} ({})",
                format!("{:?}", o.operator).to_lowercase(),
                o.provenance.join(", ")
            )
        })
        .collect();
    if !unsupported.is_empty() {
        reasons.push(format!("cannot run {}", unsupported.join("; ")));
    }
    if allowed.is_some_and(|allowed| !allowed.contains(&capabilities.executor)) {
        reasons.push("not allowed by the plan policy".into());
    }
    CandidateEvaluation {
        executor: capabilities.executor.clone(),
        accepted: reasons.is_empty(),
        reasons,
    }
}

/// Picks the executor for a plan.
///
/// # Errors
/// Returns `PLAT-PLAN-004` listing every candidate's reasons when none fits.
pub fn select(
    operators: &[PlannedOperator],
    profile: Profile,
    execution: ExecutionMode,
    override_executor: Option<&ExecutorKind>,
    allowed: Option<&[ExecutorKind]>,
) -> Result<(ExecutorKind, ExecutorSelection), Diagnostic> {
    let (order, basis) = match override_executor {
        Some(executor) => (
            vec![executor.clone()],
            format!("override requested {executor:?}"),
        ),
        None => preference(profile, execution),
    };
    let catalogue = catalogue();
    let candidates: Vec<CandidateEvaluation> = order
        .iter()
        .map(|kind| {
            catalogue.iter().find(|c| c.executor == *kind).map_or_else(
                || CandidateEvaluation {
                    executor: kind.clone(),
                    accepted: false,
                    reasons: vec!["no such executor in this build".into()],
                },
                |capabilities| evaluate(capabilities, operators, profile, execution, allowed),
            )
        })
        .collect();
    let selection = ExecutorSelection { basis, candidates };
    if let Some(chosen) = selection.candidates.iter().find(|c| c.accepted) {
        return Ok((chosen.executor.clone(), selection));
    }
    let detail = selection
        .candidates
        .iter()
        .map(|c| format!("{:?}: {}", c.executor, c.reasons.join("; ")))
        .collect::<Vec<_>>()
        .join(" | ");
    Err(Diagnostic::capability(format!("no executor can run this plan ({detail})"))
        .with_code("PLAT-PLAN-004")
        .with_remediation(
            "use operators the available executors support, or change the profile or execution mode",
        ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(operator: Operator, at: &str) -> PlannedOperator {
        PlannedOperator {
            node_id: at.into(),
            operator,
            properties: serde_json::Value::Null,
            provenance: vec![at.into()],
        }
    }

    #[test]
    fn native_runs_basic_plans_in_every_batch_profile() {
        let ops = [op(Operator::Filter, "t[0]"), op(Operator::Sort, "t[1]")];
        for profile in ANY_PROFILE {
            let (chosen, selection) =
                select(&ops, *profile, ExecutionMode::Batch, None, None).unwrap();
            let analytical = matches!(profile, Profile::Analytical | Profile::Enterprise);
            if analytical && cfg!(feature = "datafusion") {
                assert_eq!(chosen, ExecutorKind::DataFusion, "{profile:?}");
            } else {
                assert_eq!(chosen, ExecutorKind::NativeRust, "{profile:?}");
            }
            if analytical && !cfg!(feature = "datafusion") {
                let rejected = &selection.candidates[0];
                assert_eq!(rejected.executor, ExecutorKind::DataFusion);
                assert!(rejected.reasons[0].contains("no DataFusion executor"));
            }
        }
    }

    #[test]
    fn unsupported_operators_fail_before_data_moves() {
        let ops = [op(Operator::Filter, "t[0]"), op(Operator::Join, "t[1]")];
        let error = select(&ops, Profile::Lean, ExecutionMode::Batch, None, None).unwrap_err();
        assert_eq!(error.code, "PLAT-PLAN-004");
        assert!(
            error.message.contains("NativeRust: cannot run join (t[1])"),
            "{}",
            error.message
        );
        assert!(error.message.contains("not offered in the lean profile"));
        // The standard profile runs a join on DataFusion when the build has it.
        let standard = select(&ops, Profile::Standard, ExecutionMode::Batch, None, None);
        if cfg!(feature = "datafusion") {
            assert_eq!(standard.unwrap().0, ExecutorKind::DataFusion);
        } else {
            assert!(
                standard
                    .unwrap_err()
                    .message
                    .contains("no DataFusion executor")
            );
        }
    }

    #[test]
    fn streaming_and_policy_and_override() {
        let ops = [op(Operator::Filter, "t[0]")];
        let error = select(
            &ops,
            Profile::Standard,
            ExecutionMode::Streaming,
            None,
            None,
        )
        .unwrap_err();
        assert!(error.message.contains("RisingWave"), "{}", error.message);
        let error = select(
            &ops,
            Profile::Lean,
            ExecutionMode::Batch,
            None,
            Some(&[ExecutorKind::DataFusion]),
        )
        .unwrap_err();
        assert!(error.message.contains("not allowed by the plan policy"));
        let error = select(
            &ops,
            Profile::Lean,
            ExecutionMode::Batch,
            Some(&ExecutorKind::DataFusion),
            None,
        )
        .unwrap_err();
        assert!(error.message.contains("not offered in the lean profile"));
        assert_eq!(
            effective_execution(pipeline_model::Lifecycle::Continuous, None),
            ExecutionMode::Streaming
        );
        assert_eq!(
            effective_execution(
                pipeline_model::Lifecycle::Scheduled,
                Some(ExecutionMode::Incremental)
            ),
            ExecutionMode::Incremental
        );
    }
}
