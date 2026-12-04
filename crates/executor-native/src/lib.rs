//! Native Rust executor for the Lean profile. Operators run on Arrow record
//! batches (ADR-0009); see [`arrow_ops`].
pub mod arrow_ops;
pub mod expr;
pub mod quality;

/// Row type kept for connectors that still produce JSON rows; see `data_batch::rows`.
pub use data_batch::rows::Row;
use executor_api::{ExecutionReport, Executor};
use planner::{ExecutorKind, PhysicalPlan};
use platform_core::{Diagnostic, DiagnosticKind, DiagnosticSeverity};
pub struct NativeExecutor;
impl Executor for NativeExecutor {
    fn name(&self) -> &'static str {
        "native-rust"
    }
    fn execute(&self, plan: &PhysicalPlan) -> Result<ExecutionReport, Diagnostic> {
        if plan.executor != ExecutorKind::NativeRust {
            return Err(Diagnostic {
                kind: DiagnosticKind::Execution,
                severity: DiagnosticSeverity::Error,
                code: "PLAT-EXEC-001".into(),
                message: "native executor received incompatible plan".into(),
                path: None,
                remediation: Some("select the native executor or re-plan the pipeline".into()),
            });
        }
        Ok(ExecutionReport {
            rows_read: 0,
            rows_written: 0,
            retries: 0,
        })
    }
}

/// Builds the Lean operators for a physical plan. The plan, not the pipeline
/// spec, decides what runs (E3-1).
///
/// # Errors
/// Returns `PLAT-EXEC-001` when the plan targets another executor, or an
/// argument diagnostic for a malformed operator.
pub fn operators_for_plan(plan: &PhysicalPlan) -> Result<Vec<arrow_ops::LeanOperator>, Diagnostic> {
    if plan.executor != ExecutorKind::NativeRust {
        return Err(Diagnostic {
            kind: DiagnosticKind::Execution,
            severity: DiagnosticSeverity::Error,
            code: "PLAT-EXEC-001".into(),
            message: format!("native executor received a plan for {:?}", plan.executor),
            path: None,
            remediation: Some("select the native executor or re-plan the pipeline".into()),
        });
    }
    plan.operators
        .iter()
        .map(|planned| {
            let kind = format!("{:?}", planned.operator).to_lowercase();
            let arguments = planned
                .properties
                .as_object()
                .map(|object| object.clone().into_iter().collect())
                .unwrap_or_default();
            arrow_ops::LeanOperator::from_transformation(&pipeline_model::Transformation {
                kind,
                arguments,
            })
            .map_err(|mut diagnostic| {
                diagnostic.path = Some(planned.provenance.join(", "));
                diagnostic
            })
        })
        .collect()
}

/// Transforms rows by converting them to Arrow batches, applying the plan's
/// operators and converting back. Connectors move to batches directly in E1-5.
///
/// # Errors
/// Returns the first planning, operator or conversion error.
pub fn execute_plan_on_rows(rows: Vec<Row>, plan: &PhysicalPlan) -> Result<Vec<Row>, Diagnostic> {
    let ops = operators_for_plan(plan)?;
    if rows.is_empty() {
        return Ok(rows);
    }
    let batch = data_batch::rows::rows_to_batch(&rows)?;
    let batches = data_batch::rechunk(&batch, data_batch::DEFAULT_BATCH_SIZE);
    let (_, batches) = arrow_ops::apply_batches(&batch.schema(), batches, &ops)?;
    let mut out = Vec::with_capacity(rows.len());
    for batch in &batches {
        out.extend(data_batch::rows::batch_to_rows(batch)?);
    }
    Ok(out)
}
