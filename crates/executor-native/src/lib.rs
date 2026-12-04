//! Native Rust executor for the Lean profile. Operators run on Arrow record
//! batches (ADR-0009); see [`arrow_ops`].
pub mod arrow_ops;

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

/// Transforms rows by converting them to Arrow batches, applying the Lean
/// operators and converting back. Connectors move to batches directly in E1-5.
///
/// # Errors
/// Returns the first operator or conversion error.
pub fn transform_rows(
    rows: Vec<Row>,
    pipeline: &pipeline_model::Pipeline,
) -> Result<Vec<Row>, Diagnostic> {
    let ops = arrow_ops::operators(pipeline)?;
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
