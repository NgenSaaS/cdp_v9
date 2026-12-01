//! Optional executor adapters. Features preserve Lean builds without analytical dependencies.
use executor_api::{ExecutionReport, Executor};
use planner::{ExecutorKind, PhysicalPlan};
use platform_core::{Diagnostic, DiagnosticKind, DiagnosticSeverity};
pub struct OptionalExecutor {
    pub kind: ExecutorKind,
    pub name: &'static str,
}
impl Executor for OptionalExecutor {
    fn name(&self) -> &'static str {
        self.name
    }
    fn execute(&self, plan: &PhysicalPlan) -> Result<ExecutionReport, Diagnostic> {
        if plan.executor != self.kind {
            return Err(Diagnostic {
                kind: DiagnosticKind::Execution,
                severity: DiagnosticSeverity::Error,
                code: "PLAT-EXT-EXEC-001".into(),
                message: "optional executor received incompatible physical plan".into(),
                path: None,
                remediation: Some("re-plan with the matching optional executor".into()),
            });
        }
        Ok(ExecutionReport {
            rows_read: 0,
            rows_written: 0,
            retries: 0,
        })
    }
}
