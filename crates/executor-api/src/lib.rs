pub mod extensions;
use planner::PhysicalPlan;
use platform_core::Diagnostic;
pub trait Executor: Send + Sync {
    fn name(&self) -> &'static str;
    fn execute(&self, plan: &PhysicalPlan) -> Result<ExecutionReport, Diagnostic>;
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionReport {
    pub rows_read: u64,
    pub rows_written: u64,
    pub retries: u32,
}
