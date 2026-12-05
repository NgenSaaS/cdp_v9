//! Capability-aware physical planner; it never changes canonical semantics.
use connectors::api::{ConnectorDescriptor, capability, required_capability, validate_descriptor};
pub mod lineage;
pub mod pushdown;
pub mod selection;
pub mod workload;

use pipeline_model::{ExecutionMode, Profile};
use platform_core::Diagnostic;
pub use selection::{CandidateEvaluation, ExecutorSelection, effective_execution};
use serde::{Deserialize, Serialize};
use transformation::ir::{CanonicalIr, Operator};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExecutorKind {
    NativeRust,
    DataFusion,
    /// External streaming engine (ADR-0011).
    RisingWave,
}

/// One policy rule and how the plan fared against it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyCheck {
    pub rule: String,
    /// `pass`, `fail` or `not_applicable`.
    pub outcome: String,
    pub detail: String,
}

impl PolicyCheck {
    fn new(rule: &str, outcome: &str, detail: impl Into<String>) -> Self {
        Self {
            rule: rule.into(),
            outcome: outcome.into(),
            detail: detail.into(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PhysicalPlan {
    pub executor: ExecutorKind,
    /// How the executor was chosen, with every rejected candidate's reasons.
    #[serde(default)]
    pub selection: ExecutorSelection,
    /// The execution mode the plan was made for.
    #[serde(default = "default_execution")]
    pub execution: ExecutionMode,
    /// Policy rules evaluated while planning.
    #[serde(default)]
    pub policy_checks: Vec<PolicyCheck>,
    /// Transformation operators in execution order, taken from the canonical IR
    /// (scan and sink excluded). Executors run these, never the pipeline spec.
    #[serde(default)]
    pub operators: Vec<PlannedOperator>,
    pub stages: Vec<String>,
    pub pushed_down: bool,
    pub explain: Vec<String>,
    pub checkpoint_boundaries: Vec<String>,
    pub partitions: u32,
    pub resource_estimate: ResourceEstimate,
    /// The workload class (E3-2), set once the pipeline is known.
    #[serde(default)]
    pub workload: workload::Workload,
    /// Filters and columns offered to a SQL source (E3-4).
    #[serde(default, skip_serializing_if = "pushdown::Pushdown::is_empty")]
    pub pushdown: pushdown::Pushdown,
}

fn default_execution() -> ExecutionMode {
    ExecutionMode::Batch
}

/// One transformation step of a physical plan.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlannedOperator {
    pub node_id: String,
    pub operator: Operator,
    #[serde(default)]
    pub properties: serde_json::Value,
    #[serde(default)]
    pub provenance: Vec<String>,
}

/// Orders the IR's transformation nodes from the scan to the sink.
///
/// # Errors
/// Returns a planning diagnostic when the IR is not a single linear chain,
/// which is all the current executors support.
pub fn linear_operators(ir: &CanonicalIr) -> Result<Vec<PlannedOperator>, Diagnostic> {
    let planning = |message: String| Diagnostic::invalid("ir", message).with_code("PLAT-PLAN-002");
    let scan = ir
        .nodes
        .iter()
        .find(|n| n.operator == Operator::Scan)
        .ok_or_else(|| planning("the IR has no scan node".into()))?;
    let mut operators = Vec::new();
    let mut current = scan.node_id.clone();
    let mut visited = 0_usize;
    loop {
        let next: Vec<_> = ir
            .nodes
            .iter()
            .filter(|n| n.inputs.contains(&current))
            .collect();
        match next.as_slice() {
            [] => break,
            [node] => {
                visited += 1;
                if visited > ir.nodes.len() {
                    return Err(planning("the IR contains a cycle".into()));
                }
                if node.operator == Operator::Sink {
                    return Ok(operators);
                }
                if node.inputs.len() != 1 {
                    return Err(planning(format!(
                        "node {} has {} inputs; multi-input plans arrive with the DataFusion executor",
                        node.node_id,
                        node.inputs.len()
                    )));
                }
                operators.push(PlannedOperator {
                    node_id: node.node_id.to_string(),
                    operator: node.operator.clone(),
                    properties: node.properties.clone(),
                    provenance: node.provenance.clone(),
                });
                current = node.node_id.clone();
            }
            _ => {
                return Err(planning(format!(
                    "node {current} feeds several nodes; branching plans are not supported yet"
                )));
            }
        }
    }
    Err(planning(
        "the IR has no sink reachable from the scan".into(),
    ))
}

impl PhysicalPlan {
    /// SHA-256 of the plan's canonical JSON, recorded in run evidence so a run
    /// can be tied to exactly the plan it executed.
    #[must_use]
    pub fn hash(&self) -> String {
        use sha2::Digest as _;
        let json = serde_json::to_vec(self).unwrap_or_default();
        sha2::Sha256::digest(&json)
            .iter()
            .fold(String::with_capacity(64), |mut out, byte| {
                use std::fmt::Write as _;
                let _ = write!(out, "{byte:02x}");
                out
            })
    }

    /// Checks invariants shared by persisted plans and executor hand-offs.
    pub fn validate(&self) -> Result<(), Diagnostic> {
        if self.partitions == 0 {
            return Err(Diagnostic::invalid(
                "physical_plan.partitions",
                "must be greater than zero",
            ));
        }
        if self.stages != ["read", "transform", "write"] {
            return Err(Diagnostic::invalid(
                "physical_plan.stages",
                "must preserve the read, transform, write stage order",
            ));
        }
        if self.resource_estimate.statistics_complete
            && (self.resource_estimate.input_rows.is_none()
                || self.resource_estimate.input_bytes.is_none())
        {
            return Err(Diagnostic::invalid(
                "physical_plan.resource_estimate",
                "complete statistics require input rows and bytes",
            ));
        }
        Ok(())
    }
}

/// Input statistics supplied by a connector or catalog.  `None` means that the
/// planner must make no claim about the corresponding value.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanStatistics {
    pub estimated_rows: Option<u64>,
    pub estimated_bytes: Option<u64>,
    /// Expected retained rows after filters, in basis points (`0..=10_000`).
    pub selectivity_basis_points: Option<u16>,
    pub available_partitions: Option<u32>,
}

impl PlanStatistics {
    pub fn validate(&self) -> Result<(), Diagnostic> {
        if self
            .selectivity_basis_points
            .is_some_and(|value| value > 10_000)
        {
            return Err(Diagnostic::invalid(
                "statistics.selectivity_basis_points",
                "selectivity must be between 0 and 10000 basis points",
            ));
        }
        if self.available_partitions == Some(0) {
            return Err(Diagnostic::invalid(
                "statistics.available_partitions",
                "available partitions must be greater than zero",
            ));
        }
        Ok(())
    }
}

/// Conservative resource estimate. Unknown source statistics are retained as
/// unknown rather than invented, so a policy cannot be accidentally bypassed
/// by a fabricated low estimate.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceEstimate {
    pub input_rows: Option<u64>,
    pub output_rows: Option<u64>,
    pub input_bytes: Option<u64>,
    pub output_bytes: Option<u64>,
    pub network_bytes: Option<u64>,
    pub peak_memory_bytes: Option<u64>,
    pub startup_cost_units: u32,
    pub statistics_complete: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLimits {
    pub max_input_rows: Option<u64>,
    pub max_input_bytes: Option<u64>,
    pub max_peak_memory_bytes: Option<u64>,
    pub require_complete_statistics: bool,
}

impl ResourceLimits {
    fn enforce(&self, estimate: &ResourceEstimate) -> Result<(), Diagnostic> {
        if self.require_complete_statistics && !estimate.statistics_complete {
            return Err(Diagnostic::capability(
                "resource policy requires complete row and byte statistics",
            ));
        }
        for (actual, limit, label) in [
            (estimate.input_rows, self.max_input_rows, "input rows"),
            (estimate.input_bytes, self.max_input_bytes, "input bytes"),
            (
                estimate.peak_memory_bytes,
                self.max_peak_memory_bytes,
                "peak memory bytes",
            ),
        ] {
            if let (Some(actual), Some(limit)) = (actual, limit)
                && actual > limit
            {
                return Err(Diagnostic::capability(format!(
                    "estimated {label} ({actual}) exceeds policy limit ({limit})"
                )));
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanPolicy {
    pub allowed_executors: Vec<ExecutorKind>,
    pub max_partitions: u32,
    pub require_checkpoint_for_incremental: bool,
    pub resource_limits: ResourceLimits,
}
impl Default for PlanPolicy {
    fn default() -> Self {
        Self {
            allowed_executors: vec![ExecutorKind::NativeRust],
            max_partitions: 1,
            require_checkpoint_for_incremental: true,
            resource_limits: ResourceLimits::default(),
        }
    }
}

/// Complete boundary input for a planning request. This keeps validation and
/// policy evaluation together for callers that do not need the legacy helpers.
#[derive(Clone, Debug)]
pub struct PlanRequest<'a> {
    pub ir: &'a CanonicalIr,
    pub source: &'a ConnectorDescriptor,
    pub sink: &'a ConnectorDescriptor,
    pub profile: Profile,
    pub execution: ExecutionMode,
    pub override_executor: Option<ExecutorKind>,
    pub statistics: PlanStatistics,
    pub policy: PlanPolicy,
}

impl PlanRequest<'_> {
    pub fn validate(&self) -> Result<(), Diagnostic> {
        self.ir
            .validate()
            .map_err(|message| Diagnostic::invalid("ir", message))?;
        validate_descriptor(self.source)?;
        validate_descriptor(self.sink)?;
        required_capability(self.source, "read")?;
        required_capability(self.sink, "write")?;
        self.statistics.validate()
    }
}

fn estimate_resources(statistics: &PlanStatistics, partitions: u32) -> ResourceEstimate {
    let selectivity = u64::from(statistics.selectivity_basis_points.unwrap_or(10_000));
    let output_rows = statistics
        .estimated_rows
        .map(|rows| rows.saturating_mul(selectivity) / 10_000);
    let output_bytes = statistics
        .estimated_bytes
        .map(|bytes| bytes.saturating_mul(selectivity) / 10_000);
    let peak_memory_bytes = statistics.estimated_bytes.map(|bytes| {
        // Native stages process one partition at a time; retain a 20% buffer
        // for decoded values and operator state.
        bytes
            .saturating_add(bytes / 5)
            .saturating_add(u64::from(partitions).saturating_mul(4096))
    });
    ResourceEstimate {
        input_rows: statistics.estimated_rows,
        output_rows,
        input_bytes: statistics.estimated_bytes,
        output_bytes,
        network_bytes: output_bytes,
        peak_memory_bytes,
        startup_cost_units: 10_u32.saturating_add(partitions),
        statistics_complete: statistics.estimated_rows.is_some()
            && statistics.estimated_bytes.is_some(),
    }
}
/// Plans a batch pipeline without a policy.
///
/// # Errors
/// Returns a planning or capability diagnostic.
pub fn plan(
    ir: &CanonicalIr,
    source: &ConnectorDescriptor,
    sink: &ConnectorDescriptor,
    profile: Profile,
    override_executor: Option<ExecutorKind>,
) -> Result<PhysicalPlan, Diagnostic> {
    build(
        ir,
        source,
        sink,
        profile,
        ExecutionMode::Batch,
        override_executor.as_ref(),
        None,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn build(
    ir: &CanonicalIr,
    source: &ConnectorDescriptor,
    sink: &ConnectorDescriptor,
    profile: Profile,
    execution: ExecutionMode,
    override_executor: Option<&ExecutorKind>,
    allowed: Option<&[ExecutorKind]>,
    requested_partitions: Option<u32>,
) -> Result<PhysicalPlan, Diagnostic> {
    ir.validate().map_err(|m| Diagnostic::invalid("ir", m))?;
    required_capability(sink, "write")?;
    let operators = linear_operators(ir)?;
    let (executor, selection) =
        selection::select(&operators, profile, execution, override_executor, allowed)?;
    let pushed_down = capability(source, "predicate_pushdown")
        .is_some_and(|item| item.supported && item.limitations.is_empty());
    let partitions = capability(source, "partitioned_read")
        .filter(|item| item.supported)
        .map_or(1, |item| {
            item.parameters
                .iter()
                .find_map(|parameter| parameter.strip_prefix("max_partitions="))
                .and_then(|value| value.parse().ok())
                .unwrap_or(1)
        })
        .min(requested_partitions.unwrap_or(u32::MAX))
        .max(1);
    let steps = operators
        .iter()
        .map(|o| format!("{:?}", o.operator).to_lowercase())
        .collect::<Vec<_>>()
        .join(" -> ");
    let mut explain = vec![format!("executor: {executor:?} ({})", selection.basis)];
    explain.extend(
        selection
            .candidates
            .iter()
            .filter(|c| !c.accepted)
            .map(|c| format!("rejected {:?}: {}", c.executor, c.reasons.join("; "))),
    );
    explain.push(format!("predicate pushdown: {pushed_down}"));
    explain.push(format!(
        "operators: scan -> {steps}{}sink",
        if steps.is_empty() { "" } else { " -> " }
    ));
    Ok(PhysicalPlan {
        executor,
        selection,
        execution,
        policy_checks: Vec::new(),
        operators,
        stages: vec!["read".into(), "transform".into(), "write".into()],
        pushed_down,
        explain,
        checkpoint_boundaries: if capability(source, "incremental_read")
            .is_some_and(|item| item.supported)
        {
            vec!["after_sink_commit".into()]
        } else {
            vec![]
        },
        partitions,
        resource_estimate: estimate_resources(&PlanStatistics::default(), partitions),
        workload: workload::Workload::default(),
        pushdown: pushdown::Pushdown::default(),
    })
}

pub fn plan_with_statistics(
    ir: &CanonicalIr,
    source: &ConnectorDescriptor,
    sink: &ConnectorDescriptor,
    profile: Profile,
    override_executor: Option<ExecutorKind>,
    statistics: &PlanStatistics,
    policy: &PlanPolicy,
) -> Result<PhysicalPlan, Diagnostic> {
    plan_statistics(
        ir,
        source,
        sink,
        profile,
        ExecutionMode::Batch,
        override_executor.as_ref(),
        statistics,
        policy,
    )
}

#[allow(clippy::too_many_arguments)]
fn plan_statistics(
    ir: &CanonicalIr,
    source: &ConnectorDescriptor,
    sink: &ConnectorDescriptor,
    profile: Profile,
    execution: ExecutionMode,
    override_executor: Option<&ExecutorKind>,
    statistics: &PlanStatistics,
    policy: &PlanPolicy,
) -> Result<PhysicalPlan, Diagnostic> {
    statistics.validate()?;
    let mut physical = policy_plan(
        ir,
        source,
        sink,
        profile,
        execution,
        override_executor,
        policy,
        statistics.available_partitions,
    )?;
    physical.resource_estimate = estimate_resources(statistics, physical.partitions);
    let limits = &policy.resource_limits;
    let enforced = limits.enforce(&physical.resource_estimate);
    let any_limit = limits.require_complete_statistics
        || limits.max_input_rows.is_some()
        || limits.max_input_bytes.is_some()
        || limits.max_peak_memory_bytes.is_some();
    physical.policy_checks.push(PolicyCheck::new(
        "resource_limits",
        match (&enforced, any_limit) {
            (Err(_), _) => "fail",
            (Ok(()), true) => "pass",
            (Ok(()), false) => "not_applicable",
        },
        format!(
            "max_input_rows={:?}, max_input_bytes={:?}, max_peak_memory_bytes={:?}, require_complete_statistics={}",
            limits.max_input_rows, limits.max_input_bytes, limits.max_peak_memory_bytes, limits.require_complete_statistics
        ),
    ));
    enforced?;
    physical.explain.push(format!(
        "resource estimate: rows={:?}, bytes={:?}, output_bytes={:?}, peak_memory_bytes={:?}, complete={}",
        physical.resource_estimate.input_rows,
        physical.resource_estimate.input_bytes,
        physical.resource_estimate.output_bytes,
        physical.resource_estimate.peak_memory_bytes,
        physical.resource_estimate.statistics_complete,
    ));
    physical.validate()?;
    Ok(physical)
}

/// Validates all planning inputs, constructs a physical plan, evaluates policy
/// and resources, and emits a deterministic explain trail.
pub fn plan_pipeline(request: &PlanRequest<'_>) -> Result<PhysicalPlan, Diagnostic> {
    request.validate()?;
    let mut physical = plan_statistics(
        request.ir,
        request.source,
        request.sink,
        request.profile,
        request.execution,
        request.override_executor.as_ref(),
        &request.statistics,
        &request.policy,
    )?;
    physical.explain.push(format!(
        "validated connectors: source={}, sink={}",
        request.source.identity, request.sink.identity
    ));
    physical.validate()?;
    Ok(physical)
}

pub fn plan_with_policy(
    ir: &CanonicalIr,
    source: &ConnectorDescriptor,
    sink: &ConnectorDescriptor,
    profile: Profile,
    override_executor: Option<ExecutorKind>,
    policy: &PlanPolicy,
) -> Result<PhysicalPlan, Diagnostic> {
    policy_plan(
        ir,
        source,
        sink,
        profile,
        ExecutionMode::Batch,
        override_executor.as_ref(),
        policy,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn policy_plan(
    ir: &CanonicalIr,
    source: &ConnectorDescriptor,
    sink: &ConnectorDescriptor,
    profile: Profile,
    execution: ExecutionMode,
    override_executor: Option<&ExecutorKind>,
    policy: &PlanPolicy,
    requested_partitions: Option<u32>,
) -> Result<PhysicalPlan, Diagnostic> {
    let mut physical = build(
        ir,
        source,
        sink,
        profile,
        execution,
        override_executor,
        Some(&policy.allowed_executors),
        requested_partitions,
    )?;
    physical.policy_checks.push(PolicyCheck::new(
        "allowed_executors",
        "pass",
        format!(
            "{:?} is in {:?}",
            physical.executor, policy.allowed_executors
        ),
    ));
    let partitions_ok = physical.partitions <= policy.max_partitions;
    physical.policy_checks.push(PolicyCheck::new(
        "max_partitions",
        if partitions_ok { "pass" } else { "fail" },
        format!(
            "planned {} of at most {}",
            physical.partitions, policy.max_partitions
        ),
    ));
    if !partitions_ok {
        return Err(Diagnostic::capability(
            "planned partitions exceed policy limit",
        ));
    }
    let incremental = capability(source, "incremental_read").is_some_and(|item| item.supported);
    let checkpoint_missing = incremental && physical.checkpoint_boundaries.is_empty();
    physical.policy_checks.push(PolicyCheck::new(
        "checkpoint_for_incremental",
        match (
            policy.require_checkpoint_for_incremental,
            incremental,
            checkpoint_missing,
        ) {
            (false, ..) | (true, false, _) => "not_applicable",
            (true, true, false) => "pass",
            (true, true, true) => "fail",
        },
        format!("boundaries: {:?}", physical.checkpoint_boundaries),
    ));
    if policy.require_checkpoint_for_incremental && checkpoint_missing {
        return Err(Diagnostic::capability(
            "incremental source requires a checkpoint boundary",
        ));
    }
    physical.explain.push(format!(
        "policy: executor={:?}, max_partitions={}, require_checkpoint_for_incremental={}",
        physical.executor, policy.max_partitions, policy.require_checkpoint_for_incremental
    ));
    Ok(physical)
}

#[cfg(test)]
mod tests {
    fn chain(ops: &[(&str, Operator, &[&str])]) -> CanonicalIr {
        CanonicalIr {
            version: "platform/ir/v1".into(),
            nodes: ops
                .iter()
                .map(|(id, op, inputs)| IrNode {
                    node_id: Identifier::parse(*id).unwrap(),
                    operator: op.clone(),
                    inputs: inputs
                        .iter()
                        .map(|i| Identifier::parse(*i).unwrap())
                        .collect(),
                    output_schema: vec![],
                    properties: serde_json::json!({"field": *id}),
                    provenance: vec![format!("test.{id}")],
                })
                .collect(),
        }
    }

    #[test]
    fn linear_operators_follow_inputs_not_declaration_order() {
        let ir = chain(&[
            ("sink", Operator::Sink, &["b"]),
            ("b", Operator::Sort, &["a"]),
            ("scan", Operator::Scan, &[]),
            ("a", Operator::Filter, &["scan"]),
        ]);
        let ops = linear_operators(&ir).unwrap();
        assert_eq!(
            ops.iter().map(|o| o.node_id.as_str()).collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        assert_eq!(ops[0].properties["field"], "a");
    }

    #[test]
    fn linear_operators_reject_branches_and_missing_sinks() {
        let branched = chain(&[
            ("scan", Operator::Scan, &[]),
            ("a", Operator::Filter, &["scan"]),
            ("b", Operator::Filter, &["scan"]),
            ("sink", Operator::Sink, &["a"]),
        ]);
        assert_eq!(
            linear_operators(&branched).unwrap_err().code,
            "PLAT-PLAN-002"
        );
        let no_sink = chain(&[
            ("scan", Operator::Scan, &[]),
            ("a", Operator::Filter, &["scan"]),
        ]);
        assert_eq!(
            linear_operators(&no_sink).unwrap_err().code,
            "PLAT-PLAN-002"
        );
    }

    use super::*;
    use connectors::api::Capability;
    use platform_core::Identifier;
    use transformation::ir::{CanonicalIr, IrNode, Operator};
    fn descriptor(name: &str, caps: Vec<Capability>) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: name.into(),
            version: "1".into(),
            capabilities: caps,
        }
    }
    fn cap(name: &str) -> Capability {
        Capability {
            name: name.into(),
            supported: true,
            parameters: vec![],
            limitations: vec![],
            evidence: vec!["test".into()],
        }
    }
    #[test]
    fn rejected_override_cannot_bypass_profile() {
        let ir = CanonicalIr {
            version: "v1".into(),
            nodes: vec![IrNode {
                node_id: Identifier::parse("scan").unwrap(),
                operator: Operator::Scan,
                inputs: vec![],
                output_schema: vec![],
                properties: serde_json::Value::Null,
                provenance: vec![],
            }],
        };
        assert!(
            plan(
                &ir,
                &descriptor("csv", vec![]),
                &descriptor("pg", vec![cap("write")]),
                Profile::Lean,
                Some(ExecutorKind::DataFusion)
            )
            .is_err()
        );
    }
    #[test]
    fn policy_limits_partitioning_and_records_explain_evidence() {
        let ir = CanonicalIr {
            version: "v1".into(),
            nodes: vec![
                IrNode {
                    node_id: Identifier::parse("scan").unwrap(),
                    operator: Operator::Scan,
                    inputs: vec![],
                    output_schema: vec![],
                    properties: serde_json::Value::Null,
                    provenance: vec!["source".into()],
                },
                IrNode {
                    node_id: Identifier::parse("sink").unwrap(),
                    operator: Operator::Sink,
                    inputs: vec![Identifier::parse("scan").unwrap()],
                    output_schema: vec![],
                    properties: serde_json::Value::Null,
                    provenance: vec!["sink".into()],
                },
            ],
        };
        let partitioned = Capability {
            name: "partitioned_read".into(),
            supported: true,
            parameters: vec!["max_partitions=4".into()],
            limitations: vec![],
            evidence: vec!["test".into()],
        };
        let policy = PlanPolicy::default();
        assert!(
            plan_with_policy(
                &ir,
                &descriptor("csv", vec![partitioned]),
                &descriptor("pg", vec![cap("write")]),
                Profile::Lean,
                None,
                &policy
            )
            .is_err()
        );
    }
    #[test]
    fn statistics_produce_deterministic_conservative_estimate() {
        let ir = CanonicalIr {
            version: "v1".into(),
            nodes: vec![
                IrNode {
                    node_id: Identifier::parse("scan").unwrap(),
                    operator: Operator::Scan,
                    inputs: vec![],
                    output_schema: vec![],
                    properties: serde_json::Value::Null,
                    provenance: vec!["source".into()],
                },
                IrNode {
                    node_id: Identifier::parse("sink").unwrap(),
                    operator: Operator::Sink,
                    inputs: vec![Identifier::parse("scan").unwrap()],
                    output_schema: vec![],
                    properties: serde_json::Value::Null,
                    provenance: vec!["sink".into()],
                },
            ],
        };
        let statistics = PlanStatistics {
            estimated_rows: Some(1_000),
            estimated_bytes: Some(10_000),
            selectivity_basis_points: Some(2_500),
            available_partitions: Some(1),
        };
        let plan = plan_with_statistics(
            &ir,
            &descriptor("csv", vec![]),
            &descriptor("pg", vec![cap("write")]),
            Profile::Lean,
            None,
            &statistics,
            &PlanPolicy::default(),
        )
        .unwrap();
        assert_eq!(plan.resource_estimate.output_rows, Some(250));
        assert_eq!(plan.resource_estimate.output_bytes, Some(2_500));
        assert_eq!(plan.resource_estimate.peak_memory_bytes, Some(16_096));
        assert!(plan.resource_estimate.statistics_complete);
        assert!(plan.explain.last().unwrap().contains("resource estimate"));
    }
    #[test]
    fn resource_policy_rejects_estimate_over_limit_and_unknown_stats_when_required() {
        let ir = CanonicalIr {
            version: "v1".into(),
            nodes: vec![
                IrNode {
                    node_id: Identifier::parse("scan").unwrap(),
                    operator: Operator::Scan,
                    inputs: vec![],
                    output_schema: vec![],
                    properties: serde_json::Value::Null,
                    provenance: vec!["source".into()],
                },
                IrNode {
                    node_id: Identifier::parse("sink").unwrap(),
                    operator: Operator::Sink,
                    inputs: vec![Identifier::parse("scan").unwrap()],
                    output_schema: vec![],
                    properties: serde_json::Value::Null,
                    provenance: vec!["sink".into()],
                },
            ],
        };
        let source = descriptor("csv", vec![]);
        let sink = descriptor("pg", vec![cap("write")]);
        let capped = PlanPolicy {
            resource_limits: ResourceLimits {
                max_input_bytes: Some(99),
                ..ResourceLimits::default()
            },
            ..PlanPolicy::default()
        };
        assert!(
            plan_with_statistics(
                &ir,
                &source,
                &sink,
                Profile::Lean,
                None,
                &PlanStatistics {
                    estimated_bytes: Some(100),
                    ..PlanStatistics::default()
                },
                &capped,
            )
            .is_err()
        );
        let strict = PlanPolicy {
            resource_limits: ResourceLimits {
                require_complete_statistics: true,
                ..ResourceLimits::default()
            },
            ..PlanPolicy::default()
        };
        assert!(
            plan_with_statistics(
                &ir,
                &source,
                &sink,
                Profile::Lean,
                None,
                &PlanStatistics::default(),
                &strict,
            )
            .is_err()
        );
    }
    #[test]
    fn invalid_statistics_are_rejected_before_planning() {
        assert!(
            PlanStatistics {
                selectivity_basis_points: Some(10_001),
                ..PlanStatistics::default()
            }
            .validate()
            .is_err()
        );
    }
    #[test]
    fn plan_is_deterministic_and_round_trips_as_a_public_artifact() {
        let ir = CanonicalIr {
            version: "v1".into(),
            nodes: vec![
                IrNode {
                    node_id: Identifier::parse("scan").unwrap(),
                    operator: Operator::Scan,
                    inputs: vec![],
                    output_schema: vec![],
                    properties: serde_json::Value::Null,
                    provenance: vec!["source".into()],
                },
                IrNode {
                    node_id: Identifier::parse("sink").unwrap(),
                    operator: Operator::Sink,
                    inputs: vec![Identifier::parse("scan").unwrap()],
                    output_schema: vec![],
                    properties: serde_json::Value::Null,
                    provenance: vec!["sink".into()],
                },
            ],
        };
        let source = descriptor("csv", vec![]);
        let sink = descriptor("pg", vec![cap("write")]);
        let statistics = PlanStatistics {
            estimated_rows: Some(3),
            estimated_bytes: Some(30),
            ..PlanStatistics::default()
        };
        let first = plan_with_statistics(
            &ir,
            &source,
            &sink,
            Profile::Lean,
            None,
            &statistics,
            &PlanPolicy::default(),
        )
        .unwrap();
        let second = plan_with_statistics(
            &ir,
            &source,
            &sink,
            Profile::Lean,
            None,
            &statistics,
            &PlanPolicy::default(),
        )
        .unwrap();
        assert_eq!(first, second);
        let artifact = serde_json::to_string(&first).unwrap();
        let decoded: PhysicalPlan = serde_json::from_str(&artifact).unwrap();
        assert_eq!(decoded, first);
        assert!(decoded.validate().is_ok());
    }
    #[test]
    fn physical_plan_invariants_reject_invalid_executor_handoff() {
        let invalid = PhysicalPlan {
            executor: ExecutorKind::NativeRust,
            selection: ExecutorSelection::default(),
            execution: ExecutionMode::Batch,
            policy_checks: vec![],
            operators: vec![],
            stages: vec!["write".into(), "read".into()],
            pushed_down: false,
            explain: vec![],
            checkpoint_boundaries: vec![],
            partitions: 0,
            resource_estimate: ResourceEstimate::default(),
            workload: workload::Workload::default(),
            pushdown: pushdown::Pushdown::default(),
        };
        assert!(invalid.validate().is_err());
    }
    #[test]
    fn pipeline_request_validates_boundaries_and_emits_connector_evidence() {
        let ir = CanonicalIr {
            version: "v1".into(),
            nodes: vec![
                IrNode {
                    node_id: Identifier::parse("scan").unwrap(),
                    operator: Operator::Scan,
                    inputs: vec![],
                    output_schema: vec![],
                    properties: serde_json::Value::Null,
                    provenance: vec!["source".into()],
                },
                IrNode {
                    node_id: Identifier::parse("sink").unwrap(),
                    operator: Operator::Sink,
                    inputs: vec![Identifier::parse("scan").unwrap()],
                    output_schema: vec![],
                    properties: serde_json::Value::Null,
                    provenance: vec!["sink".into()],
                },
            ],
        };
        let source = descriptor("csv", vec![cap("read")]);
        let sink = descriptor("pg", vec![cap("write")]);
        let request = PlanRequest {
            ir: &ir,
            source: &source,
            sink: &sink,
            profile: Profile::Lean,
            execution: ExecutionMode::Batch,
            override_executor: None,
            statistics: PlanStatistics::default(),
            policy: PlanPolicy::default(),
        };
        let physical = plan_pipeline(&request).unwrap();
        assert!(
            physical
                .explain
                .iter()
                .any(|item| item.contains("source=csv, sink=pg"))
        );
        let bad_source = descriptor("bad", vec![]);
        let missing_read = PlanRequest {
            source: &bad_source,
            ..request
        };
        assert!(plan_pipeline(&missing_read).is_err());
    }
}
