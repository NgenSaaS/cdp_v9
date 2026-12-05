//! `pipeline explain` (E3-5): the physical plan, the executor choice with
//! every rejected candidate, and the policy evidence, as text or JSON.
//!
//! Connection settings never appear: the sink shows its connector, table and
//! keys only.
use crate::Planned;
use serde_json::{Value, json};
use std::fmt::Write as _;

fn lower<T: std::fmt::Debug>(value: &T) -> String {
    format!("{value:?}").to_lowercase()
}

/// What the plan offers the source, if anything.
fn pushdown_line(pushdown: &planner::pushdown::Pushdown) -> Option<String> {
    if pushdown.is_empty() {
        return None;
    }
    let columns = pushdown
        .columns
        .as_ref()
        .map_or_else(|| "all".to_owned(), |c| c.join(", "));
    Some(format!(
        "Pushdown: {} filter clause(s) offered to the source; columns read: {columns}",
        pushdown.filters.len()
    ))
}

/// The workload class, its reason and traits, on one line.
fn workload_line(workload: &planner::workload::Workload) -> String {
    let class = serde_json::to_value(workload.class)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_default();
    let traits = if workload.traits.is_empty() {
        String::new()
    } else {
        format!("; traits: {}", workload.traits.join(", "))
    };
    format!(
        "Workload: {class} ({}){traits}",
        workload.reasons.join("; ")
    )
}

/// The explain document: pipeline identity, plan hash, IR and plan.
#[must_use]
pub fn explain_json(planned: &Planned) -> Value {
    let spec = &planned.pipeline.spec;
    json!({
        "pipeline": {
            "name": planned.pipeline.metadata.name,
            "api_version": planned.pipeline.api_version,
            "profile": lower(&spec.profile),
            "lifecycle": lower(&spec.lifecycle),
            "execution": lower(&planned.plan.execution),
            "source": spec.source.connector,
            "sink": spec.sink.connector,
            "workload": planned.plan.workload,
        },
        "plan_hash": planned.plan.hash(),
        "ir": planned.ir,
        "plan": planned.plan,
    })
}

/// A one-line summary of what an operator does.
fn describe(properties: &Value) -> String {
    let text = |v: &Value| v.as_str().map_or_else(|| v.to_string(), str::to_owned);
    if let Some(rules) = properties.get("rules").and_then(Value::as_array) {
        let names = rules
            .iter()
            .map(|r| {
                let name = r.get("name").map_or_else(String::new, text);
                let on_fail = r.get("on_fail").map_or_else(|| "fail".to_owned(), text);
                format!("{name} ({on_fail})")
            })
            .collect::<Vec<_>>()
            .join(", ");
        return format!("rules {names}");
    }
    if let Some(predicate) = properties.get("predicate").filter(|p| p.is_object()) {
        return describe(predicate);
    }
    if let Some(expression) = properties
        .get("expression")
        .or_else(|| properties.get("condition"))
    {
        return format!("where {}", text(expression));
    }
    if let Some(mapping) = properties.get("mapping").and_then(Value::as_object) {
        let columns = mapping
            .iter()
            .map(|(name, source)| {
                if let Some(e) = source.get("expression") {
                    return format!("{name} = {}", text(e));
                }
                let column = source.get("source").map_or_else(|| text(source), text);
                if column == *name {
                    name.clone()
                } else {
                    format!("{name} <- {column}")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let keep = properties.get("keep_input").and_then(Value::as_bool) == Some(true);
        return if keep {
            format!("add {columns}")
        } else {
            format!("keep {columns}")
        };
    }
    let field = properties.get("field").map(text);
    if let Some(keys) = properties.get("keys") {
        return format!("by {keys}");
    }
    match (
        field,
        properties.get("to"),
        properties.get("order"),
        properties.get("value"),
    ) {
        (Some(f), Some(to), ..) => format!("{f} as {}", text(to)),
        (Some(f), _, Some(order), _) => format!("{f} {}", text(order)),
        (Some(f), _, _, Some(v)) => {
            let op = properties.get("operator").map_or("equals".into(), text);
            format!("{f} {op} {v}")
        }
        (Some(f), ..) => f,
        _ => String::new(),
    }
}

/// The human-readable explain.
#[must_use]
pub fn explain_text(planned: &Planned) -> String {
    let plan = &planned.plan;
    let spec = &planned.pipeline.spec;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Pipeline {} ({}; {} profile, {} lifecycle, {} execution)",
        planned.pipeline.metadata.name,
        planned.pipeline.api_version,
        lower(&spec.profile),
        lower(&spec.lifecycle).replace("onetime", "one-time"),
        lower(&plan.execution)
    );
    let _ = writeln!(out, "Plan sha256:{}", plan.hash());
    let _ = writeln!(out, "{}", workload_line(&plan.workload));
    if let Some(line) = pushdown_line(&plan.pushdown) {
        let _ = writeln!(out, "{line}");
    }
    let _ = writeln!(
        out,
        "\nExecutor: {:?} ({})",
        plan.executor, plan.selection.basis
    );
    for candidate in plan.selection.candidates.iter().filter(|c| !c.accepted) {
        let _ = writeln!(
            out,
            "  rejected {:?}: {}",
            candidate.executor,
            candidate.reasons.join("; ")
        );
    }
    let _ = writeln!(out, "\nSteps:");
    let keys = spec
        .sink
        .config
        .get("keys")
        .map(|k| format!(", keys {k}"))
        .unwrap_or_default();
    let table = spec
        .sink
        .config
        .get("table")
        .and_then(Value::as_str)
        .unwrap_or("?");
    let mut rows = vec![(
        "scan".to_owned(),
        spec.source.connector.clone(),
        "spec.source".to_owned(),
    )];
    rows.extend(plan.operators.iter().map(|o| {
        (
            lower(&o.operator),
            describe(&o.properties),
            o.provenance.join(", "),
        )
    }));
    rows.push((
        "sink".into(),
        format!("{} table {table}{keys}", spec.sink.connector),
        "spec.sink".into(),
    ));
    for (index, (operator, detail, from)) in rows.iter().enumerate() {
        let _ = writeln!(out, "  {:>2}. {operator:<12} {detail}  [{from}]", index + 1);
    }
    let _ = writeln!(
        out,
        "\nPredicate pushdown: {}. Partitions: {}. Checkpoints: {}.",
        if plan.pushed_down { "yes" } else { "no" },
        plan.partitions,
        if plan.checkpoint_boundaries.is_empty() {
            "none".to_owned()
        } else {
            plan.checkpoint_boundaries.join(", ")
        }
    );
    let _ = writeln!(out, "\nPolicy:");
    for check in &plan.policy_checks {
        let _ = writeln!(
            out,
            "  {:<15} {:<27} {}",
            check.outcome, check.rule, check.detail
        );
    }
    let estimate = &plan.resource_estimate;
    let known = |v: Option<u64>| v.map_or_else(|| "unknown".to_owned(), |n| n.to_string());
    let _ = writeln!(
        out,
        "\nResources: input rows {}, input bytes {}, peak memory {} (statistics {}).",
        known(estimate.input_rows),
        known(estimate.input_bytes),
        known(estimate.peak_memory_bytes),
        if estimate.statistics_complete {
            "complete"
        } else {
            "incomplete"
        }
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describes_each_operator_shape() {
        for (properties, expected) in [
            (json!({"expression": "a > 1"}), "where a > 1"),
            (
                json!({"mapping": {"n": {"expression": "upper(x)"}}, "keep_input": true}),
                "add n = upper(x)",
            ),
            (
                json!({"mapping": {"id": "id", "who": {"source": "name"}}}),
                "keep id, who <- name",
            ),
            (json!({"field": "age", "to": "integer"}), "age as integer"),
            (json!({"field": "age", "order": "desc"}), "age desc"),
            (json!({"keys": ["id"]}), "by [\"id\"]"),
            (json!({"field": "s", "value": "A"}), "s equals \"A\""),
            (
                json!({"predicate": {"field": "s", "operator": "not_equals", "value": 1}}),
                "s not_equals 1",
            ),
        ] {
            assert_eq!(describe(&properties), expected);
        }
    }
}
