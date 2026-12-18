//! Workload classification (E3-2): what kind of job a pipeline is, worked
//! out from its lifecycle, execution mode, source capabilities and
//! configuration, and its operators. Each rule that applied is recorded as a
//! reason, so the class shows in explain output and in run evidence.
//!
//! | Class | Recognised by |
//! | --- | --- |
//! | `streaming` | streaming or hybrid execution |
//! | `analytical` | a join, lookup, aggregate, window or reshape |
//! | `replication` | continuous polling of an incremental source into keyed writes |
//! | `incremental_sync` | an incremental cursor, or incremental execution |
//! | `file_feed` | a file, SFTP or object-storage source that is scheduled or continuous |
//! | `bulk_load` | anything else: a whole dataset moved once or replaced |
//!
//! The first matching row decides the class; the other observations stay as
//! traits.

use crate::PlannedOperator;
use connectors::api::{ConnectorDescriptor, capability};
use pipeline_model::{ExecutionMode, Lifecycle};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use transformation::ir::Operator;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkloadClass {
    Streaming,
    Analytical,
    Replication,
    IncrementalSync,
    FileFeed,
    #[default]
    BulkLoad,
}

/// A pipeline's workload class, the traits seen and why.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Workload {
    pub class: WorkloadClass,
    /// Observations: `relational`, `stateful_cursor`, `keyed_writes`,
    /// `replace_writes`, `file_source`, `quality_gated`, `partitioned_read`,
    /// `partitioned_output`.
    pub traits: Vec<String>,
    /// The rule that decided the class, and the inputs it used.
    pub reasons: Vec<String>,
}

/// What the classifier looks at.
pub struct WorkloadInput<'a> {
    pub lifecycle: Lifecycle,
    pub execution: ExecutionMode,
    pub source: &'a ConnectorDescriptor,
    pub source_config: &'a Value,
    pub sink_config: &'a Value,
    pub operators: &'a [PlannedOperator],
}

const FILE_CONNECTORS: [&str; 7] = [
    "csv",
    "json",
    "excel",
    "parquet",
    "delta",
    "fixed_width",
    "sftp",
];

/// What the classifier found, for the traits.
#[derive(Clone, Copy)]
#[allow(clippy::struct_excessive_bools)] // independent observations
struct Facts {
    relational: bool,
    cursor: bool,
    keyed: bool,
    replace: bool,
    file: bool,
}

/// The observations recorded alongside the class.
fn traits(input: &WorkloadInput<'_>, facts: Facts) -> Vec<String> {
    let Facts {
        relational,
        cursor,
        keyed,
        replace,
        file,
    } = facts;
    let mut traits = Vec::new();
    let mut note = |condition: bool, name: &str| {
        if condition {
            traits.push(name.to_owned());
        }
    };
    note(relational, "relational");
    note(cursor, "stateful_cursor");
    note(keyed, "keyed_writes");
    note(replace, "replace_writes");
    note(file, "file_source");
    note(
        input
            .operators
            .iter()
            .any(|o| o.operator == Operator::Quality),
        "quality_gated",
    );
    note(
        input.source_config.get("partition").is_some(),
        "partitioned_read",
    );
    note(
        input.sink_config.get("partition_by").is_some(),
        "partitioned_output",
    );
    traits
}

/// Classifies a pipeline; see the module documentation.
#[must_use]
pub fn classify(input: &WorkloadInput<'_>) -> Workload {
    let relational: Vec<String> = input
        .operators
        .iter()
        .filter(|o| {
            matches!(
                o.operator,
                Operator::Join
                    | Operator::Lookup
                    | Operator::Aggregate
                    | Operator::Window
                    | Operator::Normalize
                    | Operator::Denormalize
            )
        })
        .map(|o| format!("{:?}", o.operator).to_lowercase())
        .collect();
    let cursor = input.source_config.get("incremental").is_some();
    let cursor_capable = capability(input.source, "incremental_read").is_some();
    let keyed = input.sink_config.get("keys").is_some();
    let replace = input.sink_config.get("mode").and_then(Value::as_str) == Some("replace");
    let file = FILE_CONNECTORS.contains(&input.source.identity.as_str());
    let recurring = matches!(
        input.lifecycle,
        Lifecycle::Scheduled | Lifecycle::Continuous
    );

    let traits = traits(
        input,
        Facts {
            relational: !relational.is_empty(),
            cursor,
            keyed,
            replace,
            file,
        },
    );
    let lifecycle = match input.lifecycle {
        Lifecycle::OneTime => "one-time",
        Lifecycle::Scheduled => "scheduled",
        Lifecycle::Continuous => "continuous",
    };
    let (class, reason) = if matches!(
        input.execution,
        ExecutionMode::Streaming | ExecutionMode::Hybrid
    ) {
        (
            WorkloadClass::Streaming,
            format!("{:?} execution", input.execution).to_lowercase(),
        )
    } else if !relational.is_empty() {
        (
            WorkloadClass::Analytical,
            format!("relational operators: {}", relational.join(", ")),
        )
    } else if input.lifecycle == Lifecycle::Continuous && cursor && keyed {
        (
            WorkloadClass::Replication,
            "continuous polling of an incremental cursor into keyed writes".to_owned(),
        )
    } else if cursor || input.execution == ExecutionMode::Incremental {
        let capable = if cursor_capable {
            format!("{} supports incremental reads", input.source.identity)
        } else {
            format!("{} declares no incremental reads", input.source.identity)
        };
        (
            WorkloadClass::IncrementalSync,
            format!("incremental cursor on a {lifecycle} pipeline; {capable}"),
        )
    } else if file && recurring {
        (
            WorkloadClass::FileFeed,
            format!(
                "{} files picked up on a {lifecycle} pipeline",
                input.source.identity
            ),
        )
    } else {
        let how = if replace { "replaced" } else { "moved" };
        (
            WorkloadClass::BulkLoad,
            format!("the whole source {how} on a {lifecycle} pipeline, without a cursor"),
        )
    };
    Workload {
        class,
        traits,
        reasons: vec![reason],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn operator(kind: Operator) -> PlannedOperator {
        PlannedOperator {
            node_id: "n".into(),
            operator: kind,
            properties: Value::Null,
            provenance: Vec::new(),
        }
    }

    fn class(
        lifecycle: Lifecycle,
        execution: ExecutionMode,
        source: &str,
        source_config: &Value,
        sink_config: &Value,
        operators: &[PlannedOperator],
    ) -> Workload {
        let registry = connectors::builtin_registry().unwrap();
        let descriptor = registry.descriptor(source).unwrap();
        classify(&WorkloadInput {
            lifecycle,
            execution,
            source: &descriptor,
            source_config,
            sink_config,
            operators,
        })
    }

    #[test]
    fn each_class_and_its_reason() {
        let none = json!({});
        let cursor = json!({ "incremental": { "column": "updated_at" } });
        let keyed = json!({ "keys": ["id"] });
        let streaming = class(
            Lifecycle::Continuous,
            ExecutionMode::Streaming,
            "postgresql",
            &cursor,
            &keyed,
            &[],
        );
        assert_eq!(streaming.class, WorkloadClass::Streaming);
        let joined = class(
            Lifecycle::Scheduled,
            ExecutionMode::Batch,
            "csv",
            &none,
            &none,
            &[operator(Operator::Filter), operator(Operator::Join)],
        );
        assert_eq!(joined.class, WorkloadClass::Analytical);
        assert_eq!(joined.reasons, ["relational operators: join"]);
        let replica = class(
            Lifecycle::Continuous,
            ExecutionMode::Batch,
            "mysql",
            &cursor,
            &keyed,
            &[],
        );
        assert_eq!(replica.class, WorkloadClass::Replication);
        let sync = class(
            Lifecycle::Scheduled,
            ExecutionMode::Incremental,
            "postgresql",
            &cursor,
            &none,
            &[],
        );
        assert_eq!(sync.class, WorkloadClass::IncrementalSync);
        assert!(sync.reasons[0].contains("postgresql supports incremental reads"));
        let feed = class(
            Lifecycle::Scheduled,
            ExecutionMode::Batch,
            "sftp",
            &none,
            &none,
            &[],
        );
        assert_eq!(feed.class, WorkloadClass::FileFeed);
        let once = class(
            Lifecycle::OneTime,
            ExecutionMode::Batch,
            "csv",
            &none,
            &json!({ "mode": "replace" }),
            &[operator(Operator::Quality)],
        );
        assert_eq!(once.class, WorkloadClass::BulkLoad);
        assert_eq!(
            once.traits,
            ["replace_writes", "file_source", "quality_gated"]
        );
        assert_eq!(
            once.reasons,
            ["the whole source replaced on a one-time pipeline, without a cursor"]
        );
    }
}
