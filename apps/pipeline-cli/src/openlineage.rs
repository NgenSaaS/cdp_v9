//! `OpenLineage` events (E7-4), for Marquez or any `OpenLineage` backend.
//!
//! With `CDP_OPENLINEAGE_URL` set (for Marquez,
//! `http://marquez:5000/api/v1/lineage`), each run sends a `START` event
//! once planned and a `COMPLETE` or `FAIL` event when it ends. Events carry
//! the input and output datasets, the output schema and column lineage,
//! and row counts. The job namespace is `CDP_OPENLINEAGE_NAMESPACE`
//! (default `cdp`); `CDP_OPENLINEAGE_API_KEY` is sent as a bearer token.
//!
//! Lineage never fails a run: an event that cannot be sent becomes a
//! `PLAT-LINEAGE-001` warning in the evidence.
use control::catalog::{DatasetFacts, RunLineage};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::Duration;

const PRODUCER: &str = "https://github.com/NgenSaaS/cdp_v9";
const SPEC: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent";
const SCHEMA_FACET: &str =
    "https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet";
const COLUMNS_FACET: &str = "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet";
const STATISTICS_FACET: &str = "https://openlineage.io/spec/facets/1-0-2/OutputStatisticsOutputDatasetFacet.json#/$defs/OutputStatisticsOutputDatasetFacet";
const ERROR_FACET: &str = "https://openlineage.io/spec/facets/1-0-1/ErrorMessageRunFacet.json#/$defs/ErrorMessageRunFacet";
const JOB_TYPE_FACET: &str =
    "https://openlineage.io/spec/facets/2-0-3/JobTypeJobFacet.json#/$defs/JobTypeJobFacet";

/// Where events go.
pub struct Emitter {
    url: String,
    namespace: String,
    api_key: Option<String>,
    agent: ureq::Agent,
}

/// A run's state, as `OpenLineage` names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventType {
    Start,
    Complete,
    Fail,
}

impl EventType {
    fn as_str(self) -> &'static str {
        match self {
            Self::Start => "START",
            Self::Complete => "COMPLETE",
            Self::Fail => "FAIL",
        }
    }
}

/// The run id as a UUID (`OpenLineage` requires one): a stable hash of ours,
/// marked as a version 8 (custom) UUID.
#[must_use]
pub fn run_uuid(run_id: &str) -> String {
    let mut bytes: [u8; 16] = Sha256::digest(run_id.as_bytes())[..16]
        .try_into()
        .unwrap_or_default();
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex = bytes.iter().fold(String::new(), |mut out, b| {
        let _ = std::fmt::Write::write_fmt(&mut out, format_args!("{b:02x}"));
        out
    });
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

fn dataset(facts: &DatasetFacts, output: bool) -> Value {
    let mut dataset_facets = serde_json::Map::new();
    if let Some(schema) = &facts.schema {
        dataset_facets.insert(
            "schema".into(),
            json!({
                "_producer": PRODUCER, "_schemaURL": SCHEMA_FACET,
                "fields": schema.iter().map(|f| json!({ "name": f.name, "type": f.data_type })).collect::<Vec<_>>(),
            }),
        );
    }
    if let Some(columns) = &facts.columns {
        let fields: serde_json::Map<String, Value> = columns
            .iter()
            .filter(|c| !c.inputs.is_empty())
            .map(|c| {
                let subtype = match c.derivation.as_str() {
                    "identity" => "IDENTITY",
                    "aggregation" => "AGGREGATION",
                    _ => "TRANSFORMATION",
                };
                let inputs: Vec<Value> = c
                    .inputs
                    .iter()
                    .map(|i| {
                        json!({
                            "namespace": i.dataset.namespace, "name": i.dataset.name, "field": i.column,
                            "transformations": [{ "type": "DIRECT", "subtype": subtype }],
                        })
                    })
                    .collect();
                (c.column.clone(), json!({ "inputFields": inputs }))
            })
            .collect();
        dataset_facets.insert(
            "columnLineage".into(),
            json!({ "_producer": PRODUCER, "_schemaURL": COLUMNS_FACET, "fields": fields }),
        );
    }
    let mut value =
        json!({ "namespace": facts.namespace, "name": facts.name, "facets": dataset_facets });
    if output && let Some(rows) = facts.rows {
        value["outputFacets"] = json!({
            "outputStatistics": { "_producer": PRODUCER, "_schemaURL": STATISTICS_FACET, "rowCount": rows }
        });
    }
    value
}

impl Emitter {
    /// From the environment; `None` when `CDP_OPENLINEAGE_URL` is unset.
    #[must_use]
    pub fn from_env() -> Option<Self> {
        let env = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
        Some(Self {
            url: env("CDP_OPENLINEAGE_URL")?,
            namespace: env("CDP_OPENLINEAGE_NAMESPACE").unwrap_or_else(|| "cdp".into()),
            api_key: env("CDP_OPENLINEAGE_API_KEY"),
            agent: connectors::cloud_secrets::agent(Duration::from_secs(5)),
        })
    }

    /// The event for a run of `pipeline`.
    #[must_use]
    pub fn event(
        &self,
        kind: EventType,
        run_id: &str,
        pipeline: &str,
        lineage: &RunLineage,
        error: Option<&str>,
    ) -> Value {
        let mut run_facets = serde_json::Map::new();
        if let Some(message) = error {
            run_facets.insert(
                "errorMessage".into(),
                json!({
                    "_producer": PRODUCER, "_schemaURL": ERROR_FACET,
                    "message": message, "programmingLanguage": "rust",
                }),
            );
        }
        json!({
            "eventType": kind.as_str(),
            "eventTime": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            "producer": PRODUCER,
            "schemaURL": SPEC,
            "run": { "runId": run_uuid(run_id), "facets": run_facets },
            "job": {
                "namespace": self.namespace,
                "name": pipeline,
                "facets": { "jobType": {
                    "_producer": PRODUCER, "_schemaURL": JOB_TYPE_FACET,
                    "processingType": "BATCH", "integration": "CDP", "jobType": "PIPELINE",
                } },
            },
            "inputs": lineage.inputs.iter().map(|d| dataset(d, false)).collect::<Vec<_>>(),
            "outputs": lineage.outputs.iter().map(|d| dataset(d, true)).collect::<Vec<_>>(),
        })
    }

    /// Sends an event.
    ///
    /// # Errors
    /// Returns `PLAT-LINEAGE-001` when the backend cannot be reached or
    /// refuses the event; callers record it as a warning.
    pub fn send(&self, event: &Value) -> Result<(), Diagnostic> {
        let failed = |message: String| {
            Diagnostic::invalid("openlineage", message)
                .with_code("PLAT-LINEAGE-001")
                .with_remediation("check CDP_OPENLINEAGE_URL; the run itself is not affected")
                .warning()
        };
        let mut request = self
            .agent
            .post(&self.url)
            .set("Content-Type", "application/json");
        if let Some(key) = &self.api_key {
            request = request.set("Authorization", &format!("Bearer {key}"));
        }
        request
            .send_string(&event.to_string())
            .map(|_| ())
            .map_err(|e| {
                failed(match e {
                    ureq::Error::Status(status, _) => {
                        format!(
                            "{} refused the {} event: HTTP {status}",
                            self.url, event["eventType"]
                        )
                    }
                    ureq::Error::Transport(t) => format!("cannot reach {}: {}", self.url, t.kind()),
                })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use control::catalog::{ColumnFacts, DatasetId, Field, InputField};

    #[test]
    fn run_ids_become_stable_version_8_uuids() {
        let uuid = run_uuid("18c2-77");
        assert_eq!(uuid, run_uuid("18c2-77"));
        assert_ne!(uuid, run_uuid("18c2-78"));
        let parts: Vec<&str> = uuid.split('-').collect();
        assert_eq!(
            parts.iter().map(|p| p.len()).collect::<Vec<_>>(),
            [8, 4, 4, 4, 12]
        );
        assert!(parts[2].starts_with('8'));
        assert!(matches!(
            parts[3].chars().next(),
            Some('8' | '9' | 'a' | 'b')
        ));
    }

    #[test]
    fn events_carry_datasets_schema_and_column_lineage() {
        let emitter = Emitter {
            url: String::new(),
            namespace: "prod".into(),
            api_key: None,
            agent: connectors::http::builder().build(),
        };
        let source = DatasetId {
            namespace: "file".into(),
            name: "/in.csv".into(),
        };
        let lineage = RunLineage {
            inputs: vec![DatasetFacts {
                namespace: source.namespace.clone(),
                name: source.name.clone(),
                ..DatasetFacts::default()
            }],
            outputs: vec![DatasetFacts {
                namespace: "postgres://db:5432".into(),
                name: "dw.orders".into(),
                rows: Some(7),
                schema: Some(vec![Field {
                    name: "total".into(),
                    data_type: "Float64".into(),
                }]),
                columns: Some(vec![ColumnFacts {
                    column: "total".into(),
                    inputs: vec![InputField {
                        dataset: source,
                        column: "amount".into(),
                    }],
                    derivation: "transformation".into(),
                }]),
                ..DatasetFacts::default()
            }],
        };
        let event = emitter.event(EventType::Fail, "r1", "orders", &lineage, Some("boom"));
        assert_eq!(event["eventType"], "FAIL");
        assert_eq!(
            event["job"],
            json!({ "namespace": "prod", "name": "orders", "facets": event["job"]["facets"] })
        );
        assert_eq!(event["run"]["facets"]["errorMessage"]["message"], "boom");
        let output = &event["outputs"][0];
        assert_eq!(output["facets"]["schema"]["fields"][0]["name"], "total");
        assert_eq!(output["outputFacets"]["outputStatistics"]["rowCount"], 7);
        let field = &output["facets"]["columnLineage"]["fields"]["total"]["inputFields"][0];
        assert_eq!(
            (field["name"].clone(), field["field"].clone()),
            (json!("/in.csv"), json!("amount"))
        );
        assert_eq!(field["transformations"][0]["subtype"], "TRANSFORMATION");
        assert!(event["inputs"][0]["outputFacets"].is_null());
    }
}
