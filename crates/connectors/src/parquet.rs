//! Parquet connector descriptor; the reader and sink are in `formats`.
use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct ParquetConnector;
impl Connector for ParquetConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "parquet".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![],
                    evidence: vec!["contract suite".into()],
                },
                Capability {
                    name: "write".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec!["one file per run, renamed into place at commit".into()],
                    evidence: vec!["contract suite".into()],
                },
                Capability {
                    name: "projection_pushdown".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![],
                    evidence: vec!["planner contract".into()],
                },
                Capability {
                    name: "partitioned_read".into(),
                    supported: false,
                    parameters: vec![],
                    limitations: vec!["files are read one after another".into()],
                    evidence: vec!["planner contract".into()],
                },
            ],
        }
    }
    fn validate(&self) -> Result<(), Diagnostic> {
        Ok(())
    }
    fn contract(&self) -> ConnectorContract {
        ConnectorContract {
            version: "platform/v1".into(),
            config_schema: "parquet/v1".into(),
            secret_reference_fields: vec![],
            lifecycle: vec![
                "validate".into(),
                "read".into(),
                "write".into(),
                "close".into(),
            ],
            schema_discovery: true,
            retry_policy: "caller-managed; local file reads are not retried".into(),
            state_semantics: "the written file appears only when the run commits".into(),
            telemetry_events: vec!["connector.read".into(), "connector.write".into()],
            limitations: vec![
                "local files and glob patterns; object storage is not wired yet".into(),
            ],
            conformance_evidence: vec![
                "crates/connectors/src/formats.rs::parquet_round_trip_atomic_commit_glob_and_archive".into(),
                "apps/pipeline-cli/tests/contract.rs::contract_postgresql".into(),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        assert!(crate::api::verify_connector(&ParquetConnector).is_ok());
    }
}
