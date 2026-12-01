//! Parquet contract extension; execution is supplied by the optional analytical profile.
use connector_api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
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
                    limitations: vec!["analytical runtime feature required".into()],
                    evidence: vec!["contract suite".into()],
                },
                Capability {
                    name: "write".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec!["analytical runtime feature required".into()],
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
                    supported: true,
                    parameters: vec!["max_partitions=16".into()],
                    limitations: vec![],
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
            retry_policy: "analytical runtime feature required".into(),
            state_semantics: "stateless batch file adapter".into(),
            telemetry_events: vec!["connector.read".into(), "connector.write".into()],
            limitations: vec!["analytical runtime feature required".into()],
            conformance_evidence: vec!["descriptor contract tests".into()],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        assert!(connector_api::verify_connector(&ParquetConnector).is_ok());
    }
}
