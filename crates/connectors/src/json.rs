use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct JsonConnector;
impl Connector for JsonConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "json".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec!["records must be objects".into()],
                    evidence: vec!["json reader tests".into()],
                },
                Capability {
                    name: "write".into(),
                    supported: false,
                    parameters: vec![],
                    limitations: vec!["no JSON sink: write Parquet or a database".into()],
                    evidence: vec![],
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
            config_schema: "json/v1".into(),
            secret_reference_fields: vec![],
            lifecycle: vec!["validate".into(), "read".into(), "close".into()],
            schema_discovery: true,
            retry_policy: "caller-managed; local file reads are not retried".into(),
            state_semantics:
                "stateless batch file reader; files can be archived after a committed run".into(),
            telemetry_events: vec!["connector.read".into()],
            limitations: vec![
                "JSON lines or one array of objects; local files and glob patterns".into(),
            ],
            conformance_evidence: vec![
                "crates/connectors/src/files.rs::jsonl_and_array_with_schema_alignment".into(),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        assert!(crate::api::verify_connector(&JsonConnector).is_ok());
    }
}
