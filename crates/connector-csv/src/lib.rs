use connector_api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct CsvConnector;
impl Connector for CsvConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "csv".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![],
                    evidence: vec!["csv reader tests".into()],
                },
                Capability {
                    name: "write".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec!["batch only".into()],
                    evidence: vec!["contract tests".into()],
                },
                Capability {
                    name: "predicate_pushdown".into(),
                    supported: false,
                    parameters: vec![],
                    limitations: vec!["evaluated by native executor".into()],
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
            config_schema: "csv/v1".into(),
            secret_reference_fields: vec![],
            lifecycle: vec![
                "validate".into(),
                "read".into(),
                "write".into(),
                "close".into(),
            ],
            schema_discovery: true,
            retry_policy: "caller-managed; local file reads are not retried".into(),
            state_semantics: "stateless batch file reader/writer".into(),
            telemetry_events: vec!["connector.read".into(), "connector.write".into()],
            limitations: vec!["local batch files only".into()],
            conformance_evidence: vec!["csv unit tests".into()],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        assert!(connector_api::verify_connector(&CsvConnector).is_ok());
    }
}
