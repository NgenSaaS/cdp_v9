use connector_api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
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
                    supported: true,
                    parameters: vec![],
                    limitations: vec!["batch only".into()],
                    evidence: vec!["contract tests".into()],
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
            lifecycle: vec![
                "validate".into(),
                "read".into(),
                "write".into(),
                "close".into(),
            ],
            schema_discovery: true,
            retry_policy: "caller-managed; local file reads are not retried".into(),
            state_semantics: "stateless batch document reader/writer".into(),
            telemetry_events: vec!["connector.read".into(), "connector.write".into()],
            limitations: vec!["object records only; local batch files only".into()],
            conformance_evidence: vec!["json unit tests".into()],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        assert!(connector_api::verify_connector(&JsonConnector).is_ok());
    }
}
