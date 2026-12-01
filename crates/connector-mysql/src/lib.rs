//! MySQL/MariaDB contract extension. Runtime activation is feature-gated until its executor is installed.
use connector_api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct MySqlConnector;
impl Connector for MySqlConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "mysql".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec!["runtime feature required".into()],
                    evidence: vec!["contract suite".into()],
                },
                Capability {
                    name: "write".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec!["runtime feature required".into()],
                    evidence: vec!["contract suite".into()],
                },
                Capability {
                    name: "incremental_read".into(),
                    supported: true,
                    parameters: vec!["cursor=monotonic".into()],
                    limitations: vec!["source column must be monotonic".into()],
                    evidence: vec!["contract suite".into()],
                },
                Capability {
                    name: "predicate_pushdown".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec!["source-supported functions only".into()],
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
            config_schema: "mysql/v1".into(),
            secret_reference_fields: vec!["url".into()],
            lifecycle: vec![
                "validate".into(),
                "connect".into(),
                "read".into(),
                "write".into(),
                "close".into(),
            ],
            schema_discovery: false,
            retry_policy: "runtime feature required; retry semantics not yet activated".into(),
            state_semantics: "incremental cursor is committed after durable sink effect".into(),
            telemetry_events: vec![
                "connector.connect".into(),
                "connector.read".into(),
                "connector.write".into(),
            ],
            limitations: vec!["runtime feature required".into()],
            conformance_evidence: vec!["descriptor contract tests".into()],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        assert!(connector_api::verify_connector(&MySqlConnector).is_ok());
    }
}
