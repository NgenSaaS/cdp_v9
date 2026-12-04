//! ODBC connector descriptor (Oracle, Db2, SAP HANA, ...); the runtime is in
//! `odbc_io` behind the `odbc` feature (E5-4).
use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct OdbcConnector;
impl Connector for OdbcConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "odbc".into(),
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
                    limitations: vec!["append or replace only; no upsert".into()],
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
                    supported: false,
                    parameters: vec![],
                    limitations: vec!["filters run in the executor".into()],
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
            config_schema: "odbc/v1".into(),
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
            limitations: vec![
                "built only with the odbc feature (needs a driver manager)".into(),
                "TLS is configured in the driver; known plaintext switches are refused".into(),
                "no upsert".into(),
            ],
            conformance_evidence: vec!["descriptor contract tests".into()],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        crate::api::verify_connector(&OdbcConnector).unwrap();
    }
}
