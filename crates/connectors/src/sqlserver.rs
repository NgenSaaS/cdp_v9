//! `SQL Server` connector descriptor; the runtime is in `sqlserver_io` (E5-3).
use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct SqlServerConnector;
impl Connector for SqlServerConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "sqlserver".into(),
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
                    limitations: vec![],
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
            config_schema: "sqlserver/v1".into(),
            secret_reference_fields: vec!["url".into()],
            lifecycle: vec![
                "validate".into(),
                "connect".into(),
                "read".into(),
                "write".into(),
                "close".into(),
            ],
            schema_discovery: false,
            retry_policy: "no automatic retry; a failed run rolls back and reruns from the last checkpoint"
                .into(),
            state_semantics: "incremental cursor is committed after durable sink effect".into(),
            telemetry_events: vec![
                "connector.connect".into(),
                "connector.read".into(),
                "connector.write".into(),
            ],
            limitations: vec![
                "MERGE upserts need a unique key on the target".into(),
                "explicit values for IDENTITY columns are not written".into(),
                "source queries cannot end in ORDER BY".into(),
            ],
            conformance_evidence: vec![
                "apps/pipeline-cli/tests/contract.rs::contract_sqlserver".into(),
                "apps/pipeline-cli/tests/sqlserver.rs::sqlserver_types_incremental_upsert_and_replace".into(),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        assert!(crate::api::verify_connector(&SqlServerConnector).is_ok());
    }
}
