//! `PostgreSQL` change-data-capture connector descriptor; the runtime is in
//! `pg::cdc` (E11-2).
use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct PostgresCdcConnector;
impl Connector for PostgresCdcConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "postgresql_cdc".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "one table per pipeline; inserts, updates and deletes as rows with _op; no initial snapshot"
                            .into(),
                    ],
                    evidence: vec!["cdc suite".into()],
                },
                Capability {
                    name: "cdc".into(),
                    supported: true,
                    parameters: vec!["ordering=commit order".into()],
                    limitations: vec![
                        "TRUNCATE and unsent TOASTed values fail the run; a changed column list ends the run before that transaction"
                            .into(),
                    ],
                    evidence: vec!["cdc suite".into()],
                },
                Capability {
                    name: "write".into(),
                    supported: false,
                    parameters: vec![],
                    limitations: vec!["a source only".into()],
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
            config_schema: "postgresql_cdc/v1".into(),
            secret_reference_fields: vec!["url".into()],
            lifecycle: vec![
                "validate".into(),
                "connect".into(),
                "read".into(),
                "commit".into(),
                "close".into(),
            ],
            schema_discovery: true,
            retry_policy: "caller-managed; an unacknowledged read is delivered again".into(),
            state_semantics:
                "the slot advances only after the sink commit and the checkpoint; a crash in between re-delivers, which a keyed sink applies idempotently"
                    .into(),
            telemetry_events: vec!["connector.connect".into(), "connector.read".into()],
            limitations: vec![
                "needs wal_level=logical, a role with REPLICATION and a replication slot per pipeline".into(),
                "an unconsumed slot holds back WAL on the source".into(),
            ],
            conformance_evidence: vec![
                "apps/pipeline-cli/tests/cdc.rs::changes_are_replicated_in_commit_order".into(),
                "crates/connectors/src/pg/cdc.rs::decodes_inserts_and_keeps_commits_whole".into(),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        crate::api::verify_connector(&PostgresCdcConnector).unwrap();
    }
}
