use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct PostgresConnector;
impl Connector for PostgresConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "postgresql".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![],
                    evidence: vec!["integration suite".into()],
                },
                Capability {
                    name: "incremental_read".into(),
                    supported: true,
                    parameters: vec!["cursor=configured column".into()],
                    limitations: vec!["cursor must increase monotonically".into()],
                    evidence: vec!["integration suite".into()],
                },
                Capability {
                    name: "partitioned_read".into(),
                    supported: true,
                    parameters: vec![
                        "max_partitions=64".into(),
                        "partition_key=integer column".into(),
                    ],
                    limitations: vec!["integer partition column; one exported snapshot".into()],
                    evidence: vec!["integration suite".into()],
                },
                Capability {
                    name: "write".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![],
                    evidence: vec!["docker e2e".into()],
                },
                Capability {
                    name: "bulk_write".into(),
                    supported: true,
                    parameters: vec!["max_batch_rows=1000000".into()],
                    limitations: vec!["supported column types only".into()],
                    evidence: vec!["integration suite".into()],
                },
                Capability {
                    name: "x-tls".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec!["plaintext only to localhost".into()],
                    evidence: vec!["integration suite".into()],
                },
                Capability {
                    name: "upsert".into(),
                    supported: true,
                    parameters: vec!["key_columns=configured".into()],
                    limitations: vec!["requires unique key".into()],
                    evidence: vec!["docker e2e".into()],
                },
                Capability {
                    name: "transactions".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![],
                    evidence: vec!["docker e2e".into()],
                },
                Capability {
                    name: "predicate_pushdown".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "leading simple comparisons on number, bool, text, date and timestamp columns; the pipeline filter still runs".into(),
                        "pushdown: false turns it off".into(),
                    ],
                    evidence: vec!["equivalence test (tests/pushdown.rs)".into()],
                },
                Capability {
                    name: "projection_pushdown".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "not with query, columns or a quality step".into(),
                    ],
                    evidence: vec!["equivalence test (tests/pushdown.rs)".into()],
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
            config_schema: "postgresql/v1".into(),
            secret_reference_fields: vec!["url".into()],
            lifecycle: vec![
                "validate".into(),
                "connect".into(),
                "read".into(),
                "write".into(),
                "commit".into(),
                "close".into(),
            ],
            schema_discovery: false,
            retry_policy: "bounded caller-managed retry; transaction rollback on write failure"
                .into(),
            state_semantics: "sink effect is durable only after transaction commit".into(),
            telemetry_events: vec![
                "connector.connect".into(),
                "connector.write".into(),
                "connector.commit".into(),
            ],
            limitations: vec![
                "COPY writes bool, int, float, numeric, text, json(b), uuid, bytea, date and timestamp(tz) columns".into(),
                "partitioned reads need an integer column".into(),
            ],
            conformance_evidence: vec![
                "apps/pipeline-cli/tests/contract.rs::contract_postgresql".into(),
                "apps/pipeline-cli/tests/postgres.rs::copy_sink_writes_every_supported_type_and_upserts_last_row_wins".into(),
                "apps/pipeline-cli/tests/postgres.rs::postgres_source_reads_partitioned_and_incremental".into(),
                "apps/pipeline-cli/tests/postgres.rs::tls_is_verified_for_remote_hosts".into(),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        if let Err(e) = crate::api::verify_connector(&PostgresConnector) {
            panic!("{e}");
        }
    }
}
