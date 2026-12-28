//! Apache Iceberg connector descriptor; the sink (E12-2) and the source (E38-1) are in `iceberg_io`.
use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct IcebergConnector;
impl Connector for IcebergConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "iceberg".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "time travel by snapshot_id or as_of; columns narrows the scan".into(),
                        "built with --features iceberg".into(),
                        "read through a local Parquet spool, as large as the scan".into(),
                    ],
                    evidence: vec!["iceberg suite".into()],
                },
                Capability {
                    name: "write".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "append only; a run's rows arrive in one snapshot".into(),
                        "built with --features iceberg".into(),
                    ],
                    evidence: vec!["iceberg suite".into()],
                },
                Capability {
                    name: "storage_format".into(),
                    supported: true,
                    parameters: vec!["format=iceberg".into(), "version=2".into()],
                    limitations: vec!["readable by PyIceberg, Spark, Trino and DuckDB".into()],
                    evidence: vec!["iceberg suite".into()],
                },
                Capability {
                    name: "x-schema-evolution".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "new columns are added as optional; a retyped column stops the run".into(),
                    ],
                    evidence: vec!["iceberg suite".into()],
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
            config_schema: "iceberg/v1".into(),
            secret_reference_fields: vec!["url".into(), "token".into()],
            lifecycle: vec![
                "validate".into(),
                "connect".into(),
                "write".into(),
                "commit".into(),
                "close".into(),
            ],
            schema_discovery: false,
            retry_policy: "caller-managed; the snapshot commit is not retried".into(),
            state_semantics:
                "the table changes only at commit, in one snapshot; a run that stops earlier leaves it untouched"
                    .into(),
            telemetry_events: vec!["connector.connect".into(), "connector.write".into()],
            limitations: vec![
                "a run that fails after the commit and before its checkpoint writes its rows again on the retry (append mode)"
                    .into(),
                "data files written by a run that fails during the commit are left in the table's data directory".into(),
            ],
            conformance_evidence: vec![
                "apps/pipeline-cli/tests/iceberg_sink.rs::rows_arrive_in_one_snapshot_and_new_columns_are_added".into(),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        crate::api::verify_connector(&IcebergConnector).unwrap();
    }
}
