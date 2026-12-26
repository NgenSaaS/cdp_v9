use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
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
                    limitations: vec!["one local file per run, moved into place at commit".into()],
                    evidence: vec!["crates/connectors/src/csv_sink.rs tests".into()],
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
                "commit".into(),
                "close".into(),
            ],
            schema_discovery: true,
            retry_policy: "caller-managed; local file reads are not retried".into(),
            state_semantics: "stateless batch file reader; files can be archived after a committed run".into(),
            telemetry_events: vec!["connector.read".into()],
            limitations: vec![
                "local files and glob patterns; columns are text".into(),
                "malformed rows are skipped, quarantined or fail the run".into(),
            ],
            conformance_evidence: vec![
                "crates/connectors/src/files.rs::csv_streams_text_columns_in_batches".into(),
                "crates/connectors/src/files.rs::csv_options_and_header_checks".into(),
                "crates/connectors/src/files.rs::csv_malformed_policies".into(),
                "apps/pipeline-cli/tests/file_feeds.rs::wildcard_csv_feed_loads_then_archives_and_mismatched_files_are_named".into(),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        assert!(crate::api::verify_connector(&CsvConnector).is_ok());
    }
}
