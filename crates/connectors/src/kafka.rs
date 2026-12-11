//! Kafka connector descriptor; the source and sink are in `kafka_io` (E11-4).
use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct KafkaConnector;
impl Connector for KafkaConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "kafka".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "one partition per pipeline; JSON objects, or Debezium change events with format: debezium; the offset is the platform's checkpoint (last offset), no consumer group is used".into(),
                        "built with --features kafka".into(),
                    ],
                    evidence: vec![
                        "apps/pipeline-cli/tests/kafka_sink.rs::a_source_reads_each_message_once_across_runs".into(),
                    ],
                },
                Capability {
                    name: "write".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "one JSON record per row to one partition; the broker acknowledges every batch before the run completes".into(),
                        "at least once: a rerun publishes the rows again (no idempotent producer)".into(),
                        "TLS (verified, system roots or tls_ca_file) and SASL PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512; tested live against SASL PLAIN over TLS only, not SCRAM, OAUTHBEARER or client certificates".into(),
                        "built with --features kafka".into(),
                    ],
                    evidence: vec![
                        "apps/pipeline-cli/tests/kafka_sink.rs::every_row_is_a_record_and_a_key_column_is_the_record_key".into(),
                    ],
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
            config_schema: "kafka/v1".into(),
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
            retry_policy: "caller-managed; a failed publish stops the run; no consumer group is used".into(),
            state_semantics:
                "records are in the topic once acknowledged; a run that stops midway leaves the records already published"
                    .into(),
            telemetry_events: vec!["connector.connect".into(), "connector.write".into()],
            limitations: vec![
                "records published before a failure are not withdrawn".into(),
            ],
            conformance_evidence: vec![
                "apps/pipeline-cli/tests/kafka_sink.rs::a_source_reads_each_message_once_across_runs".into(),
                "apps/pipeline-cli/tests/kafka_sink.rs::every_row_is_a_record_and_a_key_column_is_the_record_key".into(),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        crate::api::verify_connector(&KafkaConnector).unwrap();
    }
}
