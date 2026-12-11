//! `JetStream` connector descriptor; the sink is in `nats_io` (E11-4).
use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct NatsConnector;
impl Connector for NatsConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "nats".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "JSON object messages only; the offset is the platform's checkpoint (last stream sequence), the consumer acknowledges nothing".into(),
                        "built with --features nats".into(),
                    ],
                    evidence: vec![
                        "apps/pipeline-cli/tests/nats_sink.rs::a_source_reads_each_message_once_across_runs".into(),
                    ],
                },
                Capability {
                    name: "write".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "one JSON message per row; every message is acknowledged by the stream before the run completes".into(),
                        "at least once: a rerun repeats messages unless `message_id` names a key column and the stream's duplicate window covers the rerun".into(),
                        "built with --features nats".into(),
                    ],
                    evidence: vec![
                        "apps/pipeline-cli/tests/nats_sink.rs::every_row_is_a_message_and_a_key_makes_a_rerun_idempotent".into(),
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
            config_schema: "nats/v1".into(),
            secret_reference_fields: vec!["url".into(), "token".into()],
            lifecycle: vec![
                "validate".into(),
                "connect".into(),
                "read".into(),
                "write".into(),
                "commit".into(),
                "close".into(),
            ],
            schema_discovery: false,
            retry_policy: "caller-managed; a failed publish stops the run".into(),
            state_semantics:
                "messages are in the stream once acknowledged; a run that stops midway leaves the messages already published"
                    .into(),
            telemetry_events: vec!["connector.connect".into(), "connector.write".into()],
            limitations: vec![
                "messages published before a failure are not withdrawn".into(),
            ],
            conformance_evidence: vec![
                "apps/pipeline-cli/tests/nats_sink.rs::a_source_reads_each_message_once_across_runs".into(),
                "apps/pipeline-cli/tests/nats_sink.rs::every_row_is_a_message_and_a_key_makes_a_rerun_idempotent".into(),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        crate::api::verify_connector(&NatsConnector).unwrap();
    }
}
