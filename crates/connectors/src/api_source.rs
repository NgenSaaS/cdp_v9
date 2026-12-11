//! REST API connector descriptor; the runtime is in `api_io` (E5-9).
use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct ApiConnector;
impl Connector for ApiConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "api".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "GET endpoints returning JSON records; page, offset, cursor and link paging"
                            .into(),
                    ],
                    evidence: vec!["api suite".into()],
                },
                Capability {
                    name: "incremental_read".into(),
                    supported: true,
                    parameters: vec!["cursor=largest value of the column".into()],
                    limitations: vec![
                        "the endpoint must filter by a query parameter; the cursor is the largest value of the column seen"
                            .into(),
                    ],
                    evidence: vec!["api suite".into()],
                },
                Capability {
                    name: "write".into(),
                    supported: false,
                    parameters: vec![],
                    limitations: vec!["no API sink: write Parquet or a database".into()],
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
            config_schema: "api/v1".into(),
            secret_reference_fields: vec![
                "url".into(),
                "auth.value".into(),
                "auth.token".into(),
                "auth.password".into(),
                "auth.client_secret".into(),
            ],
            lifecycle: vec![
                "validate".into(),
                "connect".into(),
                "read".into(),
                "close".into(),
            ],
            schema_discovery: true,
            retry_policy:
                "429 waits for Retry-After; 5xx and network errors back off, up to four retries"
                    .into(),
            state_semantics:
                "the cursor is the largest value of the incremental column; it commits after the sink"
                    .into(),
            telemetry_events: vec!["connector.connect".into(), "connector.read".into()],
            limitations: vec![
                "credentials are sent only over https or to a loopback address".into(),
                "every page is staged on local disk before the run reads it".into(),
            ],
            conformance_evidence: vec![
                "apps/pipeline-cli/tests/api_source.rs::an_api_feed_pages_authenticates_and_resumes".into(),
                "crates/connectors/src/api_io.rs::credentials_need_https".into(),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        crate::api::verify_connector(&ApiConnector).unwrap();
    }
}
