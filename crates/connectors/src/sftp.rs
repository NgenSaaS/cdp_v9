//! SFTP connector descriptor; the runtime is in `sftp_io` (E5-7).
use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct SftpConnector;
impl Connector for SftpConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "sftp".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "csv, json, excel, parquet and fixed_width files, one directory per glob"
                            .into(),
                    ],
                    evidence: vec!["sftp suite".into()],
                },
                Capability {
                    name: "write".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec!["one Parquet file per run, renamed into place".into()],
                    evidence: vec!["sftp suite".into()],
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
            config_schema: "sftp/v1".into(),
            secret_reference_fields: vec!["url".into(), "private_key".into(), "passphrase".into()],
            lifecycle: vec![
                "validate".into(),
                "connect".into(),
                "read".into(),
                "write".into(),
                "close".into(),
            ],
            schema_discovery: false,
            retry_policy:
                "transfers reconnect and resume up to three times; a later run resumes a staged download"
                    .into(),
            state_semantics:
                "remote files are archived only after the run commits; uploads appear by rename"
                    .into(),
            telemetry_events: vec![
                "connector.connect".into(),
                "connector.read".into(),
                "connector.write".into(),
            ],
            limitations: vec![
                "the host key must be pinned (host_key or known_hosts)".into(),
                "files are staged on local disk before they are read".into(),
                "private_key sign-in needs a Linux or macOS build; a plain Windows build refuses it (use a password in the url secret)".into(),
            ],
            conformance_evidence: vec![
                "apps/pipeline-cli/tests/sftp.rs::sftp_feed_resumes_archives_and_uploads".into(),
                "crates/connectors/src/sftp_io.rs::host_keys_must_be_pinned".into(),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        crate::api::verify_connector(&SftpConnector).unwrap();
    }
}
