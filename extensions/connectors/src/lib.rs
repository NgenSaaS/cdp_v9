//! Vendor-neutral extension catalog for connectors implemented outside the core workspace.
use connector_api::{Capability, Connector, ConnectorDescriptor};
use platform_core::Diagnostic;
pub struct ExtensionConnector {
    pub identity: String,
    pub capabilities: Vec<Capability>,
}
impl Connector for ExtensionConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: self.identity.clone(),
            version: "platform/v1".into(),
            capabilities: self.capabilities.clone(),
        }
    }
    fn validate(&self) -> Result<(), Diagnostic> {
        if self.identity.trim().is_empty() {
            Err(Diagnostic::invalid(
                "extension.connector",
                "identity is required",
            ))
        } else {
            Ok(())
        }
    }
}
#[must_use]
pub fn supported_extension_ids() -> Vec<&'static str> {
    vec![
        "s3",
        "gcs",
        "azure-blob",
        "rest",
        "sftp",
        "nats",
        "kafka",
        "hana",
        "oracle",
        "sqlserver",
        "db2",
    ]
}
