use crate::api::{Connector, ConnectorDescriptor, verify_connector};
use platform_core::Diagnostic;
use std::collections::BTreeMap;
use std::sync::Arc;
#[derive(Default)]
pub struct ConnectorRegistry {
    connectors: BTreeMap<String, Arc<dyn Connector>>,
}
impl ConnectorRegistry {
    pub fn register(&mut self, connector: Arc<dyn Connector>) -> Result<(), Diagnostic> {
        verify_connector(connector.as_ref())?;
        let descriptor = connector.descriptor();
        let key = descriptor.identity;
        if self.connectors.contains_key(&key) {
            return Err(Diagnostic::invalid(
                "connector",
                format!("duplicate connector {key}"),
            ));
        }
        self.connectors.insert(key, connector);
        Ok(())
    }

    #[must_use]
    pub fn all_descriptors(&self) -> Vec<ConnectorDescriptor> {
        self.connectors
            .values()
            .map(|connector| connector.descriptor())
            .collect()
    }
    /// Every connector, by identity.
    pub fn connectors(&self) -> impl Iterator<Item = &Arc<dyn Connector>> {
        self.connectors.values()
    }
    pub fn descriptor(&self, name: &str) -> Option<ConnectorDescriptor> {
        self.connectors.get(name).map(|c| c.descriptor())
    }
}
