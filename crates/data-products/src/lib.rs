//! Reproducible feature and training dataset manifests.
use platform_core::Identifier;
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProductKind {
    Feature,
    Training,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetManifest {
    pub version: String,
    pub dataset: Identifier,
    pub kind: ProductKind,
    pub snapshot: String,
    pub schema: Vec<String>,
    pub lineage_digest: String,
    pub quality_status: String,
}
impl DatasetManifest {
    pub fn validate(&self) -> Result<(), String> {
        if self.version != "platform/v1" {
            return Err(format!(
                "unsupported dataset manifest version '{}'",
                self.version
            ));
        }
        if self.snapshot.trim().is_empty() || self.lineage_digest.trim().is_empty() {
            return Err("snapshot and lineage digest must not be empty".into());
        }
        if self.schema.is_empty()
            || self.schema.iter().any(|field| field.trim().is_empty())
            || self
                .schema
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != self.schema.len()
        {
            return Err("dataset schema must contain unique non-empty fields".into());
        }
        Ok(())
    }
    #[must_use]
    pub fn stable_id(&self) -> String {
        format!("{}:{}:{}", self.dataset, self.snapshot, self.lineage_digest)
    }
}
#[derive(Default)]
pub struct ProductCatalog {
    manifests: Vec<DatasetManifest>,
}
impl ProductCatalog {
    pub fn publish(&mut self, manifest: DatasetManifest) -> Result<(), String> {
        manifest.validate()?;
        if manifest.quality_status != "passed" {
            return Err("quality gate must pass before publishing a data product".into());
        }
        if self
            .manifests
            .iter()
            .any(|current| current.stable_id() == manifest.stable_id())
        {
            return Err("dataset manifest already exists".into());
        }
        self.manifests.push(manifest);
        Ok(())
    }
    #[must_use]
    pub fn pin(&self, stable_id: &str) -> Option<&DatasetManifest> {
        self.manifests
            .iter()
            .find(|manifest| manifest.stable_id() == stable_id)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn prevents_failed_quality_publish() {
        let mut c = ProductCatalog::default();
        let m = DatasetManifest {
            version: "platform/v1".into(),
            dataset: Identifier::parse("features").unwrap(),
            kind: ProductKind::Feature,
            snapshot: "s1".into(),
            schema: vec![],
            lineage_digest: "x".into(),
            quality_status: "failed".into(),
        };
        assert!(c.publish(m).is_err())
    }
    #[test]
    fn publishes_only_valid_reproducible_manifests() {
        let mut catalog = ProductCatalog::default();
        let valid = DatasetManifest {
            version: "platform/v1".into(),
            dataset: Identifier::parse("features").unwrap(),
            kind: ProductKind::Feature,
            snapshot: "snapshot-1".into(),
            schema: vec!["customer_id".into(), "score".into()],
            lineage_digest: "digest".into(),
            quality_status: "passed".into(),
        };
        let id = valid.stable_id();
        catalog.publish(valid).unwrap();
        assert!(catalog.pin(&id).is_some());
        let invalid = DatasetManifest {
            version: "platform/v0".into(),
            dataset: Identifier::parse("other").unwrap(),
            kind: ProductKind::Training,
            snapshot: "snapshot-2".into(),
            schema: vec!["x".into()],
            lineage_digest: "digest".into(),
            quality_status: "passed".into(),
        };
        assert!(catalog.publish(invalid).is_err());
    }
}
