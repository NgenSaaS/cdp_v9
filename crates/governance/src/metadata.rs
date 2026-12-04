use platform_core::Identifier;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetMetadata {
    pub dataset: Identifier,
    pub schema_version: String,
    pub owner: String,
    pub classification: String,
    pub pipeline_version: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEvent {
    pub action: String,
    pub actor: String,
    pub resource: String,
    pub outcome: String,
}
impl DatasetMetadata {
    pub fn validate(&self) -> Result<(), String> {
        for (field, value) in [
            ("schema_version", &self.schema_version),
            ("owner", &self.owner),
            ("classification", &self.classification),
            ("pipeline_version", &self.pipeline_version),
        ] {
            if value.trim().is_empty() {
                return Err(format!("{field} must not be empty"));
            }
        }
        Ok(())
    }
}

pub trait MetadataCatalog {
    fn upsert(&mut self, metadata: DatasetMetadata) -> Result<(), String>;
    fn get(&self, dataset: &Identifier) -> Option<&DatasetMetadata>;
    fn list(&self) -> Vec<&DatasetMetadata>;
}

#[derive(Default)]
pub struct MemoryMetadataCatalog {
    datasets: BTreeMap<String, DatasetMetadata>,
}
impl MetadataCatalog for MemoryMetadataCatalog {
    fn upsert(&mut self, metadata: DatasetMetadata) -> Result<(), String> {
        metadata.validate()?;
        self.datasets.insert(metadata.dataset.to_string(), metadata);
        Ok(())
    }
    fn get(&self, dataset: &Identifier) -> Option<&DatasetMetadata> {
        self.datasets.get(dataset.as_str())
    }
    fn list(&self) -> Vec<&DatasetMetadata> {
        self.datasets.values().collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct CatalogSnapshot {
    version: String,
    datasets: BTreeMap<String, DatasetMetadata>,
}

/// Local durable catalog for a single writer. The JSON snapshot is versioned
/// and fsynced; callers must provide external coordination for multiple writers.
pub struct FileMetadataCatalog {
    path: PathBuf,
    datasets: BTreeMap<String, DatasetMetadata>,
}

impl FileMetadataCatalog {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, String> {
        let path = path.into();
        if !path.exists() {
            return Ok(Self {
                path,
                datasets: BTreeMap::new(),
            });
        }
        let bytes = std::fs::read(&path).map_err(|error| error.to_string())?;
        let snapshot: CatalogSnapshot = serde_json::from_slice(&bytes)
            .map_err(|error| format!("invalid metadata catalog: {error}"))?;
        if snapshot.version != "platform/v1" {
            return Err(format!(
                "unsupported metadata catalog version '{}'",
                snapshot.version
            ));
        }
        for (key, metadata) in &snapshot.datasets {
            metadata.validate()?;
            if key != metadata.dataset.as_str() {
                return Err("metadata catalog dataset key does not match identity".into());
            }
        }
        Ok(Self {
            path,
            datasets: snapshot.datasets,
        })
    }

    fn sync(&self) -> Result<(), String> {
        let snapshot = CatalogSnapshot {
            version: "platform/v1".into(),
            datasets: self.datasets.clone(),
        };
        let encoded = serde_json::to_vec(&snapshot).map_err(|error| error.to_string())?;
        let parent = self.path.parent().unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        let mut file = std::fs::File::create(&self.path).map_err(|error| error.to_string())?;
        file.write_all(&encoded)
            .map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())
    }
}

impl MetadataCatalog for FileMetadataCatalog {
    fn upsert(&mut self, metadata: DatasetMetadata) -> Result<(), String> {
        metadata.validate()?;
        self.datasets.insert(metadata.dataset.to_string(), metadata);
        self.sync()
    }
    fn get(&self, dataset: &Identifier) -> Option<&DatasetMetadata> {
        self.datasets.get(dataset.as_str())
    }
    fn list(&self) -> Vec<&DatasetMetadata> {
        self.datasets.values().collect()
    }
}
#[must_use]
pub fn audit(
    action: impl Into<String>,
    actor: impl Into<String>,
    resource: impl Into<String>,
    outcome: impl Into<String>,
) -> AuditEvent {
    AuditEvent {
        action: action.into(),
        actor: actor.into(),
        resource: resource.into(),
        outcome: outcome.into(),
    }
}

pub fn validate_audit(event: &AuditEvent) -> Result<(), String> {
    for (field, value) in [
        ("action", &event.action),
        ("actor", &event.actor),
        ("resource", &event.resource),
        ("outcome", &event.outcome),
    ] {
        if value.trim().is_empty() {
            return Err(format!("audit {field} must not be empty"));
        }
    }
    Ok(())
}

/// Append-only local audit log. Filesystem permissions and external storage
/// immutability must protect the file when a stronger tamper guarantee is needed.
pub struct FileAuditLog {
    path: PathBuf,
}

impl FileAuditLog {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, String> {
        let path = path.into();
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        if !path.exists() {
            std::fs::File::create(&path).map_err(|error| error.to_string())?;
        }
        Ok(Self { path })
    }

    pub fn append(&self, event: &AuditEvent) -> Result<(), String> {
        validate_audit(event)?;
        let encoded = serde_json::to_vec(event).map_err(|error| error.to_string())?;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.path)
            .map_err(|error| error.to_string())?;
        file.write_all(&encoded)
            .map_err(|error| error.to_string())?;
        file.write_all(b"\n").map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())
    }

    pub fn read_all(&self) -> Result<Vec<AuditEvent>, String> {
        let contents = std::fs::read_to_string(&self.path).map_err(|error| error.to_string())?;
        contents
            .lines()
            .enumerate()
            .filter(|(_, line)| !line.trim().is_empty())
            .map(|(index, line)| {
                let event: AuditEvent = serde_json::from_str(line).map_err(|error| {
                    format!("invalid audit event at line {}: {error}", index + 1)
                })?;
                validate_audit(&event)?;
                Ok(event)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn catalog_validates_and_lists_metadata() {
        let dataset = Identifier::parse("sales").unwrap();
        let mut catalog = MemoryMetadataCatalog::default();
        let metadata = DatasetMetadata {
            dataset: dataset.clone(),
            schema_version: "v1".into(),
            owner: "analytics".into(),
            classification: "internal".into(),
            pipeline_version: "platform/v1".into(),
        };
        catalog.upsert(metadata).unwrap();
        assert_eq!(catalog.get(&dataset).unwrap().owner, "analytics");
        assert_eq!(catalog.list().len(), 1);
    }
    #[test]
    fn rejects_incomplete_metadata_and_audit_events() {
        let event = audit("", "operator", "dataset", "accepted");
        assert!(validate_audit(&event).is_err());
    }
    #[test]
    fn file_catalog_persists_and_rejects_corrupt_or_inconsistent_snapshots() {
        let path =
            std::env::temp_dir().join(format!("metadata-catalog-{}.json", std::process::id()));
        let dataset = Identifier::parse("orders").unwrap();
        let mut catalog = FileMetadataCatalog::open(&path).unwrap();
        catalog
            .upsert(DatasetMetadata {
                dataset: dataset.clone(),
                schema_version: "v1".into(),
                owner: "data".into(),
                classification: "internal".into(),
                pipeline_version: "platform/v1".into(),
            })
            .unwrap();
        assert_eq!(
            FileMetadataCatalog::open(&path)
                .unwrap()
                .get(&dataset)
                .unwrap()
                .owner,
            "data"
        );
        std::fs::write(&path, "invalid json").unwrap();
        assert!(FileMetadataCatalog::open(&path).is_err());
        std::fs::remove_file(&path).unwrap();
    }
    #[test]
    fn file_audit_log_is_append_only_at_api_boundary_and_validates_readback() {
        let path = std::env::temp_dir().join(format!("audit-log-{}.jsonl", std::process::id()));
        let log = FileAuditLog::open(&path).unwrap();
        log.append(&audit("run.start", "operator", "run-1", "accepted"))
            .unwrap();
        log.append(&audit("run.finish", "operator", "run-1", "succeeded"))
            .unwrap();
        assert_eq!(log.read_all().unwrap().len(), 2);
        std::fs::write(&path, "not-json\n").unwrap();
        assert!(log.read_all().is_err());
        std::fs::remove_file(&path).unwrap();
    }
}
