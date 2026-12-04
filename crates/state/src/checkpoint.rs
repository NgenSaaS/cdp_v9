//! State commits are explicit and only marked durable after sink durability is confirmed.
use platform_core::Identifier;
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::{Path, PathBuf};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub version: String,
    pub pipeline: Identifier,
    pub position: String,
    pub sink_durable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Progress {
    Cursor(String),
    Watermark(u64),
    Offset(u64),
}
impl Progress {
    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::Cursor(value) if value.trim().is_empty() => {
                Err("incremental cursor must not be empty".into())
            }
            _ => Ok(()),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Backfill {
    pub id: String,
    pub lower: String,
    pub upper: String,
    pub isolated: bool,
}
impl Backfill {
    pub fn validate(&self) -> Result<(), String> {
        if self.id.trim().is_empty() || self.lower.trim().is_empty() || self.upper.trim().is_empty()
        {
            return Err("backfill id and bounds must not be empty".into());
        }
        if !self.isolated {
            return Err("backfill must be isolated from the primary incremental state".into());
        }
        if self.lower >= self.upper {
            return Err("backfill lower bound must precede upper bound".into());
        }
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub pipeline: Identifier,
    pub owner: String,
    pub fencing_token: u64,
}
#[derive(Default)]
pub struct MemoryLeaseManager {
    active: std::collections::BTreeMap<String, Lease>,
    next_token: u64,
}
impl MemoryLeaseManager {
    pub fn acquire(
        &mut self,
        pipeline: Identifier,
        owner: impl Into<String>,
    ) -> Result<Lease, String> {
        if self.active.contains_key(pipeline.as_str()) {
            return Err("pipeline state is already leased".into());
        }
        self.next_token = self
            .next_token
            .checked_add(1)
            .ok_or("lease fencing token overflow")?;
        let lease = Lease {
            pipeline: pipeline.clone(),
            owner: owner.into(),
            fencing_token: self.next_token,
        };
        self.active.insert(pipeline.to_string(), lease.clone());
        Ok(lease)
    }
    pub fn release(&mut self, lease: &Lease) -> Result<(), String> {
        match self.active.get(lease.pipeline.as_str()) {
            Some(active) if active == lease => {
                self.active.remove(lease.pipeline.as_str());
                Ok(())
            }
            _ => Err("lease is not active or fencing token does not match".into()),
        }
    }
}
pub trait StateStore {
    fn load(&self, pipeline: &Identifier) -> Result<Option<Checkpoint>, String>;
    fn save(&mut self, checkpoint: Checkpoint) -> Result<(), String>;
}
#[derive(Default)]
pub struct MemoryStateStore {
    entries: std::collections::BTreeMap<String, Checkpoint>,
}
impl StateStore for MemoryStateStore {
    fn load(&self, pipeline: &Identifier) -> Result<Option<Checkpoint>, String> {
        let checkpoint = self.entries.get(pipeline.as_str()).cloned();
        if let Some(checkpoint) = &checkpoint {
            checkpoint.validate()?;
        }
        Ok(checkpoint)
    }
    fn save(&mut self, checkpoint: Checkpoint) -> Result<(), String> {
        checkpoint.validate()?;
        self.entries
            .insert(checkpoint.pipeline.as_str().into(), checkpoint);
        Ok(())
    }
}

/// Filesystem-backed store for a single-node Lean deployment.
/// Each checkpoint is fsynced before `save` returns; managed deployments should use a shared store.
pub struct FileStateStore {
    directory: PathBuf,
}
impl FileStateStore {
    pub fn new(directory: impl Into<PathBuf>) -> Result<Self, String> {
        let directory = directory.into();
        std::fs::create_dir_all(&directory).map_err(|error| error.to_string())?;
        Ok(Self { directory })
    }
    fn path_for(&self, pipeline: &Identifier) -> PathBuf {
        self.directory
            .join(format!("{}.checkpoint.json", pipeline.as_str()))
    }
    fn read(path: &Path) -> Result<Checkpoint, String> {
        let input = std::fs::read(path).map_err(|error| error.to_string())?;
        serde_json::from_slice(&input).map_err(|error| format!("invalid checkpoint: {error}"))
    }
}
impl StateStore for FileStateStore {
    fn load(&self, pipeline: &Identifier) -> Result<Option<Checkpoint>, String> {
        let path = self.path_for(pipeline);
        if !path.exists() {
            return Ok(None);
        }
        let checkpoint = Self::read(&path)?;
        if checkpoint.pipeline != *pipeline {
            return Err("checkpoint pipeline identity does not match requested pipeline".into());
        }
        checkpoint.validate()?;
        Ok(Some(checkpoint))
    }
    fn save(&mut self, checkpoint: Checkpoint) -> Result<(), String> {
        checkpoint.validate()?;
        let encoded = serde_json::to_vec(&checkpoint).map_err(|error| error.to_string())?;
        let path = self.path_for(&checkpoint.pipeline);
        let mut file = std::fs::File::create(path).map_err(|error| error.to_string())?;
        file.write_all(&encoded)
            .map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())
    }
}
impl Checkpoint {
    pub fn validate(&self) -> Result<(), String> {
        if self.version != "platform/v1" {
            return Err(format!("unsupported checkpoint version '{}'", self.version));
        }
        if self.position.trim().is_empty() {
            return Err("checkpoint position must not be empty".into());
        }
        if !self.sink_durable {
            return Err("refusing non-durable checkpoint".into());
        }
        Ok(())
    }
    pub fn commit(mut self) -> Result<Self, String> {
        if !self.sink_durable {
            return Err("cannot commit source progress before sink durability".into());
        }
        self.version = "platform/v1".into();
        Ok(self)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_unsafe_commit() {
        let c = Checkpoint {
            version: String::new(),
            pipeline: Identifier::parse("p").unwrap(),
            position: "1".into(),
            sink_durable: false,
        };
        assert!(c.commit().is_err())
    }
    #[test]
    fn rejects_unsupported_or_incomplete_persisted_state() {
        let pipeline = Identifier::parse("p").unwrap();
        let invalid = Checkpoint {
            version: "platform/v0".into(),
            pipeline: pipeline.clone(),
            position: "1".into(),
            sink_durable: true,
        };
        assert!(invalid.validate().is_err());
        let mut store = MemoryStateStore::default();
        assert!(store.save(invalid).is_err());
        let valid = Checkpoint {
            version: String::new(),
            pipeline: pipeline.clone(),
            position: "1".into(),
            sink_durable: true,
        }
        .commit()
        .unwrap();
        store.save(valid).unwrap();
        assert!(store.load(&pipeline).unwrap().is_some());
    }
    #[test]
    fn file_store_persists_validates_and_rejects_corruption() {
        let directory = std::env::temp_dir().join(format!("platform-state-{}", std::process::id()));
        let pipeline = Identifier::parse("persisted").unwrap();
        let checkpoint = Checkpoint {
            version: "platform/v1".into(),
            pipeline: pipeline.clone(),
            position: "42".into(),
            sink_durable: true,
        };
        let mut store = FileStateStore::new(&directory).unwrap();
        store.save(checkpoint).unwrap();
        assert_eq!(
            FileStateStore::new(&directory)
                .unwrap()
                .load(&pipeline)
                .unwrap()
                .unwrap()
                .position,
            "42"
        );
        std::fs::write(directory.join("persisted.checkpoint.json"), "not json").unwrap();
        assert!(store.load(&pipeline).is_err());
        std::fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn lease_manager_rejects_concurrent_or_stale_ownership() {
        let pipeline = Identifier::parse("leased").unwrap();
        let mut leases = MemoryLeaseManager::default();
        let lease = leases.acquire(pipeline.clone(), "run-a").unwrap();
        assert!(leases.acquire(pipeline.clone(), "run-b").is_err());
        let stale = Lease {
            fencing_token: lease.fencing_token + 1,
            ..lease.clone()
        };
        assert!(leases.release(&stale).is_err());
        leases.release(&lease).unwrap();
        assert!(leases.acquire(pipeline, "run-b").is_ok());
    }
    #[test]
    fn validates_incremental_progress_and_isolated_backfills() {
        assert!(Progress::Cursor(" ".into()).validate().is_err());
        assert!(Progress::Watermark(0).validate().is_ok());
        let valid = Backfill {
            id: "repair-1".into(),
            lower: "2025-01-01".into(),
            upper: "2025-01-02".into(),
            isolated: true,
        };
        assert!(valid.validate().is_ok());
        assert!(
            Backfill {
                isolated: false,
                ..valid
            }
            .validate()
            .is_err()
        );
    }
}
