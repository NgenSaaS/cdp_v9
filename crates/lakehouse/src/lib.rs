use platform_core::Identifier;
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub id: u64,
    pub table: Identifier,
    pub parent: Option<u64>,
    pub schema: Vec<String>,
    pub manifest: String,
}
#[derive(Clone, Debug, Default)]
pub struct TableHistory {
    pub snapshots: Vec<Snapshot>,
}
impl TableHistory {
    pub fn try_commit(
        &mut self,
        table: Identifier,
        schema: Vec<String>,
        manifest: String,
    ) -> Result<Snapshot, String> {
        if manifest.trim().is_empty() {
            return Err("snapshot manifest must not be empty".into());
        }
        if schema.is_empty() || schema.iter().any(|field| field.trim().is_empty()) {
            return Err("snapshot schema must contain non-empty fields".into());
        }
        if schema
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != schema.len()
        {
            return Err("snapshot schema fields must be unique".into());
        }
        if let Some(current) = self.snapshots.last()
            && current.table != table
        {
            return Err("table history cannot contain multiple table identities".into());
        }
        self.evolve_additive(&schema)?;
        Ok(self.commit(table, schema, manifest))
    }
    pub fn commit(&mut self, table: Identifier, schema: Vec<String>, manifest: String) -> Snapshot {
        let id = self.snapshots.last().map_or(1, |snapshot| snapshot.id + 1);
        let parent = self.snapshots.last().map(|snapshot| snapshot.id);
        let snapshot = Snapshot {
            id,
            table,
            parent,
            schema,
            manifest,
        };
        self.snapshots.push(snapshot.clone());
        snapshot
    }
    #[must_use]
    pub fn at(&self, id: u64) -> Option<&Snapshot> {
        self.snapshots.iter().find(|snapshot| snapshot.id == id)
    }
    pub fn evolve_additive(&self, next: &[String]) -> Result<(), String> {
        let current = self
            .snapshots
            .last()
            .map(|snapshot| &snapshot.schema)
            .cloned()
            .unwrap_or_default();
        if current.iter().all(|field| next.contains(field)) {
            Ok(())
        } else {
            Err("schema evolution cannot remove existing columns".into())
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn preserves_time_travel() {
        let mut h = TableHistory::default();
        let table = Identifier::parse("facts").unwrap();
        h.commit(table.clone(), vec!["id".into()], "one".into());
        let s = h.commit(table, vec!["id".into(), "v".into()], "two".into());
        assert_eq!(h.at(1).unwrap().manifest, "one");
        assert_eq!(s.parent, Some(1))
    }
    #[test]
    fn validated_commit_protects_manifest_table_and_schema_integrity() {
        let mut history = TableHistory::default();
        let table = Identifier::parse("facts").unwrap();
        assert!(
            history
                .try_commit(table.clone(), vec!["id".into()], String::new())
                .is_err()
        );
        history
            .try_commit(table.clone(), vec!["id".into()], "m1".into())
            .unwrap();
        assert!(
            history
                .try_commit(table.clone(), vec!["other".into()], "m2".into())
                .is_err()
        );
        assert!(
            history
                .try_commit(
                    Identifier::parse("other").unwrap(),
                    vec!["id".into()],
                    "m2".into()
                )
                .is_err()
        );
    }
}
