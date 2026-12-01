use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ChangeKind {
    Insert,
    Update,
    Delete,
    Schema,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ChangeEvent {
    pub position: u64,
    pub kind: ChangeKind,
    pub key: String,
    pub payload: serde_json::Value,
}
#[derive(Default)]
pub struct ReplayGuard {
    last: Option<u64>,
}
impl ReplayGuard {
    pub fn accept(&mut self, event: &ChangeEvent) -> Result<bool, String> {
        if let Some(last) = self.last {
            if event.position < last {
                return Err("CDC position moved backward".into());
            }
            if event.position == last {
                return Ok(false);
            }
        }
        self.last = Some(event.position);
        Ok(true)
    }
    pub fn accept_contiguous(&mut self, event: &ChangeEvent) -> Result<bool, String> {
        if let Some(last) = self.last
            && event.position > last.saturating_add(1)
        {
            return Err("CDC position gap detected".into());
        }
        self.accept(event)
    }
    #[must_use]
    pub fn position(&self) -> Option<u64> {
        self.last
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn suppresses_replay() {
        let e = ChangeEvent {
            position: 1,
            kind: ChangeKind::Insert,
            key: "x".into(),
            payload: serde_json::Value::Null,
        };
        let mut g = ReplayGuard::default();
        assert!(g.accept(&e).unwrap());
        assert!(!g.accept(&e).unwrap())
    }
    #[test]
    fn accepts_initial_zero_and_rejects_strict_gaps() {
        let mut g = ReplayGuard::default();
        let initial = ChangeEvent {
            position: 0,
            kind: ChangeKind::Insert,
            key: "x".into(),
            payload: serde_json::Value::Null,
        };
        assert!(g.accept_contiguous(&initial).unwrap());
        let gap = ChangeEvent {
            position: 2,
            ..initial.clone()
        };
        assert!(g.accept_contiguous(&gap).is_err());
        assert_eq!(g.position(), Some(0));
    }
}
