//! Versioned control-plane service contract. HTTP/RBAC adapters depend on this crate, never the reverse.
use governance::metadata::{AuditEvent, audit};
use pipeline_model::Pipeline;
use platform_core::Identifier;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
pub const API_VERSION: &str = "platform/control/v1";
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Permission {
    RegisterPipeline,
    StartRun,
    OperateRun,
    ReadArtifacts,
    ReadAudit,
}
pub trait Authorizer {
    fn authorize(&self, actor: &str, permission: Permission, resource: &str) -> Result<(), String>;
}
#[derive(Default)]
pub struct StaticAuthorizer {
    grants: BTreeMap<String, std::collections::BTreeSet<Permission>>,
}
impl StaticAuthorizer {
    pub fn grant(&mut self, actor: impl Into<String>, permission: Permission) {
        self.grants
            .entry(actor.into())
            .or_default()
            .insert(permission);
    }
}
impl Authorizer for StaticAuthorizer {
    fn authorize(&self, actor: &str, permission: Permission, resource: &str) -> Result<(), String> {
        if self
            .grants
            .get(actor)
            .is_some_and(|grants| grants.contains(&permission))
        {
            Ok(())
        } else {
            Err(format!(
                "actor '{actor}' is not authorized for {permission:?} on '{resource}'"
            ))
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunStatus {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRecord {
    pub id: String,
    pub pipeline: Identifier,
    pub status: RunStatus,
    pub attempt: u32,
}
#[derive(Default)]
pub struct ControlPlane {
    pipelines: BTreeMap<String, Pipeline>,
    runs: BTreeMap<String, RunRecord>,
    audit: Vec<AuditEvent>,
}
impl ControlPlane {
    pub fn register_authorized(
        &mut self,
        pipeline: Pipeline,
        actor: &str,
        authorizer: &impl Authorizer,
    ) -> Result<(), String> {
        authorizer.authorize(
            actor,
            Permission::RegisterPipeline,
            pipeline.metadata.name.as_str(),
        )?;
        self.register(pipeline, actor)
    }
    pub fn register(&mut self, pipeline: Pipeline, actor: &str) -> Result<(), String> {
        if !pipeline.is_current() {
            return Err("only platform/v2 pipelines can be registered".into());
        }
        let id = pipeline.metadata.name.to_string();
        self.pipelines.insert(id.clone(), pipeline);
        self.audit
            .push(audit("pipeline.register", actor, id, "accepted"));
        Ok(())
    }
    pub fn start(
        &mut self,
        pipeline: &str,
        run_id: &str,
        actor: &str,
    ) -> Result<RunRecord, String> {
        let definition = self.pipelines.get(pipeline).ok_or("pipeline not found")?;
        if self.runs.contains_key(run_id) {
            return Err("run id already exists".into());
        }
        let record = RunRecord {
            id: run_id.into(),
            pipeline: definition.metadata.name.clone(),
            status: RunStatus::Queued,
            attempt: 1,
        };
        self.runs.insert(run_id.into(), record.clone());
        self.audit.push(audit("run.start", actor, run_id, "queued"));
        Ok(record)
    }
    pub fn start_authorized(
        &mut self,
        pipeline: &str,
        run_id: &str,
        actor: &str,
        authorizer: &impl Authorizer,
    ) -> Result<RunRecord, String> {
        authorizer.authorize(actor, Permission::StartRun, pipeline)?;
        self.start(pipeline, run_id, actor)
    }
    pub fn transition(&mut self, run_id: &str, next: RunStatus, actor: &str) -> Result<(), String> {
        let run = self.runs.get_mut(run_id).ok_or("run not found")?;
        let valid = matches!(
            (&run.status, &next),
            (RunStatus::Queued, RunStatus::Running | RunStatus::Cancelled)
                | (
                    RunStatus::Running,
                    RunStatus::Succeeded | RunStatus::Failed | RunStatus::Cancelled
                )
        );
        if !valid {
            return Err("invalid run-state transition".into());
        }
        run.status = next;
        self.audit
            .push(audit("run.transition", actor, run_id, "accepted"));
        Ok(())
    }
    pub fn retry(&mut self, run_id: &str, actor: &str) -> Result<RunRecord, String> {
        let run = self.runs.get_mut(run_id).ok_or("run not found")?;
        if run.status != RunStatus::Failed {
            return Err("only failed runs can be retried".into());
        }
        run.status = RunStatus::Queued;
        run.attempt = run
            .attempt
            .checked_add(1)
            .ok_or("run attempt counter overflow")?;
        let retried = run.clone();
        self.audit.push(audit("run.retry", actor, run_id, "queued"));
        Ok(retried)
    }
    #[must_use]
    pub fn run(&self, id: &str) -> Option<&RunRecord> {
        self.runs.get(id)
    }
    #[must_use]
    pub fn audit_events(&self) -> &[AuditEvent] {
        &self.audit
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lifecycle_is_guarded() {
        let p=Pipeline::parse_yaml("apiVersion: platform/v1\nkind: Pipeline\nmetadata: { name: p }\nspec: { profile: lean, source: { connector: csv }, sink: { connector: postgresql } }").unwrap();
        let mut c = ControlPlane::default();
        c.register(p, "admin").unwrap();
        c.start("p", "r1", "admin").unwrap();
        assert!(c.transition("r1", RunStatus::Succeeded, "admin").is_err());
        c.transition("r1", RunStatus::Running, "admin").unwrap();
        c.transition("r1", RunStatus::Succeeded, "admin").unwrap()
    }
    #[test]
    fn retry_requires_a_failed_run_and_records_attempt() {
        let p=Pipeline::parse_yaml("apiVersion: platform/v1\nkind: Pipeline\nmetadata: { name: p }\nspec: { profile: lean, source: { connector: csv }, sink: { connector: postgresql } }").unwrap();
        let mut c = ControlPlane::default();
        c.register(p, "admin").unwrap();
        c.start("p", "r1", "admin").unwrap();
        assert!(c.retry("r1", "admin").is_err());
        c.transition("r1", RunStatus::Running, "admin").unwrap();
        c.transition("r1", RunStatus::Failed, "admin").unwrap();
        assert_eq!(c.retry("r1", "admin").unwrap().attempt, 2);
        assert_eq!(c.audit_events().last().unwrap().action, "run.retry");
    }
    #[test]
    fn rbac_adapter_enforces_registered_permissions() {
        let p=Pipeline::parse_yaml("apiVersion: platform/v1\nkind: Pipeline\nmetadata: { name: p }\nspec: { profile: lean, source: { connector: csv }, sink: { connector: postgresql } }").unwrap();
        let mut control = ControlPlane::default();
        let mut authorizer = StaticAuthorizer::default();
        assert!(
            control
                .register_authorized(p.clone(), "reader", &authorizer)
                .is_err()
        );
        authorizer.grant("operator", Permission::RegisterPipeline);
        authorizer.grant("operator", Permission::StartRun);
        control
            .register_authorized(p, "operator", &authorizer)
            .unwrap();
        assert!(
            control
                .start_authorized("p", "r1", "reader", &authorizer)
                .is_err()
        );
        assert_eq!(
            control
                .start_authorized("p", "r1", "operator", &authorizer)
                .unwrap()
                .status,
            RunStatus::Queued
        );
    }
}
