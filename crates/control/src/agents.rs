//! Client agents (E36-24): a program in a customer's own network that claims that customer's jobs
//! over HTTP, runs them there with the customer's secrets read locally, and reports how they
//! ended. The platform never sends a secret value to an agent: a job's pipeline names secrets by
//! reference and the agent resolves them in its own environment.
//!
//! An agent belongs to one customer. A pipeline runs on an agent when it is set to (see
//! [`Control::set_pipeline_agent`]); cloud workers then leave its jobs alone. Only a SHA-256 hash
//! of the agent's token is stored; the token is shown once, when the agent is made. A revoked
//! agent, and the agent of a customer that is not active, does not resolve.

use crate::customers::valid_workspace;
use crate::queue::Job;
use crate::{Control, db_error, pipeline_key};
use platform_core::Diagnostic;
use serde_json::{Value, json};

fn bad(message: &str) -> Diagnostic {
    Diagnostic::invalid("agent", message.to_owned()).with_code("PLAT-AGENT-001")
}

/// What a presented agent token resolves to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Agent {
    pub id: String,
    pub workspace: String,
    pub name: String,
}

impl Agent {
    /// The worker name its leases carry.
    #[must_use]
    pub fn worker(&self) -> String {
        format!("agent:{}", self.id)
    }
}

impl Control {
    /// Stores a new agent by its token hash.
    ///
    /// # Errors
    /// `PLAT-AGENT-001` for a bad customer or name, a customer that does not exist, or a name
    /// already used by a live agent of this customer; a database diagnostic.
    pub fn create_agent(
        &mut self,
        workspace: &str,
        id: &str,
        key_hash: &str,
        name: &str,
        created_by: &str,
    ) -> Result<(), Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("customer: use lower-case letters, digits, '-' or '_'"));
        }
        if name.is_empty()
            || name.chars().count() > 64
            || !name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
        {
            return Err(bad(
                "name: 1-64 characters, lower-case letters, digits, '-' or '_'",
            ));
        }
        // An install without accounts works in the `default` workspace; any other needs its account.
        if workspace != "default" && self.account(workspace)?.is_none() {
            return Err(bad(&format!("there is no customer {workspace}")));
        }
        let s = self.s().to_owned();
        let live = self
            .client
            .query_opt(
                &format!("SELECT 1 FROM {s}.agents WHERE workspace = $1 AND name = $2 AND revoked_at IS NULL"),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("create agent", &e))?;
        if live.is_some() {
            return Err(bad(&format!(
                "this customer already has an agent named {name}"
            )));
        }
        self.client
            .execute(
                &format!("INSERT INTO {s}.agents (id, workspace, key_hash, name, created_by) VALUES ($1, $2, $3, $4, $5)"),
                &[&id, &workspace, &key_hash, &name, &created_by],
            )
            .map(|_| ())
            .map_err(|e| db_error("create agent", &e))
    }

    /// The live agent with this token hash whose customer is active, if there is one. A hit
    /// records that the agent was seen.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn agent_by_hash(&mut self, key_hash: &str) -> Result<Option<Agent>, Diagnostic> {
        let s = self.s().to_owned();
        let row = self
            .client
            .query_opt(
                &format!("UPDATE {s}.agents g SET last_seen_at = now() WHERE g.key_hash = $1 AND g.revoked_at IS NULL AND NOT EXISTS (SELECT 1 FROM {s}.customer_accounts a WHERE a.id = g.workspace AND a.status <> 'active') RETURNING g.id, g.workspace, g.name"),
                &[&key_hash],
            )
            .map_err(|e| db_error("look up agent", &e))?;
        Ok(row.map(|r| Agent {
            id: r.get(0),
            workspace: r.get(1),
            name: r.get(2),
        }))
    }

    /// A customer's agents (never their tokens), live ones first, with what each is running and
    /// the pipelines set to run on it.
    ///
    /// # Errors
    /// `PLAT-AGENT-001` for a bad customer; a database diagnostic.
    pub fn agents(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("customer: use lower-case letters, digits, '-' or '_'"));
        }
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT g.id, g.name, g.created_at, g.created_by, g.revoked_at, g.last_seen_at,
                                 (SELECT count(*) FROM {s}.jobs j WHERE j.state = 'running' AND j.lease_owner = 'agent:' || g.id),
                                 (SELECT count(*) FROM {s}.pipelines p WHERE p.agent_id = g.id)
                          FROM {s}.agents g WHERE g.workspace = $1
                          ORDER BY (g.revoked_at IS NOT NULL), g.created_at DESC, g.id"),
                &[&workspace],
            )
            .map_err(|e| db_error("list agents", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                json!({
                    "id": r.get::<_, String>(0),
                    "name": r.get::<_, String>(1),
                    "created_at": r.get::<_, chrono::DateTime<chrono::Utc>>(2).to_rfc3339(),
                    "created_by": r.get::<_, String>(3),
                    "revoked_at": r.get::<_, Option<chrono::DateTime<chrono::Utc>>>(4).map(|t| t.to_rfc3339()),
                    "last_seen_at": r.get::<_, Option<chrono::DateTime<chrono::Utc>>>(5).map(|t| t.to_rfc3339()),
                    "running": r.get::<_, i64>(6),
                    "pipelines": r.get::<_, i64>(7),
                })
            })
            .collect())
    }

    /// Revokes a customer's live agent by name. Refused while a pipeline is set to run on it,
    /// because its jobs would wait for ever; true when an agent was revoked.
    ///
    /// # Errors
    /// `PLAT-AGENT-001` for a bad customer or an agent that still has pipelines; a database
    /// diagnostic.
    pub fn revoke_agent(&mut self, workspace: &str, name: &str) -> Result<bool, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("customer: use lower-case letters, digits, '-' or '_'"));
        }
        let s = self.s().to_owned();
        let in_use: i64 = self
            .client
            .query_one(
                &format!("SELECT count(*) FROM {s}.pipelines p JOIN {s}.agents g ON g.id = p.agent_id WHERE g.workspace = $1 AND g.name = $2 AND g.revoked_at IS NULL"),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("revoke agent", &e))?
            .get(0);
        if in_use > 0 {
            return Err(bad(&format!(
                "{in_use} pipeline(s) are set to run on {name}; move them to the cloud or another agent first"
            )));
        }
        self.client
            .execute(
                &format!("UPDATE {s}.agents SET revoked_at = now() WHERE workspace = $1 AND name = $2 AND revoked_at IS NULL"),
                &[&workspace, &name],
            )
            .map(|n| n > 0)
            .map_err(|e| db_error("revoke agent", &e))
    }

    /// Sets where a pipeline runs: on the named agent of its customer, or (`None`) on the cloud
    /// workers. Jobs already running are not moved.
    ///
    /// # Errors
    /// `PLAT-AGENT-001` when the pipeline or the agent does not exist; a database diagnostic.
    pub fn set_pipeline_agent(
        &mut self,
        workspace: &str,
        pipeline: &str,
        agent: Option<&str>,
    ) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        let key = pipeline_key(workspace, pipeline);
        let id: Option<String> = match agent {
            None => None,
            Some(name) => Some(
                self.client
                    .query_opt(
                        &format!("SELECT id FROM {s}.agents WHERE workspace = $1 AND name = $2 AND revoked_at IS NULL"),
                        &[&workspace, &name],
                    )
                    .map_err(|e| db_error("set pipeline agent", &e))?
                    .ok_or_else(|| bad(&format!("this customer has no live agent named {name}")))?
                    .get(0),
            ),
        };
        let changed = self
            .client
            .execute(
                &format!("UPDATE {s}.pipelines SET agent_id = $2 WHERE name = $1"),
                &[&key, &id],
            )
            .map_err(|e| db_error("set pipeline agent", &e))?;
        if changed == 0 {
            return Err(bad(&format!("there is no pipeline {pipeline}")));
        }
        Ok(())
    }

    /// Where a pipeline runs: the agent's name, or `None` for the cloud workers.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn pipeline_agent(
        &mut self,
        workspace: &str,
        pipeline: &str,
    ) -> Result<Option<String>, Diagnostic> {
        let s = self.s().to_owned();
        let key = pipeline_key(workspace, pipeline);
        Ok(self
            .client
            .query_opt(
                &format!("SELECT g.name FROM {s}.pipelines p JOIN {s}.agents g ON g.id = p.agent_id WHERE p.name = $1"),
                &[&key],
            )
            .map_err(|e| db_error("pipeline agent", &e))?
            .map(|r| r.get(0)))
    }

    /// The running job this agent holds, if it still holds the lease.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn leased_job(&mut self, job: i64, worker: &str) -> Result<Option<Job>, Diagnostic> {
        let s = self.s().to_owned();
        let row = self
            .client
            .query_opt(
                &format!("SELECT id, pipeline, version, scheduled_for, attempts, max_attempts, parameters FROM {s}.jobs WHERE id = $1 AND lease_owner = $2 AND state = 'running'"),
                &[&job, &worker],
            )
            .map_err(|e| db_error("leased job", &e))?;
        Ok(row.map(|row| Job {
            id: row.get(0),
            pipeline: row.get(1),
            version: row.get(2),
            scheduled_for: row.get(3),
            attempt: row.get(4),
            max_attempts: row.get(5),
            parameters: crate::queue::parameters(row.get(6)),
        }))
    }
}
