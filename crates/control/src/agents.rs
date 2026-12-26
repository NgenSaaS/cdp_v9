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

type When = Option<chrono::DateTime<chrono::Utc>>;

fn bad(message: &str) -> Diagnostic {
    Diagnostic::invalid("agent", message.to_owned()).with_code("PLAT-AGENT-001")
}

/// How an agent is doing, from when the platform last heard from it: `online` within two
/// minutes, `stale` within ten, else `offline`; `degraded` when it is online and its last run
/// failed; `never_connected` before its first call; `revoked` after revocation.
#[must_use]
pub fn health(
    revoked: bool,
    heard: Option<chrono::DateTime<chrono::Utc>>,
    last_run_failed: bool,
    now: chrono::DateTime<chrono::Utc>,
) -> &'static str {
    if revoked {
        return "revoked";
    }
    let Some(heard) = heard else {
        return "never_connected";
    };
    let quiet = (now - heard).num_seconds();
    if quiet <= 120 {
        if last_run_failed {
            "degraded"
        } else {
            "online"
        }
    } else if quiet <= 600 {
        "stale"
    } else {
        "offline"
    }
}

/// What an agent reports about itself.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AgentFacts {
    pub version: String,
    pub host: String,
    pub os: String,
    pub concurrency: i32,
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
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
    /// The customer exists (or is the default workspace) and the name is a good one.
    fn check_agent_target(&mut self, workspace: &str, name: &str) -> Result<(), Diagnostic> {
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
        Ok(())
    }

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
        self.check_agent_target(workspace, name)?;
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
                &format!("UPDATE {s}.agents g SET last_seen_at = now() WHERE (g.key_hash = $1 OR (g.prev_key_hash = $1 AND g.prev_key_expires_at > now())) AND g.revoked_at IS NULL AND NOT EXISTS (SELECT 1 FROM {s}.customer_accounts a WHERE a.id = g.workspace AND a.status <> 'active') RETURNING g.id, g.workspace, g.name"),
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
                                 (SELECT count(*) FROM {s}.pipelines p WHERE p.agent_id = g.id),
                                 g.version, g.host, g.os, g.concurrency, g.started_at, g.reported_at,
                                 g.runs_ok, g.runs_failed, g.last_run_at, g.last_error, g.last_error_at,
                                 g.key_rotated_at,
                                 CASE WHEN g.prev_key_expires_at > now() THEN g.prev_key_expires_at END,
                                 (SELECT count(*) FROM {s}.jobs j JOIN {s}.pipelines p ON p.name = j.pipeline
                                   WHERE p.agent_id = g.id AND j.state = 'queued' AND j.run_after <= now()),
                                 (SELECT min(j.created_at) FROM {s}.jobs j JOIN {s}.pipelines p ON p.name = j.pipeline
                                   WHERE p.agent_id = g.id AND j.state = 'queued' AND j.run_after <= now())
                          FROM {s}.agents g WHERE g.workspace = $1
                          ORDER BY (g.revoked_at IS NOT NULL), g.created_at DESC, g.id"),
                &[&workspace],
            )
            .map_err(|e| db_error("list agents", &e))?;
        let iso = |t: When| t.map(|t| t.to_rfc3339());
        let now = chrono::Utc::now();
        Ok(rows
            .iter()
            .map(|r| {
                let seen: When = r.get(5);
                let reported: When = r.get(13);
                let revoked: When = r.get(4);
                let last_error: Option<String> = r.get(17);
                let live = seen.into_iter().chain(reported).max();
                let health = health(revoked.is_some(), live, last_error.is_some(), now);
                let waiting: i64 = r.get(21);
                let waiting_since: When = r.get(22);
                json!({
                    "id": r.get::<_, String>(0),
                    "name": r.get::<_, String>(1),
                    "created_at": r.get::<_, chrono::DateTime<chrono::Utc>>(2).to_rfc3339(),
                    "created_by": r.get::<_, String>(3),
                    "revoked_at": iso(revoked),
                    "last_seen_at": iso(seen),
                    "running": r.get::<_, i64>(6),
                    "pipelines": r.get::<_, i64>(7),
                    "health": health,
                    "version": r.get::<_, Option<String>>(8),
                    "host": r.get::<_, Option<String>>(9),
                    "os": r.get::<_, Option<String>>(10),
                    "concurrency": r.get::<_, Option<i32>>(11),
                    "started_at": iso(r.get(12)),
                    "reported_at": iso(reported),
                    "runs_ok": r.get::<_, i64>(14),
                    "runs_failed": r.get::<_, i64>(15),
                    "last_run_at": iso(r.get(16)),
                    "last_error": last_error,
                    "last_error_at": iso(r.get(18)),
                    "token_rotated_at": iso(r.get(19)),
                    "previous_token_valid_until": iso(r.get(20)),
                    "jobs_waiting": waiting,
                    "waiting_since": iso(waiting_since),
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

    /// Makes a one-time enrolment: whoever holds its token can make the agent `name` for this
    /// customer, until `expires_at`. Only the token's hash is stored.
    ///
    /// # Errors
    /// `PLAT-AGENT-001` for a bad customer or name, a name a live agent or a pending enrolment
    /// already has, or a lifetime outside 5 minutes to 7 days; a database diagnostic.
    pub fn create_enrolment(
        &mut self,
        workspace: &str,
        id: &str,
        key_hash: &str,
        name: &str,
        created_by: &str,
        minutes: i64,
    ) -> Result<chrono::DateTime<chrono::Utc>, Diagnostic> {
        if !(5..=10_080).contains(&minutes) {
            return Err(bad("expires_minutes: 5 to 10080 (7 days)"));
        }
        self.check_agent_target(workspace, name)?;
        let s = self.s().to_owned();
        let taken = self
            .client
            .query_opt(
                &format!("SELECT 1 FROM {s}.agents WHERE workspace = $1 AND name = $2 AND revoked_at IS NULL
                          UNION ALL
                          SELECT 1 FROM {s}.agent_enrolments WHERE workspace = $1 AND name = $2 AND used_at IS NULL AND expires_at > now()"),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("create enrolment", &e))?;
        if taken.is_some() {
            return Err(bad(&format!(
                "this customer already has an agent or a pending enrolment named {name}"
            )));
        }
        let expires = chrono::Utc::now() + chrono::Duration::minutes(minutes);
        self.client
            .execute(
                &format!("INSERT INTO {s}.agent_enrolments (id, workspace, name, key_hash, created_by, expires_at) VALUES ($1, $2, $3, $4, $5, $6)"),
                &[&id, &workspace, &name, &key_hash, &created_by, &expires],
            )
            .map_err(|e| db_error("create enrolment", &e))?;
        Ok(expires)
    }

    /// A customer's enrolments that can still be used, and those used in the last week.
    ///
    /// # Errors
    /// `PLAT-AGENT-001` for a bad customer; a database diagnostic.
    pub fn enrolments(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("customer: use lower-case letters, digits, '-' or '_'"));
        }
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT id, name, created_by, created_at, expires_at, used_at
                          FROM {s}.agent_enrolments
                          WHERE workspace = $1 AND (used_at IS NULL OR used_at > now() - interval '7 days')
                          ORDER BY created_at DESC, id"),
                &[&workspace],
            )
            .map_err(|e| db_error("list enrolments", &e))?;
        let now = chrono::Utc::now();
        Ok(rows
            .iter()
            .map(|r| {
                let expires: chrono::DateTime<chrono::Utc> = r.get(4);
                let used: Option<chrono::DateTime<chrono::Utc>> = r.get(5);
                let state = if used.is_some() {
                    "used"
                } else if expires <= now {
                    "expired"
                } else {
                    "pending"
                };
                json!({
                    "id": r.get::<_, String>(0),
                    "name": r.get::<_, String>(1),
                    "created_by": r.get::<_, String>(2),
                    "created_at": r.get::<_, chrono::DateTime<chrono::Utc>>(3).to_rfc3339(),
                    "expires_at": expires.to_rfc3339(),
                    "used_at": used.map(|t| t.to_rfc3339()),
                    "state": state,
                })
            })
            .collect())
    }

    /// Withdraws an enrolment that has not been used; true when one was withdrawn.
    ///
    /// # Errors
    /// `PLAT-AGENT-001` for a bad customer; a database diagnostic.
    pub fn withdraw_enrolment(&mut self, workspace: &str, id: &str) -> Result<bool, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("customer: use lower-case letters, digits, '-' or '_'"));
        }
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("DELETE FROM {s}.agent_enrolments WHERE workspace = $1 AND id = $2 AND used_at IS NULL"),
                &[&workspace, &id],
            )
            .map(|n| n > 0)
            .map_err(|e| db_error("withdraw enrolment", &e))
    }

    /// Trades an enrolment token (by hash) for a new agent with `agent_hash` as its token. The
    /// enrolment works once, before it expires, for an active customer; if the agent cannot be
    /// made the enrolment stays usable. Returns the customer and the agent's name.
    ///
    /// # Errors
    /// `PLAT-AGENT-001` for an enrolment that is unknown, used, expired or whose customer is not
    /// active, or a name taken meanwhile; a database diagnostic.
    pub fn redeem_enrolment(
        &mut self,
        key_hash: &str,
        agent_id: &str,
        agent_hash: &str,
        facts: &AgentFacts,
    ) -> Result<(String, String), Diagnostic> {
        let s = self.s().to_owned();
        let mut tx = self
            .client
            .transaction()
            .map_err(|e| db_error("redeem enrolment", &e))?;
        let row = tx
            .query_opt(
                &format!("UPDATE {s}.agent_enrolments e SET used_at = now()
                          WHERE e.key_hash = $1 AND e.used_at IS NULL AND e.expires_at > now()
                            AND NOT EXISTS (SELECT 1 FROM {s}.customer_accounts a WHERE a.id = e.workspace AND a.status <> 'active')
                          RETURNING e.id, e.workspace, e.name, e.created_by"),
                &[&key_hash],
            )
            .map_err(|e| db_error("redeem enrolment", &e))?;
        let Some(row) = row else {
            return Err(bad(
                "this enrolment token is not valid, was used, has expired, or its customer is not active",
            ));
        };
        let (enrolment, workspace, name, created_by): (String, String, String, String) =
            (row.get(0), row.get(1), row.get(2), row.get(3));
        let taken = tx
            .query_opt(
                &format!("SELECT 1 FROM {s}.agents WHERE workspace = $1 AND name = $2 AND revoked_at IS NULL"),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("redeem enrolment", &e))?;
        if taken.is_some() {
            return Err(bad(&format!("an agent named {name} already exists")));
        }
        tx.execute(
            &format!("INSERT INTO {s}.agents (id, workspace, key_hash, name, created_by, version, host, os, concurrency, started_at, reported_at, last_seen_at)
                      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, now(), now())"),
            &[&agent_id, &workspace, &agent_hash, &name, &format!("enrolment:{enrolment} by {created_by}"),
              &facts.version, &facts.host, &facts.os, &facts.concurrency, &facts.started_at],
        )
        .map_err(|e| db_error("redeem enrolment", &e))?;
        tx.execute(
            &format!("UPDATE {s}.agent_enrolments SET agent_id = $2 WHERE id = $1"),
            &[&enrolment, &agent_id],
        )
        .map_err(|e| db_error("redeem enrolment", &e))?;
        tx.commit().map_err(|e| db_error("redeem enrolment", &e))?;
        Ok((workspace, name))
    }

    /// The id of a customer's live agent by name.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn agent_id_by_name(
        &mut self,
        workspace: &str,
        name: &str,
    ) -> Result<Option<String>, Diagnostic> {
        let s = self.s().to_owned();
        Ok(self
            .client
            .query_opt(
                &format!("SELECT id FROM {s}.agents WHERE workspace = $1 AND name = $2 AND revoked_at IS NULL"),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("find agent", &e))?
            .map(|r| r.get(0)))
    }

    /// Gives a live agent a new token; the old one keeps working for `grace_minutes` (0 to a
    /// day) so the agent's file can be replaced without a gap. `by_id` finds the agent by its id
    /// (an agent rotating itself); otherwise by customer and name. Returns the agent's id.
    ///
    /// # Errors
    /// `PLAT-AGENT-001` for a bad customer or grace period; a database diagnostic.
    pub fn rotate_agent(
        &mut self,
        workspace: &str,
        who: &str,
        by_id: bool,
        new_hash: &str,
        grace_minutes: i64,
    ) -> Result<Option<String>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("customer: use lower-case letters, digits, '-' or '_'"));
        }
        if !(0..=1440).contains(&grace_minutes) {
            return Err(bad("grace_minutes: 0 to 1440"));
        }
        let s = self.s().to_owned();
        let column = if by_id { "id" } else { "name" };
        let row = self
            .client
            .query_opt(
                &format!(
                    "UPDATE {s}.agents SET prev_key_hash = key_hash,
                                 prev_key_expires_at = now() + make_interval(mins => $4::int),
                                 key_hash = $3, key_rotated_at = now()
                          WHERE workspace = $1 AND {column} = $2 AND revoked_at IS NULL
                          RETURNING id"
                ),
                &[
                    &workspace,
                    &who,
                    &new_hash,
                    &i32::try_from(grace_minutes).unwrap_or(0),
                ],
            )
            .map_err(|e| db_error("rotate agent", &e))?;
        Ok(row.map(|r| r.get(0)))
    }

    /// Records what an agent says about itself. Its last call is already noted by the token check.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn record_agent_facts(&mut self, id: &str, facts: &AgentFacts) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("UPDATE {s}.agents SET version = $2, host = $3, os = $4, concurrency = $5,
                                 started_at = COALESCE($6, started_at), reported_at = now() WHERE id = $1"),
                &[&id, &facts.version, &facts.host, &facts.os, &facts.concurrency, &facts.started_at],
            )
            .map(|_| ())
            .map_err(|e| db_error("record agent", &e))
    }

    /// Counts a run the agent finished; a failure keeps its text (redacted) as the last error,
    /// a success clears it.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn record_agent_run(&mut self, id: &str, error: Option<&str>) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        let message = error.map(|e| {
            platform_core::redact(e)
                .chars()
                .take(1000)
                .collect::<String>()
        });
        self.client
            .execute(
                &format!("UPDATE {s}.agents SET
                             runs_ok = runs_ok + CASE WHEN $2::text IS NULL THEN 1 ELSE 0 END,
                             runs_failed = runs_failed + CASE WHEN $2::text IS NULL THEN 0 ELSE 1 END,
                             last_run_at = now(), last_error = $2,
                             last_error_at = CASE WHEN $2::text IS NULL THEN last_error_at ELSE now() END
                          WHERE id = $1"),
                &[&id, &message],
            )
            .map(|_| ())
            .map_err(|e| db_error("record agent run", &e))
    }

    /// The datasets of `lineage` that another customer's runs already catalogued. An agent may
    /// only describe its own customer's datasets, never rewrite a neighbour's.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn lineage_conflicts(
        &mut self,
        workspace: &str,
        lineage: &crate::catalog::RunLineage,
    ) -> Result<Vec<String>, Diagnostic> {
        let s = self.s().to_owned();
        let mut found = Vec::new();
        for facts in lineage.inputs.iter().chain(&lineage.outputs) {
            let rows = self
                .client
                .query(
                    &format!("SELECT DISTINCT r.pipeline FROM {s}.datasets d JOIN {s}.dataset_runs r ON r.dataset_id = d.id
                              WHERE d.namespace = $1 AND d.name = $2"),
                    &[&facts.namespace, &facts.name],
                )
                .map_err(|e| db_error("lineage check", &e))?;
            if rows
                .iter()
                .any(|r| crate::key_workspace(&r.get::<_, String>(0)) != workspace)
            {
                found.push(format!("{}/{}", facts.namespace, facts.name));
            }
        }
        Ok(found)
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

#[cfg(test)]
mod tests {
    use super::health;
    use chrono::{Duration, Utc};

    #[test]
    fn health_follows_how_long_an_agent_has_been_quiet() {
        let now = Utc::now();
        let ago = |s: i64| Some(now - Duration::seconds(s));
        assert_eq!(health(true, ago(1), false, now), "revoked");
        assert_eq!(health(false, None, false, now), "never_connected");
        assert_eq!(health(false, ago(5), false, now), "online");
        assert_eq!(health(false, ago(120), false, now), "online");
        assert_eq!(health(false, ago(5), true, now), "degraded");
        assert_eq!(health(false, ago(121), false, now), "stale");
        assert_eq!(health(false, ago(600), true, now), "stale");
        assert_eq!(health(false, ago(601), false, now), "offline");
    }
}
