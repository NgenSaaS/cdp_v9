//! What runs the pipelines of every client (E36-27): the platform's workers, the clients'
//! agents and the queue between them, and how much each client account uses. Read by a
//! platform administrator; nothing here holds a client's data.
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// How busy one client account is.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    /// Registered pipelines.
    pub pipelines: i64,
    /// Runs that ended in the last 24 hours.
    pub runs_24h: i64,
    /// Of those, the ones that failed.
    pub failed_24h: i64,
    /// Runs going now.
    pub running: i64,
    /// Agents that are not revoked.
    pub agents: i64,
    /// Runs waiting (E37-2).
    pub queued: i64,
    /// Rows written by runs that ended in the last 24 hours (E37-2).
    pub rows_24h: i64,
}

impl Control {
    /// Pipelines, recent runs and agents for every client account, by account id.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn account_usage(&mut self) -> Result<BTreeMap<String, Usage>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT a.id,
                            (SELECT count(*) FROM {s}.pipelines p WHERE p.workspace = a.id),
                            (SELECT count(*) FROM {s}.jobs j JOIN {s}.pipelines p ON p.name = j.pipeline
                              WHERE p.workspace = a.id AND j.finished_at > now() - interval '24 hours'),
                            (SELECT count(*) FROM {s}.jobs j JOIN {s}.pipelines p ON p.name = j.pipeline
                              WHERE p.workspace = a.id AND j.state = 'failed' AND j.finished_at > now() - interval '24 hours'),
                            (SELECT count(*) FROM {s}.jobs j JOIN {s}.pipelines p ON p.name = j.pipeline
                              WHERE p.workspace = a.id AND j.state = 'running'),
                            (SELECT count(*) FROM {s}.agents g WHERE g.workspace = a.id AND g.revoked_at IS NULL),
                            (SELECT count(*) FROM {s}.jobs j JOIN {s}.pipelines p ON p.name = j.pipeline
                              WHERE p.workspace = a.id AND j.state = 'queued'),
                            (SELECT coalesce(sum(j.rows_written), 0)::bigint FROM {s}.jobs j JOIN {s}.pipelines p ON p.name = j.pipeline
                              WHERE p.workspace = a.id AND j.finished_at > now() - interval '24 hours')
                     FROM {s}.customer_accounts a"
                ),
                &[],
            )
            .map_err(|e| db_error("account usage", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                (
                    r.get(0),
                    Usage {
                        pipelines: r.get(1),
                        runs_24h: r.get(2),
                        failed_24h: r.get(3),
                        running: r.get(4),
                        agents: r.get(5),
                        queued: r.get(6),
                        rows_24h: r.get(7),
                    },
                )
            })
            .collect())
    }

    /// The platform's workers (those that took a run in the last 7 days), every client's agents,
    /// and the queue.
    ///
    /// A worker is known by the runs it took, so one that has been idle for a week is not listed.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn fleet(&mut self) -> Result<Value, Diagnostic> {
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("fleet", &e);
        let workers: Vec<Value> = self
            .client
            .query(
                &format!(
                    "SELECT ran_on,
                            count(*) FILTER (WHERE state = 'running' AND lease_owner = ran_on),
                            max(started_at),
                            count(*) FILTER (WHERE finished_at > now() - interval '24 hours'),
                            count(*) FILTER (WHERE state = 'failed' AND finished_at > now() - interval '24 hours'),
                            max(heartbeat_at) FILTER (WHERE state = 'running')
                     FROM {s}.jobs
                     WHERE ran_on IS NOT NULL AND ran_on NOT LIKE 'agent:%' AND ran_on NOT LIKE 'own:%'
                       AND started_at > now() - interval '7 days'
                     GROUP BY ran_on ORDER BY max(started_at) DESC"
                ),
                &[],
            )
            .map_err(db)?
            .iter()
            .map(|r| {
                let started: Option<chrono::DateTime<chrono::Utc>> = r.get(2);
                let beat: Option<chrono::DateTime<chrono::Utc>> = r.get(5);
                json!({
                    "name": r.get::<_, String>(0),
                    "running": r.get::<_, i64>(1),
                    "last_run_started_at": started.map(|t| t.to_rfc3339()),
                    "last_heartbeat_at": beat.map(|t| t.to_rfc3339()),
                    "runs_24h": r.get::<_, i64>(3),
                    "failed_24h": r.get::<_, i64>(4),
                })
            })
            .collect();
        let queue = self
            .client
            .query_one(
                &format!(
                    "SELECT count(*) FILTER (WHERE state = 'queued' AND run_after <= now()),
                            min(created_at) FILTER (WHERE state = 'queued' AND run_after <= now()),
                            count(*) FILTER (WHERE state = 'running'),
                            count(*) FILTER (WHERE finished_at > now() - interval '24 hours'),
                            count(*) FILTER (WHERE state = 'failed' AND finished_at > now() - interval '24 hours')
                     FROM {s}.jobs"
                ),
                &[],
            )
            .map_err(db)?;
        let oldest: Option<chrono::DateTime<chrono::Utc>> = queue.get(1);
        let workspaces: Vec<String> = self
            .client
            .query(
                &format!("SELECT DISTINCT workspace FROM {s}.agents ORDER BY workspace"),
                &[],
            )
            .map_err(db)?
            .iter()
            .map(|r| r.get(0))
            .collect();
        let mut agents = Vec::new();
        for workspace in workspaces {
            for mut agent in self.agents(&workspace)? {
                agent["workspace"] = json!(workspace);
                agents.push(agent);
            }
        }
        Ok(json!({
            "workers": workers,
            "agents": agents,
            "queue": {
                "waiting": queue.get::<_, i64>(0),
                "oldest_waiting_since": oldest.map(|t| t.to_rfc3339()),
                "running": queue.get::<_, i64>(2),
                "finished_24h": queue.get::<_, i64>(3),
                "failed_24h": queue.get::<_, i64>(4),
            },
        }))
    }
}
