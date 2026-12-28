//! Customer accounts (E36-1).
//!
//! An account is a customer of the platform: the organisation whose data is moved, or on whose
//! behalf a services team works. Its id is also the name of its workspace, so a workspace exists
//! only as part of an account. A platform admin creates, suspends, resumes and archives accounts.
//!
//! The accounts table is platform-level (it holds no customer data and has no row-level security);
//! the API refuses any request that names the workspace of a suspended or archived account, or of
//! one that does not exist, when customer accounts are required (see `CDP_CUSTOMER_ACCOUNTS`).
use crate::customers::valid_workspace;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// The account every install starts with; it cannot be suspended or archived.
pub const DEFAULT_ACCOUNT: &str = "default";

/// Where an account stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    /// Its workspace works.
    Active,
    /// Its workspace is refused until it is resumed.
    Suspended,
    /// Closed: its workspace is refused and it cannot be resumed.
    Archived,
}

impl Status {
    /// The stored word.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Suspended => "suspended",
            Self::Archived => "archived",
        }
    }

    fn parse(text: &str) -> Self {
        match text {
            "suspended" => Self::Suspended,
            "archived" => Self::Archived,
            _ => Self::Active,
        }
    }
}

/// A customer account.
#[derive(Clone, Debug, PartialEq)]
pub struct Account {
    pub id: String,
    pub name: String,
    pub status: Status,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// The most runs the customer may have going at once; `None` is no limit (E36-8).
    pub max_concurrent_runs: Option<i32>,
    /// The most runs it may have waiting; a run asked for beyond it is refused (E37-2).
    pub max_queued_runs: Option<i32>,
    /// The most rows its runs may write in 24 hours; beyond it, runs asked for are refused and
    /// its queued runs wait (E37-2).
    pub max_rows_per_day: Option<i64>,
}

/// A client's limits, as set by a platform administrator (E36-8, E37-2). `None` is no limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Limits {
    pub max_concurrent_runs: Option<i32>,
    pub max_queued_runs: Option<i32>,
    pub max_rows_per_day: Option<i64>,
}

impl Limits {
    /// The limits a new client starts with: `CDP_CLIENT_MAX_CONCURRENT_RUNS`,
    /// `CDP_CLIENT_MAX_QUEUED_RUNS` and `CDP_CLIENT_MAX_ROWS_PER_DAY`, each unset for no limit.
    #[must_use]
    pub fn defaults_from_env() -> Self {
        let read = |name: &str| {
            std::env::var(name)
                .ok()
                .and_then(|v| v.trim().parse::<i64>().ok())
                .filter(|n| *n > 0)
        };
        Self {
            max_concurrent_runs: read("CDP_CLIENT_MAX_CONCURRENT_RUNS")
                .and_then(|n| i32::try_from(n).ok()),
            max_queued_runs: read("CDP_CLIENT_MAX_QUEUED_RUNS").and_then(|n| i32::try_from(n).ok()),
            max_rows_per_day: read("CDP_CLIENT_MAX_ROWS_PER_DAY"),
        }
    }
}

/// A run refused because its client has as many runs waiting as it may (E37-2).
pub const QUEUE_FULL: &str = "PLAT-QUOTA-001";
/// A run refused because its client wrote as many rows in the last 24 hours as it may (E37-2).
pub const ROWS_SPENT: &str = "PLAT-QUOTA-002";

impl Account {
    /// The API document.
    #[must_use]
    pub fn view(&self) -> Value {
        json!({
            "id": self.id,
            "workspace": self.id,
            "name": self.name,
            "status": self.status.as_str(),
            "created_by": self.created_by,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "max_concurrent_runs": self.max_concurrent_runs,
            "max_queued_runs": self.max_queued_runs,
            "max_rows_per_day": self.max_rows_per_day,
        })
    }
}

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("account", message).with_code("PLAT-ACCT-001")
}

const COLUMNS: &str = "id, name, status, created_by, created_at, updated_at, max_concurrent_runs,
    max_queued_runs, max_rows_per_day";

fn row(r: &postgres::Row) -> Account {
    Account {
        id: r.get(0),
        name: r.get(1),
        status: Status::parse(r.get::<_, String>(2).as_str()),
        created_by: r.get(3),
        created_at: r.get(4),
        updated_at: r.get(5),
        max_concurrent_runs: r.get(6),
        max_queued_runs: r.get(7),
        max_rows_per_day: r.get(8),
    }
}

impl Control {
    /// Creates an account and, with it, its workspace.
    ///
    /// # Errors
    /// `PLAT-ACCT-001` for a bad id or name, `PLAT-ACCT-003` when the id is taken.
    pub fn create_account(
        &mut self,
        id: &str,
        name: &str,
        created_by: &str,
    ) -> Result<Account, Diagnostic> {
        if !valid_workspace(id) {
            return Err(invalid(
                "id: use 1-64 lower-case letters, digits, '-' or '_'; it is also the workspace name",
            ));
        }
        let name = name.trim();
        if name.is_empty() || name.chars().count() > 120 {
            return Err(invalid("name: 1 to 120 characters"));
        }
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "INSERT INTO {s}.customer_accounts (id, name, created_by)
                     VALUES ($1, $2, $3) ON CONFLICT (id) DO NOTHING RETURNING {COLUMNS}"
                ),
                &[&id, &name, &created_by],
            )
            .map_err(|e| db_error("create account", &e))?;
        rows.first().map(row).ok_or_else(|| {
            Diagnostic::invalid("account", format!("{id} already exists"))
                .with_code("PLAT-ACCT-003")
        })
    }

    /// One account.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn account(&mut self, id: &str) -> Result<Option<Account>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT {COLUMNS} FROM {s}.customer_accounts WHERE id = $1"),
                &[&id],
            )
            .map_err(|e| db_error("read account", &e))?;
        Ok(rows.first().map(row))
    }

    /// Every account, by id.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn accounts(&mut self) -> Result<Vec<Account>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT {COLUMNS} FROM {s}.customer_accounts ORDER BY id"),
                &[],
            )
            .map_err(|e| db_error("list accounts", &e))?;
        Ok(rows.iter().map(row).collect())
    }

    /// The workspaces that hold data but have no account, with the tables each one appears in
    /// (E36-9). Read from every table that has a `workspace` column, so an install that used
    /// workspaces before accounts existed shows what it would lose when accounts become required.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn unclaimed_workspaces(&mut self) -> Result<Vec<(String, Vec<String>)>, Diagnostic> {
        let s = self.s().to_owned();
        let mut tx = self
            .client
            .transaction()
            .map_err(|e| db_error("find workspaces", &e))?;
        // Row-level policies let the scheduler read every workspace.
        tx.execute("SELECT set_config('cdp.scheduler', 'on', true)", &[])
            .map_err(|e| db_error("find workspaces", &e))?;
        let tables: Vec<String> = tx
            .query(
                "SELECT table_name FROM information_schema.columns
                 WHERE table_schema = $1 AND column_name = 'workspace' AND data_type = 'text'
                   AND table_name <> 'customer_accounts' ORDER BY table_name",
                &[&s],
            )
            .map_err(|e| db_error("find workspaces", &e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        let mut found: std::collections::BTreeMap<String, Vec<String>> =
            std::collections::BTreeMap::new();
        for table in tables {
            let rows = tx
                .query(
                    &format!(
                        "SELECT DISTINCT workspace FROM {s}.\"{table}\"
                         WHERE workspace NOT IN (SELECT id FROM {s}.customer_accounts)"
                    ),
                    &[],
                )
                .map_err(|e| db_error("find workspaces", &e))?;
            for r in rows {
                found.entry(r.get(0)).or_default().push(table.clone());
            }
        }
        tx.commit().map_err(|e| db_error("find workspaces", &e))?;
        Ok(found.into_iter().collect())
    }

    /// Creates an account for every workspace that holds data and has none (E36-9). The name is
    /// the workspace id; rename it later. Returns `(created, skipped)`: a workspace whose name
    /// is not a valid account id is skipped and reported. With `dry_run` nothing is written.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn adopt_workspaces(
        &mut self,
        created_by: &str,
        dry_run: bool,
    ) -> Result<(Vec<String>, Vec<String>), Diagnostic> {
        let (mut created, mut skipped) = (Vec::new(), Vec::new());
        for (workspace, _) in self.unclaimed_workspaces()? {
            if !valid_workspace(&workspace) {
                skipped.push(workspace);
                continue;
            }
            if !dry_run {
                self.create_account(&workspace, &workspace, created_by)?;
            }
            created.push(workspace);
        }
        Ok((created, skipped))
    }

    /// Sets all of a client's limits at once (E37-2); `None` removes a limit.
    ///
    /// # Errors
    /// `PLAT-ACCT-004` for an unknown account, `PLAT-ACCT-001` for a limit below one.
    pub fn set_account_limits(&mut self, id: &str, limits: Limits) -> Result<Account, Diagnostic> {
        if limits.max_concurrent_runs.is_some_and(|n| n < 1)
            || limits.max_queued_runs.is_some_and(|n| n < 1)
            || limits.max_rows_per_day.is_some_and(|n| n < 1)
        {
            return Err(invalid("each limit is at least 1, or null for no limit"));
        }
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "UPDATE {s}.customer_accounts SET max_concurrent_runs = $2, max_queued_runs = $3,
                         max_rows_per_day = $4, updated_at = now()
                     WHERE id = $1 RETURNING {COLUMNS}"
                ),
                &[
                    &id,
                    &limits.max_concurrent_runs,
                    &limits.max_queued_runs,
                    &limits.max_rows_per_day,
                ],
            )
            .map_err(|e| db_error("change account", &e))?;
        rows.first().map(row).ok_or_else(|| {
            Diagnostic::invalid("account", format!("{id} does not exist"))
                .with_code("PLAT-ACCT-004")
        })
    }

    /// Refuses a new run for a client that has as many runs waiting as it may
    /// ([`QUEUE_FULL`]) or wrote as many rows in the last 24 hours as it may ([`ROWS_SPENT`]).
    /// A workspace with no account, or no limits, is never refused.
    ///
    /// # Errors
    /// The quota that is spent, or a database diagnostic.
    pub fn check_quota(&mut self, workspace: &str) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        let Some(r) = self
            .client
            .query_opt(
                &format!(
                    "SELECT a.max_queued_runs,
                            CASE WHEN a.max_queued_runs IS NULL THEN 0 ELSE
                              (SELECT count(*) FROM {s}.jobs j JOIN {s}.pipelines p ON p.name = j.pipeline
                               WHERE p.workspace = a.id AND j.state = 'queued') END,
                            a.max_rows_per_day,
                            CASE WHEN a.max_rows_per_day IS NULL THEN 0 ELSE
                              (SELECT coalesce(sum(j.rows_written), 0)::bigint FROM {s}.jobs j
                               JOIN {s}.pipelines p ON p.name = j.pipeline
                               WHERE p.workspace = a.id AND j.finished_at > now() - interval '24 hours') END
                     FROM {s}.customer_accounts a WHERE a.id = $1"
                ),
                &[&workspace],
            )
            .map_err(|e| db_error("quota", &e))?
        else {
            return Ok(());
        };
        let (queued_limit, queued, rows_limit, rows): (Option<i32>, i64, Option<i64>, i64) =
            (r.get(0), r.get(1), r.get(2), r.get(3));
        if let Some(limit) = queued_limit
            && queued >= i64::from(limit)
        {
            return Err(Diagnostic::invalid(
                "run",
                format!("{workspace} already has {queued} runs waiting, its limit; ask again when some have started"),
            )
            .with_code(QUEUE_FULL));
        }
        if let Some(limit) = rows_limit
            && rows >= limit
        {
            return Err(Diagnostic::invalid(
                "run",
                format!("{workspace} wrote {rows} rows in the last 24 hours, its limit of {limit}; its queued runs wait until the window has room"),
            )
            .with_code(ROWS_SPENT));
        }
        Ok(())
    }

    /// Sets how many runs a customer may have going at once; `None` removes the limit. The
    /// workers leave a customer's queued runs waiting while it is at its limit.
    ///
    /// # Errors
    /// `PLAT-ACCT-004` for an unknown account, `PLAT-ACCT-001` for a limit below one.
    pub fn set_account_limit(
        &mut self,
        id: &str,
        max_concurrent_runs: Option<i32>,
    ) -> Result<Account, Diagnostic> {
        if max_concurrent_runs.is_some_and(|n| n < 1) {
            return Err(invalid(
                "max_concurrent_runs: at least 1, or null for no limit",
            ));
        }
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "UPDATE {s}.customer_accounts SET max_concurrent_runs = $2, updated_at = now()
                     WHERE id = $1 RETURNING {COLUMNS}"
                ),
                &[&id, &max_concurrent_runs],
            )
            .map_err(|e| db_error("change account", &e))?;
        rows.first().map(row).ok_or_else(|| {
            Diagnostic::invalid("account", format!("{id} does not exist"))
                .with_code("PLAT-ACCT-004")
        })
    }

    /// Moves an account to `status`. The default account stays active; an archived account stays
    /// archived.
    ///
    /// # Errors
    /// `PLAT-ACCT-004` for an unknown account or a change that is not allowed.
    pub fn set_account_status(&mut self, id: &str, status: Status) -> Result<Account, Diagnostic> {
        let refuse =
            |message: String| Diagnostic::invalid("account", message).with_code("PLAT-ACCT-004");
        let Some(current) = self.account(id)? else {
            return Err(refuse(format!("{id} does not exist")));
        };
        if id == DEFAULT_ACCOUNT && status != Status::Active {
            return Err(refuse(format!("{id} cannot be suspended or archived")));
        }
        if current.status == Status::Archived && status != Status::Archived {
            return Err(refuse(format!("{id} is archived and cannot be reopened")));
        }
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "UPDATE {s}.customer_accounts SET status = $2, updated_at = now()
                     WHERE id = $1 RETURNING {COLUMNS}"
                ),
                &[&id, &status.as_str()],
            )
            .map_err(|e| db_error("change account", &e))?;
        rows.first()
            .map(row)
            .ok_or_else(|| refuse(format!("{id} does not exist")))
    }
}
