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
}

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
        })
    }
}

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("account", message).with_code("PLAT-ACCT-001")
}

const COLUMNS: &str = "id, name, status, created_by, created_at, updated_at, max_concurrent_runs";

fn row(r: &postgres::Row) -> Account {
    Account {
        id: r.get(0),
        name: r.get(1),
        status: Status::parse(r.get::<_, String>(2).as_str()),
        created_by: r.get(3),
        created_at: r.get(4),
        updated_at: r.get(5),
        max_concurrent_runs: r.get(6),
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
