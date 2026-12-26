//! Customer API keys (E36-18): a credential that works inside one customer's workspace only, with
//! a role of viewer, operator or engineer. A professional-services engineer or a customer's own
//! automation holds one instead of the platform token. Only a SHA-256 hash is stored; the key is
//! shown once, when it is made.
//!
//! The table has no row-level security because a key is looked up by its hash before anyone knows
//! which customer it belongs to; listing and revoking are scoped to the customer in code. A key of
//! a customer that is not active, a revoked key and an expired key do not resolve.

use crate::customers::valid_workspace;
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// The roles a customer key may carry. Admin is never one of them.
pub const ROLES: [&str; 3] = ["viewer", "operator", "engineer"];

fn bad(message: &str) -> Diagnostic {
    Diagnostic::invalid("customer_key", message.to_owned()).with_code("PLAT-ACCT-010")
}

/// What a presented customer key resolves to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustomerKey {
    pub id: String,
    pub workspace: String,
    pub role: String,
}

impl Control {
    /// Stores a new key by its hash.
    ///
    /// # Errors
    /// `PLAT-ACCT-010` for a bad customer, name or role, or a customer that does not exist; a
    /// database diagnostic.
    #[allow(clippy::too_many_arguments)]
    pub fn create_customer_key(
        &mut self,
        workspace: &str,
        id: &str,
        key_hash: &str,
        name: &str,
        role: &str,
        created_by: &str,
        expires_in_days: Option<i32>,
    ) -> Result<(), Diagnostic> {
        if expires_in_days.is_some_and(|d| !(1..=3650).contains(&d)) {
            return Err(bad(
                "expires_in_days: 1 to 3650, or leave it out for no expiry",
            ));
        }
        if !valid_workspace(workspace) {
            return Err(bad("customer: use lower-case letters, digits, '-' or '_'"));
        }
        if !ROLES.contains(&role) {
            return Err(bad("role: viewer, operator or engineer"));
        }
        if name.is_empty() || name.chars().count() > 64 || name.chars().any(char::is_control) {
            return Err(bad("name: 1-64 characters"));
        }
        if self.account(workspace)?.is_none() {
            return Err(bad(&format!("there is no customer {workspace}")));
        }
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("INSERT INTO {s}.customer_keys (id, workspace, key_hash, name, role, created_by, expires_at) VALUES ($1, $2, $3, $4, $5, $6, CASE WHEN $7::int IS NULL THEN NULL ELSE now() + make_interval(days => $7::int) END)"),
                &[&id, &workspace, &key_hash, &name, &role, &created_by, &expires_in_days],
            )
            .map(|_| ())
            .map_err(|e| db_error("create customer key", &e))
    }

    /// The live key with this hash whose customer is active, if there is one.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn customer_key_by_hash(
        &mut self,
        key_hash: &str,
    ) -> Result<Option<CustomerKey>, Diagnostic> {
        let s = self.s().to_owned();
        let row = self
            .client
            .query_opt(
                &format!("SELECT k.id, k.workspace, k.role FROM {s}.customer_keys k JOIN {s}.customer_accounts a ON a.id = k.workspace WHERE k.key_hash = $1 AND k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at > now()) AND a.status = 'active'"),
                &[&key_hash],
            )
            .map_err(|e| db_error("look up customer key", &e))?;
        Ok(row.map(|r| CustomerKey {
            id: r.get(0),
            workspace: r.get(1),
            role: r.get(2),
        }))
    }

    /// A customer's keys (never the keys themselves), newest first.
    ///
    /// # Errors
    /// `PLAT-ACCT-010` for a bad customer; a database diagnostic.
    pub fn customer_keys(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("customer: use lower-case letters, digits, '-' or '_'"));
        }
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT id, name, role, created_at, created_by, revoked_at, expires_at FROM {s}.customer_keys WHERE workspace = $1 ORDER BY created_at DESC, id"),
                &[&workspace],
            )
            .map_err(|e| db_error("list customer keys", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                json!({
                    "id": r.get::<_, String>(0),
                    "name": r.get::<_, String>(1),
                    "role": r.get::<_, String>(2),
                    "created_at": r.get::<_, chrono::DateTime<chrono::Utc>>(3).to_rfc3339(),
                    "created_by": r.get::<_, String>(4),
                    "revoked_at": r.get::<_, Option<chrono::DateTime<chrono::Utc>>>(5).map(|t| t.to_rfc3339()),
                    "expires_at": r.get::<_, Option<chrono::DateTime<chrono::Utc>>>(6).map(|t| t.to_rfc3339()),
                })
            })
            .collect())
    }

    /// Revokes a key; true when a live key of this customer was revoked.
    ///
    /// # Errors
    /// `PLAT-ACCT-010` for a bad customer; a database diagnostic.
    pub fn revoke_customer_key(&mut self, workspace: &str, id: &str) -> Result<bool, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("customer: use lower-case letters, digits, '-' or '_'"));
        }
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("UPDATE {s}.customer_keys SET revoked_at = now() WHERE workspace = $1 AND id = $2 AND revoked_at IS NULL"),
                &[&workspace, &id],
            )
            .map(|n| n > 0)
            .map_err(|e| db_error("revoke customer key", &e))
    }
}
