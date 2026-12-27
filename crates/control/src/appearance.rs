//! Appearance (E36-32): how the console looks for a client, or for the platform admin.
//!
//! One row per workspace. The `default` row is the platform's: `settings` is how the admin
//! console looks, `client_defaults` is what every client starts from, and `locks` names the
//! settings clients may not change. A client's row holds only `settings`. The values are checked
//! by the caller, which knows the theme catalogue.
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Value, json};

impl Control {
    /// A workspace's stored appearance, or nulls when it has none.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn appearance(&mut self, workspace: &str) -> Result<Value, Diagnostic> {
        let s = self.s().to_owned();
        let row = self
            .client
            .query_opt(
                &format!(
                    "SELECT settings, client_defaults, locks, updated_by, updated_at
                     FROM {s}.appearance WHERE workspace = $1"
                ),
                &[&workspace],
            )
            .map_err(|e| db_error("appearance", &e))?;
        Ok(row.map_or_else(
            || json!({ "settings": {}, "client_defaults": {}, "locks": [], "updated_by": null, "updated_at": null }),
            |r| {
                let at: chrono::DateTime<chrono::Utc> = r.get(4);
                json!({
                    "settings": r.get::<_, Value>(0),
                    "client_defaults": r.get::<_, Value>(1),
                    "locks": r.get::<_, Value>(2),
                    "updated_by": r.get::<_, Option<String>>(3),
                    "updated_at": at.to_rfc3339(),
                })
            },
        ))
    }

    /// Stores a workspace's appearance, replacing what it had.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn save_appearance(
        &mut self,
        workspace: &str,
        settings: &Value,
        client_defaults: &Value,
        locks: &Value,
        actor: &str,
    ) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.appearance (workspace, settings, client_defaults, locks, updated_by)
                     VALUES ($1, $2, $3, $4, $5)
                     ON CONFLICT (workspace) DO UPDATE SET settings = EXCLUDED.settings,
                        client_defaults = EXCLUDED.client_defaults, locks = EXCLUDED.locks,
                        updated_by = EXCLUDED.updated_by, updated_at = now()"
                ),
                &[&workspace, settings, client_defaults, locks, &actor],
            )
            .map_err(|e| db_error("appearance", &e))?;
        Ok(())
    }
}
