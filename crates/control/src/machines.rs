//! Machines (E36-31): a client's own computers that may open sealed downloads.
//!
//! A machine is known by the public half of a key pair made on it (`pipeline-cli machine init`);
//! the private half never leaves it. An admin of the client adds the public key here. A sealed
//! download is encrypted to one machine's key, so only that machine can open it. Revoking a
//! machine stops new sealed downloads for it; a file already copied stays readable by that
//! machine until it expires, so its secrets should be rotated.
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Value, json};

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("machine", message).with_code("PLAT-MACH-001")
}

fn not_found(name: &str) -> Diagnostic {
    Diagnostic::invalid(
        "machine",
        format!("there is no machine called {name} for this client"),
    )
    .with_code("PLAT-MACH-404")
}

const COLUMNS: &str = "name, public_key, fingerprint, description, added_by, created_at, revoked_at, revoked_by, last_sealed_at, seals";

fn view(r: &postgres::Row) -> Value {
    let created: chrono::DateTime<chrono::Utc> = r.get(5);
    let revoked: Option<chrono::DateTime<chrono::Utc>> = r.get(6);
    let sealed: Option<chrono::DateTime<chrono::Utc>> = r.get(8);
    json!({
        "name": r.get::<_, String>(0),
        "public_key": r.get::<_, String>(1),
        "fingerprint": r.get::<_, String>(2),
        "description": r.get::<_, Option<String>>(3),
        "added_by": r.get::<_, Option<String>>(4),
        "created_at": created.to_rfc3339(),
        "state": if revoked.is_some() { "revoked" } else { "active" },
        "revoked_at": revoked.map(|t| t.to_rfc3339()),
        "revoked_by": r.get::<_, Option<String>>(7),
        "last_sealed_at": sealed.map(|t| t.to_rfc3339()),
        "seals": r.get::<_, i64>(9),
    })
}

impl Control {
    /// Adds a machine, or gives a machine of that name a new key (which also un-revokes it).
    /// `public_key` and `fingerprint` are checked by the caller, which knows the key format.
    ///
    /// # Errors
    /// `PLAT-MACH-001` for a bad name; a database diagnostic.
    pub fn save_machine(
        &mut self,
        workspace: &str,
        name: &str,
        public_key: &str,
        fingerprint: &str,
        description: Option<&str>,
        actor: &str,
    ) -> Result<Value, Diagnostic> {
        if !crate::sources::valid_name(name) {
            return Err(bad(
                "a machine name is 1 to 64 lower-case letters, digits, - or _",
            ));
        }
        let s = self.s().to_owned();
        let row = self
            .client
            .query_one(
                &format!(
                    "INSERT INTO {s}.machines (workspace, name, public_key, fingerprint, description, added_by)
                     VALUES ($1, $2, $3, $4, $5, $6)
                     ON CONFLICT (workspace, name) DO UPDATE SET public_key = EXCLUDED.public_key,
                        fingerprint = EXCLUDED.fingerprint, description = EXCLUDED.description,
                        added_by = EXCLUDED.added_by, created_at = now(), revoked_at = NULL, revoked_by = NULL
                     RETURNING {COLUMNS}"
                ),
                &[&workspace, &name, &public_key, &fingerprint, &description, &actor],
            )
            .map_err(|e| db_error("machine", &e))?;
        Ok(view(&row))
    }

    /// A client's machines, revoked ones included, by name.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn machines(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        let s = self.s().to_owned();
        Ok(self
            .client
            .query(
                &format!("SELECT {COLUMNS} FROM {s}.machines WHERE workspace = $1 ORDER BY name"),
                &[&workspace],
            )
            .map_err(|e| db_error("machine", &e))?
            .iter()
            .map(view)
            .collect())
    }

    /// One machine of a client.
    ///
    /// # Errors
    /// `PLAT-MACH-404` when the client has no machine of that name.
    pub fn machine(&mut self, workspace: &str, name: &str) -> Result<Value, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .query_opt(
                &format!("SELECT {COLUMNS} FROM {s}.machines WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("machine", &e))?
            .map(|r| view(&r))
            .ok_or_else(|| not_found(name))
    }

    /// Revokes a machine: no new sealed download is made for it.
    ///
    /// # Errors
    /// `PLAT-MACH-404` when the client has no active machine of that name.
    pub fn revoke_machine(
        &mut self,
        workspace: &str,
        name: &str,
        actor: &str,
    ) -> Result<Value, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .query_opt(
                &format!(
                    "UPDATE {s}.machines SET revoked_at = now(), revoked_by = $3
                     WHERE workspace = $1 AND name = $2 AND revoked_at IS NULL RETURNING {COLUMNS}"
                ),
                &[&workspace, &name, &actor],
            )
            .map_err(|e| db_error("machine", &e))?
            .map(|r| view(&r))
            .ok_or_else(|| not_found(name))
    }

    /// Counts a sealed download made for a machine.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn note_sealed(&mut self, workspace: &str, name: &str) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "UPDATE {s}.machines SET seals = seals + 1, last_sealed_at = now() WHERE workspace = $1 AND name = $2"
                ),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("machine", &e))?;
        Ok(())
    }
}
