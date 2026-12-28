//! A client's own identity provider (E37-4): the client's people sign in with their company
//! accounts, and the platform knows each one by name.
//!
//! A platform administrator records, for one client, the `OpenID` Connect issuer the client runs
//! (Entra ID, Okta, Google Workspace, Keycloak, ...), the audience its tokens carry, the claim that
//! names a person (`email` by default) and how the client's groups map to roles. A token from that
//! issuer then works only in that client's workspace, as the person it names, with at most the
//! engineer role: a client's provider can never make a platform administrator. One issuer and
//! audience belong to one client only.
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// The roles a client's provider may grant, lowest first (never admin).
pub const ROLES: &[&str] = &["viewer", "operator", "engineer"];

/// A client's identity provider.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientIdentity {
    pub workspace: String,
    /// The issuer URL, exactly as the tokens name it (`iss`).
    pub issuer: String,
    /// The audience its tokens must carry (`aud`).
    pub audience: String,
    /// The claim that holds the person's roles or groups; dots descend into objects.
    pub roles_claim: String,
    /// Group or claim value → role (`viewer`, `operator` or `engineer`). Empty: the values are
    /// role names.
    pub role_map: Vec<(String, String)>,
    /// The claim that names the person in the audit log (`email`, `preferred_username`, ...).
    pub name_claim: String,
    /// The console's client id at the provider, for browser sign-in (a public client with PKCE).
    /// `None`: tokens are accepted on the API, and the console takes a pasted token only.
    pub client_id: Option<String>,
    pub updated_by: String,
    pub updated_at: DateTime<Utc>,
}

impl ClientIdentity {
    /// The API document.
    #[must_use]
    pub fn view(&self) -> Value {
        json!({
            "workspace": self.workspace,
            "issuer": self.issuer,
            "audience": self.audience,
            "roles_claim": self.roles_claim,
            "role_map": self.role_map.iter().map(|(from, role)| json!({ "value": from, "role": role })).collect::<Vec<_>>(),
            "name_claim": self.name_claim,
            "client_id": self.client_id,
            "updated_by": self.updated_by,
            "updated_at": self.updated_at,
        })
    }

    /// Reads and checks an API document for `workspace`.
    ///
    /// # Errors
    /// `PLAT-IDP-001` naming what is wrong.
    pub fn parse(workspace: &str, document: &Value) -> Result<Self, Diagnostic> {
        let text = |key: &str| document.get(key).and_then(Value::as_str).map(str::trim);
        let issuer = text("issuer")
            .filter(|s| !s.is_empty())
            .ok_or_else(|| bad("issuer: the provider's issuer URL is required"))?
            .to_owned();
        let local = ["http://localhost", "http://127.0.0.1", "http://[::1]"]
            .iter()
            .any(|p| {
                issuer
                    .strip_prefix(p)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with([':', '/']))
            });
        if !issuer.starts_with("https://") && !local {
            return Err(bad("issuer: must use https"));
        }
        let audience = text("audience")
            .filter(|s| !s.is_empty())
            .ok_or_else(|| bad("audience: the aud the client's tokens carry is required"))?
            .to_owned();
        let claim = |key: &str, default: &str| -> Result<String, Diagnostic> {
            let value = text(key).filter(|s| !s.is_empty()).unwrap_or(default);
            if value
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ':' | '/'))
            {
                Ok(value.to_owned())
            } else {
                Err(bad(format!("{key}: not a claim name")))
            }
        };
        let mut role_map = Vec::new();
        match document.get("role_map") {
            None | Some(Value::Null) => {}
            Some(Value::Array(entries)) => {
                for entry in entries {
                    let from = entry
                        .get("value")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let role = entry
                        .get("role")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if from.is_empty() || !ROLES.contains(&role) {
                        return Err(bad(
                            "role_map: each entry is {\"value\": <group>, \"role\": viewer, operator or engineer}",
                        ));
                    }
                    role_map.push((from.to_owned(), role.to_owned()));
                }
            }
            Some(_) => return Err(bad("role_map: a list")),
        }
        let client_id = text("client_id")
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        Ok(Self {
            workspace: workspace.to_owned(),
            issuer,
            audience,
            roles_claim: claim("roles_claim", "roles")?,
            role_map,
            name_claim: claim("name_claim", "email")?,
            client_id,
            updated_by: String::new(),
            updated_at: Utc::now(),
        })
    }
}

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("identity", message).with_code("PLAT-IDP-001")
}

const COLUMNS: &str = "workspace, issuer, audience, roles_claim, role_map, name_claim, client_id, updated_by, updated_at";

fn row(r: &postgres::Row) -> ClientIdentity {
    let map: Value = r.get(4);
    ClientIdentity {
        workspace: r.get(0),
        issuer: r.get(1),
        audience: r.get(2),
        roles_claim: r.get(3),
        role_map: map
            .as_array()
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(|e| {
                        Some((
                            e.get("value")?.as_str()?.to_owned(),
                            e.get("role")?.as_str()?.to_owned(),
                        ))
                    })
                    .collect()
            })
            .unwrap_or_default(),
        name_claim: r.get(5),
        client_id: r.get(6),
        updated_by: r.get(7),
        updated_at: r.get(8),
    }
}

impl Control {
    /// A client's identity provider, if it has one.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn client_identity(
        &mut self,
        workspace: &str,
    ) -> Result<Option<ClientIdentity>, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .query_opt(
                &format!("SELECT {COLUMNS} FROM {s}.client_identity WHERE workspace = $1"),
                &[&workspace],
            )
            .map(|r| r.as_ref().map(row))
            .map_err(|e| db_error("client identity", &e))
    }

    /// The client whose provider issues tokens as `issuer`, if any.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn client_identity_by_issuer(
        &mut self,
        issuer: &str,
    ) -> Result<Vec<ClientIdentity>, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .query(
                &format!("SELECT {COLUMNS} FROM {s}.client_identity WHERE issuer = $1"),
                &[&issuer],
            )
            .map(|rows| rows.iter().map(row).collect())
            .map_err(|e| db_error("client identity", &e))
    }

    /// Records a client's identity provider, replacing the one it had.
    ///
    /// # Errors
    /// `PLAT-ACCT-004` for an unknown client; `PLAT-IDP-002` when another client already uses
    /// the same issuer and audience.
    pub fn save_client_identity(
        &mut self,
        identity: &ClientIdentity,
        actor: &str,
    ) -> Result<ClientIdentity, Diagnostic> {
        if self.account(&identity.workspace)?.is_none() {
            return Err(Diagnostic::invalid(
                "account",
                format!("{} does not exist", identity.workspace),
            )
            .with_code("PLAT-ACCT-004"));
        }
        let s = self.s().to_owned();
        let map: Value = identity
            .role_map
            .iter()
            .map(|(from, role)| json!({ "value": from, "role": role }))
            .collect();
        let saved = self
            .client
            .query_one(
                &format!(
                    "INSERT INTO {s}.client_identity
                         (workspace, issuer, audience, roles_claim, role_map, name_claim, client_id, updated_by)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                     ON CONFLICT (workspace) DO UPDATE SET issuer = $2, audience = $3, roles_claim = $4,
                         role_map = $5, name_claim = $6, client_id = $7, updated_by = $8, updated_at = now()
                     RETURNING {COLUMNS}"
                ),
                &[
                    &identity.workspace,
                    &identity.issuer,
                    &identity.audience,
                    &identity.roles_claim,
                    &map,
                    &identity.name_claim,
                    &identity.client_id,
                    &actor,
                ],
            )
            .map_err(|e| {
                if e.code() == Some(&postgres::error::SqlState::UNIQUE_VIOLATION) {
                    Diagnostic::invalid(
                        "identity",
                        "another client already signs in with this issuer and audience",
                    )
                    .with_code("PLAT-IDP-002")
                } else {
                    db_error("client identity", &e)
                }
            })?;
        Ok(row(&saved))
    }

    /// Removes a client's identity provider; its people's tokens stop working. True when there
    /// was one.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn delete_client_identity(&mut self, workspace: &str) -> Result<bool, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("DELETE FROM {s}.client_identity WHERE workspace = $1"),
                &[&workspace],
            )
            .map(|n| n > 0)
            .map_err(|e| db_error("client identity", &e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_document_is_checked() {
        let ok = ClientIdentity::parse(
            "acme",
            &json!({"issuer": "https://login.acme.example/", "audience": "zorvek",
                    "role_map": [{"value": "zorvek-ops", "role": "operator"}]}),
        )
        .unwrap();
        assert_eq!(ok.name_claim, "email");
        assert_eq!(ok.roles_claim, "roles");
        assert_eq!(ok.role_map, vec![("zorvek-ops".into(), "operator".into())]);
        for bad in [
            json!({"audience": "zorvek"}),
            json!({"issuer": "http://login.acme.example", "audience": "zorvek"}),
            json!({"issuer": "https://login.acme.example"}),
            json!({"issuer": "https://x", "audience": "a", "role_map": [{"value": "g", "role": "admin"}]}),
            json!({"issuer": "https://x", "audience": "a", "name_claim": "a b"}),
        ] {
            assert!(ClientIdentity::parse("acme", &bad).is_err(), "{bad}");
        }
        assert!(
            ClientIdentity::parse(
                "acme",
                &json!({"issuer": "http://127.0.0.1:9", "audience": "a"})
            )
            .is_ok(),
            "a provider on this machine (tests)"
        );
    }
}
