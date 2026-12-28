//! `PostgreSQL` source and sink (E5-1) with TLS (E8-1).
//!
//! * Connections to anything other than the local machine require TLS, with
//!   the server certificate and host name verified against the system roots
//!   or `tls_ca_file`. Plaintext to a remote host needs
//!   `CDP_ALLOW_INSECURE_TLS=1` and is for development only. Local
//!   connections use TLS when offered and verify it only with `tls_ca_file`.
//! * The sink writes binary `COPY`. With `keys` it copies into a staging
//!   table and merges with one `INSERT ... ON CONFLICT`; when a key repeats
//!   in the input, the last row wins. All writes commit in one transaction.
//! * The source reads through a server-side cursor in `batch_size` chunks,
//!   optionally incrementally (`incremental.column` > `incremental.after`)
//!   and in parallel partitions over an integer column, all partitions
//!   reading one exported snapshot.
pub mod cdc;
pub mod codec;
pub mod reconcile;
pub mod sink;
pub mod source;

use platform_core::Diagnostic;
use postgres::Client;
use serde_json::Value;

pub use sink::{PostgresSink, SinkReport};
pub use source::PostgresReader;

fn connector_error(code: &str, message: impl Into<String>, remediation: &str) -> Diagnostic {
    Diagnostic {
        kind: platform_core::DiagnosticKind::Connector,
        severity: platform_core::DiagnosticSeverity::Error,
        code: code.into(),
        message: message.into(),
        path: None,
        remediation: Some(remediation.into()),
    }
}

/// A database error without parameters or row values.
pub(crate) fn db_error(code: &str, error: &postgres::Error, remediation: &str) -> Diagnostic {
    let message = error.as_db_error().map_or_else(
        || {
            // Connection errors carry the useful detail (refused, TLS, auth) in their source.
            let mut text = error.to_string();
            let mut cause = std::error::Error::source(error);
            while let Some(inner) = cause {
                text.push_str(": ");
                text.push_str(&inner.to_string());
                cause = inner.source();
            }
            text
        },
        |db| format!("{}: {}", db.code().code(), db.message()),
    );
    connector_error(code, message, remediation)
}

fn is_local(host: &postgres::config::Host) -> bool {
    match host {
        postgres::config::Host::Tcp(name) => {
            matches!(name.as_str(), "localhost" | "127.0.0.1" | "::1" | "[::1]")
        }
        #[cfg(unix)]
        postgres::config::Host::Unix(_) => true,
    }
}

/// How a connection was secured, for run evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TlsUse {
    /// TLS with certificate and host-name verification is required.
    Verified,
    /// Local host: TLS when the server offers it (verified only with
    /// `tls_ca_file`), plaintext otherwise.
    LocalPreferred,
    /// Remote plaintext allowed by `CDP_ALLOW_INSECURE_TLS=1`.
    InsecureOverride,
}

/// Opens a connection under the TLS policy.
///
/// # Errors
/// `PLAT-TLS-001` for remote plaintext, `PLAT-TLS-002` for an unreadable CA
/// file, `PLAT-PG-001` when the server cannot be reached or rejects TLS.
pub fn connect(url: &str, config: &Value) -> Result<(Client, TlsUse), Diagnostic> {
    let (pg_config, connector, tls_use) = tls_setup(url, config)?;
    let client = pg_config.connect(connector).map_err(|e| {
        db_error(
            "PLAT-PG-001",
            &e,
            "verify the host is reachable, the credentials, and that its certificate is trusted",
        )
        .with_path("config.url")
    })?;
    Ok((client, tls_use))
}

/// Asks the server to cancel what a connection is running (E37-7), over a new connection made
/// under the same TLS policy. Best effort: a query that already finished is not affected.
pub(crate) fn cancel(token: &postgres::CancelToken, url: &str, config: &Value) {
    if let Ok((_, connector, _)) = tls_setup(url, config) {
        let _ = token.cancel_query(connector);
    }
}

/// The parsed URL and the TLS connector of the policy below.
fn tls_setup(
    url: &str,
    config: &Value,
) -> Result<
    (
        postgres::Config,
        postgres_native_tls::MakeTlsConnector,
        TlsUse,
    ),
    Diagnostic,
> {
    // libpq's verify modes are what `require` means here: always verified.
    let normalized = url
        .replace("sslmode=verify-full", "sslmode=require")
        .replace("sslmode=verify-ca", "sslmode=require");
    let mut pg_config: postgres::Config = normalized.parse().map_err(|e: postgres::Error| {
        connector_error(
            "PLAT-PG-001",
            format!("invalid connection URL: {e}"),
            "check the url secret",
        )
        .with_path("config.url")
    })?;
    let local = !pg_config.get_hosts().is_empty() && pg_config.get_hosts().iter().all(is_local);
    let insecure = std::env::var("CDP_ALLOW_INSECURE_TLS").as_deref() == Ok("1");
    let tls_use = match (local, pg_config.get_ssl_mode()) {
        (true, _) => TlsUse::LocalPreferred,
        (false, postgres::config::SslMode::Disable) if insecure => TlsUse::InsecureOverride,
        (false, postgres::config::SslMode::Disable) => {
            return Err(connector_error(
                "PLAT-TLS-001",
                "sslmode=disable is not allowed for a remote PostgreSQL host",
                "remove sslmode=disable (TLS is verified by default), or set CDP_ALLOW_INSECURE_TLS=1 for development only",
            ));
        }
        (false, _) => {
            pg_config.ssl_mode(postgres::config::SslMode::Require);
            TlsUse::Verified
        }
    };
    let mut builder = native_tls::TlsConnector::builder();
    // A deployment's own CA (CDP_PG_CA_FILE) covers connections whose
    // configuration names none, such as the control and state databases.
    let env_ca = std::env::var("CDP_PG_CA_FILE")
        .ok()
        .filter(|path| !path.is_empty());
    let ca_file = config
        .get("tls_ca_file")
        .and_then(Value::as_str)
        .or(env_ca.as_deref());
    if tls_use == TlsUse::LocalPreferred && ca_file.is_none() {
        // Plaintext is allowed to this machine anyway; encrypting without
        // verifying (local servers often use self-signed certificates) is no worse.
        builder.danger_accept_invalid_certs(true);
    }
    if let Some(path) = ca_file {
        let pem = std::fs::read(path).map_err(|e| {
            connector_error(
                "PLAT-TLS-002",
                format!("cannot read tls_ca_file: {e}"),
                "point tls_ca_file at a PEM file",
            )
        })?;
        let certificate = native_tls::Certificate::from_pem(&pem).map_err(|e| {
            connector_error(
                "PLAT-TLS-002",
                format!("tls_ca_file is not a PEM certificate: {e}"),
                "point tls_ca_file at a PEM file",
            )
        })?;
        builder.add_root_certificate(certificate);
    }
    let connector = builder.build().map_err(|e| {
        connector_error(
            "PLAT-TLS-002",
            format!("cannot initialise TLS: {e}"),
            "check the TLS configuration",
        )
    })?;
    Ok((
        pg_config,
        postgres_native_tls::MakeTlsConnector::new(connector),
        tls_use,
    ))
}

/// A table resolved through `regclass`, with its SQL-quoted name.
pub(crate) struct Table {
    pub quoted: String,
    pub columns: Vec<(String, String, Option<char>, i32)>,
}

/// Resolves a table name (optionally schema-qualified, folded like SQL) and
/// reads its columns; the raw name is only ever sent as a parameter.
pub(crate) fn table(client: &mut Client, name: &str) -> Result<Table, Diagnostic> {
    let missing = |detail: String| {
        connector_error(
            "PLAT-PG-003",
            detail,
            "create the table first, or fix config.table",
        )
        .with_path("config.table")
    };
    let row = client
        .query_opt(
            "SELECT quote_ident(n.nspname) || '.' || quote_ident(c.relname)
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE c.oid = to_regclass($1)",
            &[&name],
        )
        .map_err(|e| db_error("PLAT-PG-003", &e, "check config.table"))?
        .ok_or_else(|| missing(format!("table {name} does not exist")))?;
    let quoted: String = row.get(0);
    let columns = client
        .query(
            "SELECT a.attname::text, t.typname::text, t.typtype::text, a.atttypmod
             FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
             WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped
             ORDER BY a.attnum",
            &[&name],
        )
        .map_err(|e| db_error("PLAT-PG-003", &e, "check config.table"))?
        .into_iter()
        .map(|r| {
            let typtype: String = r.get(2);
            (r.get(0), r.get(1), typtype.chars().next(), r.get(3))
        })
        .collect();
    Ok(Table { quoted, columns })
}

/// Double-quotes an identifier.
#[must_use]
pub fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

/// A table collecting rows rejected by quality rules. Created when missing
/// as `(quarantined_at, run_id, pipeline, reasons text[], record jsonb)`.
pub struct QuarantineTable {
    client: Client,
    quoted: String,
}

impl QuarantineTable {
    /// Opens (and creates) the table; `name` is `table` or `schema.table` of
    /// letters, digits and underscores.
    ///
    /// # Errors
    /// Returns a diagnostic for an invalid name or a database error.
    pub fn open(url: &str, config: &Value, name: &str) -> Result<Self, Diagnostic> {
        let parts: Vec<&str> = name.split('.').collect();
        if parts.len() > 2
            || parts
                .iter()
                .any(|p| p.is_empty() || !p.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
        {
            return Err(Diagnostic::invalid(
                "quality.quarantine.table",
                "use table or schema.table with letters, digits and underscores",
            ));
        }
        let quoted = parts
            .iter()
            .map(|p| quote(&p.to_ascii_lowercase()))
            .collect::<Vec<_>>()
            .join(".");
        let (mut client, _) = connect(url, config)?;
        client
            .batch_execute(&format!(
                "CREATE TABLE IF NOT EXISTS {quoted} (
                    quarantined_at timestamptz NOT NULL DEFAULT now(), run_id text NOT NULL,
                    pipeline text NOT NULL, reasons text[] NOT NULL, record jsonb NOT NULL)"
            ))
            .map_err(|e| {
                db_error(
                    "PLAT-QUAL-003",
                    &e,
                    "check permissions to create the quarantine table",
                )
            })?;
        Ok(Self { client, quoted })
    }

    /// Appends rows: `(reasons, record as JSON text)`.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn write(
        &mut self,
        run_id: &str,
        pipeline: &str,
        rows: &[(Vec<String>, String)],
    ) -> Result<(), Diagnostic> {
        if rows.is_empty() {
            return Ok(());
        }
        let reasons: Vec<String> = rows.iter().map(|(r, _)| r.join(",")).collect();
        let records: Vec<String> = rows.iter().map(|(_, j)| j.clone()).collect();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {} (run_id, pipeline, reasons, record)
                     SELECT $1, $2, string_to_array(r, ','), j::jsonb FROM unnest($3::text[], $4::text[]) AS u(r, j)",
                    self.quoted
                ),
                &[&run_id, &pipeline, &reasons, &records],
            )
            .map_err(|e| db_error("PLAT-QUAL-003", &e, "check the quarantine table"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_plaintext_is_refused_before_connecting() {
        let error = connect(
            "postgres://u:p@db.example.com/x?sslmode=disable",
            &Value::Null,
        )
        .err()
        .unwrap();
        assert_eq!(error.code, "PLAT-TLS-001");
        assert!(!error.message.contains("u:p"));
        let error = connect(
            "postgres://u@localhost/x",
            &serde_json::json!({"tls_ca_file": "/nonexistent.pem"}),
        )
        .err()
        .unwrap();
        assert_eq!(error.code, "PLAT-TLS-002");
        assert_eq!(quote("we\"ird"), "\"we\"\"ird\"");
        let refused = connect("postgres://u@localhost:1/x", &Value::Null)
            .err()
            .unwrap();
        assert!(
            refused.message.contains("error connecting to server: "),
            "{}",
            refused.message
        );
    }
}
