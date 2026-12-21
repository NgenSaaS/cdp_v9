//! The pgvector writer (E29-8): vectors in a `PostgreSQL` table with the `vector` extension.
//!
//! The table is `id text primary key, embedding vector(N), metadata jsonb, text_hash text,
//! updated_at`, made on first use (the extension must be installable by the connecting role, or
//! already there). Names are checked and quoted; values only ever travel as parameters. TLS is
//! verified for any host but this machine; there is no way to switch verification off.
use crate::target::{Hit, Page, Point, Target, TargetError};
use crate::{ConfigError, resolve_secret_in};
use postgres::Client;
use serde::Deserialize;

/// The settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgvectorConfig {
    /// A `secret://` reference to the connection URL (it holds the password).
    pub url: String,
    #[serde(default = "public")]
    pub schema: String,
    pub table: String,
    #[serde(default)]
    pub distance: Distance,
    /// Make an approximate-nearest-neighbour index (HNSW) on first use.
    #[serde(default = "yes")]
    pub index: bool,
    /// A PEM file of the CA that signed the server's certificate, for a private CA.
    pub tls_ca_file: Option<String>,
}

pub use crate::target::Distance;

impl Distance {
    fn op(self) -> &'static str {
        match self {
            Self::Cosine => "<=>",
            Self::L2 => "<->",
            Self::InnerProduct => "<#>",
        }
    }
    fn ops_class(self) -> &'static str {
        match self {
            Self::Cosine => "vector_cosine_ops",
            Self::L2 => "vector_l2_ops",
            Self::InnerProduct => "vector_ip_ops",
        }
    }
}

fn public() -> String {
    "public".to_owned()
}
fn yes() -> bool {
    true
}

fn plain(n: &str) -> bool {
    !n.is_empty()
        && n.len() <= 48
        && n.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !n.as_bytes()[0].is_ascii_digit()
}

impl PgvectorConfig {
    /// Checks the settings.
    ///
    /// # Errors
    /// With the setting at fault.
    pub fn check(&self) -> Result<(), ConfigError> {
        if !self.url.starts_with("secret://") {
            return Err(ConfigError(
                "target.url: must be a secret:// reference, never the URL itself".to_owned(),
            ));
        }
        for (what, n) in [("schema", &self.schema), ("table", &self.table)] {
            if !plain(n) {
                return Err(ConfigError(format!(
                    "target.{what}: lower-case letters, digits and '_', starting with a letter"
                )));
            }
        }
        Ok(())
    }
}

/// A connected collection.
pub struct Pgvector {
    client: Client,
    quoted: String,
    index_name: String,
    distance: Distance,
    index: bool,
}

fn fail(what: &str, e: &postgres::Error) -> TargetError {
    // The database's own message can name columns and values; it never holds the password.
    let detail = e
        .as_db_error()
        .map_or_else(|| e.to_string(), |d| d.message().to_owned());
    TargetError(format!("pgvector {what}: {detail}"))
}

fn is_local(host: &postgres::config::Host) -> bool {
    match host {
        postgres::config::Host::Tcp(h) => h == "localhost" || h == "127.0.0.1" || h == "::1",
        #[cfg(unix)]
        postgres::config::Host::Unix(_) => true,
    }
}

impl Pgvector {
    /// Connects.
    ///
    /// # Errors
    /// When the URL's secret has no value, the URL is not valid, TLS cannot be set up or the
    /// server cannot be reached.
    pub fn connect(c: &PgvectorConfig, secrets_dir: Option<&str>) -> Result<Self, TargetError> {
        c.check().map_err(|e| TargetError(e.0))?;
        let url = resolve_secret_in(&c.url, secrets_dir).map_err(|e| TargetError(e.0))?;
        let mut cfg: postgres::Config = url
            .parse()
            .map_err(|_| TargetError("target.url: not a PostgreSQL connection URL".to_owned()))?;
        let local = !cfg.get_hosts().is_empty() && cfg.get_hosts().iter().all(is_local);
        if !local {
            if cfg.get_ssl_mode() == postgres::config::SslMode::Disable {
                return Err(TargetError(
                    "target.url: sslmode=disable is not allowed for a remote host".to_owned(),
                ));
            }
            cfg.ssl_mode(postgres::config::SslMode::Require);
        }
        let mut tls = native_tls::TlsConnector::builder();
        if let Some(path) = &c.tls_ca_file {
            let pem = std::fs::read(path)
                .map_err(|e| TargetError(format!("target.tls_ca_file: cannot read: {e}")))?;
            let cert = native_tls::Certificate::from_pem(&pem).map_err(|e| {
                TargetError(format!("target.tls_ca_file: not a PEM certificate: {e}"))
            })?;
            tls.add_root_certificate(cert);
        } else if local {
            // Plaintext is allowed to this machine anyway; encrypting without verifying is no worse.
            tls.danger_accept_invalid_certs(true);
        }
        let connector = tls
            .build()
            .map_err(|e| TargetError(format!("cannot set up TLS: {e}")))?;
        let client = cfg
            .connect(postgres_native_tls::MakeTlsConnector::new(connector))
            .map_err(|e| fail("connect", &e))?;
        Ok(Self {
            client,
            quoted: format!("\"{}\".\"{}\"", c.schema, c.table),
            index_name: format!("{}_embedding_idx", c.table),
            distance: c.distance,
            index: c.index,
        })
    }
}

fn literal(v: &[f32]) -> String {
    use std::fmt::Write;
    let mut s = String::from("[");
    for (i, x) in v.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        let _ = write!(s, "{x}");
    }
    s.push(']');
    s
}

impl Target for Pgvector {
    fn name(&self) -> &'static str {
        "pgvector"
    }

    fn ensure(&mut self, dimensions: usize) -> Result<(), TargetError> {
        self.client
            .batch_execute("CREATE EXTENSION IF NOT EXISTS vector")
            .map_err(|e| {
                fail(
                    "create extension vector (install pgvector or let this role create it)",
                    &e,
                )
            })?;
        let q = &self.quoted;
        self.client
            .batch_execute(&format!(
                "CREATE TABLE IF NOT EXISTS {q} (
                   id text PRIMARY KEY,
                   embedding vector({dimensions}) NOT NULL,
                   metadata jsonb NOT NULL DEFAULT '{{}}',
                   text_hash text NOT NULL DEFAULT '',
                   updated_at timestamptz NOT NULL DEFAULT now())"
            ))
            .map_err(|e| fail("create table", &e))?;
        // A table made earlier for another size must not be written to.
        let have: Option<i32> = self
            .client
            .query_opt(
                "SELECT a.atttypmod FROM pg_attribute a
                 WHERE a.attrelid = $1::text::regclass AND a.attname = 'embedding' AND NOT a.attisdropped",
                &[&self.quoted],
            )
            .map_err(|e| fail("read the table", &e))?
            .map(|r| r.get(0));
        match have {
            Some(m) if usize::try_from(m).ok() == Some(dimensions) => {}
            Some(m) => {
                return Err(TargetError(format!(
                    "pgvector: the table holds vectors of {m} values, the embedding gives {dimensions}"
                )));
            }
            None => {
                return Err(TargetError(
                    "pgvector: the table has no embedding column".to_owned(),
                ));
            }
        }
        if self.index {
            let (name, class) = (&self.index_name, self.distance.ops_class());
            self.client
                .batch_execute(&format!(
                    "CREATE INDEX IF NOT EXISTS \"{name}\" ON {q} USING hnsw (embedding {class})"
                ))
                .map_err(|e| fail("create index", &e))?;
        }
        Ok(())
    }

    fn upsert(&mut self, points: &[Point]) -> Result<(), TargetError> {
        let q = &self.quoted;
        let sql = format!(
            "INSERT INTO {q} (id, embedding, metadata, text_hash, updated_at)
             VALUES ($1, $2::text::vector, $3::text::jsonb, $4, now())
             ON CONFLICT (id) DO UPDATE SET embedding = EXCLUDED.embedding,
               metadata = EXCLUDED.metadata, text_hash = EXCLUDED.text_hash, updated_at = now()"
        );
        let mut tx = self.client.transaction().map_err(|e| fail("begin", &e))?;
        let stmt = tx.prepare(&sql).map_err(|e| fail("prepare", &e))?;
        for p in points {
            let meta = serde_json::Value::Object(p.metadata.clone()).to_string();
            tx.execute(&stmt, &[&p.id, &literal(&p.vector), &meta, &p.hash])
                .map_err(|e| fail("write", &e))?;
        }
        tx.commit().map_err(|e| fail("commit", &e))
    }

    fn delete(&mut self, ids: &[String]) -> Result<(), TargetError> {
        if ids.is_empty() {
            return Ok(());
        }
        let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
        self.client
            .execute(
                &format!("DELETE FROM {} WHERE id = ANY($1)", self.quoted),
                &[&ids],
            )
            .map(|_| ())
            .map_err(|e| fail("delete", &e))
    }

    fn entries(&mut self, cursor: Option<&str>, limit: usize) -> Result<Page, TargetError> {
        let after = cursor;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT id, text_hash FROM {} WHERE ($1::text IS NULL OR id > $1) ORDER BY id LIMIT $2",
                    self.quoted
                ),
                &[&after, &limit],
            )
            .map_err(|e| fail("list", &e))?;
        let entries: Vec<(String, String)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
        // The cursor is the last id; a short page is the end.
        let full = i64::try_from(entries.len()).ok() == Some(limit);
        let next = entries.last().filter(|_| full).map(|e| e.0.clone());
        Ok(Page { entries, next })
    }

    fn nearest(&mut self, vector: &[f32], k: usize) -> Result<Vec<Hit>, TargetError> {
        let k = i64::try_from(k).unwrap_or(i64::MAX);
        let op = self.distance.op();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT id, (embedding {op} $1::text::vector)::float8 AS d FROM {} ORDER BY d, id LIMIT $2",
                    self.quoted
                ),
                &[&literal(vector), &k],
            )
            .map_err(|e| fail("search", &e))?;
        Ok(rows
            .iter()
            .map(|r| Hit {
                id: r.get(0),
                distance: r.get(1),
            })
            .collect())
    }
}
