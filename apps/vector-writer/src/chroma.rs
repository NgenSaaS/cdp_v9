//! The Chroma writer (E29-14), over Chroma's REST API v2 (Chroma 1.0 and later, and Chroma
//! Cloud).
//!
//! One collection holds the customers. The customer id is the Chroma id. Chroma metadata may only
//! hold plain values, so the text hash is stored as `cdp_hash` and the stored fields as one JSON
//! text in `metadata`. The token is a `secret://` reference sent in the `X-Chroma-Token` header;
//! the address must be https unless it is this machine.
use crate::target::{Distance, Hit, Page, Point, Target, TargetError};
use crate::{ConfigError, resolve_secret_in};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

fn default_tenant() -> String {
    "default_tenant".to_owned()
}

fn default_database() -> String {
    "default_database".to_owned()
}

/// The settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChromaConfig {
    /// For example `https://api.trychroma.com` or `http://127.0.0.1:8000`.
    pub url: String,
    /// A `secret://` reference to the token; leave out for a server that needs none.
    pub token: Option<String>,
    #[serde(default = "default_tenant")]
    pub tenant: String,
    #[serde(default = "default_database")]
    pub database: String,
    pub collection: String,
    #[serde(default)]
    pub distance: Distance,
}

impl ChromaConfig {
    /// Checks the settings.
    ///
    /// # Errors
    /// With the setting at fault.
    pub fn check(&self) -> Result<(), ConfigError> {
        let local =
            self.url.starts_with("http://127.0.0.1") || self.url.starts_with("http://localhost");
        if !(self.url.starts_with("https://") || local) {
            return Err(ConfigError(
                "target.url: must start with https:// (http:// only for the machine itself)"
                    .to_owned(),
            ));
        }
        if let Some(k) = &self.token
            && !k.starts_with("secret://")
        {
            return Err(ConfigError(
                "target.token: must be a secret:// reference, never the token itself".to_owned(),
            ));
        }
        let ok = |s: &str, max: usize| {
            !s.is_empty()
                && s.len() <= max
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.')
        };
        if !ok(&self.tenant, 128) {
            return Err(ConfigError(
                "target.tenant: letters, digits, '_', '-' or '.'".to_owned(),
            ));
        }
        if !ok(&self.database, 128) {
            return Err(ConfigError(
                "target.database: letters, digits, '_', '-' or '.'".to_owned(),
            ));
        }
        if !ok(&self.collection, 512) || self.collection.len() < 3 {
            return Err(ConfigError(
                "target.collection: 3 or more letters, digits, '_', '-' or '.'".to_owned(),
            ));
        }
        Ok(())
    }

    fn space(&self) -> &'static str {
        match self.distance {
            Distance::Cosine => "cosine",
            Distance::L2 => "l2",
            Distance::InnerProduct => "ip",
        }
    }
}

/// A connected collection.
pub struct Chroma {
    base: String,
    collection: String,
    distance: Distance,
    space: &'static str,
    token: Option<String>,
    agent: ureq::Agent,
    /// The collection's id, known once it has been looked up.
    id: Option<String>,
}

impl Chroma {
    /// Prepares the client; nothing is sent until the first call.
    ///
    /// # Errors
    /// When the settings are wrong or the token's secret has no value.
    pub fn connect(c: &ChromaConfig, secrets_dir: Option<&str>) -> Result<Self, TargetError> {
        c.check().map_err(|e| TargetError(e.0))?;
        let token = c
            .token
            .as_deref()
            .map(|r| resolve_secret_in(r, secrets_dir))
            .transpose()
            .map_err(|e| TargetError(e.0))?;
        Ok(Self {
            base: format!(
                "{}/api/v2/tenants/{}/databases/{}",
                c.url.trim_end_matches('/'),
                c.tenant,
                c.database
            ),
            collection: c.collection.clone(),
            distance: c.distance,
            space: c.space(),
            token,
            agent: ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(60))
                .redirects(0)
                .build(),
            id: None,
        })
    }

    fn call(&self, path: &str, body: &Value) -> Result<(u16, Value), TargetError> {
        let url = format!("{}{path}", self.base);
        let mut req = self
            .agent
            .post(&url)
            .set("Content-Type", "application/json");
        if let Some(t) = &self.token {
            req = req.set("X-Chroma-Token", t);
        }
        let (code, text) = match req.send_string(&body.to_string()) {
            Ok(r) => (r.status(), r.into_string().unwrap_or_default()),
            Err(ureq::Error::Status(code, r)) => (code, r.into_string().unwrap_or_default()),
            Err(ureq::Error::Transport(t)) => {
                return Err(TargetError(format!(
                    "chroma: cannot reach the server: {:?}",
                    t.kind()
                )));
            }
        };
        Ok((code, serde_json::from_str(&text).unwrap_or(Value::Null)))
    }

    fn expect_ok(what: &str, code: u16, body: &Value) -> Result<(), TargetError> {
        if (200..300).contains(&code) {
            return Ok(());
        }
        let detail = body["message"]
            .as_str()
            .or_else(|| body["error"].as_str())
            .unwrap_or("");
        let detail: String = detail.chars().take(200).collect();
        Err(TargetError(format!("chroma {what}: HTTP {code} {detail}")))
    }

    /// Finds the collection, making it if it is not there, and returns its record.
    fn open_collection(&mut self) -> Result<Value, TargetError> {
        let body = json!({
            "name": self.collection,
            "get_or_create": true,
            "configuration": {"hnsw": {"space": self.space}},
        });
        let (code, answer) = self.call("/collections", &body)?;
        Self::expect_ok("open collection", code, &answer)?;
        self.id = answer["id"].as_str().map(str::to_owned);
        Ok(answer)
    }

    fn collection_id(&mut self) -> Result<String, TargetError> {
        if self.id.is_none() {
            self.open_collection()?;
        }
        self.id
            .clone()
            .ok_or_else(|| TargetError("chroma: the collection has no id".to_owned()))
    }
}

impl Target for Chroma {
    fn name(&self) -> &'static str {
        "chroma"
    }

    fn ensure(&mut self, dimensions: usize) -> Result<(), TargetError> {
        let c = self.open_collection()?;
        // Chroma fixes the size when the first vector arrives, so an empty collection says null.
        match c["dimension"].as_u64() {
            Some(n) if usize::try_from(n).ok() != Some(dimensions) => Err(TargetError(format!(
                "chroma: the collection holds vectors of {n} values, the embedding gives {dimensions}"
            ))),
            _ => Ok(()),
        }
    }

    fn upsert(&mut self, points: &[Point]) -> Result<(), TargetError> {
        let id = self.collection_id()?;
        for chunk in points.chunks(256) {
            let body = json!({
                "ids": chunk.iter().map(|p| p.id.as_str()).collect::<Vec<_>>(),
                "embeddings": chunk.iter().map(|p| &p.vector).collect::<Vec<_>>(),
                "metadatas": chunk.iter().map(|p| json!({
                    "cdp_hash": p.hash,
                    "metadata": Value::Object(p.metadata.clone()).to_string(),
                })).collect::<Vec<_>>(),
            });
            let (code, answer) = self.call(&format!("/collections/{id}/upsert"), &body)?;
            Self::expect_ok("write", code, &answer)?;
        }
        Ok(())
    }

    fn delete(&mut self, ids: &[String]) -> Result<(), TargetError> {
        let cid = self.collection_id()?;
        for chunk in ids.chunks(256) {
            let (code, answer) = self.call(
                &format!("/collections/{cid}/delete"),
                &json!({"ids": chunk}),
            )?;
            Self::expect_ok("delete", code, &answer)?;
        }
        Ok(())
    }

    fn entries(&mut self, cursor: Option<&str>, limit: usize) -> Result<Page, TargetError> {
        let id = self.collection_id()?;
        let offset: usize = cursor.and_then(|c| c.parse().ok()).unwrap_or(0);
        let body = json!({"limit": limit, "offset": offset, "include": ["metadatas"]});
        let (code, answer) = self.call(&format!("/collections/{id}/get"), &body)?;
        Self::expect_ok("list", code, &answer)?;
        let ids = answer["ids"].as_array().cloned().unwrap_or_default();
        let metas = answer["metadatas"].as_array().cloned().unwrap_or_default();
        let entries: Vec<(String, String)> = ids
            .iter()
            .enumerate()
            .filter_map(|(i, v)| {
                Some((
                    v.as_str()?.to_owned(),
                    metas
                        .get(i)
                        .and_then(|m| m["cdp_hash"].as_str())
                        .unwrap_or("")
                        .to_owned(),
                ))
            })
            .collect();
        let next = (ids.len() >= limit).then(|| (offset + ids.len()).to_string());
        Ok(Page { entries, next })
    }

    fn nearest(&mut self, vector: &[f32], k: usize) -> Result<Vec<Hit>, TargetError> {
        let id = self.collection_id()?;
        let body = json!({"query_embeddings": [vector], "n_results": k, "include": ["distances"]});
        let (code, answer) = self.call(&format!("/collections/{id}/query"), &body)?;
        Self::expect_ok("search", code, &answer)?;
        let ids = answer["ids"][0].as_array().cloned().unwrap_or_default();
        let dists = answer["distances"][0]
            .as_array()
            .cloned()
            .unwrap_or_default();
        Ok(ids
            .iter()
            .zip(&dists)
            .filter_map(|(i, d)| {
                let d = d.as_f64()?;
                // Chroma reports one minus cosine similarity, the squared distance for l2 and one
                // minus the product for ip; this writer reports a distance, smaller nearer.
                let distance = match self.distance {
                    Distance::Cosine => d,
                    Distance::L2 => d.max(0.0).sqrt(),
                    Distance::InnerProduct => d - 1.0,
                };
                Some(Hit {
                    id: i.as_str()?.to_owned(),
                    distance,
                })
            })
            .collect())
    }
}
