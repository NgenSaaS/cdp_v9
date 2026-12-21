//! The Milvus writer (E29-11), over Milvus's REST API (v2, Milvus 2.4 and later, and Zilliz
//! Cloud, which speaks the same API).
//!
//! One collection holds the customers: a text primary key `id` (the customer id itself), a vector
//! field, and dynamic fields for the text hash (`cdp_hash`) and the stored fields (`metadata`).
//! The collection is made with strong consistency so a read sees what was just written. The API
//! key (or `user:password` token) is a `secret://` reference sent as a bearer token; the address
//! must be https unless it is this machine.
use crate::target::{Distance, Hit, Page, Point, Target, TargetError};
use crate::{ConfigError, resolve_secret_in};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

/// The longest customer id the collection accepts.
const MAX_ID_LEN: usize = 1024;

/// The settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MilvusConfig {
    /// For example `https://in03-xxxx.api.gcp-us-west1.zillizcloud.com` or `http://127.0.0.1:19530`.
    pub url: String,
    /// A `secret://` reference to the API key or `user:password` token; leave out if none.
    pub token: Option<String>,
    pub collection: String,
    /// The Milvus database; the server's default when left out.
    pub database: Option<String>,
    #[serde(default)]
    pub distance: Distance,
}

impl MilvusConfig {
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
        let ok_name = |s: &str| {
            !s.is_empty()
                && s.len() <= 255
                && !s.as_bytes()[0].is_ascii_digit()
                && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        };
        if !ok_name(&self.collection) {
            return Err(ConfigError(
                "target.collection: letters, digits or '_', not starting with a digit, up to 255"
                    .to_owned(),
            ));
        }
        if let Some(d) = &self.database
            && !ok_name(d)
        {
            return Err(ConfigError(
                "target.database: letters, digits or '_', not starting with a digit, up to 255"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    fn metric(&self) -> &'static str {
        match self.distance {
            Distance::Cosine => "COSINE",
            Distance::L2 => "L2",
            Distance::InnerProduct => "IP",
        }
    }
}

/// A connected collection.
pub struct Milvus {
    base: String,
    collection: String,
    database: Option<String>,
    distance: Distance,
    metric: &'static str,
    token: Option<String>,
    agent: ureq::Agent,
}

/// A Milvus string literal for a filter expression.
fn literal(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_default()
}

impl Milvus {
    /// Prepares the client; nothing is sent until the first call.
    ///
    /// # Errors
    /// When the settings are wrong or the token's secret has no value.
    pub fn connect(c: &MilvusConfig, secrets_dir: Option<&str>) -> Result<Self, TargetError> {
        c.check().map_err(|e| TargetError(e.0))?;
        let token = c
            .token
            .as_deref()
            .map(|r| resolve_secret_in(r, secrets_dir))
            .transpose()
            .map_err(|e| TargetError(e.0))?;
        Ok(Self {
            base: c.url.trim_end_matches('/').to_owned(),
            collection: c.collection.clone(),
            database: c.database.clone(),
            distance: c.distance,
            metric: c.metric(),
            token,
            agent: ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(60))
                .redirects(0)
                .build(),
        })
    }

    /// Sends a request. Milvus answers HTTP 200 with a `code` in the body; zero is success.
    /// Returns the code and the body.
    fn call(&self, path: &str, mut body: Value) -> Result<(i64, Value), TargetError> {
        body["collectionName"] = json!(self.collection);
        if let Some(d) = &self.database {
            body["dbName"] = json!(d);
        }
        let url = format!("{}/v2/vectordb/{path}", self.base);
        let mut req = self
            .agent
            .post(&url)
            .set("Content-Type", "application/json");
        if let Some(t) = &self.token {
            req = req.set("Authorization", &format!("Bearer {t}"));
        }
        let (http, text) = match req.send_string(&body.to_string()) {
            Ok(r) => (r.status(), r.into_string().unwrap_or_default()),
            Err(ureq::Error::Status(code, r)) => (code, r.into_string().unwrap_or_default()),
            Err(ureq::Error::Transport(t)) => {
                return Err(TargetError(format!(
                    "milvus: cannot reach the server: {:?}",
                    t.kind()
                )));
            }
        };
        let parsed: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if http == 401 || http == 403 {
            return Err(TargetError(format!("milvus {path}: HTTP {http}")));
        }
        let code = parsed["code"]
            .as_i64()
            .unwrap_or(if http == 200 { 0 } else { i64::from(http) });
        Ok((code, parsed))
    }

    fn expect_ok(what: &str, code: i64, body: &Value) -> Result<(), TargetError> {
        if code == 0 {
            return Ok(());
        }
        let detail: String = body["message"]
            .as_str()
            .unwrap_or("")
            .chars()
            .take(200)
            .collect();
        Err(TargetError(format!("milvus {what}: code {code} {detail}")))
    }
}

impl Target for Milvus {
    fn name(&self) -> &'static str {
        "milvus"
    }

    fn ensure(&mut self, dimensions: usize) -> Result<(), TargetError> {
        let (code, body) = self.call("collections/describe", json!({}))?;
        let missing = code == 100
            || (code != 0
                && body["message"]
                    .as_str()
                    .is_some_and(|m| m.contains("not found")));
        if missing {
            let make = json!({
                "dimension": dimensions,
                "metricType": self.metric,
                "primaryFieldName": "id",
                "idType": "VarChar",
                "vectorFieldName": "vector",
                "autoID": false,
                "params": {"max_length": MAX_ID_LEN.to_string(), "consistencyLevel": "Strong"},
            });
            let (code, body) = self.call("collections/create", make)?;
            return Self::expect_ok("create collection", code, &body);
        }
        Self::expect_ok("read collection", code, &body)?;
        let fields = body["data"]["fields"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let dim = fields
            .iter()
            .filter(|f| f["type"].as_str().is_some_and(|t| t.ends_with("Vector")))
            .find_map(|f| {
                f["params"]
                    .as_array()?
                    .iter()
                    .find(|p| p["key"] == "dim")
                    .and_then(|p| p["value"].as_str()?.parse::<usize>().ok())
            });
        match dim {
            Some(n) if n == dimensions => Ok(()),
            Some(n) => Err(TargetError(format!(
                "milvus: the collection holds vectors of {n} values, the embedding gives {dimensions}"
            ))),
            None => Err(TargetError(
                "milvus: the collection has no dense vector field this writer can use".to_owned(),
            )),
        }
    }

    fn upsert(&mut self, points: &[Point]) -> Result<(), TargetError> {
        for chunk in points.chunks(256) {
            if let Some(p) = chunk.iter().find(|p| p.id.len() > MAX_ID_LEN) {
                return Err(TargetError(format!(
                    "milvus: customer id of {} bytes is over the {MAX_ID_LEN} the collection holds",
                    p.id.len()
                )));
            }
            let rows: Vec<Value> = chunk
                .iter()
                .map(|p| {
                    json!({
                        "id": p.id,
                        "vector": p.vector,
                        "cdp_hash": p.hash,
                        "metadata": p.metadata,
                    })
                })
                .collect();
            let (code, body) = self.call("entities/upsert", json!({"data": rows}))?;
            Self::expect_ok("write", code, &body)?;
        }
        Ok(())
    }

    fn delete(&mut self, ids: &[String]) -> Result<(), TargetError> {
        for chunk in ids.chunks(256) {
            let list: Vec<String> = chunk.iter().map(|i| literal(i)).collect();
            let filter = format!("id in [{}]", list.join(","));
            let (code, body) = self.call("entities/delete", json!({"filter": filter}))?;
            Self::expect_ok("delete", code, &body)?;
        }
        Ok(())
    }

    fn entries(&mut self, cursor: Option<&str>, limit: usize) -> Result<Page, TargetError> {
        // Keyset paging on the primary key, which Milvus returns in order.
        let filter = format!("id > {}", literal(cursor.unwrap_or("")));
        let (code, body) = self.call(
            "entities/query",
            json!({"filter": filter, "outputFields": ["id", "cdp_hash"], "limit": limit}),
        )?;
        Self::expect_ok("list", code, &body)?;
        let rows = body["data"].as_array().cloned().unwrap_or_default();
        let mut entries: Vec<(String, String)> = rows
            .iter()
            .filter_map(|r| {
                Some((
                    r["id"].as_str()?.to_owned(),
                    r["cdp_hash"].as_str().unwrap_or("").to_owned(),
                ))
            })
            .collect();
        entries.sort();
        let next = if rows.len() >= limit {
            entries.last().map(|(id, _)| id.clone())
        } else {
            None
        };
        Ok(Page { entries, next })
    }

    fn nearest(&mut self, vector: &[f32], k: usize) -> Result<Vec<Hit>, TargetError> {
        let req = json!({
            "data": [vector],
            "annsField": "vector",
            "limit": k,
            "outputFields": ["id"],
        });
        let (code, body) = self.call("entities/search", req)?;
        Self::expect_ok("search", code, &body)?;
        Ok(body["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|h| {
                let score = h["distance"].as_f64()?;
                // Milvus returns similarity for COSINE and IP (higher is nearer) and, for L2, the
                // squared distance; this writer reports a distance where smaller is nearer.
                let distance = match self.distance {
                    Distance::Cosine => 1.0 - score,
                    Distance::InnerProduct => -score,
                    Distance::L2 => score.max(0.0).sqrt(),
                };
                Some(Hit {
                    id: h["id"].as_str()?.to_owned(),
                    distance,
                })
            })
            .collect())
    }
}
