//! The Qdrant writer (E29-9), over Qdrant's REST API.
//!
//! Qdrant point ids must be integers or UUIDs, so each customer id becomes a UUID derived from
//! its SHA-256 (the same id always gives the same point) and the real id and the text hash are
//! kept in the payload as `cdp_id` and `cdp_hash`, beside the stored fields. The API key is a
//! `secret://` reference sent in the `api-key` header; the address must be https unless it is
//! this machine.
use crate::target::{Distance, Hit, Page, Point, Target, TargetError};
use crate::{ConfigError, resolve_secret_in};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::Duration;

/// The settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QdrantConfig {
    /// For example `https://xyz.cloud.qdrant.io:6333` or `http://127.0.0.1:6333`.
    pub url: String,
    /// A `secret://` reference to the API key; leave out for a server that needs none.
    pub api_key: Option<String>,
    pub collection: String,
    #[serde(default)]
    pub distance: Distance,
}

impl QdrantConfig {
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
        if let Some(k) = &self.api_key
            && !k.starts_with("secret://")
        {
            return Err(ConfigError(
                "target.api_key: must be a secret:// reference, never the key itself".to_owned(),
            ));
        }
        let c = &self.collection;
        if c.is_empty()
            || c.len() > 64
            || !c
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(ConfigError(
                "target.collection: letters, digits, '_' or '-', up to 64".to_owned(),
            ));
        }
        Ok(())
    }

    fn qdrant_distance(&self) -> &'static str {
        match self.distance {
            Distance::Cosine => "Cosine",
            Distance::L2 => "Euclid",
            Distance::InnerProduct => "Dot",
        }
    }
}

/// A connected collection.
pub struct Qdrant {
    base: String,
    collection: String,
    distance: Distance,
    wire_distance: &'static str,
    key: Option<String>,
    agent: ureq::Agent,
}

/// A stable UUID (version 5 layout) for a customer id.
#[must_use]
pub fn point_id(id: &str) -> String {
    let digest = Sha256::digest(id.as_bytes());
    let mut b = [0u8; 16];
    b.copy_from_slice(&digest[..16]);
    b[6] = (b[6] & 0x0f) | 0x50;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h: Vec<String> = b.iter().map(|x| format!("{x:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        h[0..4].concat(),
        h[4..6].concat(),
        h[6..8].concat(),
        h[8..10].concat(),
        h[10..16].concat()
    )
}

impl Qdrant {
    /// Prepares the client; nothing is sent until the first call.
    ///
    /// # Errors
    /// When the settings are wrong or the key's secret has no value.
    pub fn connect(c: &QdrantConfig, secrets_dir: Option<&str>) -> Result<Self, TargetError> {
        c.check().map_err(|e| TargetError(e.0))?;
        let key = c
            .api_key
            .as_deref()
            .map(|r| resolve_secret_in(r, secrets_dir))
            .transpose()
            .map_err(|e| TargetError(e.0))?;
        Ok(Self {
            base: c.url.trim_end_matches('/').to_owned(),
            collection: c.collection.clone(),
            distance: c.distance,
            wire_distance: c.qdrant_distance(),
            key,
            agent: ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(60))
                .redirects(0)
                .build(),
        })
    }

    /// Sends a request and returns the status and parsed body (`Null` when there is none).
    fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Value), TargetError> {
        let url = format!("{}/collections/{}{path}", self.base, self.collection);
        let mut req = self
            .agent
            .request(method, &url)
            .set("Content-Type", "application/json");
        if let Some(k) = &self.key {
            req = req.set("api-key", k);
        }
        let sent = match body {
            Some(b) => req.send_string(&b.to_string()),
            None => req.call(),
        };
        let (code, text) = match sent {
            Ok(r) => (r.status(), r.into_string().unwrap_or_default()),
            Err(ureq::Error::Status(code, r)) => (code, r.into_string().unwrap_or_default()),
            Err(ureq::Error::Transport(t)) => {
                return Err(TargetError(format!(
                    "qdrant: cannot reach the server: {:?}",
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
        let detail = body["status"]["error"].as_str().unwrap_or("");
        let detail: String = detail.chars().take(200).collect();
        Err(TargetError(format!("qdrant {what}: HTTP {code} {detail}")))
    }
}

impl Target for Qdrant {
    fn name(&self) -> &'static str {
        "qdrant"
    }

    fn ensure(&mut self, dimensions: usize) -> Result<(), TargetError> {
        let (code, body) = self.call("GET", "", None)?;
        if code == 404 {
            let make = json!({"vectors": {"size": dimensions, "distance": self.wire_distance}});
            let (code, body) = self.call("PUT", "", Some(&make))?;
            return Self::expect_ok("create collection", code, &body);
        }
        Self::expect_ok("read collection", code, &body)?;
        let params = &body["result"]["config"]["params"]["vectors"];
        match params["size"].as_u64() {
            Some(n) if usize::try_from(n).ok() == Some(dimensions) => Ok(()),
            Some(n) => Err(TargetError(format!(
                "qdrant: the collection holds vectors of {n} values, the embedding gives {dimensions}"
            ))),
            None => Err(TargetError(
                "qdrant: the collection has named or multiple vectors; this writer needs one unnamed vector"
                    .to_owned(),
            )),
        }
    }

    fn upsert(&mut self, points: &[Point]) -> Result<(), TargetError> {
        for chunk in points.chunks(256) {
            let items: Vec<Value> = chunk
                .iter()
                .map(|p| {
                    let mut payload = p.metadata.clone();
                    payload.insert("cdp_id".to_owned(), json!(p.id));
                    payload.insert("cdp_hash".to_owned(), json!(p.hash));
                    json!({"id": point_id(&p.id), "vector": p.vector, "payload": payload})
                })
                .collect();
            let (code, body) =
                self.call("PUT", "/points?wait=true", Some(&json!({"points": items})))?;
            Self::expect_ok("write", code, &body)?;
        }
        Ok(())
    }

    fn delete(&mut self, ids: &[String]) -> Result<(), TargetError> {
        for chunk in ids.chunks(256) {
            let uuids: Vec<String> = chunk.iter().map(|i| point_id(i)).collect();
            let (code, body) = self.call(
                "POST",
                "/points/delete?wait=true",
                Some(&json!({"points": uuids})),
            )?;
            Self::expect_ok("delete", code, &body)?;
        }
        Ok(())
    }

    fn entries(&mut self, cursor: Option<&str>, limit: usize) -> Result<Page, TargetError> {
        let req = json!({
            "limit": limit,
            "offset": cursor,
            "with_payload": ["cdp_id", "cdp_hash"],
            "with_vector": false,
        });
        let (code, body) = self.call("POST", "/points/scroll", Some(&req))?;
        Self::expect_ok("list", code, &body)?;
        let entries = body["result"]["points"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|p| {
                Some((
                    p["payload"]["cdp_id"].as_str()?.to_owned(),
                    p["payload"]["cdp_hash"].as_str().unwrap_or("").to_owned(),
                ))
            })
            .collect();
        let next = match &body["result"]["next_page_offset"] {
            Value::String(s) => Some(s.clone()),
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        };
        Ok(Page { entries, next })
    }

    fn nearest(&mut self, vector: &[f32], k: usize) -> Result<Vec<Hit>, TargetError> {
        let req =
            json!({"vector": vector, "limit": k, "with_payload": ["cdp_id"], "with_vector": false});
        let (code, body) = self.call("POST", "/points/search", Some(&req))?;
        Self::expect_ok("search", code, &body)?;
        Ok(body["result"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|h| {
                let score = h["score"].as_f64()?;
                // Qdrant scores similarity for Cosine and Dot (higher is nearer) and distance
                // for Euclid; this writer reports a distance where smaller is nearer.
                let distance = match self.distance {
                    Distance::Cosine => 1.0 - score,
                    Distance::InnerProduct => -score,
                    Distance::L2 => score,
                };
                Some(Hit {
                    id: h["payload"]["cdp_id"].as_str()?.to_owned(),
                    distance,
                })
            })
            .collect())
    }
}
