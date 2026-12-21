//! The Weaviate writer (E29-10), over Weaviate's REST and GraphQL APIs.
//!
//! One class holds the customers. Objects carry the vector themselves (no vectorizer module), the
//! customer id and text hash as `cdp_id` and `cdp_hash`, and the stored fields as one JSON text
//! property, `metadata`. Weaviate ids are UUIDs, so each customer id becomes the same stable UUID
//! the Qdrant writer uses. The API key is a `secret://` reference sent as a bearer token; the
//! address must be https unless it is this machine.
use crate::qdrant::point_id;
use crate::target::{Distance, Hit, Page, Point, Target, TargetError};
use crate::{ConfigError, resolve_secret_in};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

/// The settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WeaviateConfig {
    /// For example `https://my-cluster.weaviate.network` or `http://127.0.0.1:8080`.
    pub url: String,
    /// A `secret://` reference to the API key; leave out for a server that needs none.
    pub api_key: Option<String>,
    /// The class name; Weaviate requires a capital first letter.
    pub class: String,
    #[serde(default)]
    pub distance: Distance,
}

impl WeaviateConfig {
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
        let c = &self.class;
        if c.is_empty()
            || c.len() > 64
            || !c.as_bytes()[0].is_ascii_uppercase()
            || !c.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(ConfigError(
                "target.class: starts with a capital letter, then letters, digits or '_', up to 64"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    fn weaviate_distance(&self) -> &'static str {
        match self.distance {
            Distance::Cosine => "cosine",
            Distance::L2 => "l2-squared",
            Distance::InnerProduct => "dot",
        }
    }
}

/// A connected class.
pub struct Weaviate {
    base: String,
    class: String,
    distance: Distance,
    wire_distance: &'static str,
    key: Option<String>,
    agent: ureq::Agent,
}

impl Weaviate {
    /// Prepares the client; nothing is sent until the first call.
    ///
    /// # Errors
    /// When the settings are wrong or the key's secret has no value.
    pub fn connect(c: &WeaviateConfig, secrets_dir: Option<&str>) -> Result<Self, TargetError> {
        c.check().map_err(|e| TargetError(e.0))?;
        let key = c
            .api_key
            .as_deref()
            .map(|r| resolve_secret_in(r, secrets_dir))
            .transpose()
            .map_err(|e| TargetError(e.0))?;
        Ok(Self {
            base: c.url.trim_end_matches('/').to_owned(),
            class: c.class.clone(),
            distance: c.distance,
            wire_distance: c.weaviate_distance(),
            key,
            agent: ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(60))
                .redirects(0)
                .build(),
        })
    }

    fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Value), TargetError> {
        let url = format!("{}{path}", self.base);
        let mut req = self
            .agent
            .request(method, &url)
            .set("Content-Type", "application/json");
        if let Some(k) = &self.key {
            req = req.set("Authorization", &format!("Bearer {k}"));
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
                    "weaviate: cannot reach the server: {:?}",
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
        let detail = body["error"][0]["message"]
            .as_str()
            .or_else(|| body["message"].as_str())
            .unwrap_or("");
        let detail: String = detail.chars().take(200).collect();
        Err(TargetError(format!(
            "weaviate {what}: HTTP {code} {detail}"
        )))
    }
}

impl Target for Weaviate {
    fn name(&self) -> &'static str {
        "weaviate"
    }

    fn ensure(&mut self, dimensions: usize) -> Result<(), TargetError> {
        let (code, body) = self.call("GET", &format!("/v1/schema/{}", self.class), None)?;
        if code == 404 {
            let make = json!({
                "class": self.class,
                "vectorizer": "none",
                "vectorIndexType": "hnsw",
                "vectorIndexConfig": {"distance": self.wire_distance},
                "properties": [
                    {"name": "cdp_id", "dataType": ["text"], "tokenization": "field"},
                    {"name": "cdp_hash", "dataType": ["text"], "tokenization": "field"},
                    {"name": "metadata", "dataType": ["text"], "indexFilterable": false, "indexSearchable": false},
                ],
            });
            let (code, body) = self.call("POST", "/v1/schema", Some(&make))?;
            return Self::expect_ok("create class", code, &body);
        }
        Self::expect_ok("read class", code, &body)?;
        // Weaviate does not record the vector size in the class, so ask one stored object.
        let (code, body) = self.call(
            "GET",
            &format!("/v1/objects?class={}&limit=1&include=vector", self.class),
            None,
        )?;
        Self::expect_ok("read an object", code, &body)?;
        if let Some(v) = body["objects"][0]["vector"].as_array()
            && v.len() != dimensions
        {
            return Err(TargetError(format!(
                "weaviate: the class holds vectors of {} values, the embedding gives {dimensions}",
                v.len()
            )));
        }
        Ok(())
    }

    fn upsert(&mut self, points: &[Point]) -> Result<(), TargetError> {
        for chunk in points.chunks(100) {
            let objects: Vec<Value> = chunk
                .iter()
                .map(|p| {
                    json!({
                        "class": self.class,
                        "id": point_id(&p.id),
                        "vector": p.vector,
                        "properties": {
                            "cdp_id": p.id,
                            "cdp_hash": p.hash,
                            "metadata": Value::Object(p.metadata.clone()).to_string(),
                        },
                    })
                })
                .collect();
            let (code, body) = self.call(
                "POST",
                "/v1/batch/objects",
                Some(&json!({"objects": objects})),
            )?;
            Self::expect_ok("write", code, &body)?;
            // A batch answers 200 with a verdict per object.
            for o in body.as_array().into_iter().flatten() {
                if let Some(msg) = o["result"]["errors"]["error"][0]["message"].as_str() {
                    let msg: String = msg.chars().take(200).collect();
                    return Err(TargetError(format!("weaviate write: {msg}")));
                }
            }
        }
        Ok(())
    }

    fn delete(&mut self, ids: &[String]) -> Result<(), TargetError> {
        for id in ids {
            let (code, body) = self.call(
                "DELETE",
                &format!("/v1/objects/{}/{}", self.class, point_id(id)),
                None,
            )?;
            if code != 404 {
                Self::expect_ok("delete", code, &body)?;
            }
        }
        Ok(())
    }

    fn entries(&mut self, cursor: Option<&str>, limit: usize) -> Result<Page, TargetError> {
        let after = cursor.map_or(String::new(), |c| format!("&after={c}"));
        let (code, body) = self.call(
            "GET",
            &format!("/v1/objects?class={}&limit={limit}{after}", self.class),
            None,
        )?;
        Self::expect_ok("list", code, &body)?;
        let objects = body["objects"].as_array().cloned().unwrap_or_default();
        let entries = objects
            .iter()
            .filter_map(|o| {
                Some((
                    o["properties"]["cdp_id"].as_str()?.to_owned(),
                    o["properties"]["cdp_hash"]
                        .as_str()
                        .unwrap_or("")
                        .to_owned(),
                ))
            })
            .collect();
        // Weaviate pages by object id; a full page may be followed by an empty one.
        let next = if objects.len() >= limit {
            objects
                .last()
                .and_then(|o| o["id"].as_str())
                .map(str::to_owned)
        } else {
            None
        };
        Ok(Page { entries, next })
    }

    fn nearest(&mut self, vector: &[f32], k: usize) -> Result<Vec<Hit>, TargetError> {
        let q = format!(
            "{{Get{{{}(nearVector:{{vector:{}}},limit:{k}){{cdp_id _additional{{distance}}}}}}}}",
            self.class,
            serde_json::to_string(vector).unwrap_or_default()
        );
        let (code, body) = self.call("POST", "/v1/graphql", Some(&json!({"query": q})))?;
        Self::expect_ok("search", code, &body)?;
        if let Some(msg) = body["errors"][0]["message"].as_str() {
            let msg: String = msg.chars().take(200).collect();
            return Err(TargetError(format!("weaviate search: {msg}")));
        }
        Ok(body["data"]["Get"][self.class.as_str()]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|h| {
                let d = h["_additional"]["distance"].as_f64()?;
                // Weaviate reports squared Euclidean distance for l2 and the negated dot product;
                // this writer reports Euclidean distance and, like the others, smaller is nearer.
                let distance = match self.distance {
                    Distance::L2 => d.max(0.0).sqrt(),
                    Distance::Cosine | Distance::InnerProduct => d,
                };
                Some(Hit {
                    id: h["cdp_id"].as_str()?.to_owned(),
                    distance,
                })
            })
            .collect())
    }
}
