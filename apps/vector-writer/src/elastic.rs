//! The `Elasticsearch` and `OpenSearch` writer (E29-12), over their REST APIs.
//!
//! One index holds one document per customer: `embedding` (the vector), `cdp_id` and `cdp_hash`
//! (keywords, so they can be listed in order) and `metadata` (stored, not indexed). Elasticsearch
//! uses a `dense_vector` field and its `knn` search; `OpenSearch` uses a `knn_vector` field with
//! the Lucene engine and its `knn` query. Writes go through `_bulk` with `refresh=wait_for`, so
//! what was written can be found at once. Credentials are `secret://` references, an API key or
//! a user name and password; the address must be https unless it is this machine; a private CA
//! can be named.
use crate::target::{Distance, Hit, Page, Point, Target, TargetError};
use crate::{ConfigError, resolve_secret_in};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

/// Which product.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Flavor {
    Elasticsearch,
    Opensearch,
}

/// The settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ElasticConfig {
    pub flavor: Flavor,
    /// For example `https://search.example.com:9200`.
    pub url: String,
    pub index: String,
    /// A `secret://` reference to an API key (Elasticsearch `ApiKey` header).
    pub api_key: Option<String>,
    /// With `password`, basic authentication.
    pub username: Option<String>,
    pub password: Option<String>,
    #[serde(default)]
    pub distance: Distance,
    /// A PEM file of the CA that signed the server's certificate, for a private CA.
    pub tls_ca_file: Option<String>,
}

impl ElasticConfig {
    /// Checks the settings.
    ///
    /// # Errors
    /// With the setting at fault.
    pub fn check(&self) -> Result<(), ConfigError> {
        let bad = |m: &str| Err(ConfigError(format!("target: {m}")));
        let local =
            self.url.starts_with("http://127.0.0.1") || self.url.starts_with("http://localhost");
        if !(self.url.starts_with("https://") || local) {
            return bad("url: must start with https:// (http:// only for the machine itself)");
        }
        for (what, v) in [("api_key", &self.api_key), ("password", &self.password)] {
            if let Some(v) = v
                && !v.starts_with("secret://")
            {
                return bad(&format!(
                    "{what}: must be a secret:// reference, never the value itself"
                ));
            }
        }
        if self.api_key.is_some() && self.username.is_some() {
            return bad("use an api_key or a username and password, not both");
        }
        if self.username.is_some() != self.password.is_some() {
            return bad("username and password go together");
        }
        let i = &self.index;
        if i.is_empty()
            || i.len() > 100
            || !i
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
            || !i.as_bytes()[0].is_ascii_alphanumeric()
        {
            return bad(
                "index: lower-case letters, digits, '_' and '-', starting with a letter or digit",
            );
        }
        Ok(())
    }
}

/// A connected index.
pub struct Elastic {
    flavor: Flavor,
    base: String,
    index: String,
    distance: Distance,
    auth: Option<String>,
    agent: ureq::Agent,
}

fn base64(input: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for c in input.chunks(3) {
        let n = (u32::from(c[0]) << 16)
            | (u32::from(*c.get(1).unwrap_or(&0)) << 8)
            | u32::from(*c.get(2).unwrap_or(&0));
        for i in 0..4 {
            if i <= c.len() {
                out.push(char::from(T[((n >> (18 - 6 * i)) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

fn url_part(s: &str) -> String {
    use std::fmt::Write;
    s.bytes().fold(String::new(), |mut o, b| {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            o.push(char::from(b));
        } else {
            let _ = write!(o, "%{b:02X}");
        }
        o
    })
}

impl Elastic {
    /// Prepares the client; nothing is sent until the first call.
    ///
    /// # Errors
    /// When the settings are wrong, a secret has no value or the CA file cannot be used.
    pub fn connect(c: &ElasticConfig, secrets_dir: Option<&str>) -> Result<Self, TargetError> {
        c.check().map_err(|e| TargetError(e.0))?;
        let secret = |r: &str| resolve_secret_in(r, secrets_dir).map_err(|e| TargetError(e.0));
        let auth = match (&c.api_key, &c.username, &c.password) {
            (Some(k), _, _) => Some(format!("ApiKey {}", secret(k)?)),
            (None, Some(u), Some(p)) => Some(format!(
                "Basic {}",
                base64(format!("{u}:{}", secret(p)?).as_bytes())
            )),
            _ => None,
        };
        let mut builder = ureq::AgentBuilder::new()
            .timeout(Duration::from_secs(60))
            .redirects(0);
        if let Some(path) = &c.tls_ca_file {
            let pem = std::fs::read(path)
                .map_err(|e| TargetError(format!("target.tls_ca_file: cannot read: {e}")))?;
            let cert = native_tls::Certificate::from_pem(&pem).map_err(|e| {
                TargetError(format!("target.tls_ca_file: not a PEM certificate: {e}"))
            })?;
            let tls = native_tls::TlsConnector::builder()
                .add_root_certificate(cert)
                .build()
                .map_err(|e| TargetError(format!("cannot set up TLS: {e}")))?;
            builder = builder.tls_connector(Arc::new(tls));
        }
        Ok(Self {
            flavor: c.flavor,
            base: c.url.trim_end_matches('/').to_owned(),
            index: c.index.clone(),
            distance: c.distance,
            auth,
            agent: builder.build(),
        })
    }

    fn name_of(&self) -> &'static str {
        match self.flavor {
            Flavor::Elasticsearch => "elasticsearch",
            Flavor::Opensearch => "opensearch",
        }
    }

    /// Sends a request; `body` is JSON, or NDJSON text when `ndjson` is set.
    fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<String>,
        ndjson: bool,
    ) -> Result<(u16, Value), TargetError> {
        let url = format!("{}{path}", self.base);
        let mut req = self.agent.request(method, &url).set(
            "Content-Type",
            if ndjson {
                "application/x-ndjson"
            } else {
                "application/json"
            },
        );
        if let Some(a) = &self.auth {
            req = req.set("Authorization", a);
        }
        let sent = match body {
            Some(b) => req.send_string(&b),
            None => req.call(),
        };
        let (code, text) = match sent {
            Ok(r) => (r.status(), r.into_string().unwrap_or_default()),
            Err(ureq::Error::Status(code, r)) => (code, r.into_string().unwrap_or_default()),
            Err(ureq::Error::Transport(t)) => {
                return Err(TargetError(format!(
                    "{}: cannot reach the server: {:?}",
                    self.name_of(),
                    t.kind()
                )));
            }
        };
        Ok((code, serde_json::from_str(&text).unwrap_or(Value::Null)))
    }

    fn fail(&self, what: &str, code: u16, body: &Value) -> TargetError {
        let reason = body["error"]["reason"]
            .as_str()
            .or_else(|| body["error"].as_str())
            .unwrap_or("");
        let reason: String = reason.chars().take(200).collect();
        TargetError(format!("{} {what}: HTTP {code} {reason}", self.name_of()))
    }

    fn idx(&self) -> String {
        url_part(&self.index)
    }

    /// Turns the engine's relevance score back into a distance where smaller is nearer.
    fn distance_of(&self, score: f64) -> f64 {
        match self.distance {
            // Both products score cosine as (1 + cos) / 2.
            Distance::Cosine => 2.0 - 2.0 * score,
            // And Euclidean as 1 / (1 + d^2): this is the squared distance.
            Distance::L2 => 1.0 / score - 1.0,
            // Inner product: dot + 1 when positive, 1 / (1 - dot) when negative.
            Distance::InnerProduct => {
                if score >= 1.0 {
                    1.0 - score
                } else {
                    1.0 - 1.0 / score
                }
            }
        }
    }
}

impl Target for Elastic {
    fn name(&self) -> &'static str {
        self.name_of()
    }

    fn ensure(&mut self, dimensions: usize) -> Result<(), TargetError> {
        let (code, body) = self.call("GET", &format!("/{}/_mapping", self.idx()), None, false)?;
        if code == 404 {
            let vector = match (self.flavor, self.distance) {
                (Flavor::Elasticsearch, d) => json!({
                    "type": "dense_vector", "dims": dimensions, "index": true,
                    "similarity": match d {
                        Distance::Cosine => "cosine",
                        Distance::L2 => "l2_norm",
                        Distance::InnerProduct => "max_inner_product",
                    },
                }),
                (Flavor::Opensearch, d) => json!({
                    "type": "knn_vector", "dimension": dimensions,
                    "method": {
                        "name": "hnsw", "engine": "lucene",
                        "space_type": match d {
                            Distance::Cosine => "cosinesimil",
                            Distance::L2 => "l2",
                            Distance::InnerProduct => "innerproduct",
                        },
                    },
                }),
            };
            let mut make = json!({"mappings": {"properties": {
                "embedding": vector,
                "cdp_id": {"type": "keyword"},
                "cdp_hash": {"type": "keyword"},
                "metadata": {"type": "object", "enabled": false},
            }}});
            if self.flavor == Flavor::Opensearch {
                make["settings"] = json!({"index": {"knn": true}});
            }
            let (code, body) = self.call(
                "PUT",
                &format!("/{}", self.idx()),
                Some(make.to_string()),
                false,
            )?;
            return if (200..300).contains(&code) {
                Ok(())
            } else {
                Err(self.fail("create index", code, &body))
            };
        }
        if !(200..300).contains(&code) {
            return Err(self.fail("read index", code, &body));
        }
        let field = &body[self.index.as_str()]["mappings"]["properties"]["embedding"];
        let have = field["dims"]
            .as_u64()
            .or_else(|| field["dimension"].as_u64());
        match have {
            Some(n) if usize::try_from(n).ok() == Some(dimensions) => Ok(()),
            Some(n) => Err(TargetError(format!(
                "{}: the index holds vectors of {n} values, the embedding gives {dimensions}",
                self.name_of()
            ))),
            None => Err(TargetError(format!(
                "{}: the index has no embedding vector field",
                self.name_of()
            ))),
        }
    }

    fn upsert(&mut self, points: &[Point]) -> Result<(), TargetError> {
        for chunk in points.chunks(200) {
            let mut nd = String::new();
            for p in chunk {
                nd.push_str(&json!({"index": {"_index": self.index, "_id": p.id}}).to_string());
                nd.push('\n');
                nd.push_str(
                    &json!({"embedding": p.vector, "cdp_id": p.id, "cdp_hash": p.hash, "metadata": p.metadata})
                        .to_string(),
                );
                nd.push('\n');
            }
            let (code, body) = self.call("POST", "/_bulk?refresh=wait_for", Some(nd), true)?;
            self.check_bulk("write", code, &body, false)?;
        }
        Ok(())
    }

    fn delete(&mut self, ids: &[String]) -> Result<(), TargetError> {
        for chunk in ids.chunks(200) {
            let mut nd = String::new();
            for id in chunk {
                nd.push_str(&json!({"delete": {"_index": self.index, "_id": id}}).to_string());
                nd.push('\n');
            }
            let (code, body) = self.call("POST", "/_bulk?refresh=wait_for", Some(nd), true)?;
            self.check_bulk("delete", code, &body, true)?;
        }
        Ok(())
    }

    fn entries(&mut self, cursor: Option<&str>, limit: usize) -> Result<Page, TargetError> {
        let mut req = json!({
            "size": limit, "sort": [{"cdp_id": "asc"}],
            "_source": ["cdp_id", "cdp_hash"], "track_total_hits": false,
        });
        if let Some(c) = cursor {
            req["search_after"] = json!([c]);
        }
        let (code, body) = self.call(
            "POST",
            &format!("/{}/_search", self.idx()),
            Some(req.to_string()),
            false,
        )?;
        if !(200..300).contains(&code) {
            return Err(self.fail("list", code, &body));
        }
        let entries: Vec<(String, String)> = body["hits"]["hits"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|h| {
                Some((
                    h["_source"]["cdp_id"].as_str()?.to_owned(),
                    h["_source"]["cdp_hash"].as_str().unwrap_or("").to_owned(),
                ))
            })
            .collect();
        let next = entries
            .last()
            .filter(|_| entries.len() == limit)
            .map(|e| e.0.clone());
        Ok(Page { entries, next })
    }

    fn nearest(&mut self, vector: &[f32], k: usize) -> Result<Vec<Hit>, TargetError> {
        let req = match self.flavor {
            Flavor::Elasticsearch => json!({
                "size": k, "_source": ["cdp_id"],
                "knn": {"field": "embedding", "query_vector": vector, "k": k, "num_candidates": (k * 10).max(100)},
            }),
            Flavor::Opensearch => json!({
                "size": k, "_source": ["cdp_id"],
                "query": {"knn": {"embedding": {"vector": vector, "k": k}}},
            }),
        };
        let (code, body) = self.call(
            "POST",
            &format!("/{}/_search", self.idx()),
            Some(req.to_string()),
            false,
        )?;
        if !(200..300).contains(&code) {
            return Err(self.fail("search", code, &body));
        }
        Ok(body["hits"]["hits"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|h| {
                Some(Hit {
                    id: h["_source"]["cdp_id"].as_str()?.to_owned(),
                    distance: self.distance_of(h["_score"].as_f64()?),
                })
            })
            .collect())
    }
}

impl Elastic {
    /// A bulk call can succeed as a whole and fail for single items.
    fn check_bulk(
        &self,
        what: &str,
        code: u16,
        body: &Value,
        missing_ok: bool,
    ) -> Result<(), TargetError> {
        if !(200..300).contains(&code) {
            return Err(self.fail(what, code, body));
        }
        if body["errors"].as_bool() != Some(true) {
            return Ok(());
        }
        for item in body["items"].as_array().into_iter().flatten() {
            let (_, r) = item.as_object().and_then(|o| o.iter().next()).unzip();
            let r: &Value = r.unwrap_or(&Value::Null);
            let status = r["status"].as_u64().unwrap_or(500);
            if status >= 300 && !(missing_ok && status == 404) {
                let reason = r["error"]["reason"].as_str().unwrap_or("");
                let reason: String = reason.chars().take(200).collect();
                return Err(TargetError(format!(
                    "{} {what}: HTTP {status} {reason}",
                    self.name_of()
                )));
            }
        }
        Ok(())
    }
}
