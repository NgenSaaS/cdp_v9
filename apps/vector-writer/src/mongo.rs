//! The `MongoDB` Atlas writer (E29-15): Atlas Vector Search (and Atlas Local, the same engine in a
//! container).
//!
//! Each customer is one document: `_id` is the customer id, `embedding` the vector, `cdp_hash`
//! the text hash and `metadata` the stored fields. The vector search index is made on first use
//! and waited for. Atlas builds that index in the background, so a search can trail a write by
//! seconds (`search_lag`). The connection string holds the credentials, so it is a `secret://`
//! reference; a remote server must be reached over TLS.
use crate::target::{Distance, Hit, Page, Point, Target, TargetError};
use crate::{ConfigError, resolve_secret_in};
use futures_util::TryStreamExt;
use mongodb::bson::{Bson, Document, doc};
use mongodb::options::ReplaceOptions;
use mongodb::{Client, Collection, SearchIndexModel, SearchIndexType};
use serde::Deserialize;
use std::sync::Arc;
use std::time::Duration;

fn default_index() -> String {
    "cdp_vector".to_owned()
}

/// The settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MongoConfig {
    /// A `secret://` reference to the connection string (`mongodb+srv://user:pass@host/...`).
    pub uri: String,
    pub database: String,
    pub collection: String,
    /// The name of the vector search index.
    #[serde(default = "default_index")]
    pub index: String,
    #[serde(default)]
    pub distance: Distance,
}

fn name_ok(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

impl MongoConfig {
    /// Checks the settings.
    ///
    /// # Errors
    /// With the setting at fault.
    pub fn check(&self) -> Result<(), ConfigError> {
        if !self.uri.starts_with("secret://") {
            return Err(ConfigError(
                "target.uri: must be a secret:// reference, since the connection string holds the password"
                    .to_owned(),
            ));
        }
        for (field, v) in [
            ("database", &self.database),
            ("collection", &self.collection),
            ("index", &self.index),
        ] {
            if !name_ok(v) {
                return Err(ConfigError(format!(
                    "target.{field}: letters, digits, '_' or '-', up to 64"
                )));
            }
        }
        Ok(())
    }

    fn similarity(&self) -> &'static str {
        match self.distance {
            Distance::Cosine => "cosine",
            Distance::L2 => "euclidean",
            Distance::InnerProduct => "dotProduct",
        }
    }
}

/// Whether a connection string is acceptable: `mongodb+srv://` always uses TLS; a plain
/// `mongodb://` must name TLS unless every host is this machine. Says nothing of the string.
fn uri_problem(uri: &str) -> Option<&'static str> {
    let lower = uri.to_ascii_lowercase();
    let (srv, rest) = if let Some(r) = lower.strip_prefix("mongodb+srv://") {
        (true, r)
    } else if let Some(r) = lower.strip_prefix("mongodb://") {
        (false, r)
    } else {
        return Some("the connection string must start with mongodb:// or mongodb+srv://");
    };
    let tls_off = lower.contains("tls=false") || lower.contains("ssl=false");
    let tls_on = lower.contains("tls=true") || lower.contains("ssl=true");
    let authority = rest.split(['/', '?']).next().unwrap_or("");
    let hosts = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let local = hosts.split(',').all(|h| {
        let host = h.rsplit_once(':').map_or(h, |(n, _)| n);
        host == "localhost" || host == "127.0.0.1"
    });
    if local {
        return None;
    }
    if tls_off || (!srv && !tls_on) {
        return Some("a server that is not this machine must be reached over TLS (tls=true)");
    }
    None
}

/// A connected collection.
pub struct Mongo {
    runtime: Arc<tokio::runtime::Runtime>,
    coll: Collection<Document>,
    db: mongodb::Database,
    collection: String,
    index: String,
    distance: Distance,
    similarity: &'static str,
}

fn problem(what: &str, e: &impl std::fmt::Display) -> TargetError {
    // Driver errors can name the host but not the password; the text is cut short anyway.
    let detail: String = e.to_string().chars().take(200).collect();
    TargetError(format!("mongodb {what}: {detail}"))
}

fn bson_of(v: &serde_json::Map<String, serde_json::Value>) -> Document {
    mongodb::bson::to_document(v).unwrap_or_default()
}

impl Mongo {
    /// Connects.
    ///
    /// # Errors
    /// When the settings are wrong, the secret has no value, the string is not acceptable, or the
    /// server cannot be reached.
    pub fn connect(c: &MongoConfig, secrets_dir: Option<&str>) -> Result<Self, TargetError> {
        c.check().map_err(|e| TargetError(e.0))?;
        let uri = resolve_secret_in(&c.uri, secrets_dir).map_err(|e| TargetError(e.0))?;
        if let Some(m) = uri_problem(&uri) {
            return Err(TargetError(format!("mongodb: {m}")));
        }
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .map_err(|e| problem("runtime", &e))?,
        );
        let client = runtime
            .block_on(async {
                let mut opts = mongodb::options::ClientOptions::parse(&uri).await?;
                opts.server_selection_timeout = Some(Duration::from_secs(20));
                opts.app_name = Some("vector-writer".to_owned());
                Client::with_options(opts)
            })
            .map_err(|e| problem("settings", &e))?;
        let db = client.database(&c.database);
        Ok(Self {
            runtime,
            coll: db.collection::<Document>(&c.collection),
            db,
            collection: c.collection.clone(),
            index: c.index.clone(),
            distance: c.distance,
            similarity: c.similarity(),
        })
    }

    async fn index_info(&self) -> Result<Option<Document>, TargetError> {
        let mut cur = self
            .coll
            .list_search_indexes()
            .name(self.index.clone())
            .await
            .map_err(|e| problem("list indexes", &e))?;
        cur.try_next()
            .await
            .map_err(|e| problem("list indexes", &e))
    }

    async fn ensure_async(&self, dimensions: usize) -> Result<(), TargetError> {
        // The collection must exist before a search index can be made on it.
        if let Err(e) = self.db.create_collection(&self.collection).await
            && !e.to_string().contains("already exists")
        {
            return Err(problem("create collection", &e));
        }
        let existing = self.index_info().await?;
        if let Some(info) = &existing {
            let fields = info
                .get_document("latestDefinition")
                .and_then(|d| d.get_array("fields"))
                .cloned()
                .unwrap_or_default();
            let dim = fields.iter().find_map(|f| {
                let d = f.as_document()?;
                match d.get("numDimensions")? {
                    Bson::Int32(n) => Some(i64::from(*n)),
                    Bson::Int64(n) => Some(*n),
                    _ => None,
                }
            });
            match dim {
                Some(n) if usize::try_from(n).ok() == Some(dimensions) => {}
                Some(n) => {
                    return Err(TargetError(format!(
                        "mongodb: the index holds vectors of {n} values, the embedding gives {dimensions}"
                    )));
                }
                None => {
                    return Err(TargetError(
                        "mongodb: the index is not a vector index this writer can use".to_owned(),
                    ));
                }
            }
        } else {
            let model = SearchIndexModel::builder()
                .name(self.index.clone())
                .index_type(SearchIndexType::VectorSearch)
                .definition(doc! {"fields": [{
                    "type": "vector",
                    "path": "embedding",
                    "numDimensions": i64::try_from(dimensions).unwrap_or(i64::MAX),
                    "similarity": self.similarity,
                }]})
                .build();
            if let Err(e) = self.coll.create_search_index(model).await
                && !e.to_string().contains("already")
            {
                return Err(problem("create index", &e));
            }
        }
        // Wait until the index can be queried.
        for _ in 0..120 {
            if let Some(info) = self.index_info().await?
                && info.get_bool("queryable").unwrap_or(false)
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        Err(TargetError(
            "mongodb: the vector index did not become ready within 2 minutes".to_owned(),
        ))
    }
}

impl Target for Mongo {
    fn name(&self) -> &'static str {
        "mongodb"
    }

    fn search_lag(&self) -> Duration {
        Duration::from_secs(60)
    }

    fn ensure(&mut self, dimensions: usize) -> Result<(), TargetError> {
        let rt = Arc::clone(&self.runtime);
        rt.block_on(self.ensure_async(dimensions))
    }

    fn upsert(&mut self, points: &[Point]) -> Result<(), TargetError> {
        let rt = Arc::clone(&self.runtime);
        rt.block_on(async {
            for p in points {
                let embedding: Vec<Bson> = p
                    .vector
                    .iter()
                    .map(|x| Bson::Double(f64::from(*x)))
                    .collect();
                let document = doc! {
                    "_id": &p.id,
                    "embedding": embedding,
                    "cdp_hash": &p.hash,
                    "metadata": bson_of(&p.metadata),
                };
                self.coll
                    .replace_one(doc! {"_id": &p.id}, document)
                    .with_options(ReplaceOptions::builder().upsert(true).build())
                    .await
                    .map_err(|e| problem("write", &e))?;
            }
            Ok(())
        })
    }

    fn delete(&mut self, ids: &[String]) -> Result<(), TargetError> {
        let rt = Arc::clone(&self.runtime);
        rt.block_on(async {
            for chunk in ids.chunks(500) {
                self.coll
                    .delete_many(doc! {"_id": {"$in": chunk.to_vec()}})
                    .await
                    .map_err(|e| problem("delete", &e))?;
            }
            Ok(())
        })
    }

    fn entries(&mut self, cursor: Option<&str>, limit: usize) -> Result<Page, TargetError> {
        let rt = Arc::clone(&self.runtime);
        rt.block_on(async {
            let filter = cursor.map_or_else(Document::new, |c| doc! {"_id": {"$gt": c}});
            let mut cur = self
                .coll
                .find(filter)
                .sort(doc! {"_id": 1})
                .projection(doc! {"cdp_hash": 1})
                .limit(i64::try_from(limit).unwrap_or(i64::MAX))
                .await
                .map_err(|e| problem("list", &e))?;
            let mut entries = Vec::new();
            while let Some(d) = cur.try_next().await.map_err(|e| problem("list", &e))? {
                if let Ok(id) = d.get_str("_id") {
                    entries.push((
                        id.to_owned(),
                        d.get_str("cdp_hash").unwrap_or("").to_owned(),
                    ));
                }
            }
            let next = (entries.len() >= limit)
                .then(|| entries.last().map(|e| e.0.clone()))
                .flatten();
            Ok(Page { entries, next })
        })
    }

    fn nearest(&mut self, vector: &[f32], k: usize) -> Result<Vec<Hit>, TargetError> {
        let rt = Arc::clone(&self.runtime);
        rt.block_on(async {
            let q: Vec<Bson> = vector.iter().map(|x| Bson::Double(f64::from(*x))).collect();
            let k64 = i64::try_from(k).unwrap_or(i64::MAX);
            let pipeline = vec![
                doc! {"$vectorSearch": {
                    "index": &self.index,
                    "path": "embedding",
                    "queryVector": q,
                    "numCandidates": (k64 * 20).max(100),
                    "limit": k64,
                }},
                doc! {"$project": {"_id": 1, "score": {"$meta": "vectorSearchScore"}}},
            ];
            let mut cur = self
                .coll
                .aggregate(pipeline)
                .await
                .map_err(|e| problem("search", &e))?;
            let mut out = Vec::new();
            while let Some(d) = cur.try_next().await.map_err(|e| problem("search", &e))? {
                let (Ok(id), Ok(s)) = (d.get_str("_id"), d.get_f64("score")) else {
                    continue;
                };
                // Atlas scores are in 0..1, larger nearer: (1 + cosine) / 2, 1 / (1 + squared
                // distance), (1 + dot) / 2. This writer reports a distance, smaller nearer.
                let distance = match self.distance {
                    Distance::Cosine => 2.0 - 2.0 * s,
                    Distance::InnerProduct => 1.0 - 2.0 * s,
                    Distance::L2 => (1.0 / s.max(f64::MIN_POSITIVE) - 1.0).max(0.0).sqrt(),
                };
                out.push(Hit {
                    id: id.to_owned(),
                    distance,
                });
            }
            Ok(out)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_remote_server_must_be_reached_over_tls() {
        assert_eq!(uri_problem("mongodb+srv://u:p@c.mongodb.net/db"), None);
        assert_eq!(
            uri_problem("mongodb://localhost:27017/?directConnection=true"),
            None
        );
        assert_eq!(
            uri_problem("mongodb://u:p@127.0.0.1:27017,127.0.0.1:27018/"),
            None
        );
        assert!(uri_problem("mongodb://u:p@db.internal:27017/").is_some());
        assert_eq!(
            uri_problem("mongodb://u:p@db.internal:27017/?tls=true"),
            None
        );
        assert!(uri_problem("mongodb+srv://u:p@c.mongodb.net/db?tls=false").is_some());
        assert!(uri_problem("http://x").is_some());
    }

    #[test]
    fn the_settings_are_checked_and_the_string_is_only_a_reference() {
        let bad = |y: &str| match serde_yaml_ng::from_str::<MongoConfig>(y) {
            Err(e) => e.to_string(),
            Ok(c) => c.check().err().map(|e| e.0).unwrap_or_default(),
        };
        assert!(bad("uri: 'mongodb://u:p@h/'\ndatabase: d\ncollection: c").contains("secret://"));
        assert!(bad("uri: secret://env/M\ndatabase: 'a b'\ncollection: c").contains("database"));
        assert!(
            bad("uri: secret://env/M\ndatabase: d\ncollection: c\ncolour: red").contains("colour")
        );
        assert_eq!(bad("uri: secret://env/M\ndatabase: d\ncollection: c"), "");
    }
}
