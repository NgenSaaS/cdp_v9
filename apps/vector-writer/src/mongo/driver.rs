//! The `MongoDB` driver side of the writer (see the parent module).
use super::{MongoConfig, uri_problem};
use crate::resolve_secret_in;
use crate::target::{Distance, Hit, Page, Point, Target, TargetError};
use futures_util::TryStreamExt;
use mongodb::bson::{Bson, Document, doc};
use mongodb::options::ReplaceOptions;
use mongodb::{Client, Collection, SearchIndexModel, SearchIndexType};
use std::sync::Arc;
use std::time::Duration;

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
