//! What every vector database writer offers (E29-7), and how a target is chosen from the
//! configuration. A writer holds one collection (a table, an index, a class) and is told nothing
//! about the platform: points in, points out, nearest neighbours back.
use crate::ConfigError;
use serde::Deserialize;
use serde_json::{Map, Value};

/// One vector with its identity and what is stored beside it.
#[derive(Clone, Debug, PartialEq)]
pub struct Point {
    /// The customer's id; writing the same id again replaces the point.
    pub id: String,
    pub vector: Vec<f32>,
    pub metadata: Map<String, Value>,
    /// SHA-256 of the text the vector was made from, kept so a restart knows what is current.
    pub hash: String,
}

/// How near is measured, for databases that let it be chosen.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Distance {
    #[default]
    Cosine,
    L2,
    InnerProduct,
}

/// One page of what a collection holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Page {
    /// `(id, hash)` pairs.
    pub entries: Vec<(String, String)>,
    /// Where the next page starts; `None` at the end.
    pub next: Option<String>,
}

/// A nearest-neighbour answer.
#[derive(Clone, Debug, PartialEq)]
pub struct Hit {
    pub id: String,
    /// Smaller is nearer, in the collection's distance measure.
    pub distance: f64,
}

/// Why a write or read failed. The text never holds a password or a key.
#[derive(Debug)]
pub struct TargetError(pub String);

impl std::fmt::Display for TargetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for TargetError {}

/// A vector database collection. Every call is safe to repeat.
pub trait Target: Send {
    /// A short name for logs, for example `pgvector`.
    fn name(&self) -> &'static str;
    /// Makes the collection if it is not there; refuses one built for other vector sizes.
    ///
    /// # Errors
    /// When the database cannot be reached or the collection does not fit.
    fn ensure(&mut self, dimensions: usize) -> Result<(), TargetError>;
    /// Writes points, replacing any with the same id.
    ///
    /// # Errors
    /// When the database refuses or cannot be reached.
    fn upsert(&mut self, points: &[Point]) -> Result<(), TargetError>;
    /// Removes points; ids that are not there are not an error.
    ///
    /// # Errors
    /// When the database refuses or cannot be reached.
    fn delete(&mut self, ids: &[String]) -> Result<(), TargetError>;
    /// Lists `(id, hash)` of what is held, at most `limit` at a time. `cursor` is `None` for the
    /// first page and the previous page's `next` after that; its meaning is the writer's own.
    ///
    /// # Errors
    /// When the database refuses or cannot be reached.
    fn entries(&mut self, cursor: Option<&str>, limit: usize) -> Result<Page, TargetError>;

    /// Everything held, page by page.
    ///
    /// # Errors
    /// When the database refuses or cannot be reached.
    fn all_entries(&mut self) -> Result<Vec<(String, String)>, TargetError> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let page = self.entries(cursor.as_deref(), 1000)?;
            out.extend(page.entries);
            match page.next {
                Some(n) => cursor = Some(n),
                None => return Ok(out),
            }
        }
    }
    /// How long a search may trail a write (a search index built in the background); none for
    /// databases that search what they just stored.
    fn search_lag(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    /// The `k` nearest points to `vector`.
    ///
    /// # Errors
    /// When the database refuses or cannot be reached.
    fn nearest(&mut self, vector: &[f32], k: usize) -> Result<Vec<Hit>, TargetError>;
}

/// Which database, and where.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, tag = "kind", rename_all = "snake_case")]
pub enum TargetConfig {
    /// `PostgreSQL` with the pgvector extension.
    Pgvector(crate::pgvector::PgvectorConfig),
    /// Qdrant over its REST API.
    Qdrant(crate::qdrant::QdrantConfig),
    /// `Elasticsearch` or `OpenSearch` (`flavor`).
    Elastic(crate::elastic::ElasticConfig),
    /// Weaviate over its REST and GraphQL APIs.
    Weaviate(crate::weaviate::WeaviateConfig),
    /// Milvus (and Zilliz Cloud) over its REST API.
    Milvus(crate::milvus::MilvusConfig),
    /// Redis vector search (Redis Stack, Redis 8, Redis Cloud).
    Redis(crate::redis_vec::RedisConfig),
    /// Chroma (1.0 and later) and Chroma Cloud, over REST.
    Chroma(crate::chroma::ChromaConfig),
    /// `MongoDB` Atlas vector search (and Atlas Local).
    Mongodb(crate::mongo::MongoConfig),
}

impl TargetConfig {
    /// Checks the settings without reaching anything.
    ///
    /// # Errors
    /// With the setting at fault.
    pub fn check(&self) -> Result<(), ConfigError> {
        match self {
            Self::Pgvector(c) => c.check(),
            Self::Qdrant(c) => c.check(),
            Self::Elastic(c) => c.check(),
            Self::Weaviate(c) => c.check(),
            Self::Milvus(c) => c.check(),
            Self::Redis(c) => c.check(),
            Self::Chroma(c) => c.check(),
            Self::Mongodb(c) => c.check(),
        }
    }

    /// Connects.
    ///
    /// # Errors
    /// When a secret has no value or the database cannot be reached.
    pub fn open(&self, secrets_dir: Option<&str>) -> Result<Box<dyn Target>, TargetError> {
        match self {
            Self::Pgvector(c) => Ok(Box::new(crate::pgvector::Pgvector::connect(
                c,
                secrets_dir,
            )?)),
            Self::Qdrant(c) => Ok(Box::new(crate::qdrant::Qdrant::connect(c, secrets_dir)?)),
            Self::Elastic(c) => Ok(Box::new(crate::elastic::Elastic::connect(c, secrets_dir)?)),
            Self::Weaviate(c) => Ok(Box::new(crate::weaviate::Weaviate::connect(
                c,
                secrets_dir,
            )?)),
            Self::Milvus(c) => Ok(Box::new(crate::milvus::Milvus::connect(c, secrets_dir)?)),
            Self::Redis(c) => Ok(Box::new(crate::redis_vec::RedisVec::connect(
                c,
                secrets_dir,
            )?)),
            Self::Chroma(c) => Ok(Box::new(crate::chroma::Chroma::connect(c, secrets_dir)?)),
            #[cfg(feature = "mongodb")]
            Self::Mongodb(c) => Ok(Box::new(crate::mongo::Mongo::connect(c, secrets_dir)?)),
            #[cfg(not(feature = "mongodb"))]
            Self::Mongodb(_) => Err(TargetError(
                "mongodb: this build of vector-writer was made without MongoDB support (build with --features mongodb; the container image has it)"
                    .to_owned(),
            )),
        }
    }
}
