//! The Redis writer (E29-13): vector search in Redis Stack, Redis 8 and Redis Cloud (the query
//! engine, `FT.*` commands).
//!
//! Each customer is one hash under `cdp:<index>:<id>` with the vector as a little-endian
//! `FLOAT32` blob in `embedding`, the id and text hash in `cdp_id` and `cdp_hash`, and the stored
//! fields as one JSON text in `metadata`. The index is an HNSW vector index over that prefix. The
//! password is a `secret://` reference; the connection uses TLS unless the server is this machine.
use crate::target::{Distance, Hit, Page, Point, Target, TargetError};
use crate::{ConfigError, resolve_secret_in};
use redis::{
    Client, Connection, ConnectionAddr, IntoConnectionInfo, ProtocolVersion, RedisConnectionInfo,
    Value,
};
use serde::Deserialize;
use std::time::Duration;

const fn default_port() -> u16 {
    6379
}

const fn default_tls() -> bool {
    true
}

/// The settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedisConfig {
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    /// TLS is on unless this is `false`, which is accepted only for this machine.
    #[serde(default = "default_tls")]
    pub tls: bool,
    pub username: Option<String>,
    /// A `secret://` reference to the password; leave out for a server that needs none.
    pub password: Option<String>,
    /// The index name; keys are stored under `cdp:<index>:`.
    pub index: String,
    #[serde(default)]
    pub distance: Distance,
}

impl RedisConfig {
    /// Checks the settings.
    ///
    /// # Errors
    /// With the setting at fault.
    pub fn check(&self) -> Result<(), ConfigError> {
        let local = self.host == "127.0.0.1" || self.host == "localhost";
        if !self.tls && !local {
            return Err(ConfigError(
                "target.tls: may be false only for the machine itself".to_owned(),
            ));
        }
        if self.host.is_empty()
            || !self
                .host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-' || b == b':')
        {
            return Err(ConfigError(
                "target.host: a host name or address".to_owned(),
            ));
        }
        if let Some(p) = &self.password
            && !p.starts_with("secret://")
        {
            return Err(ConfigError(
                "target.password: must be a secret:// reference, never the password itself"
                    .to_owned(),
            ));
        }
        if self.index.is_empty()
            || self.index.len() > 64
            || !self
                .index
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(ConfigError(
                "target.index: letters, digits, '_' or '-', up to 64".to_owned(),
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

/// A connected index.
pub struct RedisVec {
    client: Client,
    conn: Option<Connection>,
    index: String,
    prefix: String,
    distance: Distance,
    metric: &'static str,
}

fn problem(what: &str, e: &redis::RedisError) -> TargetError {
    let detail: String = e.detail().unwrap_or("").chars().take(160).collect();
    TargetError(format!("redis {what}: {:?} {detail}", e.kind()))
}

fn text(v: &Value) -> Option<String> {
    match v {
        Value::BulkString(b) => String::from_utf8(b.clone()).ok(),
        Value::SimpleString(s) => Some(s.clone()),
        Value::Int(n) => Some(n.to_string()),
        Value::Double(d) => Some(d.to_string()),
        _ => None,
    }
}

/// Reads `[name, value, name, value, ...]` into pairs.
fn pairs(v: &Value) -> Vec<(String, Value)> {
    match v {
        Value::Array(a) => a
            .chunks(2)
            .filter_map(|c| Some((text(c.first()?)?, c.get(1)?.clone())))
            .collect(),
        Value::Map(m) => m
            .iter()
            .filter_map(|(k, v)| Some((text(k)?, v.clone())))
            .collect(),
        _ => Vec::new(),
    }
}

/// The vector size found anywhere in an `FT.INFO` answer (a `dim` entry, in any letter case).
fn find_dim(v: &Value) -> Option<usize> {
    let items: Vec<&Value> = match v {
        Value::Array(a) | Value::Set(a) => a.iter().collect(),
        Value::Map(m) => m.iter().flat_map(|(k, v)| [k, v]).collect(),
        _ => return None,
    };
    for (i, item) in items.iter().enumerate() {
        if text(item).is_some_and(|t| t.eq_ignore_ascii_case("dim"))
            && let Some(n) = items.get(i + 1).and_then(|x| text(x))
            && let Ok(n) = n.parse::<usize>()
        {
            return Some(n);
        }
        if let Some(n) = find_dim(item) {
            return Some(n);
        }
    }
    None
}

/// Whether `FT.INFO` said the index does not exist. Servers word it differently ("Unknown index
/// name", "Unknown Index name", "no such index", "Index not found"), and the client library
/// splits the first word off as the error code, so every part is read.
fn missing_index(e: &redis::RedisError) -> bool {
    let all = format!(
        "{e} {e:?} {} {}",
        e.code().unwrap_or(""),
        e.detail().unwrap_or("")
    )
    .to_ascii_lowercase();
    (all.contains("unknown") && all.contains("index"))
        || all.contains("no such index")
        || (all.contains("index") && all.contains("not found"))
}

fn blob(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

impl RedisVec {
    /// Prepares the client; nothing is sent until the first call.
    ///
    /// # Errors
    /// When the settings are wrong or the password's secret has no value.
    pub fn connect(c: &RedisConfig, secrets_dir: Option<&str>) -> Result<Self, TargetError> {
        c.check().map_err(|e| TargetError(e.0))?;
        let addr = if c.tls {
            ConnectionAddr::TcpTls {
                host: c.host.clone(),
                port: c.port,
                insecure: false,
                tls_params: None,
            }
        } else {
            ConnectionAddr::Tcp(c.host.clone(), c.port)
        };
        let mut settings = RedisConnectionInfo::default().set_protocol(ProtocolVersion::RESP2);
        if let Some(u) = &c.username {
            settings = settings.set_username(u);
        }
        if let Some(r) = &c.password {
            let pw = resolve_secret_in(r, secrets_dir).map_err(|e| TargetError(e.0))?;
            settings = settings.set_password(pw);
        }
        let info = addr
            .into_connection_info()
            .map_err(|e| problem("settings", &e))?
            .set_redis_settings(settings);
        Ok(Self {
            client: Client::open(info).map_err(|e| problem("settings", &e))?,
            conn: None,
            index: c.index.clone(),
            prefix: format!("cdp:{}:", c.index),
            distance: c.distance,
            metric: c.metric(),
        })
    }

    /// Runs a command, connecting first if needed and dropping the connection on a network error
    /// so the next call starts a fresh one.
    fn run(&mut self, cmd: &redis::Cmd) -> Result<Value, redis::RedisError> {
        if self.conn.is_none() {
            let c = self
                .client
                .get_connection_with_timeout(Duration::from_secs(10))?;
            c.set_read_timeout(Some(Duration::from_secs(60)))?;
            c.set_write_timeout(Some(Duration::from_secs(60)))?;
            self.conn = Some(c);
        }
        let conn = self.conn.as_mut().expect("connected above");
        let out = cmd.query::<Value>(conn);
        if let Err(e) = &out
            && (e.is_io_error() || e.is_connection_dropped())
        {
            self.conn = None;
        }
        out
    }

    fn run_pipe(&mut self, pipe: &redis::Pipeline) -> Result<(), redis::RedisError> {
        // A throwaway command makes sure there is a live connection.
        self.run(&redis::cmd("PING"))?;
        let conn = self.conn.as_mut().expect("connected by PING");
        let out = pipe.query::<Value>(conn);
        if let Err(e) = &out
            && (e.is_io_error() || e.is_connection_dropped())
        {
            self.conn = None;
        }
        out.map(|_| ())
    }
}

impl Target for RedisVec {
    fn name(&self) -> &'static str {
        "redis"
    }

    fn ensure(&mut self, dimensions: usize) -> Result<(), TargetError> {
        let info = self.run(redis::cmd("FT.INFO").arg(&self.index));
        match info {
            Ok(v) => match find_dim(&v) {
                Some(n) if n == dimensions => Ok(()),
                Some(n) => Err(TargetError(format!(
                    "redis: the index holds vectors of {n} values, the embedding gives {dimensions}"
                ))),
                None => Err(TargetError(
                    "redis: the index has no vector field this writer can use".to_owned(),
                )),
            },
            Err(e) if missing_index(&e) => {
                let make = redis::cmd("FT.CREATE")
                    .arg(&self.index)
                    .arg("ON")
                    .arg("HASH")
                    .arg("PREFIX")
                    .arg(1)
                    .arg(&self.prefix)
                    .arg("SCHEMA")
                    .arg("embedding")
                    .arg("VECTOR")
                    .arg("HNSW")
                    .arg(6)
                    .arg("TYPE")
                    .arg("FLOAT32")
                    .arg("DIM")
                    .arg(dimensions)
                    .arg("DISTANCE_METRIC")
                    .arg(self.metric)
                    .to_owned();
                self.run(&make)
                    .map(|_| ())
                    .map_err(|e| problem("create index", &e))
            }
            Err(e) => Err(problem("read index", &e)),
        }
    }

    fn upsert(&mut self, points: &[Point]) -> Result<(), TargetError> {
        for chunk in points.chunks(256) {
            let mut pipe = redis::pipe();
            for p in chunk {
                pipe.cmd("HSET")
                    .arg(format!("{}{}", self.prefix, p.id))
                    .arg("embedding")
                    .arg(blob(&p.vector))
                    .arg("cdp_id")
                    .arg(&p.id)
                    .arg("cdp_hash")
                    .arg(&p.hash)
                    .arg("metadata")
                    .arg(serde_json::Value::Object(p.metadata.clone()).to_string())
                    .ignore();
            }
            self.run_pipe(&pipe).map_err(|e| problem("write", &e))?;
        }
        Ok(())
    }

    fn delete(&mut self, ids: &[String]) -> Result<(), TargetError> {
        for chunk in ids.chunks(256) {
            let mut cmd = redis::cmd("DEL");
            for id in chunk {
                cmd.arg(format!("{}{id}", self.prefix));
            }
            self.run(&cmd).map_err(|e| problem("delete", &e))?;
        }
        Ok(())
    }

    fn entries(&mut self, cursor: Option<&str>, limit: usize) -> Result<Page, TargetError> {
        // A cursor over an aggregate of the whole index, read `limit` rows at a time. The cursor
        // is the server's own number and lives a few minutes between reads.
        let cmd = match cursor {
            None => redis::cmd("FT.AGGREGATE")
                .arg(&self.index)
                .arg("*")
                .arg("LOAD")
                .arg(2)
                .arg("@cdp_id")
                .arg("@cdp_hash")
                .arg("WITHCURSOR")
                .arg("COUNT")
                .arg(limit)
                .to_owned(),
            Some(c) => redis::cmd("FT.CURSOR")
                .arg("READ")
                .arg(&self.index)
                .arg(c)
                .arg("COUNT")
                .arg(limit)
                .to_owned(),
        };
        let answer = self.run(&cmd).map_err(|e| problem("list", &e))?;
        let Value::Array(parts) = answer else {
            return Err(TargetError("redis list: unexpected answer".to_owned()));
        };
        let rows = match parts.first() {
            Some(Value::Array(r)) => r.clone(),
            _ => Vec::new(),
        };
        let entries = rows
            .iter()
            .skip(1)
            .filter_map(|row| {
                let f = pairs(row);
                let get = |k: &str| f.iter().find(|(n, _)| n == k).and_then(|(_, v)| text(v));
                Some((get("cdp_id")?, get("cdp_hash").unwrap_or_default()))
            })
            .collect();
        let next = parts
            .get(1)
            .and_then(text)
            .filter(|c| c != "0" && !c.is_empty());
        Ok(Page { entries, next })
    }

    fn nearest(&mut self, vector: &[f32], k: usize) -> Result<Vec<Hit>, TargetError> {
        let cmd = redis::cmd("FT.SEARCH")
            .arg(&self.index)
            .arg(format!("*=>[KNN {k} @embedding $vec AS dist]"))
            .arg("PARAMS")
            .arg(2)
            .arg("vec")
            .arg(blob(vector))
            .arg("SORTBY")
            .arg("dist")
            .arg("RETURN")
            .arg(2)
            .arg("cdp_id")
            .arg("dist")
            .arg("DIALECT")
            .arg(2)
            .to_owned();
        let answer = self.run(&cmd).map_err(|e| problem("search", &e))?;
        let Value::Array(items) = answer else {
            return Err(TargetError("redis search: unexpected answer".to_owned()));
        };
        // [total, key, [field, value, ...], key, [...], ...]
        Ok(items
            .get(1..)
            .unwrap_or_default()
            .chunks(2)
            .filter_map(|c| {
                let f = pairs(c.get(1)?);
                let get = |k: &str| f.iter().find(|(n, _)| n == k).and_then(|(_, v)| text(v));
                let d: f64 = get("dist")?.parse().ok()?;
                // Redis reports 1 - cosine similarity for COSINE (already a distance), the
                // squared distance for L2, and 1 - dot product for IP.
                let distance = match self.distance {
                    Distance::Cosine => d,
                    Distance::L2 => d.max(0.0).sqrt(),
                    Distance::InnerProduct => d - 1.0,
                };
                Some(Hit {
                    id: get("cdp_id")?,
                    distance,
                })
            })
            .collect())
    }
}
