//! The sync loop (E29-7): the platform's change feed, through the guardrails and the embedding
//! provider, into a vector database, so that running it twice changes nothing.
//!
//! - A page of the feed is processed as a unit; the place to resume from is saved to a file only
//!   after the whole page is written, so a crash replays at most one page, and a replay writes
//!   the same points again (writes are by id).
//! - A customer who is no longer eligible (withdrawn consent, a rule that now blocks them) has
//!   their vector removed, not left behind.
//! - The platform keeps no list of erased customers, so a sweep compares the ids the database
//!   holds with the ids the platform says are eligible now and removes the rest. The sweep reads
//!   the database first and the platform second, so a point written in between is never taken
//!   for a stranger.
//! - What is current in the database is read back from it (each point keeps a hash of its text),
//!   so a lost checkpoint costs time, not correctness.
//!
//! The same loop serves a second source (E29-3): a Kafka topic, whose place is one offset per
//! partition in the same checkpoint.
use crate::ConfigError;
use crate::budget::{Budget, BudgetConfig, Refused, embed_within};
use crate::embed::Embedder;
use crate::evidence::{DeadLetter, Log, RunRecord, checksum, unix_now};
use crate::guard::{Guard, Record, Verdict};
use crate::kafka::{KafkaConfig, KafkaSource, Offsets};
use crate::target::{Point, Target};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

/// What to sync and how.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncConfig {
    /// The purpose a customer must have agreed to for their data to be copied. Needed for the
    /// platform's feed; not used with a Kafka source, whose pipeline applies consent.
    #[serde(default)]
    pub purpose: Option<String>,
    /// Read a Kafka topic instead of the platform's feed.
    #[serde(default)]
    pub kafka: Option<KafkaConfig>,
    /// Profiles per page, 1 to 500.
    #[serde(default = "page")]
    pub page_size: usize,
    /// Where the place to resume from is kept.
    pub checkpoint: PathBuf,
    /// Seconds between sweeps for customers who were erased or merged away, 60 to 604800.
    #[serde(default = "sweep")]
    pub sweep_interval_seconds: u64,
    /// A folder for `runs.jsonl` (one line per run: counts and a checksum) and
    /// `dead_letters.jsonl` (records that were not copied, by id and reason, never content).
    #[serde(default)]
    pub evidence_dir: Option<PathBuf>,
}

fn page() -> usize {
    200
}
fn sweep() -> u64 {
    3600
}

impl SyncConfig {
    /// Checks the settings.
    ///
    /// # Errors
    /// With the setting at fault.
    pub fn check(&self) -> Result<(), ConfigError> {
        let bad = |m: &str| Err(ConfigError(format!("sync: {m}")));
        match (&self.purpose, &self.kafka) {
            (Some(_), Some(_)) => {
                return bad("purpose and kafka are two different sources; use one");
            }
            (None, None) => return bad("purpose: needed to read the platform's feed"),
            (Some(p), None) if p.is_empty() || p.len() > 64 => {
                return bad("purpose: 1 to 64 characters");
            }
            (None, Some(k)) => k.check()?,
            _ => {}
        }
        if !(1..=500).contains(&self.page_size) {
            return bad("page_size: 1 to 500");
        }
        if !(60..=604_800).contains(&self.sweep_interval_seconds) {
            return bad("sweep_interval_seconds: 60 to 604800");
        }
        Ok(())
    }
}

/// What is saved between runs.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Checkpoint {
    /// The feed place to ask from next.
    pub after: i64,
    /// For a Kafka source: the next offset to read on each partition.
    #[serde(default)]
    pub offsets: Offsets,
    /// The embedding budget's counts, so a restart does not reset the day.
    #[serde(default)]
    pub budget: Option<crate::budget::State>,
}

impl Checkpoint {
    /// Reads the file, or starts from the beginning when there is none.
    ///
    /// # Errors
    /// When the file exists but cannot be read or understood.
    pub fn load(path: &std::path::Path) -> Result<Self, SyncError> {
        match std::fs::read_to_string(path) {
            Ok(t) => serde_json::from_str(&t)
                .map_err(|e| SyncError::Local(format!("checkpoint {}: {e}", path.display()))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(SyncError::Local(format!(
                "checkpoint {}: {e}",
                path.display()
            ))),
        }
    }

    /// Writes the file whole or not at all.
    ///
    /// # Errors
    /// When it cannot be written.
    pub fn save(&self, path: &std::path::Path) -> Result<(), SyncError> {
        let tmp = path.with_extension("tmp");
        let text = serde_json::to_string(self).map_err(|e| SyncError::Local(e.to_string()))?;
        std::fs::write(&tmp, text)
            .and_then(|()| std::fs::rename(&tmp, path))
            .map_err(|e| SyncError::Local(format!("checkpoint {}: {e}", path.display())))
    }
}

/// Why a run stopped.
#[derive(Debug)]
pub enum SyncError {
    /// The platform could not be read.
    Platform(String),
    /// The embedding budget said stop (a cap or the breaker); progress so far is kept.
    Budget(crate::budget::Stop),
    /// The embedding provider failed.
    Embed(crate::embed::EmbedError),
    /// The vector database failed.
    Target(crate::target::TargetError),
    /// A local file or setting.
    Local(String),
}

impl std::fmt::Display for SyncError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Platform(m) | Self::Local(m) => f.write_str(m),
            Self::Budget(s) => s.fmt(f),
            Self::Embed(e) => e.fmt(f),
            Self::Target(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for SyncError {}

/// What one run did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub pages: u64,
    pub upserted: u64,
    pub unchanged: u64,
    pub blocked: u64,
    pub removed: u64,
    /// Kafka messages read, including skipped ones.
    pub read: u64,
    /// Kafka messages that were not JSON or had no customer id, skipped.
    pub malformed: u64,
    /// Points the sweep removed because the platform no longer lists the customer.
    pub swept: u64,
}

/// Where and how to read the platform.
pub struct Platform {
    pub url: String,
    pub token: String,
    pub workspace: String,
}

/// The loop.
pub struct Syncer {
    platform: Platform,
    config: SyncConfig,
    fields: Vec<String>,
    guard: Guard,
    embedder: Embedder,
    budget: Option<Budget>,
    target: Box<dyn Target>,
    agent: ureq::Agent,
    checkpoint: Checkpoint,
    dimensions: usize,
    ready: bool,
    kafka: Option<KafkaSource>,
    logs: Option<(Log, Log)>,
    tally: Tally,
    run_id: String,
    position: String,
}

/// What a run has done so far, for its evidence record.
#[derive(Default)]
struct Tally {
    written: Vec<(String, String)>,
    removed: Vec<String>,
    dead: Vec<(Option<String>, String, String)>,
    by_reason: BTreeMap<String, u64>,
}

fn urlencode(s: &str) -> String {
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

impl Syncer {
    /// Puts the parts together and reads the checkpoint.
    ///
    /// `dimensions` is the vector size the embedding gives (the collection is made for it).
    ///
    /// # Errors
    /// When the settings do not fit together (a provider that does not embed cannot serve a
    /// feed of text) or the checkpoint cannot be read.
    #[allow(clippy::too_many_arguments)] // the parts of one service, each different
    pub fn new(
        platform: Platform,
        config: SyncConfig,
        guard: Guard,
        embedder: Embedder,
        budget: Option<BudgetConfig>,
        target: Box<dyn Target>,
        fields: Vec<String>,
        dimensions: usize,
    ) -> Result<Self, SyncError> {
        config.check().map_err(|e| SyncError::Local(e.0))?;
        if !embedder.calls_out() {
            return Err(SyncError::Local(
                "sync: the feed carries text, so the embedding provider must call an API"
                    .to_owned(),
            ));
        }
        let checkpoint = Checkpoint::load(&config.checkpoint)?;
        let logs = match &config.evidence_dir {
            Some(d) => Some((
                Log::open(&d.join("runs.jsonl"), 1000).map_err(SyncError::Local)?,
                Log::open(&d.join("dead_letters.jsonl"), 10_000).map_err(SyncError::Local)?,
            )),
            None => None,
        };
        let budget = budget
            .map(|c| Budget::new(c, checkpoint.budget.clone()).map_err(|e| SyncError::Local(e.0)))
            .transpose()?;
        Ok(Self {
            platform,
            config,
            fields,
            guard,
            embedder,
            budget,
            target,
            dimensions,
            agent: ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(60))
                .redirects(0)
                .build(),
            checkpoint,
            ready: false,
            kafka: None,
            logs,
            tally: Tally::default(),
            run_id: String::new(),
            position: String::new(),
        })
    }

    /// Attaches the Kafka source the configuration names (built by the caller, which knows where
    /// the secrets are kept).
    #[must_use]
    pub fn with_kafka(mut self, source: KafkaSource) -> Self {
        self.kafka = Some(source);
        self
    }

    /// The saved Kafka offsets.
    #[must_use]
    pub fn offsets(&self) -> &Offsets {
        &self.checkpoint.offsets
    }

    /// The place to resume from.
    #[must_use]
    pub fn after(&self) -> i64 {
        self.checkpoint.after
    }

    #[must_use]
    pub fn guard(&self) -> &Guard {
        &self.guard
    }

    #[must_use]
    pub fn target(&mut self) -> &mut dyn Target {
        self.target.as_mut()
    }

    fn get(&self, path_and_query: &str) -> Result<Value, SyncError> {
        let url = format!(
            "{}{path_and_query}",
            self.platform.url.trim_end_matches('/')
        );
        let resp = self
            .agent
            .get(&url)
            .set("Authorization", &format!("Bearer {}", self.platform.token))
            .call()
            .map_err(|e| match e {
                ureq::Error::Status(code, _) => {
                    SyncError::Platform(format!("the platform answered {code}"))
                }
                ureq::Error::Transport(t) => {
                    SyncError::Platform(format!("cannot reach the platform: {:?}", t.kind()))
                }
            })?;
        let text = resp
            .into_string()
            .map_err(|_| SyncError::Platform("the platform's answer was cut off".to_owned()))?;
        serde_json::from_str(&text)
            .map_err(|_| SyncError::Platform("the platform's answer is not JSON".to_owned()))
    }

    /// Makes the collection and learns what it already holds, once.
    fn prepare(&mut self) -> Result<(), SyncError> {
        if self.ready {
            return Ok(());
        }
        let dims = self.dimensions;
        if !self.guard.dry_run() {
            self.target.ensure(dims).map_err(SyncError::Target)?;
            let held = self.target.all_entries().map_err(SyncError::Target)?;
            for (id, hash) in &held {
                self.guard.mark_written(id, hash);
            }
        }
        self.ready = true;
        Ok(())
    }

    fn save(&mut self) -> Result<(), SyncError> {
        self.checkpoint.budget = self.budget.as_ref().map(|b| b.state().clone());
        self.checkpoint.save(&self.config.checkpoint)
    }

    /// Reads the feed from the saved place to its end, a page at a time. With `dry_run` on
    /// nothing is embedded or written and the place is not saved.
    ///
    /// # Errors
    /// When the platform, the provider, the budget or the database stops it; the pages already
    /// done stay done.
    pub fn run_once(&mut self) -> Result<Stats, SyncError> {
        self.recorded("sync")
    }

    /// Starts again from the beginning of the source and brings the database in line with it:
    /// whatever differs is rewritten, whatever is the same is left. Sweeps nothing by itself.
    ///
    /// # Errors
    /// As [`Syncer::run_once`].
    pub fn backfill(&mut self) -> Result<Stats, SyncError> {
        self.checkpoint.after = 0;
        self.checkpoint.offsets = Offsets::default();
        self.recorded("backfill")
    }

    /// Runs once and writes the evidence: a line for the run, a line for each record that was
    /// not copied. A failed run is recorded too, with what it had done before it stopped.
    fn recorded(&mut self, kind: &'static str) -> Result<Stats, SyncError> {
        let started = unix_now();
        let from = self.place();
        self.tally = Tally::default();
        self.run_id = format!("{started}-{kind}");
        let result = self.read_all();
        if self.logs.is_none() || (self.guard.dry_run() && result.is_ok()) {
            return result;
        }
        let tally = std::mem::take(&mut self.tally);
        let (outcome, error, stats) = match &result {
            Ok(s) => ("ok", None, s.clone()),
            Err(e) => ("failed", Some(e.to_string()), Stats::default()),
        };
        let mut counts = BTreeMap::new();
        counts.insert("written", tally.written.len() as u64);
        counts.insert("removed", tally.removed.len() as u64);
        counts.insert("blocked", tally.by_reason.values().sum());
        counts.insert("unchanged", stats.unchanged);
        counts.insert("read", stats.read);
        counts.insert("malformed", stats.malformed);
        let record = RunRecord {
            run_id: self.run_id.clone(),
            kind,
            source: if self.config.kafka.is_some() {
                "kafka"
            } else {
                "platform_feed"
            },
            started_at: started,
            finished_at: unix_now(),
            outcome,
            error,
            counts,
            blocked_by_reason: tally.by_reason.clone(),
            redactions: self
                .guard
                .report()
                .redactions
                .iter()
                .map(|(k, v)| ((*k).to_owned(), *v))
                .collect(),
            from,
            to: self.place(),
            target: self.target.name().to_owned(),
            embedding: format!("{} dimensions", self.dimensions),
            checksum: checksum(&tally.written, &tally.removed),
        };
        if let Some((runs, dead)) = self.logs.as_mut() {
            for (id, reason, detail) in &tally.dead {
                let _ = dead.append(&DeadLetter {
                    at: unix_now(),
                    run_id: record.run_id.clone(),
                    id: id.clone(),
                    reason: reason.clone(),
                    detail: detail.clone(),
                    position: self.position.clone(),
                });
            }
            // Evidence that cannot be written must not stop the sync, but it must be seen.
            if let Err(e) = runs.append(&record) {
                tracing::warn!(error = %e, "the run record could not be written");
            }
        }
        result
    }

    /// What the console shows: the rules, what they have blocked and why (ids and reasons, never
    /// content), the embedding spend against its limits, and the latest runs.
    #[must_use]
    pub fn snapshot(&self) -> Value {
        let report = self.guard.report();
        let recent: Vec<Value> = report
            .recent_blocks
            .iter()
            .rev()
            .take(100)
            .map(|b| serde_json::json!({"id": b.id, "reason": b.reason.name(), "detail": b.detail}))
            .collect();
        let spend = self.budget.as_ref().map(|b| {
            let (s, l) = (b.state(), b.limits());
            serde_json::json!({
                "day_requests": s.requests, "day_tokens": s.tokens,
                "daily_requests_cap": l.daily_requests, "daily_tokens_cap": l.daily_tokens,
                "requests_per_minute_cap": l.requests_per_minute,
                "breaker_open_until": s.open_until,
            })
        });
        let runs = self
            .config
            .evidence_dir
            .as_ref()
            .map_or_else(Vec::new, |d| {
                let text = std::fs::read_to_string(d.join("runs.jsonl")).unwrap_or_default();
                let mut all: Vec<Value> = text
                    .lines()
                    .filter_map(|l| serde_json::from_str(l).ok())
                    .collect();
                all.reverse();
                all.truncate(20);
                all
            });
        serde_json::json!({
            "source": if self.config.kafka.is_some() { "kafka" } else { "platform_feed" },
            "target": self.target_name(),
            "guardrails": self.guard.summary(),
            "passed": report.passed,
            "unchanged": report.unchanged,
            "blocked": report.blocked,
            "redactions": report.redactions,
            "recent_blocks": recent,
            "spend": spend,
            "runs": runs,
            "updated_at": unix_now(),
        })
    }

    fn target_name(&self) -> &'static str {
        self.target.name()
    }

    /// Where the source has been read to: a feed place, or an offset per partition.
    fn place(&self) -> Value {
        if self.config.kafka.is_some() {
            serde_json::to_value(&self.checkpoint.offsets).unwrap_or(Value::Null)
        } else {
            serde_json::json!({ "after": self.checkpoint.after })
        }
    }

    fn read_all(&mut self) -> Result<Stats, SyncError> {
        self.prepare()?;
        if self.config.kafka.is_some() {
            return self.run_kafka();
        }
        let purpose = self.config.purpose.clone().unwrap_or_default();
        let mut stats = Stats::default();
        let mut after = self.checkpoint.after;
        loop {
            let mut q = format!(
                "/v1/feed/profiles?workspace={}&purpose={}&after={after}&limit={}",
                urlencode(&self.platform.workspace),
                urlencode(&purpose),
                self.config.page_size
            );
            if !self.fields.is_empty() {
                q.push_str("&fields=");
                q.push_str(&urlencode(&self.fields.join(",")));
            }
            let page = self.get(&q)?;
            let events = page["events"].as_array().cloned().unwrap_or_default();
            self.position = format!("feed after {after}");
            self.apply_page(&events, &mut stats)?;
            let next = page["next"].as_i64().unwrap_or(after);
            stats.pages += 1;
            after = next;
            if !self.guard.dry_run() {
                self.checkpoint.after = after;
                self.save()?;
            }
            if page["more"].as_bool() != Some(true) {
                return Ok(stats);
            }
        }
    }

    /// Reads the topic from the saved offsets to its end, a batch at a time. The offsets are
    /// saved after each batch is written (not at all with `dry_run`).
    fn run_kafka(&mut self) -> Result<Stats, SyncError> {
        let mut stats = Stats::default();
        loop {
            let Some(source) = self.kafka.as_mut() else {
                return Err(SyncError::Local(
                    "sync: the Kafka source was not attached".to_owned(),
                ));
            };
            let batch = source
                .poll(&self.checkpoint.offsets, self.config.page_size)
                .map_err(SyncError::Platform)?;
            stats.malformed += batch.malformed;
            stats.read += batch.read;
            self.position = format!("topic offsets {:?}", self.checkpoint.offsets);
            if batch.malformed > 0 {
                self.tally.dead.push((
                    None,
                    "malformed".to_owned(),
                    format!(
                        "{} messages skipped: not JSON or no customer id",
                        batch.malformed
                    ),
                ));
            }
            self.apply_page(&batch.events, &mut stats)?;
            stats.pages += 1;
            if self.guard.dry_run() {
                // A dry run reads once; it must not loop on offsets it does not keep.
                return Ok(stats);
            }
            self.checkpoint.offsets = batch.offsets.clone();
            self.save()?;
            if !batch.more || batch.read == 0 {
                return Ok(stats);
            }
        }
    }

    fn apply_page(&mut self, events: &[Value], stats: &mut Stats) -> Result<(), SyncError> {
        let dry = self.guard.dry_run();
        let mut gone: Vec<String> = Vec::new();
        let mut pending: Vec<(String, String, serde_json::Map<String, Value>, String)> = Vec::new();
        for e in events {
            let Some(id) = e["id"].as_str() else { continue };
            if e["type"] == "remove" {
                gone.push(id.to_owned());
                continue;
            }
            let record = Record {
                id: id.to_owned(),
                attributes: e["attributes"].as_object().cloned().unwrap_or_default(),
            };
            match self.guard.check(&record) {
                Verdict::Pass {
                    id,
                    text,
                    metadata,
                    hash,
                    ..
                } => pending.push((id, text, metadata, hash)),
                Verdict::Unchanged { .. } => stats.unchanged += 1,
                // A customer who now breaks a rule must not keep an old vector either.
                Verdict::Blocked { id, reason, detail } => {
                    stats.blocked += 1;
                    *self
                        .tally
                        .by_reason
                        .entry(reason.name().to_owned())
                        .or_default() += 1;
                    self.tally
                        .dead
                        .push((Some(id.clone()), reason.name().to_owned(), detail));
                    gone.push(id);
                }
            }
        }
        if dry {
            stats.upserted += pending.len() as u64;
            stats.removed += gone.len() as u64;
            return Ok(());
        }
        if !pending.is_empty() {
            let texts: Vec<String> = pending.iter().map(|p| p.1.clone()).collect();
            let vectors = match &mut self.budget {
                Some(b) => embed_within(b, &self.embedder, &texts).map_err(|e| match e {
                    Refused::Budget(s) => SyncError::Budget(s),
                    Refused::Provider(e) => SyncError::Embed(e),
                })?,
                None => self.embedder.embed(&texts).map_err(SyncError::Embed)?,
            };
            let points: Vec<Point> = pending
                .iter()
                .zip(vectors)
                .map(|((id, _, metadata, hash), vector)| Point {
                    id: id.clone(),
                    vector,
                    metadata: metadata.clone(),
                    hash: hash.clone(),
                })
                .collect();
            self.target.upsert(&points).map_err(SyncError::Target)?;
            for p in &points {
                self.guard.mark_written(&p.id, &p.hash);
                self.tally.written.push((p.id.clone(), p.hash.clone()));
            }
            stats.upserted += points.len() as u64;
        }
        if !gone.is_empty() {
            self.target.delete(&gone).map_err(SyncError::Target)?;
            for id in &gone {
                self.guard.forget(id);
            }
            self.tally.removed.extend(gone.iter().cloned());
            stats.removed += gone.len() as u64;
        }
        Ok(())
    }

    /// Removes every point whose customer the platform no longer lists as eligible: erased,
    /// merged away, or withdrawn while this service was not looking. Returns how many.
    ///
    /// # Errors
    /// When the platform or the database stops it.
    pub fn sweep(&mut self) -> Result<u64, SyncError> {
        if self.config.kafka.is_some() {
            // The platform does not list these customers; a topic removes by tombstone.
            return Ok(0);
        }
        self.prepare()?;
        let purpose = self.config.purpose.clone().unwrap_or_default();
        // The database first, the platform second: whatever was written in between is not a
        // candidate, so it cannot be taken for a stranger.
        let held: Vec<String> = self
            .target
            .all_entries()
            .map_err(SyncError::Target)?
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        let mut eligible: HashSet<String> = HashSet::new();
        let mut cursor: Option<String> = None;
        loop {
            let mut q = format!(
                "/v1/feed/ids?workspace={}&purpose={}&limit=500",
                urlencode(&self.platform.workspace),
                urlencode(&purpose),
            );
            if let Some(c) = &cursor {
                q.push_str("&after=");
                q.push_str(&urlencode(c));
            }
            let page = self.get(&q)?;
            eligible.extend(
                page["ids"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|v| v.as_str().map(str::to_owned)),
            );
            match page["next"].as_str() {
                Some(n) => cursor = Some(n.to_owned()),
                None => break,
            }
        }
        let strangers: Vec<String> = held
            .into_iter()
            .filter(|id| !eligible.contains(id))
            .collect();
        if !self.guard.dry_run() {
            for chunk in strangers.chunks(500) {
                self.target.delete(chunk).map_err(SyncError::Target)?;
                for id in chunk {
                    self.guard.forget(id);
                }
            }
        }
        Ok(strangers.len() as u64)
    }
}
