//! Scored matching against stored profiles, and its review queue (E21-5,
//! E21-6, E21-8): find pairs of profiles that look alike, queue them with the
//! evidence for a person to approve or reject, and (only if a workspace asks
//! for it) merge the surest ones without a person. Every decision is logged,
//! can be unmerged, and is kept as a label so precision and recall can be read
//! off real decisions.
//!
//! Candidates are found by blocking: profiles that share a coarse key (the
//! same surname and postcode, the same birth date and surname, the same last
//! seven phone digits, the same birth date and first initial, the same birth
//! date and postcode, the same birth date and first two letters of the surname)
//! are compared pair by pair. Two profiles that share none of these are never
//! compared, so a person with a changed birth date, postcode and phone and a
//! misspelt surname is missed; blocking trades recall for speed. A block bigger than [`BLOCK_MAX`] is skipped, like an oversized
//! identity key, because it names a crowd and not a person. Only profiles that
//! came from source records are compared: a profile written straight through
//! the API has nothing to rebuild it from after a merge.
use crate::customers::{mask_attributes, valid_workspace};
use crate::identity::rebuild_profile;
use crate::matching::{
    Config, FIELDS, Scored, agreement, best_threshold, fit_weights, precision_recall, score_pair,
};
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Map, Value, json};
use std::collections::{BTreeSet, HashMap, HashSet};

/// The most profiles in a block that is compared.
pub const BLOCK_MAX: i64 = 25;
/// Candidates one listing returns, at most.
pub const MAX_LIST: i64 = 100;
/// Labelled pairs one import takes, at most.
pub const MAX_LABELS: usize = 1000;

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("identity", message).with_code("PLAT-ID-001")
}

fn not_found(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("identity", message).with_code("PLAT-CTL-003")
}

fn plain_key(attribute: &str) -> String {
    format!("NULLIF(regexp_replace(lower(attributes->>'{attribute}'), '[^a-z0-9]', '', 'g'), '')")
}

/// SQL expressions, each giving a profile's key in one blocking scheme (or NULL).
fn schemes() -> [String; 6] {
    let dob = "NULLIF(attributes->>'birth_date', '')";
    [
        format!("{} || '|' || {}", plain_key("last_name"), plain_key("postal_code")),
        format!("{} || '|' || {dob}", plain_key("last_name")),
        "CASE WHEN length(regexp_replace(coalesce(attributes->>'phone', ''), '[^0-9]', '', 'g')) >= 7
              THEN right(regexp_replace(attributes->>'phone', '[^0-9]', '', 'g'), 7) END"
            .to_owned(),
        format!(
            "left(NULLIF(regexp_replace(lower(attributes->>'first_name'), '[^a-z]', '', 'g'), ''), 1) || '|' || {dob}"
        ),
        // These two survive a misspelt surname or a nickname.
        format!("{dob} || '|' || {}", plain_key("postal_code")),
        format!("left({}, 2) || '|' || {dob}", plain_key("last_name")),
    ]
}

fn ordered(a: &str, b: &str) -> (String, String) {
    if a < b {
        (a.to_owned(), b.to_owned())
    } else {
        (b.to_owned(), a.to_owned())
    }
}

/// A scored pair found by a scan.
#[derive(Debug)]
pub struct Found {
    pub a: String,
    pub b: String,
    pub scored: Scored,
    pub a_view: Value,
    pub b_view: Value,
}

/// What a scan did.
#[derive(Debug, PartialEq, Eq)]
pub struct Scan {
    pub blocks: usize,
    pub pairs_compared: usize,
    pub queued: usize,
    pub merged: usize,
}

fn view(attributes: &Map<String, Value>) -> Value {
    let shown: Map<String, Value> = FIELDS
        .iter()
        .filter_map(|(n, _)| attributes.get(*n).map(|v| ((*n).to_owned(), v.clone())))
        .collect();
    Value::Object(mask_attributes(&shown))
}

fn weights_json(c: &Config) -> Value {
    Value::Object(
        c.weights
            .iter()
            .map(|(n, w)| (n.clone(), json!(w)))
            .collect(),
    )
}

fn config_json(c: &Config) -> Value {
    json!({
        "review_threshold": c.review,
        "auto_threshold": c.auto,
        "weights": weights_json(c),
        "fields": FIELDS.iter().map(|(n, w)| json!({"field": n, "default_weight": w})).collect::<Vec<_>>(),
    })
}

impl Control {
    fn match_scope(&mut self, workspace: &str) -> Result<(), Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)
    }

    /// The workspace's matching configuration (the defaults until it saves one).
    ///
    /// # Errors
    /// A bad workspace name; a database diagnostic.
    pub fn match_config(&mut self, workspace: &str) -> Result<Config, Diagnostic> {
        Ok(self.match_config_row(workspace)?.0)
    }

    fn match_config_row(
        &mut self,
        workspace: &str,
    ) -> Result<(Config, Option<DateTime<Utc>>), Diagnostic> {
        self.match_scope(workspace)?;
        let s = self.s().to_owned();
        let row = self
            .client
            .query_opt(
                &format!("SELECT review, auto, weights, last_scan_at FROM {s}.match_config WHERE workspace = $1"),
                &[&workspace],
            )
            .map_err(|e| db_error("read match config", &e))?;
        let Some(r) = row else {
            return Ok((Config::default(), None));
        };
        let saved: Value = r.get(2);
        let mut config = Config::default();
        for (name, weight) in &mut config.weights {
            if let Some(w) = saved.get(name.as_str()).and_then(Value::as_f64) {
                *weight = w;
            }
        }
        config.review = r.get(0);
        config.auto = r.get(1);
        Ok((config, r.get(3)))
    }

    /// The configuration as the API shows it.
    ///
    /// # Errors
    /// As [`Control::match_config`].
    pub fn match_config_view(&mut self, workspace: &str) -> Result<Value, Diagnostic> {
        let (c, last) = self.match_config_row(workspace)?;
        let mut v = config_json(&c);
        v["last_scan_at"] = json!(last.map(|t| t.to_rfc3339()));
        Ok(v)
    }

    /// Saves thresholds and weights. A weight left out keeps its default.
    ///
    /// # Errors
    /// `PLAT-ID-001` for anything the configuration breaks; a database diagnostic.
    pub fn put_match_config(
        &mut self,
        workspace: &str,
        actor: &str,
        review: f64,
        auto: Option<f64>,
        weights: &Map<String, Value>,
    ) -> Result<Value, Diagnostic> {
        let mut config = Config::default();
        for (name, w) in weights {
            let w = w
                .as_f64()
                .ok_or_else(|| invalid(format!("weights.{name}: a number")))?;
            match config.weights.iter_mut().find(|(n, _)| n == name) {
                Some(slot) => slot.1 = w,
                None => {
                    return Err(invalid(format!(
                        "weights.{name}: not a field that is compared"
                    )));
                }
            }
        }
        config.review = review;
        config.auto = auto;
        config.check().map_err(invalid)?;
        self.match_scope(workspace)?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.match_config (workspace, review, auto, weights, updated_by) VALUES ($1, $2, $3, $4, $5)
                     ON CONFLICT (workspace) DO UPDATE SET review = EXCLUDED.review, auto = EXCLUDED.auto,
                       weights = EXCLUDED.weights, updated_by = EXCLUDED.updated_by, updated_at = now()"
                ),
                &[&workspace, &config.review, &config.auto, &weights_json(&config), &actor],
            )
            .map_err(|e| db_error("save match config", &e))?;
        self.match_config_view(workspace)
    }

    /// Scored pairs among profiles changed since `since`, best first. Pairs already
    /// separated, queued or labelled are left out; `keep` decides which scores to return.
    fn find_pairs(
        &mut self,
        workspace: &str,
        config: &Config,
        since: DateTime<Utc>,
        max_pairs: usize,
        keep: f64,
        left_out: &[&str],
    ) -> Result<(Vec<Found>, usize, usize), Diagnostic> {
        let s = self.s().to_owned();
        let db = |what: &str, e: postgres::Error| db_error(what, &e);
        let mut blocks = 0usize;
        let mut pairs: BTreeSet<(String, String)> = BTreeSet::new();
        'schemes: for key in schemes() {
            let rows = self
                .client
                .query(
                    &format!(
                        "SELECT array_agg(profile_id ORDER BY profile_id) FROM (
                           SELECT profile_id, updated_at, {key} AS k FROM {s}.customer_profiles p
                           WHERE workspace = $1 AND EXISTS (
                             SELECT 1 FROM {s}.customer_records r WHERE r.workspace = p.workspace AND r.profile_id = p.profile_id)
                         ) x WHERE k IS NOT NULL GROUP BY k
                         HAVING count(*) BETWEEN 2 AND {BLOCK_MAX} AND bool_or(updated_at > $2)"
                    ),
                    &[&workspace, &since],
                )
                .map_err(|e| db("find blocks", e))?;
            for row in rows {
                blocks += 1;
                let ids: Vec<String> = row.get(0);
                for (i, a) in ids.iter().enumerate() {
                    for b in &ids[i + 1..] {
                        pairs.insert(ordered(a, b));
                    }
                }
                if pairs.len() >= max_pairs {
                    break 'schemes;
                }
            }
        }
        let skip: HashSet<(String, String)> = {
            let mut skip = HashSet::new();
            for table in left_out {
                for r in self
                    .client
                    .query(
                        &format!("SELECT a, b FROM {s}.{table} WHERE workspace = $1"),
                        &[&workspace],
                    )
                    .map_err(|e| db("read pairs", e))?
                {
                    skip.insert((r.get(0), r.get(1)));
                }
            }
            skip
        };
        pairs.retain(|p| !skip.contains(p));
        let needed: Vec<String> = pairs
            .iter()
            .flat_map(|(a, b)| [a.clone(), b.clone()])
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let mut attributes: HashMap<String, Map<String, Value>> = HashMap::new();
        for chunk in needed.chunks(2000) {
            for r in self
                .client
                .query(
                    &format!("SELECT profile_id, attributes FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = ANY($2)"),
                    &[&workspace, &chunk],
                )
                .map_err(|e| db("read profiles", e))?
            {
                if let Value::Object(map) = r.get::<_, Value>(1) {
                    attributes.insert(r.get(0), map);
                }
            }
        }
        let compared = pairs.len();
        let mut found = Vec::new();
        for (a, b) in pairs {
            let (Some(x), Some(y)) = (attributes.get(&a), attributes.get(&b)) else {
                continue;
            };
            let scored = score_pair(x, y, config);
            if scored.score >= keep {
                found.push(Found {
                    a_view: view(x),
                    b_view: view(y),
                    a,
                    b,
                    scored,
                });
            }
        }
        found.sort_by(|p, q| {
            q.scored
                .score
                .total_cmp(&p.scored.score)
                .then_with(|| p.a.cmp(&q.a))
        });
        Ok((found, blocks, compared))
    }

    /// Finds look-alike profiles and queues them (or, with an auto threshold,
    /// merges the surest). `full` compares every profile; otherwise only the
    /// ones changed since the last scan, so a nightly batch stays small.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn scan_matches(
        &mut self,
        workspace: &str,
        actor: &str,
        full: bool,
    ) -> Result<Scan, Vec<Diagnostic>> {
        let (config, last) = self.match_config_row(workspace).map_err(|d| vec![d])?;
        let s = self.s().to_owned();
        let started: DateTime<Utc> = self
            .client
            .query_one("SELECT clock_timestamp()", &[])
            .map(|r| r.get(0))
            .map_err(|e| vec![db_error("read the clock", &e)])?;
        let since = if full {
            DateTime::<Utc>::UNIX_EPOCH
        } else {
            last.unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
        };
        let (found, blocks, compared) = self
            .find_pairs(
                workspace,
                &config,
                since,
                usize::MAX,
                config.review,
                &["identity_separations", "match_candidates", "match_labels"],
            )
            .map_err(|d| vec![d])?;
        let fail = |what: &str, e: &postgres::Error| vec![db_error(what, e)];
        let mut tx = self.client.transaction().map_err(|e| fail("begin", &e))?;
        tx.execute(
            "SELECT pg_advisory_xact_lock(hashtext($1))",
            &[&format!("identity:{workspace}")],
        )
        .map_err(|e| fail("lock", &e))?;
        let (mut queued, mut merged) = (0usize, 0usize);
        for f in &found {
            let alive: i64 = tx
                .query_one(
                    &format!("SELECT count(*) FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = ANY($2)"),
                    &[&workspace, &vec![f.a.clone(), f.b.clone()]],
                )
                .map_err(|e| fail("check profiles", &e))?
                .get(0);
            if alive != 2 {
                continue;
            }
            let auto = config.auto.is_some_and(|t| f.scored.score >= t);
            let merge_id = if auto {
                Some(merge_pair(
                    &mut tx,
                    &s,
                    workspace,
                    &f.a,
                    &f.b,
                    &format!("score:{:.3}", f.scored.score),
                )?)
            } else {
                None
            };
            let inserted = tx
                .execute(
                    &format!(
                        "INSERT INTO {s}.match_candidates (workspace, a, b, score, evidence, a_view, b_view, status, decided_by, decided_at, merge_id)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, CASE WHEN $8 = 'pending' THEN NULL ELSE now() END, $10)
                         ON CONFLICT (workspace, a, b) DO NOTHING"
                    ),
                    &[
                        &workspace, &f.a, &f.b, &f.scored.score, &f.scored.evidence(), &f.a_view, &f.b_view,
                        &if auto { "merged_auto" } else { "pending" },
                        &if auto { Some(actor) } else { None },
                        &merge_id,
                    ],
                )
                .map_err(|e| fail("queue candidate", &e))?;
            if inserted > 0 {
                if auto {
                    merged += 1;
                } else {
                    queued += 1;
                }
            }
        }
        tx.execute(
            &format!(
                "INSERT INTO {s}.match_config (workspace, review, auto, weights, updated_by, last_scan_at)
                 VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT (workspace) DO UPDATE SET last_scan_at = EXCLUDED.last_scan_at"
            ),
            &[&workspace, &config.review, &config.auto, &weights_json(&config), &actor, &started],
        )
        .map_err(|e| fail("note the scan", &e))?;
        tx.commit().map_err(|e| fail("commit", &e))?;
        Ok(Scan {
            blocks,
            pairs_compared: compared,
            queued,
            merged,
        })
    }

    /// Candidates, best score first. `after` is the `next` of the previous page.
    ///
    /// # Errors
    /// A bad status or cursor; a database diagnostic.
    pub fn match_candidates(
        &mut self,
        workspace: &str,
        status: &str,
        limit: i64,
        after: Option<&str>,
    ) -> Result<(Vec<Value>, Option<String>), Diagnostic> {
        if !["pending", "approved", "rejected", "merged_auto"].contains(&status) {
            return Err(invalid(
                "status: pending, approved, rejected or merged_auto",
            ));
        }
        self.match_scope(workspace)?;
        let limit = limit.clamp(1, MAX_LIST);
        let (score, id) = match after {
            None => (f64::INFINITY, 0_i64),
            Some(c) => c
                .split_once(':')
                .and_then(|(s, i)| Some((s.parse::<f64>().ok()?, i.parse::<i64>().ok()?)))
                .ok_or_else(|| invalid("after: not a cursor from this list"))?,
        };
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT id, a, b, score, evidence, a_view, b_view, status, created_at, decided_by, decided_at, note, merge_id
                     FROM {s}.match_candidates
                     WHERE workspace = $1 AND status = $2 AND (score < $3 OR (score = $3 AND id > $4))
                     ORDER BY score DESC, id ASC LIMIT $5"
                ),
                &[&workspace, &status, &score, &id, &(limit + 1)],
            )
            .map_err(|e| db_error("list candidates", &e))?;
        let more = i64::try_from(rows.len()).unwrap_or(i64::MAX) > limit;
        let mut out: Vec<(f64, i64, Value)> = rows
            .iter()
            .map(|r| {
                let at = |i: usize| r.get::<_, Option<DateTime<Utc>>>(i).map(|t| t.to_rfc3339());
                (
                    r.get::<_, f64>(3),
                    r.get::<_, i64>(0),
                    json!({
                        "id": r.get::<_, i64>(0), "a": r.get::<_, String>(1), "b": r.get::<_, String>(2),
                        "score": r.get::<_, f64>(3), "evidence": r.get::<_, Value>(4),
                        "a_view": r.get::<_, Value>(5), "b_view": r.get::<_, Value>(6),
                        "status": r.get::<_, String>(7), "created_at": at(8),
                        "decided_by": r.get::<_, Option<String>>(9), "decided_at": at(10),
                        "note": r.get::<_, Option<String>>(11), "merge_id": r.get::<_, Option<i64>>(12),
                    }),
                )
            })
            .collect();
        if more {
            out.pop();
        }
        let next = if more {
            out.last().map(|(s, i, _)| format!("{s}:{i}"))
        } else {
            None
        };
        Ok((out.into_iter().map(|(_, _, v)| v).collect(), next))
    }

    /// Approves (merges the pair) or rejects (keeps them apart for good) a candidate.
    /// Either way the decision becomes a label.
    ///
    /// # Errors
    /// `PLAT-CTL-003` for no such candidate; `PLAT-ID-001` when it was already
    /// decided or one of the profiles has since been merged into another.
    pub fn decide_candidate(
        &mut self,
        workspace: &str,
        id: i64,
        approve: bool,
        actor: &str,
        note: Option<&str>,
    ) -> Result<Value, Vec<Diagnostic>> {
        self.match_scope(workspace).map_err(|d| vec![d])?;
        let s = self.s().to_owned();
        let fail = |what: &str, e: &postgres::Error| vec![db_error(what, e)];
        let mut tx = self.client.transaction().map_err(|e| fail("begin", &e))?;
        tx.execute(
            "SELECT pg_advisory_xact_lock(hashtext($1))",
            &[&format!("identity:{workspace}")],
        )
        .map_err(|e| fail("lock", &e))?;
        let row = tx
            .query_opt(
                &format!("SELECT a, b, score, status FROM {s}.match_candidates WHERE workspace = $1 AND id = $2 FOR UPDATE"),
                &[&workspace, &id],
            )
            .map_err(|e| fail("read candidate", &e))?
            .ok_or_else(|| vec![not_found(format!("no candidate {id}"))])?;
        let (a, b, score, status): (String, String, f64, String) =
            (row.get(0), row.get(1), row.get(2), row.get(3));
        if status != "pending" {
            return Err(vec![invalid(format!(
                "candidate {id} was already decided ({status})"
            ))]);
        }
        let mut merge_id = None;
        if approve {
            let alive: i64 = tx
                .query_one(
                    &format!("SELECT count(*) FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = ANY($2)"),
                    &[&workspace, &vec![a.clone(), b.clone()]],
                )
                .map_err(|e| fail("check profiles", &e))?
                .get(0);
            if alive != 2 {
                return Err(vec![invalid(
                    "one of the two profiles has since been merged into another; reject this candidate",
                )]);
            }
            merge_id = Some(merge_pair(&mut tx, &s, workspace, &a, &b, "review")?);
        } else {
            tx.execute(
                &format!("INSERT INTO {s}.identity_separations (workspace, a, b, actor, reason) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING"),
                &[&workspace, &a, &b, &actor, &note.unwrap_or("rejected in the review queue")],
            )
            .map_err(|e| fail("separate", &e))?;
        }
        tx.execute(
            &format!("UPDATE {s}.match_candidates SET status = $3, decided_by = $4, decided_at = now(), note = $5, merge_id = $6 WHERE workspace = $1 AND id = $2"),
            &[&workspace, &id, &if approve { "approved" } else { "rejected" }, &actor, &note, &merge_id],
        )
        .map_err(|e| fail("record decision", &e))?;
        tx.execute(
            &format!(
                "INSERT INTO {s}.match_labels (workspace, a, b, is_match, score, source, actor) VALUES ($1, $2, $3, $4, $5, 'review', $6)
                 ON CONFLICT (workspace, a, b) DO UPDATE SET is_match = EXCLUDED.is_match, score = EXCLUDED.score, source = 'review', actor = EXCLUDED.actor, created_at = now()"
            ),
            &[&workspace, &a, &b, &approve, &score, &actor],
        )
        .map_err(|e| fail("label", &e))?;
        tx.commit().map_err(|e| fail("commit", &e))?;
        Ok(
            json!({"id": id, "status": if approve { "approved" } else { "rejected" }, "merge_id": merge_id}),
        )
    }

    /// What a proposed configuration would change, on a sample of the workspace's pairs,
    /// before it is saved (E21-8).
    ///
    /// # Errors
    /// `PLAT-ID-001` for a bad configuration; a database diagnostic.
    #[allow(clippy::many_single_char_names, clippy::too_many_lines)] // one comparison, top to bottom
    pub fn match_preview(
        &mut self,
        workspace: &str,
        proposed: &Config,
        sample: usize,
    ) -> Result<Value, Diagnostic> {
        proposed.check().map_err(invalid)?;
        let current = self.match_config(workspace)?;
        let (found, blocks, compared) = self.find_pairs(
            workspace,
            &Config {
                review: 0.5,
                auto: None,
                ..proposed.clone()
            },
            DateTime::<Utc>::UNIX_EPOCH,
            sample.clamp(1, 20_000),
            0.0,
            &["identity_separations", "match_labels"],
        )?;
        // The pairs were scored with the proposed weights; score again with the current ones.
        let band = |score: f64, c: &Config| {
            if c.auto.is_some_and(|t| score >= t) {
                "auto"
            } else if score >= c.review {
                "review"
            } else {
                "below"
            }
        };
        let mut counts = json!({"current": {"auto": 0, "review": 0, "below": 0}, "proposed": {"auto": 0, "review": 0, "below": 0}});
        let (mut newly, mut dropped, mut auto_new) = (0, 0, 0);
        let s = self.s().to_owned();
        let ids: Vec<String> = found
            .iter()
            .flat_map(|f| [f.a.clone(), f.b.clone()])
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let mut attributes: HashMap<String, Map<String, Value>> = HashMap::new();
        for chunk in ids.chunks(2000) {
            for r in self
                .client
                .query(
                    &format!("SELECT profile_id, attributes FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = ANY($2)"),
                    &[&workspace, &chunk],
                )
                .map_err(|e| db_error("read profiles", &e))?
            {
                if let Value::Object(m) = r.get::<_, Value>(1) {
                    attributes.insert(r.get(0), m);
                }
            }
        }
        for f in &found {
            let (Some(x), Some(y)) = (attributes.get(&f.a), attributes.get(&f.b)) else {
                continue;
            };
            let old = score_pair(x, y, &current).score;
            let (o, n) = (band(old, &current), band(f.scored.score, proposed));
            for (which, b) in [("current", o), ("proposed", n)] {
                let slot = &mut counts[which][b];
                *slot = json!(slot.as_i64().unwrap_or(0) + 1);
            }
            match (o, n) {
                ("below", "review") => newly += 1,
                ("review" | "auto", "below") => dropped += 1,
                ("below" | "review", "auto") => auto_new += 1,
                _ => {}
            }
        }
        Ok(json!({
            "blocks": blocks, "pairs_compared": compared, "pairs_scored": found.len(),
            "current": counts["current"], "proposed": counts["proposed"],
            "newly_queued": newly, "no_longer_queued": dropped, "newly_merged_without_review": auto_new,
        }))
    }

    /// Adds labelled pairs (same person or not) from a reviewed list. The pair is scored now,
    /// with the workspace's weights, and the score is kept with the label.
    ///
    /// # Errors
    /// `PLAT-ID-001` for a pair that names a profile that does not exist, or too many pairs.
    pub fn put_match_labels(
        &mut self,
        workspace: &str,
        actor: &str,
        labels: &[(String, String, bool)],
    ) -> Result<usize, Vec<Diagnostic>> {
        if labels.is_empty() || labels.len() > MAX_LABELS {
            return Err(vec![invalid(format!("labels: 1 to {MAX_LABELS} pairs"))]);
        }
        let config = self.match_config(workspace).map_err(|d| vec![d])?;
        let s = self.s().to_owned();
        let mut problems = Vec::new();
        let mut scored = Vec::new();
        for (i, (a, b, is_match)) in labels.iter().enumerate() {
            if a == b {
                problems.push(invalid(format!(
                    "labels[{i}]: the two profiles are the same"
                )));
                continue;
            }
            let rows = self
                .client
                .query(
                    &format!("SELECT profile_id, attributes FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = ANY($2)"),
                    &[&workspace, &vec![a.clone(), b.clone()]],
                )
                .map_err(|e| vec![db_error("read profiles", &e)])?;
            let get = |id: &str| {
                rows.iter()
                    .find(|r| r.get::<_, String>(0) == id)
                    .and_then(|r| match r.get::<_, Value>(1) {
                        Value::Object(m) => Some(m),
                        _ => None,
                    })
            };
            match (get(a), get(b)) {
                (Some(x), Some(y)) => {
                    let (lo, hi) = ordered(a, b);
                    scored.push((lo, hi, *is_match, score_pair(&x, &y, &config).score));
                }
                _ => problems.push(invalid(format!("labels[{i}]: a profile does not exist"))),
            }
        }
        if !problems.is_empty() {
            return Err(problems);
        }
        for (a, b, is_match, score) in &scored {
            self.client
                .execute(
                    &format!(
                        "INSERT INTO {s}.match_labels (workspace, a, b, is_match, score, source, actor) VALUES ($1, $2, $3, $4, $5, 'import', $6)
                         ON CONFLICT (workspace, a, b) DO UPDATE SET is_match = EXCLUDED.is_match, score = EXCLUDED.score, source = 'import', actor = EXCLUDED.actor, created_at = now()"
                    ),
                    &[&workspace, a, b, is_match, score, &actor],
                )
                .map_err(|e| vec![db_error("save label", &e)])?;
        }
        Ok(scored.len())
    }

    /// Precision and recall of the labelled pairs at a sweep of thresholds, and at the
    /// workspace's own review threshold. The scores are the ones kept with each label.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn match_quality(&mut self, workspace: &str) -> Result<Value, Diagnostic> {
        let config = self.match_config(workspace)?;
        let s = self.s().to_owned();
        let labelled: Vec<(f64, bool)> = self
            .client
            .query(
                &format!("SELECT score, is_match FROM {s}.match_labels WHERE workspace = $1"),
                &[&workspace],
            )
            .map_err(|e| db_error("read labels", &e))?
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();
        let at = |t: f64| {
            let (p, r) = precision_recall(&labelled, t);
            json!({"threshold": t, "precision": p, "recall": r})
        };
        let sweep: Vec<Value> = [0.5, 0.6, 0.7, 0.75, 0.8, 0.85, 0.9, 0.95, 0.99]
            .iter()
            .map(|t| at(*t))
            .collect();
        Ok(json!({
            "labels": labelled.len(),
            "matches": labelled.iter().filter(|(_, m)| *m).count(),
            "at_review_threshold": at(config.review),
            "at_auto_threshold": config.auto.map(at),
            "sweep": sweep,
        }))
    }

    /// Fits the match weights to the workspace's labelled pairs (E21-5) and says how the fitted
    /// weights score those same pairs against the current ones. With `apply` the weights are
    /// saved (thresholds are kept) and the labels' stored scores are made again with them.
    /// Pairs whose profiles no longer exist are skipped.
    ///
    /// # Errors
    /// `PLAT-ID-001` when there are too few labels of either kind or they tell nothing apart;
    /// a database diagnostic.
    #[allow(clippy::too_many_lines)] // one fit: read, fit, compare, maybe save
    pub fn fit_match_weights(
        &mut self,
        workspace: &str,
        actor: &str,
        apply: bool,
    ) -> Result<Value, Diagnostic> {
        let current = self.match_config(workspace)?;
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("fit match weights", &e);
        let labels: Vec<(String, String, bool)> = self
            .client
            .query(
                &format!(
                    "SELECT a, b, is_match FROM {s}.match_labels WHERE workspace = $1 ORDER BY a, b"
                ),
                &[&workspace],
            )
            .map_err(db)?
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2)))
            .collect();
        let ids: Vec<String> = labels
            .iter()
            .flat_map(|(a, b, _)| [a.clone(), b.clone()])
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let mut attributes: HashMap<String, Map<String, Value>> = HashMap::new();
        for chunk in ids.chunks(2000) {
            for r in self
                .client
                .query(
                    &format!("SELECT profile_id, attributes FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = ANY($2)"),
                    &[&workspace, &chunk],
                )
                .map_err(db)?
            {
                if let Value::Object(m) = r.get::<_, Value>(1) {
                    attributes.insert(r.get(0), m);
                }
            }
        }
        let mut pairs = Vec::new();
        let mut skipped = 0_usize;
        for (a, b, is_match) in &labels {
            match (attributes.get(a), attributes.get(b)) {
                (Some(x), Some(y)) => pairs.push((a.clone(), b.clone(), x, y, *is_match)),
                _ => skipped += 1,
            }
        }
        let examples: Vec<(Vec<bool>, bool)> = pairs
            .iter()
            .map(|(_, _, x, y, m)| (agreement(x, y), *m))
            .collect();
        let fitted_weights = fit_weights(&examples).map_err(invalid)?;
        let fitted = Config {
            weights: fitted_weights.clone(),
            ..current.clone()
        };
        fitted.check().map_err(invalid)?;
        let measure = |config: &Config| {
            let scored: Vec<(f64, bool)> = pairs
                .iter()
                .map(|(_, _, x, y, m)| (score_pair(x, y, config).score, *m))
                .collect();
            let best = best_threshold(&scored);
            json!({
                "best_threshold": best.map(|b| b.0),
                "precision": best.map(|b| b.1),
                "recall": best.map(|b| b.2),
            })
        };
        let report = json!({
            "labels_used": pairs.len(),
            "labels_skipped": skipped,
            "matches": examples.iter().filter(|(_, m)| *m).count(),
            "weights": FIELDS.iter().map(|(name, _)| {
                let at = |c: &Config| c.weights.iter().find(|(n, _)| n == name).map_or(0.0, |(_, w)| *w);
                ((*name).to_owned(), json!({"current": at(&current), "fitted": at(&fitted)}))
            }).collect::<Map<String, Value>>(),
            "current": measure(&current),
            "fitted": measure(&fitted),
            "measured_on": "the same labelled pairs the weights were fitted on, so it flatters the fit; label more pairs and read /v1/identity/match/quality after applying",
            "applied": apply,
        });
        if apply {
            let weights: Map<String, Value> = fitted_weights
                .iter()
                .map(|(n, w)| (n.clone(), json!(w)))
                .collect();
            self.put_match_config(workspace, actor, current.review, current.auto, &weights)?;
            for (a, b, x, y, _) in &pairs {
                self.client
                    .execute(
                        &format!("UPDATE {s}.match_labels SET score = $4 WHERE workspace = $1 AND a = $2 AND b = $3"),
                        &[&workspace, a, b, &score_pair(x, y, &fitted).score],
                    )
                    .map_err(db)?;
            }
        }
        Ok(report)
    }

    /// Counts for the review page.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn match_stats(&mut self, workspace: &str) -> Result<Value, Diagnostic> {
        self.match_scope(workspace)?;
        let s = self.s().to_owned();
        let mut out = json!({"pending": 0, "approved": 0, "rejected": 0, "merged_auto": 0});
        for r in self
            .client
            .query(&format!("SELECT status, count(*) FROM {s}.match_candidates WHERE workspace = $1 GROUP BY status"), &[&workspace])
            .map_err(|e| db_error("count candidates", &e))?
        {
            out[r.get::<_, String>(0)] = json!(r.get::<_, i64>(1));
        }
        Ok(out)
    }
}

/// Merges two profiles: the older one survives, the other becomes an alias and its
/// source records move. Logged like any identity merge, so it can be unmerged.
fn merge_pair(
    tx: &mut postgres::Transaction<'_>,
    s: &str,
    workspace: &str,
    a: &str,
    b: &str,
    rule: &str,
) -> Result<i64, Vec<Diagnostic>> {
    let fail = |what: &str, e: &postgres::Error| vec![db_error(what, e)];
    let group = vec![a.to_owned(), b.to_owned()];
    let survivor: String = tx
        .query_one(
            &format!("SELECT profile_id FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = ANY($2) ORDER BY created_at, profile_id LIMIT 1"),
            &[&workspace, &group],
        )
        .map_err(|e| fail("pick survivor", &e))?
        .get(0);
    let absorbed = if survivor == a { b } else { a };
    let members: Vec<Value> = tx
        .query(
            &format!("SELECT source, record_id FROM {s}.customer_records WHERE workspace = $1 AND profile_id = $2 ORDER BY source, record_id"),
            &[&workspace, &absorbed],
        )
        .map_err(|e| fail("read members", &e))?
        .iter()
        .map(|r| json!([r.get::<_, String>(0), r.get::<_, String>(1)]))
        .collect();
    tx.execute(
        &format!("UPDATE {s}.customer_records SET profile_id = $3 WHERE workspace = $1 AND profile_id = $2"),
        &[&workspace, &absorbed, &survivor],
    )
    .map_err(|e| fail("move records", &e))?;
    tx.execute(
        &format!("DELETE FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = $2"),
        &[&workspace, &absorbed],
    )
    .map_err(|e| fail("remove absorbed profile", &e))?;
    crate::segments::forget_memberships(tx, s, workspace, absorbed)
        .map_err(|e| fail("remove absorbed profile from segments", &e))?;
    tx.execute(
        &format!(
            "INSERT INTO {s}.profile_aliases (workspace, alias_id, profile_id) VALUES ($1, $2, $3)
             ON CONFLICT (workspace, alias_id) DO UPDATE SET profile_id = EXCLUDED.profile_id"
        ),
        &[&workspace, &absorbed, &survivor],
    )
    .map_err(|e| fail("alias", &e))?;
    tx.execute(
        &format!("UPDATE {s}.profile_aliases SET profile_id = $3 WHERE workspace = $1 AND profile_id = $2"),
        &[&workspace, &absorbed, &survivor],
    )
    .map_err(|e| fail("re-point aliases", &e))?;
    let id: i64 = tx
        .query_one(
            &format!("INSERT INTO {s}.identity_merges (workspace, action, rule, survivor, absorbed, members) VALUES ($1, 'merge', $2, $3, $4, $5) RETURNING id"),
            &[&workspace, &rule, &survivor, &absorbed, &Value::Array(members)],
        )
        .map_err(|e| fail("log merge", &e))?
        .get(0);
    rebuild_profile(tx, s, workspace, &survivor)?;
    Ok(id)
}
