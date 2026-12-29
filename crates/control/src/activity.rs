//! The activity feed (E17-7): what happened lately, in one list, from the
//! audit log, failed ingestion runs and records waiting in quarantine.
//!
//! The feed names no people: it shows what happened and to what, so a viewer
//! can read it without the audit permission.

use crate::customers::valid_workspace;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// The longest failure message in a feed item.
const MAX_ERROR: usize = 200;
/// An agent that has been quiet this long, with work waiting this long, is an alert (E36-26).
const AGENT_ALERT_MINUTES: i64 = 10;
/// A client key's expiry is announced this many days ahead (E39-5).
const KEY_NOTICE_DAYS: i32 = 14;
/// An expired key stays in the feed this many days.
const KEY_EXPIRED_DAYS: i32 = 7;
/// Quarantined records count as a breach when this recent.
const REJECT_WINDOW_HOURS: i64 = 24;

/// A sentence for an audit action, or `None` for ones not worth a feed line.
#[must_use]
pub fn describe(action: &str, outcome: &str) -> Option<String> {
    if action == "audit.read" || outcome == "allowed" {
        return None;
    }
    let what = action.replace(['.', '_'], " ");
    Some(match outcome {
        "failed" => format!("{what} failed"),
        "denied" => format!("{what} was refused"),
        _ => what,
    })
}

fn cap(mut text: String) -> String {
    if text.len() > MAX_ERROR {
        let mut end = MAX_ERROR;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    text
}

impl Control {
    /// Agents that are offline while jobs wait for them: one error item per agent, dated when
    /// it became so (ten minutes after the later of its last call and its oldest waiting job),
    /// so a digest reports it once and a new outage is a new item. It goes away when the agent
    /// is heard from again or the work is gone.
    fn agent_items(
        &mut self,
        s: &str,
        workspace: &str,
    ) -> Result<Vec<(DateTime<Utc>, Value)>, Diagnostic> {
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT g.name, count(j.id), min(j.created_at),
                            greatest(coalesce(g.last_seen_at, g.created_at), coalesce(g.reported_at, g.created_at))
                     FROM {s}.agents g
                     JOIN {s}.pipelines p ON p.agent_id = g.id
                     JOIN {s}.jobs j ON j.pipeline = p.name AND j.state = 'queued' AND j.run_after <= now()
                     WHERE g.workspace = $1 AND g.revoked_at IS NULL
                     GROUP BY g.id, g.name
                     HAVING greatest(coalesce(g.last_seen_at, g.created_at), coalesce(g.reported_at, g.created_at))
                                < now() - make_interval(mins => {AGENT_ALERT_MINUTES}::int)
                        AND min(j.created_at) < now() - make_interval(mins => {AGENT_ALERT_MINUTES}::int)"
                ),
                &[&workspace],
            )
            .map_err(|e| db_error("activity", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                let (name, waiting): (String, i64) = (r.get(0), r.get(1));
                let (oldest, heard): (DateTime<Utc>, DateTime<Utc>) = (r.get(2), r.get(3));
                let at = oldest.max(heard) + chrono::Duration::minutes(AGENT_ALERT_MINUTES);
                (
                    at,
                    json!({
                        "kind": "agent_offline", "level": "error", "at": at.to_rfc3339(),
                        "text": format!("Agent {name} is offline and {waiting} job(s) are waiting for it"),
                        "agent": name, "count": waiting,
                    }),
                )
            })
            .collect())
    }

    /// Client API keys that expire within two weeks, or did in the last week (E39-5). The
    /// warning is dated when the key entered the two weeks (or was made, if later), so the
    /// feed's email and webhook delivery sends it once, and the expiry once more.
    fn key_items(
        &mut self,
        s: &str,
        workspace: &str,
    ) -> Result<Vec<(DateTime<Utc>, Value)>, Diagnostic> {
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT id, name, created_at, expires_at FROM {s}.customer_keys
                     WHERE workspace = $1 AND revoked_at IS NULL AND expires_at IS NOT NULL
                       AND expires_at > now() - make_interval(days => $3)
                       AND greatest(expires_at - make_interval(days => $2), created_at) <= now()"
                ),
                &[&workspace, &KEY_NOTICE_DAYS, &KEY_EXPIRED_DAYS],
            )
            .map_err(|e| db_error("activity", &e))?;
        let now = Utc::now();
        let mut out = Vec::new();
        for r in &rows {
            let (id, name): (String, String) = (r.get(0), r.get(1));
            let (created, expires): (DateTime<Utc>, DateTime<Utc>) = (r.get(2), r.get(3));
            if expires <= now {
                out.push((
                    expires,
                    json!({
                        "kind": "key_expired", "level": "error", "at": expires.to_rfc3339(),
                        "text": format!("API key {name} expired; anything using it is refused. Make a new key and replace it"),
                        "key": id, "name": name, "expires_at": expires.to_rfc3339(),
                    }),
                ));
            } else {
                let at =
                    (expires - chrono::Duration::days(i64::from(KEY_NOTICE_DAYS))).max(created);
                let days = (expires - now).num_days();
                out.push((
                    at,
                    json!({
                        "kind": "key_expiring", "level": "warning", "at": at.to_rfc3339(),
                        "text": format!(
                            "API key {name} expires {}; make a new key and replace it before then",
                            if days < 1 { "within a day".to_owned() } else { format!("in {days} day(s)") }
                        ),
                        "key": id, "name": name, "expires_at": expires.to_rfc3339(),
                    }),
                ));
            }
        }
        Ok(out)
    }

    /// The newest activity first, at most `limit` items.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad workspace; a database diagnostic.
    pub fn activity(&mut self, workspace: &str, limit: usize) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(
                Diagnostic::invalid("workspace", "lower-case letters, digits, '-' or '_'")
                    .with_code("PLAT-DSRC-001"),
            );
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let take = i64::try_from(limit).unwrap_or(50);
        let mut items: Vec<(DateTime<Utc>, Value)> = Vec::new();

        let rows = self
            .client
            .query(
                &format!(
                    "SELECT at, action, resource, outcome FROM {s}.audit_log
                     WHERE outcome IN ('succeeded', 'failed', 'denied') AND action <> 'audit.read'
                       AND detail ~ ('(^|[^a-z0-9_-])' || $2 || '([^a-z0-9_-]|$)')
                     ORDER BY id DESC LIMIT $1"
                ),
                &[&take, &workspace],
            )
            .map_err(|e| db_error("activity", &e))?;
        for r in &rows {
            let (at, action, resource, outcome): (DateTime<Utc>, String, String, String) =
                (r.get(0), r.get(1), r.get(2), r.get(3));
            if let Some(text) = describe(&action, &outcome) {
                let level = if outcome == "succeeded" {
                    "info"
                } else {
                    "warning"
                };
                items.push((
                    at,
                    json!({
                        "kind": "audit", "level": level, "at": at.to_rfc3339(),
                        "text": text, "resource": resource,
                    }),
                ));
            }
        }

        let rows = self
            .client
            .query(
                &format!(
                    "SELECT finished_at, pipeline, error FROM {s}.jobs
                     WHERE state = 'failed' AND finished_at IS NOT NULL AND pipeline LIKE $1
                     ORDER BY finished_at DESC LIMIT $2"
                ),
                &[&format!("ingest-{workspace}-%"), &take],
            )
            .map_err(|e| db_error("activity", &e))?;
        for r in &rows {
            let at: DateTime<Utc> = r.get(0);
            let pipeline: String = r.get(1);
            let source = pipeline
                .strip_prefix(&format!("ingest-{workspace}-"))
                .unwrap_or(&pipeline)
                .to_owned();
            items.push((
                at,
                json!({
                    "kind": "sync_failed", "level": "error", "at": at.to_rfc3339(),
                    "text": format!("Sync of {source} failed"), "source": source,
                    "reason": cap(r.get::<_, Option<String>>(2).unwrap_or_default()),
                }),
            ));
        }

        let rows = self
            .client
            .query(
                &format!(
                    "SELECT source, count(*), max(at) FROM {s}.customer_rejects
                     WHERE workspace = $1 AND status = 'open'
                       AND at > now() - make_interval(hours => {REJECT_WINDOW_HOURS})
                     GROUP BY source ORDER BY max(at) DESC LIMIT $2"
                ),
                &[&workspace, &take],
            )
            .map_err(|e| db_error("activity", &e))?;
        for r in &rows {
            let source: String = r.get(0);
            let count: i64 = r.get(1);
            let at: DateTime<Utc> = r.get(2);
            items.push((
                at,
                json!({
                    "kind": "quality_breach", "level": "warning", "at": at.to_rfc3339(),
                    "text": format!("{count} failed records waiting in {source}"),
                    "source": source, "count": count,
                }),
            ));
        }

        items.extend(self.freshness_items(workspace)?);
        items.extend(self.agent_items(&s, workspace)?);
        items.extend(self.key_items(&s, workspace)?);

        items.sort_by_key(|i| std::cmp::Reverse(i.0));
        items.truncate(limit);
        Ok(items.into_iter().map(|i| i.1).collect())
    }

    /// The feed with what `subject` has not seen marked (`unread`), and the time they last
    /// marked the feed as seen.
    ///
    /// # Errors
    /// As for [`Control::activity`].
    pub fn activity_for(
        &mut self,
        workspace: &str,
        subject: &str,
        limit: usize,
    ) -> Result<Value, Diagnostic> {
        let items = self.activity(workspace, limit)?;
        let s = self.s().to_owned();
        let seen: Option<DateTime<Utc>> = self
            .client
            .query_opt(
                &format!(
                    "SELECT seen_at FROM {s}.activity_seen WHERE workspace = $1 AND subject = $2"
                ),
                &[&workspace, &subject],
            )
            .map_err(|e| db_error("read activity seen", &e))?
            .map(|r| r.get(0));
        let mut unread = 0;
        let marked: Vec<Value> = items
            .into_iter()
            .map(|mut i| {
                let at = i["at"]
                    .as_str()
                    .and_then(|t| t.parse::<DateTime<Utc>>().ok());
                let new = seen.is_none_or(|s| at.is_some_and(|a| a > s));
                if new {
                    unread += 1;
                }
                i["unread"] = json!(new);
                i
            })
            .collect();
        Ok(json!({
            "items": marked,
            "unread": unread,
            "seen_at": seen.map(|t| t.to_rfc3339()),
        }))
    }

    /// Marks everything up to now as seen by `subject`.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad workspace; a database diagnostic.
    pub fn mark_activity_seen(
        &mut self,
        workspace: &str,
        subject: &str,
    ) -> Result<DateTime<Utc>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(
                Diagnostic::invalid("workspace", "lower-case letters, digits, '-' or '_'")
                    .with_code("PLAT-DSRC-001"),
            );
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        self.client
            .query_one(
                &format!(
                    "INSERT INTO {s}.activity_seen (workspace, subject, seen_at) VALUES ($1, $2, now())
                     ON CONFLICT (workspace, subject) DO UPDATE SET seen_at = now() RETURNING seen_at"
                ),
                &[&workspace, &subject],
            )
            .map(|r| r.get(0))
            .map_err(|e| db_error("mark activity seen", &e))
    }

    /// One feed item for each source that has gone quiet for longer than its
    /// freshness SLA, dated from when it became late.
    fn freshness_items(
        &mut self,
        workspace: &str,
    ) -> Result<Vec<(DateTime<Utc>, Value)>, Diagnostic> {
        let mut items = Vec::new();
        // Sources that have gone quiet for longer than their freshness SLA.
        for h in self.source_health(workspace)? {
            if h["sla_breached"] != true {
                continue;
            }
            let (Some(source), Some(last), Some(sla)) = (
                h["name"].as_str(),
                h["last_sync_at"]
                    .as_str()
                    .and_then(|t| t.parse::<DateTime<Utc>>().ok()),
                h["freshness_sla_hours"].as_i64(),
            ) else {
                continue;
            };
            let late = last + chrono::Duration::hours(sla);
            items.push((
                late,
                json!({
                    "kind": "freshness_breach", "level": "warning", "at": late.to_rfc3339(),
                    "text": format!("{source} has had no data for over {sla} hours"),
                    "source": source, "sla_hours": sla, "overdue_hours": h["overdue_hours"],
                }),
            ));
        }
        // A run that landed far fewer rows than the source's recent average (E31-1).
        for h in self.source_health(workspace)? {
            let v = &h["volume"];
            if v["breached"] != true {
                continue;
            }
            let Some(source) = h["name"].as_str() else {
                continue;
            };
            let at = h["last_run_ok_at"]
                .as_str()
                .and_then(|t| t.parse::<DateTime<Utc>>().ok())
                .unwrap_or_else(Utc::now);
            items.push((
                at,
                json!({
                    "kind": "volume_drop", "level": "warning", "at": at.to_rfc3339(),
                    "text": format!("{source} landed {} rows in its last run, {}% of its recent average", v["latest"], v["percent"]),
                    "source": source, "latest": v["latest"], "average": v["average"], "floor_percent": v["floor_percent"],
                }),
            ));
        }
        // A column added, dropped or retyped on a catalogued dataset, until someone reviews it (E31-2).
        for c in self.schema_changes(false)?.into_iter().take(20) {
            let at = c["seen_at"]
                .as_str()
                .and_then(|t| t.parse::<DateTime<Utc>>().ok())
                .unwrap_or_else(Utc::now);
            let (kind, column, dataset) = (&c["kind"], &c["column"], &c["dataset"]);
            items.push((
                at,
                json!({
                    "kind": "schema_change", "level": "warning", "at": at.to_rfc3339(),
                    "text": format!("{dataset}: column {column} {kind}"),
                    "dataset": dataset, "change": kind, "column": column, "id": c["id"],
                }),
            ));
        }
        Ok(items)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audit_actions_read_as_sentences_and_noise_is_dropped() {
        assert_eq!(
            describe("source.pause", "succeeded").as_deref(),
            Some("source pause")
        );
        assert_eq!(
            describe("quality.dismiss", "failed").as_deref(),
            Some("quality dismiss failed")
        );
        assert_eq!(
            describe("writekey.create", "denied").as_deref(),
            Some("writekey create was refused")
        );
        assert_eq!(describe("audit.read", "succeeded"), None);
        assert_eq!(describe("source.pause", "allowed"), None);
    }

    #[test]
    fn long_reasons_are_cut_on_a_character_boundary() {
        let text = "é".repeat(300);
        let cut = cap(text);
        assert!(cut.len() <= MAX_ERROR && cut.chars().all(|c| c == 'é'));
    }
}
