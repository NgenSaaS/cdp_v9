//! The customer event store (E16-4): append-only, one partition per day.
//!
//! Events belong to a workspace and a profile and carry a type, a time and
//! free-form properties. Writes are idempotent: an event with the same id
//! and time is stored once, so a client may retry a whole batch. A day's
//! partition is created when the first event for it arrives, and old days
//! are dropped by [`Control::drop_event_partitions_before`], which is how
//! retention is applied (archiving to Parquet is a separate story).
use crate::customers::valid_workspace;
use crate::{Control, db_error};
use chrono::{DateTime, Duration, NaiveDate, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::collections::BTreeSet;

/// The most events one write takes.
pub const MAX_BATCH: usize = 1000;
/// The most bytes of properties one event holds.
const MAX_PROPERTIES: usize = 16 * 1024;

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("event", message).with_code("PLAT-EVT-001")
}

/// An event as a client sends it.
#[derive(Clone, Debug)]
pub struct EventInput {
    /// Client-chosen id (an idempotency key); generated when absent.
    pub id: Option<String>,
    pub profile_id: String,
    pub kind: String,
    pub ts: Option<DateTime<Utc>>,
    pub properties: Value,
    pub source: Option<String>,
}

/// What to read from a profile's timeline.
#[derive(Clone, Debug, Default)]
pub struct EventQuery {
    /// Continue after this `(ts, id)`.
    pub before: Option<(DateTime<Utc>, String)>,
    /// Only events at or after this time.
    pub after: Option<DateTime<Utc>>,
    /// Only this event type.
    pub kind: Option<String>,
    /// Only events from this source (E24-7).
    pub source: Option<String>,
    pub limit: i64,
}

/// A stored event.
#[derive(Clone, Debug, PartialEq)]
pub struct Event {
    pub id: String,
    pub profile_id: String,
    pub kind: String,
    pub ts: DateTime<Utc>,
    pub properties: Value,
    pub source: Option<String>,
}

impl Event {
    /// The API document.
    #[must_use]
    pub fn view(&self) -> Value {
        json!({
            "id": self.id, "profile_id": self.profile_id, "type": self.kind,
            "ts": self.ts, "properties": self.properties, "source": self.source,
        })
    }
}

pub fn valid_kind(kind: &str) -> bool {
    !kind.is_empty()
        && kind.len() <= 64
        && kind.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'-')
        })
}

/// Checks one event; returns what the problems are, in the client's words.
pub(crate) fn check(event: &EventInput, now: DateTime<Utc>) -> Vec<String> {
    let mut out = Vec::new();
    if event.profile_id.is_empty() || event.profile_id.len() > 128 {
        out.push("profile_id: 1-128 characters".to_owned());
    }
    if !valid_kind(&event.kind) {
        out.push("type: 1-64 characters from a-z, 0-9, '_', '.', '-'".to_owned());
    }
    if event
        .id
        .as_ref()
        .is_some_and(|i| i.is_empty() || i.len() > 128)
    {
        out.push("id: 1-128 characters".to_owned());
    }
    if event.id.is_some() && event.ts.is_none() {
        // The key of an event is its id and its time: without a time of its own
        // a retry would be stamped later and stored again, silently.
        out.push("ts: required when id is given, so a retry is recognised".to_owned());
    }
    if !event.properties.is_object() && !event.properties.is_null() {
        out.push("properties: expected an object".to_owned());
    } else if event.properties.to_string().len() > MAX_PROPERTIES {
        out.push(format!("properties: more than {MAX_PROPERTIES} bytes"));
    }
    if event.ts.is_some_and(|t| t > now + Duration::days(1)) {
        out.push("ts: more than a day in the future".to_owned());
    }
    out
}

/// The result of a batch write.
#[derive(Debug, PartialEq, Eq)]
pub struct Appended {
    pub accepted: u64,
    pub duplicates: u64,
}

fn partition(day: NaiveDate) -> String {
    format!("customer_events_{}", day.format("%Y%m%d"))
}

impl Control {
    /// Appends events for a workspace. The whole batch is refused if any
    /// event is invalid (the answer lists each problem by position), so a
    /// retry is always the same batch.
    ///
    /// # Errors
    /// `PLAT-EVT-001` for an invalid workspace, an oversized batch or an
    /// invalid event; a database diagnostic.
    #[allow(clippy::too_many_lines)]
    pub fn append_events(
        &mut self,
        workspace: &str,
        events: &[EventInput],
    ) -> Result<Appended, Vec<Diagnostic>> {
        if !valid_workspace(workspace) {
            return Err(vec![invalid(
                "workspace: use 1-64 lower-case letters, digits, '-' or '_'",
            )]);
        }
        if events.is_empty() || events.len() > MAX_BATCH {
            return Err(vec![invalid(format!("send 1 to {MAX_BATCH} events"))]);
        }
        let now = Utc::now();
        let problems: Vec<Diagnostic> = events
            .iter()
            .enumerate()
            .flat_map(|(i, e)| {
                check(e, now)
                    .into_iter()
                    .map(move |p| invalid(format!("events[{i}] {p}")))
            })
            .collect();
        if !problems.is_empty() {
            return Err(problems);
        }
        let stamped: Vec<(String, DateTime<Utc>, &EventInput)> = events
            .iter()
            .enumerate()
            .map(|(i, e)| {
                let ts = e.ts.unwrap_or(now);
                let id = e.id.clone().unwrap_or_else(|| {
                    format!("e-{}-{}-{i}", ts.timestamp_micros(), std::process::id())
                });
                (id, ts, e)
            })
            .collect();
        self.client
            .execute(
                "SELECT set_config('cdp.workspace', $1, false)",
                &[&workspace],
            )
            .map_err(|e| vec![db_error("set workspace", &e)])?;
        // The tracking plan (E31-3): counted in `warn`, refused in `enforce`.
        let refused = self
            .check_tracking(workspace, events)
            .map_err(|e| vec![e])?;
        if !refused.is_empty() {
            return Err(refused
                .into_iter()
                .map(|l| invalid(format!("{l} (tracking plan)")))
                .collect());
        }
        let s = self.s().to_owned();
        let days: BTreeSet<NaiveDate> = stamped.iter().map(|(_, ts, _)| ts.date_naive()).collect();
        for day in days {
            let next = day + Duration::days(1);
            self.client
                .batch_execute(&format!(
                    "CREATE TABLE IF NOT EXISTS {s}.{p} PARTITION OF {s}.customer_events
                     FOR VALUES FROM ('{day}') TO ('{next}')",
                    p = partition(day)
                ))
                .map_err(|e| vec![db_error("create event partition", &e)])?;
        }
        let ids: Vec<&str> = stamped.iter().map(|(id, _, _)| id.as_str()).collect();
        let tss: Vec<DateTime<Utc>> = stamped.iter().map(|(_, ts, _)| *ts).collect();
        let profiles: Vec<&str> = stamped
            .iter()
            .map(|(_, _, e)| e.profile_id.as_str())
            .collect();
        let kinds: Vec<&str> = stamped.iter().map(|(_, _, e)| e.kind.as_str()).collect();
        let props: Vec<Value> = stamped
            .iter()
            .map(|(_, _, e)| {
                if e.properties.is_null() {
                    json!({})
                } else {
                    e.properties.clone()
                }
            })
            .collect();
        let sources: Vec<Option<&str>> = stamped
            .iter()
            .map(|(_, _, e)| e.source.as_deref())
            .collect();
        let inserted = self
            .client
            .execute(
                &format!(
                    "INSERT INTO {s}.customer_events (workspace, event_id, ts, profile_id, kind, properties, source)
                     SELECT $1, i, t, p, k, a, o
                     FROM unnest($2::text[], $3::timestamptz[], $4::text[], $5::text[], $6::jsonb[], $7::text[])
                          AS x(i, t, p, k, a, o)
                     ON CONFLICT DO NOTHING"
                ),
                &[&workspace, &ids, &tss, &profiles, &kinds, &props, &sources],
            )
            .map_err(|e| vec![db_error("append events", &e)])?;
        if inserted > 0 {
            // Traits that are kept live follow the new events; the events are stored either way.
            let mut who = profiles.clone();
            who.sort_unstable();
            who.dedup();
            let mut what = kinds.clone();
            what.sort_unstable();
            what.dedup();
            self.refresh_live_traits(workspace, &who, &what);
            self.mark_events_arrived(workspace);
        }
        let total = events.len() as u64;
        Ok(Appended {
            accepted: inserted,
            duplicates: total - inserted,
        })
    }

    /// A profile's events, newest first, a page at a time. Events recorded under an id that
    /// was merged into this profile are included: they are read through the alias, never
    /// rewritten, so an unmerge gives each profile its own events back (E21-3).
    ///
    /// The order is `(ts, id)` descending, so a page boundary never skips or
    /// repeats an event even when several share a time. `query.before` is the
    /// `(ts, id)` of the last event of the previous page.
    ///
    /// # Errors
    /// `PLAT-EVT-001` for an invalid workspace or event type; a database diagnostic.
    pub fn profile_events(
        &mut self,
        workspace: &str,
        profile_id: &str,
        query: &EventQuery,
    ) -> Result<Vec<Event>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid(
                "workspace: use 1-64 lower-case letters, digits, '-' or '_'",
            ));
        }
        if query
            .source
            .as_deref()
            .is_some_and(|v| v.is_empty() || v.len() > 128)
        {
            return Err(invalid("source: 1 to 128 characters"));
        }
        if query.kind.as_deref().is_some_and(|k| !valid_kind(k)) {
            return Err(invalid("type: lower-case letters, digits, '_', '.' or '-'"));
        }
        self.client
            .execute(
                "SELECT set_config('cdp.workspace', $1, false)",
                &[&workspace],
            )
            .map_err(|e| db_error("set workspace", &e))?;
        let s = self.s().to_owned();
        let (before_ts, before_id) = query
            .before
            .clone()
            .unwrap_or_else(|| (Utc::now() + Duration::days(2), String::new()));
        let unbounded = query.before.is_none();
        self.client
            .query(
                &format!(
                    "SELECT event_id, profile_id, kind, ts, properties, source
                     FROM {s}.customer_events
                     WHERE workspace = $1
                       AND (profile_id = $2 OR profile_id IN (
                             SELECT alias_id FROM {s}.profile_aliases WHERE workspace = $1 AND profile_id = $2))
                       AND ($3 OR (ts, event_id) < ($4, $5)) AND ($6::timestamptz IS NULL OR ts >= $6)
                       AND ($7::text IS NULL OR kind = $7)
                       AND ($9::text IS NULL OR source = $9)
                     ORDER BY ts DESC, event_id DESC LIMIT $8"
                ),
                &[
                    &workspace,
                    &profile_id,
                    &unbounded,
                    &before_ts,
                    &before_id,
                    &query.after,
                    &query.kind,
                    &query.limit.clamp(1, 500),
                    &query.source,
                ],
            )
            .map(|rows| {
                rows.iter()
                    .map(|r| Event {
                        id: r.get(0),
                        profile_id: r.get(1),
                        kind: r.get(2),
                        ts: r.get(3),
                        properties: r.get(4),
                        source: r.get(5),
                    })
                    .collect()
            })
            .map_err(|e| db_error("read events", &e))
    }

    /// Drops the day partitions that end on or before `day` (retention).
    /// Returns the days dropped.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn drop_event_partitions_before(
        &mut self,
        day: NaiveDate,
    ) -> Result<Vec<NaiveDate>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                "SELECT c.relname FROM pg_inherits i
                 JOIN pg_class c ON c.oid = i.inhrelid
                 JOIN pg_class p ON p.oid = i.inhparent
                 JOIN pg_namespace n ON n.oid = p.relnamespace
                 WHERE p.relname = 'customer_events' AND n.nspname = $1",
                &[&s],
            )
            .map_err(|e| db_error("list event partitions", &e))?;
        let mut dropped = Vec::new();
        for row in rows {
            let name: String = row.get(0);
            let Some(d) = name
                .strip_prefix("customer_events_")
                .and_then(|d| NaiveDate::parse_from_str(d, "%Y%m%d").ok())
            else {
                continue;
            };
            if d < day {
                self.client
                    .batch_execute(&format!("DROP TABLE {s}.{name}"))
                    .map_err(|e| db_error("drop event partition", &e))?;
                dropped.push(d);
            }
        }
        dropped.sort();
        Ok(dropped)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(kind: &str) -> EventInput {
        EventInput {
            id: None,
            profile_id: "p1".into(),
            kind: kind.into(),
            ts: None,
            properties: json!({ "n": 1 }),
            source: None,
        }
    }

    #[test]
    fn events_are_checked_before_anything_is_stored() {
        let now = Utc::now();
        assert_eq!(check(&event("order.completed"), now), [] as [String; 0]);
        assert_eq!(check(&event("Bad Type"), now).len(), 1);
        let mut e = event("ok");
        e.properties = json!([1]);
        e.ts = Some(now + Duration::days(3));
        e.profile_id = String::new();
        assert_eq!(check(&e, now).len(), 3);
        e.properties = json!({ "blob": "x".repeat(MAX_PROPERTIES) });
        assert!(check(&e, now).iter().any(|p| p.contains("bytes")));
    }

    #[test]
    fn partitions_are_named_by_day() {
        let d = NaiveDate::from_ymd_opt(2026, 12, 9).unwrap();
        assert_eq!(partition(d), "customer_events_20261209");
    }
}
