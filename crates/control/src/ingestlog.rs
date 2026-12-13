//! The ingestion monitor's record (E19-5): what each channel took in, per
//! minute and per sender, so throughput, duplicates, refusals and lag can be
//! read back without scanning the event store.
//!
//! The only ingestion channel today is the event collection API, which is
//! synchronous: a request is either stored or refused, so there is no backlog
//! to report. Streaming ingestion (E19-4) adds a lag of its own.

use crate::customers::valid_workspace;
use crate::{Control, db_error};
use chrono::{DateTime, Duration, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// The longest window the monitor shows, in minutes (one day).
pub const MAX_MINUTES: i64 = 1440;

/// What one request adds to the record.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Delta {
    pub batches: i64,
    pub accepted: i64,
    pub duplicates: i64,
    /// Batches refused because an event was invalid.
    pub invalid_batches: i64,
    /// Batches refused by the rate limit.
    pub rate_limited: i64,
    /// Events in the refused batches.
    pub refused_events: i64,
}

fn bad(message: &str) -> Diagnostic {
    Diagnostic::invalid("ingestion", message.to_owned()).with_code("PLAT-ING-001")
}

impl Control {
    /// Adds a request's outcome to the current minute.
    ///
    /// # Errors
    /// `PLAT-ING-001` for a bad workspace; a database diagnostic.
    pub fn record_ingest(
        &mut self,
        workspace: &str,
        channel: &str,
        actor: &str,
        delta: Delta,
    ) -> Result<(), Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: use lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.ingest_stats AS t (workspace, minute, channel, actor, batches, accepted, duplicates, invalid_batches, rate_limited, refused_events, last_at)
                     VALUES ($1, date_trunc('minute', now()), $2, $3, $4, $5, $6, $7, $8, $9, now())
                     ON CONFLICT (workspace, minute, channel, actor) DO UPDATE SET
                       batches = t.batches + EXCLUDED.batches,
                       accepted = t.accepted + EXCLUDED.accepted,
                       duplicates = t.duplicates + EXCLUDED.duplicates,
                       invalid_batches = t.invalid_batches + EXCLUDED.invalid_batches,
                       rate_limited = t.rate_limited + EXCLUDED.rate_limited,
                       refused_events = t.refused_events + EXCLUDED.refused_events,
                       last_at = now()"
                ),
                &[
                    &workspace,
                    &channel,
                    &actor,
                    &delta.batches,
                    &delta.accepted,
                    &delta.duplicates,
                    &delta.invalid_batches,
                    &delta.rate_limited,
                    &delta.refused_events,
                ],
            )
            .map(|_| ())
            .map_err(|e| db_error("record ingestion", &e))
    }

    /// All-time collection totals per workspace and channel, rolled-up history included, so the
    /// numbers only ever grow (they are Prometheus counters).
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn ingest_totals(&mut self) -> Result<Vec<crate::metrics::IngestTotals>, Diagnostic> {
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("ingestion totals", &e);
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(db)?;
        let rows = self.client.query(
            &format!(
                "SELECT workspace, channel, sum(accepted)::int8, sum(duplicates)::int8,
                        sum(invalid_batches)::int8, sum(rate_limited)::int8
                 FROM {s}.ingest_stats GROUP BY workspace, channel ORDER BY 1, 2"
            ),
            &[],
        );
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[])
            .map_err(db)?;
        Ok(rows
            .map_err(db)?
            .iter()
            .map(|r| crate::metrics::IngestTotals {
                workspace: r.get(0),
                channel: r.get(1),
                accepted: r.get(2),
                duplicates: r.get(3),
                invalid_batches: r.get(4),
                rate_limited: r.get(5),
            })
            .collect())
    }

    /// Folds per-minute rows older than `keep_days` into one row per workspace, channel and
    /// sender (at the epoch, outside every monitor window), then deletes them. Totals do not
    /// change; the table stops growing. Returns the minute rows folded.
    ///
    /// # Errors
    /// `PLAT-ING-001` for fewer than 1 day; a database diagnostic.
    pub fn prune_ingest_stats(&mut self, keep_days: i64) -> Result<u64, Diagnostic> {
        if keep_days < 1 {
            return Err(bad("keep_days: at least 1"));
        }
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("prune ingestion stats", &e);
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(db)?;
        let outcome = (|| -> Result<u64, postgres::Error> {
            let mut tx = self.client.transaction()?;
            let cutoff =
                format!("date_trunc('minute', now()) - make_interval(days => {keep_days})");
            tx.execute(
                &format!(
                    "INSERT INTO {s}.ingest_stats AS t (workspace, minute, channel, actor, batches, accepted,
                            duplicates, invalid_batches, rate_limited, refused_events, last_at)
                     SELECT workspace, 'epoch'::timestamptz, channel, actor, sum(batches), sum(accepted),
                            sum(duplicates), sum(invalid_batches), sum(rate_limited), sum(refused_events), max(last_at)
                     FROM {s}.ingest_stats
                     WHERE minute > 'epoch'::timestamptz AND minute < {cutoff}
                     GROUP BY workspace, channel, actor
                     ON CONFLICT (workspace, minute, channel, actor) DO UPDATE SET
                       batches = t.batches + EXCLUDED.batches,
                       accepted = t.accepted + EXCLUDED.accepted,
                       duplicates = t.duplicates + EXCLUDED.duplicates,
                       invalid_batches = t.invalid_batches + EXCLUDED.invalid_batches,
                       rate_limited = t.rate_limited + EXCLUDED.rate_limited,
                       refused_events = t.refused_events + EXCLUDED.refused_events,
                       last_at = greatest(t.last_at, EXCLUDED.last_at)"
                ),
                &[],
            )?;
            let n = tx.execute(
                &format!(
                    "DELETE FROM {s}.ingest_stats WHERE minute > 'epoch'::timestamptz AND minute < {cutoff}"
                ),
                &[],
            )?;
            tx.commit()?;
            Ok(n)
        })();
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[])
            .map_err(db)?;
        outcome.map_err(db)
    }

    /// The last `minutes` minutes of ingestion, one entry per minute (empty
    /// minutes are zero), totals, the senders, and the lag since the last
    /// stored event.
    ///
    /// # Errors
    /// `PLAT-ING-001` for a bad workspace or window; a database diagnostic.
    pub fn ingestion_monitor(
        &mut self,
        workspace: &str,
        minutes: i64,
    ) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: use lower-case letters, digits, '-' or '_'"));
        }
        if !(1..=MAX_MINUTES).contains(&minutes) {
            return Err(bad(&format!("minutes: 1-{MAX_MINUTES}")));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("read ingestion", &e);
        let start_row = self
            .client
            .query_one(
                "SELECT date_trunc('minute', now()) - ($1::int8 - 1) * interval '1 minute', now()",
                &[&minutes],
            )
            .map_err(db)?;
        let start: DateTime<Utc> = start_row.get(0);
        let now: DateTime<Utc> = start_row.get(1);
        let rows = self
            .client
            .query(
                &format!("SELECT minute, sum(accepted)::int8, sum(duplicates)::int8, sum(invalid_batches)::int8, sum(rate_limited)::int8, sum(batches)::int8 FROM {s}.ingest_stats WHERE workspace = $1 AND minute >= $2 GROUP BY minute"),
                &[&workspace, &start],
            )
            .map_err(db)?;
        let mut by_minute: BTreeMap<DateTime<Utc>, [i64; 5]> = BTreeMap::new();
        for r in &rows {
            by_minute.insert(r.get(0), [r.get(1), r.get(2), r.get(3), r.get(4), r.get(5)]);
        }
        let mut totals = [0_i64; 5];
        let mut peak = 0_i64;
        let series: Vec<Value> = (0..minutes)
            .map(|i| {
                let at = start + Duration::minutes(i);
                let v = by_minute.get(&at).copied().unwrap_or([0; 5]);
                for (t, x) in totals.iter_mut().zip(v) {
                    *t += x;
                }
                peak = peak.max(v[0]);
                json!({"minute": at.to_rfc3339(), "accepted": v[0], "duplicates": v[1], "invalid_batches": v[2], "rate_limited": v[3]})
            })
            .collect();
        let actors = self
            .client
            .query(
                &format!("SELECT channel, actor, sum(accepted)::int8, sum(duplicates)::int8, sum(invalid_batches)::int8, sum(rate_limited)::int8, max(last_at) FROM {s}.ingest_stats WHERE workspace = $1 AND minute >= $2 GROUP BY channel, actor ORDER BY 3 DESC, 1, 2"),
                &[&workspace, &start],
            )
            .map_err(db)?;
        let last = self
            .client
            .query_one(
                &format!("SELECT max(last_at) FILTER (WHERE accepted > 0) FROM {s}.ingest_stats WHERE workspace = $1"),
                &[&workspace],
            )
            .map_err(db)?;
        let last_at: Option<DateTime<Utc>> = last.get(0);
        #[allow(clippy::cast_precision_loss)] // counts far below 2^52
        let avg = totals[0] as f64 / (minutes as f64 * 60.0);
        #[allow(clippy::cast_precision_loss)]
        let peak_rate = peak as f64 / 60.0;
        Ok(json!({
            "workspace": workspace,
            "window_minutes": minutes,
            "totals": {
                "accepted": totals[0], "duplicates": totals[1], "invalid_batches": totals[2],
                "rate_limited": totals[3], "batches": totals[4],
            },
            "avg_events_per_sec": (avg * 100.0).round() / 100.0,
            "peak_minute_events_per_sec": (peak_rate * 100.0).round() / 100.0,
            "last_event_at": last_at.map(|t| t.to_rfc3339()),
            "lag_seconds": last_at.map(|t| (now - t).num_seconds().max(0)),
            // Collection is synchronous: a batch is stored or refused, nothing waits.
            "backlog": null,
            "per_minute": series,
            "senders": actors.iter().map(|r| json!({
                "channel": r.get::<_, String>(0), "actor": r.get::<_, String>(1),
                "accepted": r.get::<_, i64>(2), "duplicates": r.get::<_, i64>(3),
                "invalid_batches": r.get::<_, i64>(4), "rate_limited": r.get::<_, i64>(5),
                "last_at": r.get::<_, DateTime<Utc>>(6).to_rfc3339(),
            })).collect::<Vec<_>>(),
        }))
    }
}
