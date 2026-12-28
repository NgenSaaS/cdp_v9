//! What the control database knows for metrics (E10-2): run outcomes,
//! volumes and durations per pipeline, the queue, freshness and schedules.
//! Taken from the database at scrape time, so every worker replica is
//! counted once and a restart loses nothing.
use crate::{Control, db_error};
use platform_core::Diagnostic;

/// Upper bounds of the run-duration histogram, in seconds.
pub const DURATION_BUCKETS: [f64; 9] =
    [1.0, 5.0, 15.0, 60.0, 300.0, 900.0, 1800.0, 3600.0, 10800.0];

/// Totals for one pipeline.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PipelineTotals {
    pub pipeline: String,
    pub succeeded: i64,
    pub failed: i64,
    pub cancelled: i64,
    pub rows_read: i64,
    pub rows_written: i64,
    pub bytes_written: i64,
    /// Finished runs (succeeded or failed) at or under each bucket bound.
    pub duration_buckets: Vec<i64>,
    pub duration_count: i64,
    pub duration_sum: f64,
    /// Seconds since the epoch of the last successful run.
    pub last_success: Option<f64>,
    /// Seconds past the schedule's next fire time, for enabled schedules.
    pub schedule_overdue: Option<f64>,
    pub schedule_enabled: Option<bool>,
}

/// One scrape's worth.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Snapshot {
    pub pipelines: Vec<PipelineTotals>,
    pub queued: i64,
    pub running: i64,
    /// How long the oldest runnable queued job has waited, in seconds.
    pub queue_lag: f64,
    /// Refused requests in the audit log.
    pub denied: i64,
    pub now: f64,
    /// What each workspace's collection channels took in, all time (E19-5).
    pub ingest: Vec<IngestTotals>,
    /// How far behind the broker each event stream is, in messages (E19-4).
    pub stream_lags: Vec<(String, String, i64)>,
    /// Worker slots alive (polled in the last two minutes, or holding a lease) and busy (E39-1).
    pub slots_total: i64,
    pub slots_busy: i64,
    /// Jobs reclaimed from a worker whose lease ran out, all time.
    pub lease_reaps: i64,
    /// Connections to the control database's database, and the server's limit.
    pub connections: i64,
    pub connections_max: i64,
    /// Size of the control database's database on disk.
    pub database_bytes: i64,
    /// Seconds since the oldest audit entry not yet in the archive was written (0 when all are
    /// shipped); `None` when nothing was ever shipped (E39-2).
    pub audit_unshipped_age: Option<f64>,
}

/// Collection totals for one workspace and channel.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct IngestTotals {
    pub workspace: String,
    pub channel: String,
    pub accepted: i64,
    pub duplicates: i64,
    pub invalid_batches: i64,
    pub rate_limited: i64,
}

impl Control {
    /// Reads the metrics snapshot.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn metrics(&mut self) -> Result<Snapshot, Diagnostic> {
        let s = self.s().to_owned();
        let bounds: Vec<f64> = DURATION_BUCKETS.to_vec();
        let rows = self
            .client
            .query(
                &format!(
                    "WITH runs AS (
                         SELECT pipeline, state, rows_read, rows_written, bytes_written,
                                extract(epoch FROM finished_at - started_at)::float8 AS seconds,
                                finished_at
                         FROM {s}.jobs)
                     SELECT p.name,
                            count(*) FILTER (WHERE r.state = 'succeeded'),
                            count(*) FILTER (WHERE r.state = 'failed'),
                            count(*) FILTER (WHERE r.state = 'cancelled'),
                            coalesce(sum(r.rows_read), 0)::int8,
                            coalesce(sum(r.rows_written), 0)::int8,
                            coalesce(sum(r.bytes_written), 0)::int8,
                            array(SELECT count(*) FILTER (WHERE r2.seconds <= b)
                                  FROM unnest($1::float8[]) AS b
                                  LEFT JOIN runs r2 ON r2.pipeline = p.name
                                       AND r2.state IN ('succeeded', 'failed')
                                       AND r2.seconds IS NOT NULL
                                  GROUP BY b ORDER BY b),
                            count(r.seconds) FILTER (WHERE r.state IN ('succeeded', 'failed')),
                            coalesce(sum(r.seconds) FILTER (WHERE r.state IN ('succeeded', 'failed')), 0),
                            extract(epoch FROM max(r.finished_at) FILTER (WHERE r.state = 'succeeded'))::float8,
                            CASE WHEN sc.enabled
                                 THEN greatest(extract(epoch FROM now() - sc.next_fire_at), 0)::float8
                            END,
                            sc.enabled
                     FROM {s}.pipelines p
                     LEFT JOIN runs r ON r.pipeline = p.name
                     LEFT JOIN {s}.schedules sc ON sc.pipeline = p.name
                     GROUP BY p.name, sc.enabled, sc.next_fire_at
                     ORDER BY p.name"
                ),
                &[&bounds],
            )
            .map_err(|e| db_error("metrics", &e))?;
        let pipelines = rows
            .iter()
            .map(|row| PipelineTotals {
                pipeline: row.get(0),
                succeeded: row.get(1),
                failed: row.get(2),
                cancelled: row.get(3),
                rows_read: row.get(4),
                rows_written: row.get(5),
                bytes_written: row.get(6),
                duration_buckets: row.get(7),
                duration_count: row.get(8),
                duration_sum: row.get(9),
                last_success: row.get(10),
                schedule_overdue: row.get(11),
                schedule_enabled: row.get(12),
            })
            .collect();
        let queue = self
            .client
            .query_one(
                &format!(
                    "SELECT count(*) FILTER (WHERE state = 'queued'),
                            count(*) FILTER (WHERE state = 'running'),
                            coalesce(extract(epoch FROM now() - min(run_after)
                                FILTER (WHERE state = 'queued' AND run_after <= now())), 0)::float8,
                            extract(epoch FROM now())::float8
                     FROM {s}.jobs"
                ),
                &[],
            )
            .map_err(|e| db_error("metrics", &e))?;
        let denied: i64 = self
            .client
            .query_one(
                &format!("SELECT count(*) FROM {s}.audit_log WHERE outcome = 'denied'"),
                &[],
            )
            .map_err(|e| db_error("metrics", &e))?
            .get(0);
        let ingest = self.ingest_totals()?;
        let stream_lags = self.stream_lags()?;
        let load = self.load()?;
        Ok(Snapshot {
            slots_total: load[0],
            slots_busy: load[1],
            lease_reaps: load[2],
            connections: load[3],
            connections_max: load[4],
            database_bytes: load[5],
            audit_unshipped_age: self.audit_unshipped_age()?,
            ingest,
            stream_lags,
            pipelines,
            queued: queue.get(0),
            running: queue.get(1),
            queue_lag: queue.get(2),
            now: queue.get(3),
            denied,
        })
    }

    fn audit_unshipped_age(&mut self) -> Result<Option<f64>, Diagnostic> {
        let s = self.s().to_owned();
        let row = self
            .client
            .query_opt(
                &format!(
                    "SELECT coalesce(extract(epoch FROM now() - min(a.at)), 0)::float8
                     FROM {s}.counters c LEFT JOIN {s}.audit_log a ON a.id > c.value
                     WHERE c.name = 'audit_shipped'
                     GROUP BY c.name"
                ),
                &[],
            )
            .map_err(|e| db_error("metrics", &e))?;
        Ok(row.map(|r| r.get(0)))
    }

    /// Worker slots alive and busy, lease reaps, connections, their limit and the database
    /// size (E39-1).
    fn load(&mut self) -> Result<[i64; 6], Diagnostic> {
        let s = self.s().to_owned();
        let row = self
            .client
            .query_one(
                &format!(
                    "SELECT (SELECT count(*) FROM (
                                SELECT slot FROM {s}.worker_slots WHERE seen_at > now() - interval '2 minutes'
                                UNION
                                SELECT lease_owner FROM {s}.jobs
                                WHERE state = 'running' AND lease_until > now() AND lease_owner IS NOT NULL) t),
                            (SELECT count(*) FROM {s}.jobs WHERE state = 'running' AND lease_until > now()),
                            coalesce((SELECT value FROM {s}.counters WHERE name = 'lease_reaps'), 0),
                            (SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()),
                            current_setting('max_connections')::int8,
                            pg_database_size(current_database())"
                ),
                &[],
            )
            .map_err(|e| db_error("metrics", &e))?;
        Ok([
            row.get(0),
            row.get(1),
            row.get(2),
            row.get(3),
            row.get(4),
            row.get(5),
        ])
    }
}
