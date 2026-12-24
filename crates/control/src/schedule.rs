//! Cron schedules in IANA time zones, and the scheduler's tick.
use crate::{Control, db_error};
use chrono::{DateTime, Duration, Utc};
use chrono_tz::Tz;
use croner::Cron;
use pipeline_model::Misfire;
use platform_core::Diagnostic;
use std::str::FromStr;

/// A fire time is on time within this delay; later, it is a misfire.
pub const MISFIRE_GRACE_SECONDS: i64 = 300;
/// The most missed fire times `catch_up` queues at once.
pub const CATCH_UP_LIMIT: usize = 100;

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("spec.schedule", message).with_code("PLAT-CTL-002")
}

/// The first fire time strictly after `after`.
///
/// # Errors
/// Returns a diagnostic for an invalid expression or time zone.
pub fn next_fire(
    cron: &str,
    timezone: &str,
    after: DateTime<Utc>,
) -> Result<DateTime<Utc>, Diagnostic> {
    let zone =
        Tz::from_str(timezone).map_err(|_| invalid(format!("unknown time zone {timezone}")))?;
    let pattern = Cron::from_str(cron).map_err(|e| invalid(format!("cron '{cron}': {e}")))?;
    pattern
        .find_next_occurrence(&after.with_timezone(&zone), false)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|e| invalid(format!("cron '{cron}' never fires: {e}")))
}

/// Which of the fire times due by `now` become jobs under `policy`.
#[must_use]
pub fn select(policy: Misfire, due: &[DateTime<Utc>], now: DateTime<Utc>) -> Vec<DateTime<Utc>> {
    let grace = Duration::seconds(MISFIRE_GRACE_SECONDS);
    let (on_time, missed): (Vec<_>, Vec<_>) = due.iter().partition(|t| now - **t <= grace);
    let mut out: Vec<DateTime<Utc>> = match policy {
        Misfire::CatchUp => missed
            .iter()
            .rev()
            .take(CATCH_UP_LIMIT)
            .rev()
            .copied()
            .collect(),
        Misfire::RunOnce if on_time.is_empty() => missed.last().copied().into_iter().collect(),
        Misfire::RunOnce | Misfire::Skip => Vec::new(),
    };
    out.extend(on_time);
    out
}

/// What one tick did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Tick {
    /// `(pipeline, fire time)` of each job queued.
    pub queued: Vec<(String, DateTime<Utc>)>,
    /// Fire times passed over by the misfire policy.
    pub skipped: usize,
    /// False when another scheduler holds the lock.
    pub leader: bool,
}

fn misfire(text: &str) -> Misfire {
    match text {
        "catch_up" => Misfire::CatchUp,
        "skip" => Misfire::Skip,
        _ => Misfire::RunOnce,
    }
}

impl Control {
    /// Queues every fire time due by `now`. Only one scheduler acts at a
    /// time; the others return with `leader: false`. A suspended customer's
    /// schedules are left alone, so nothing piles up while it is suspended;
    /// when it is active again the schedule's misfire policy decides what
    /// the missed fire times become.
    ///
    /// # Errors
    /// Returns a database or schedule diagnostic; nothing is half-applied.
    pub fn tick(&mut self, now: DateTime<Utc>) -> Result<Tick, Diagnostic> {
        let s = self.s().to_owned();
        let mut tx = self
            .client
            .transaction()
            .map_err(|e| db_error("tick", &e))?;
        let leader: bool = tx
            .query_one(
                "SELECT pg_try_advisory_xact_lock(hashtext($1))",
                &[&format!("cdp-scheduler-{s}")],
            )
            .map_err(|e| db_error("tick", &e))?
            .get(0);
        let mut tick = Tick {
            leader,
            ..Tick::default()
        };
        if !leader {
            return Ok(tick);
        }
        let due = tx
            .query(
                &format!(
                    "SELECT s.pipeline, s.cron, s.timezone, s.misfire, s.depends_on,
                            s.max_attempts, s.next_fire_at, p.version
                     FROM {s}.schedules s JOIN {s}.pipelines p ON p.name = s.pipeline
                     WHERE s.enabled AND s.next_fire_at <= $1
                       AND NOT EXISTS (SELECT 1 FROM {s}.customer_accounts a
                                       WHERE a.id = p.workspace AND a.status <> 'active')
                     ORDER BY s.pipeline FOR UPDATE OF s"
                ),
                &[&now],
            )
            .map_err(|e| db_error("tick", &e))?;
        for row in due {
            let pipeline: String = row.get(0);
            let cron: String = row.get(1);
            let timezone: String = row.get(2);
            let policy = misfire(row.get::<_, &str>(3));
            let depends_on: Vec<String> = row.get(4);
            let max_attempts: i32 = row.get(5);
            let mut fire: DateTime<Utc> = row.get(6);
            let version: i32 = row.get(7);
            let mut times = Vec::new();
            while fire <= now && times.len() < 10_000 {
                times.push(fire);
                fire = next_fire(&cron, &timezone, fire)?;
            }
            let chosen = select(policy, &times, now);
            tick.skipped += times.len() - chosen.len();
            for at in chosen {
                let inserted = tx
                    .execute(
                        &format!(
                            "INSERT INTO {s}.jobs
                                 (pipeline, version, scheduled_for, reason, depends_on, max_attempts)
                             VALUES ($1, $2, $3, 'schedule', $4, $5)
                             ON CONFLICT (pipeline, scheduled_for) DO NOTHING"
                        ),
                        &[&pipeline, &version, &at, &depends_on, &max_attempts],
                    )
                    .map_err(|e| db_error("tick", &e))?;
                if inserted > 0 {
                    tick.queued.push((pipeline.clone(), at));
                }
            }
            tx.execute(
                &format!("UPDATE {s}.schedules SET next_fire_at = $2 WHERE pipeline = $1"),
                &[&pipeline, &fire],
            )
            .map_err(|e| db_error("tick", &e))?;
        }
        tx.commit().map_err(|e| db_error("tick", &e))?;
        Ok(tick)
    }

    /// Pauses or resumes a schedule. A resumed schedule continues from now:
    /// time spent paused is not a misfire.
    ///
    /// # Errors
    /// Returns a diagnostic when the pipeline has no schedule.
    pub fn set_enabled(
        &mut self,
        pipeline: &str,
        enabled: bool,
        now: DateTime<Utc>,
    ) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        let row = self
            .client
            .query_opt(
                &format!("SELECT cron, timezone FROM {s}.schedules WHERE pipeline = $1"),
                &[&pipeline],
            )
            .map_err(|e| db_error("schedule", &e))?
            .ok_or_else(|| invalid(format!("{pipeline} has no schedule")))?;
        let next = next_fire(row.get(0), row.get(1), now)?;
        self.client
            .execute(
                &format!(
                    "UPDATE {s}.schedules SET enabled = $2,
                         next_fire_at = CASE WHEN $2 AND NOT enabled THEN $3 ELSE next_fire_at END
                     WHERE pipeline = $1"
                ),
                &[&pipeline, &enabled, &next],
            )
            .map_err(|e| db_error("schedule", &e))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn utc(y: i32, mo: u32, d: u32, h: u32, mi: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, mo, d, h, mi, 0).unwrap()
    }

    #[test]
    fn cron_runs_in_the_schedule_time_zone() {
        // 02:00 in Kolkata is 20:30 UTC the day before.
        assert_eq!(
            next_fire("0 2 * * *", "Asia/Kolkata", utc(2026, 12, 4, 12, 0)).unwrap(),
            utc(2026, 12, 4, 20, 30)
        );
        // New York changes to daylight time on 8 March 2026: 02:30 does not
        // exist that day, and 09:00 moves from 14:00 to 13:00 UTC.
        assert_eq!(
            next_fire("0 9 * * *", "America/New_York", utc(2026, 3, 7, 15, 0)).unwrap(),
            utc(2026, 3, 8, 13, 0)
        );
        assert!(next_fire("0 2 * * *", "Mars/Olympus", utc(2026, 1, 1, 0, 0)).is_err());
    }

    #[test]
    fn misfire_policies() {
        let now = utc(2026, 12, 5, 10, 0);
        let due = [
            utc(2026, 12, 5, 7, 0),
            utc(2026, 12, 5, 8, 0),
            utc(2026, 12, 5, 9, 0),
            utc(2026, 12, 5, 9, 58),
        ];
        assert_eq!(select(Misfire::CatchUp, &due, now), due);
        assert_eq!(select(Misfire::Skip, &due, now), [due[3]]);
        assert_eq!(
            select(Misfire::RunOnce, &due, now),
            [due[3]],
            "an on-time fire suffices"
        );
        assert_eq!(
            select(Misfire::RunOnce, &due[..3], now),
            [due[2]],
            "only the latest missed fire"
        );
        assert_eq!(
            select(Misfire::Skip, &due[..3], now),
            Vec::<DateTime<Utc>>::new()
        );
    }
}
