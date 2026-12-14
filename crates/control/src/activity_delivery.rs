//! Delivery of the activity feed (E17-7): a digest of what is new since the last one, per
//! workspace and channel, for the scheduler to send by webhook or email.
//!
//! The first time a workspace and channel are seen, the history is not sent: delivery starts
//! from that moment. A digest is cut at most once per `every`, holds only items at or above a
//! level, and leaves out anything that could carry a value: it names the kind, level, time and
//! the feed's own one-line text, never an error message, a record or a person. The watermark
//! moves only once the caller says the digest was delivered, so a failed send is retried.

use crate::customers::valid_workspace;
use crate::{Control, db_error};
use chrono::{DateTime, Duration, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// A digest ready to send.
#[derive(Debug)]
pub struct Digest {
    pub workspace: String,
    pub channel: String,
    /// Newest first: `kind`, `level`, `at`, `text`.
    pub items: Vec<Value>,
    /// Pass this to [`Control::activity_delivered`] once the digest has been sent.
    pub newest: DateTime<Utc>,
}

fn rank(level: &str) -> u8 {
    match level {
        "error" => 2,
        "warning" => 1,
        _ => 0,
    }
}

impl Control {
    /// The digests that are due on `channel`: at most one per workspace.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn due_activity_digests(
        &mut self,
        channel: &str,
        now: DateTime<Utc>,
        every: Duration,
        min_level: &str,
    ) -> Result<Vec<Digest>, Diagnostic> {
        let mut due = Vec::new();
        for workspace in self.event_workspaces()? {
            if !valid_workspace(&workspace) {
                continue;
            }
            self.scope(&workspace)?;
            let s = self.s().to_owned();
            let db = |e: postgres::Error| db_error("read activity delivery", &e);
            let row = self
                .client
                .query_opt(
                    &format!("SELECT delivered_until, last_sent_at FROM {s}.activity_delivery WHERE workspace = $1 AND channel = $2"),
                    &[&workspace, &channel],
                )
                .map_err(db)?;
            let Some(row) = row else {
                // Delivery starts now: the history is not sent.
                self.client
                    .execute(
                        &format!("INSERT INTO {s}.activity_delivery (workspace, channel, delivered_until, last_sent_at) VALUES ($1, $2, $3, $3) ON CONFLICT DO NOTHING"),
                        &[&workspace, &channel, &now],
                    )
                    .map_err(db)?;
                continue;
            };
            let (since, last): (DateTime<Utc>, DateTime<Utc>) = (row.get(0), row.get(1));
            if now - last < every {
                continue;
            }
            let floor = rank(min_level);
            let mut items: Vec<(DateTime<Utc>, Value)> = self
                .activity(&workspace, 100)?
                .into_iter()
                .filter_map(|i| {
                    let at = i["at"].as_str()?.parse::<DateTime<Utc>>().ok()?;
                    (at > since && rank(i["level"].as_str().unwrap_or("info")) >= floor).then(
                        || {
                            (
                                at,
                                json!({
                                    "kind": i["kind"], "level": i["level"],
                                    "at": i["at"], "text": i["text"],
                                }),
                            )
                        },
                    )
                })
                .collect();
            items.sort_by_key(|i| std::cmp::Reverse(i.0));
            let Some(newest) = items.first().map(|i| i.0) else {
                continue;
            };
            due.push(Digest {
                workspace,
                channel: channel.to_owned(),
                items: items.into_iter().map(|i| i.1).collect(),
                newest,
            });
        }
        Ok(due)
    }

    /// Records that a digest up to `until` was sent at `now`.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn activity_delivered(
        &mut self,
        workspace: &str,
        channel: &str,
        until: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<(), Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("UPDATE {s}.activity_delivery SET delivered_until = $3, last_sent_at = $4 WHERE workspace = $1 AND channel = $2"),
                &[&workspace, &channel, &until, &now],
            )
            .map_err(|e| db_error("record activity delivery", &e))?;
        Ok(())
    }
}
