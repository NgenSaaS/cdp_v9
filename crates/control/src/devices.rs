//! Devices and the people who share them (E33-3), read from the events already stored.
//!
//! An event that carries a `device_id` property says which device it came from. For one person
//! this module lists the devices they were seen on and the other people seen on the same
//! devices. It only reads: nothing is merged and nothing is stored, so it is a signal for a
//! person to weigh, not a decision.
//!
//! A device id is not shown; each device appears as a short fingerprint of it. A device seen
//! on more than [`MAX_SHARE`] people is a shared one (a kiosk, an office machine) and links
//! nobody. Only the last `days` of events are read (at most 365).

use crate::customers::valid_workspace;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fmt::Write;

/// The most people one device may carry and still link them.
pub const MAX_SHARE: i64 = 5;
/// The event property that names a device.
pub const PROPERTY: &str = "device_id";

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("devices", message).with_code("PLAT-DEV-001")
}

/// A short, stable label for a device id; the id itself is never returned.
fn fingerprint(workspace: &str, device: &str) -> String {
    let mut h = Sha256::new();
    h.update(workspace.as_bytes());
    h.update([0]);
    h.update(device.as_bytes());
    let mut out = String::new();
    for b in h.finalize().iter().take(6) {
        let _ = write!(out, "{b:02x}");
    }
    out
}

impl Control {
    /// The devices a person was seen on and the people who share them.
    ///
    /// # Errors
    /// `PLAT-DEV-001` for a bad workspace or id; a database diagnostic.
    pub fn devices_of(
        &mut self,
        workspace: &str,
        profile_id: &str,
        days: i64,
    ) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) || profile_id.is_empty() || profile_id.len() > 128 {
            return Err(bad("workspace and customer id: not valid"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let days = days.clamp(1, 365);
        let since = Utc::now() - chrono::Duration::days(days);
        let db = |e: postgres::Error| db_error("read devices", &e);
        let mine = self
            .client
            .query(
                &format!(
                    "WITH m AS (
                         SELECT e.properties ->> '{PROPERTY}' AS d, count(*) AS n, min(e.ts) AS first, max(e.ts) AS last
                         FROM {s}.customer_events e
                         WHERE e.workspace = $1 AND e.profile_id = $2 AND e.ts >= $3
                           AND coalesce(e.properties ->> '{PROPERTY}', '') <> ''
                         GROUP BY 1 ORDER BY max(e.ts) DESC LIMIT 50)
                     SELECT m.d, m.n, m.first, m.last,
                            (SELECT count(DISTINCT o.profile_id) FROM {s}.customer_events o
                              WHERE o.workspace = $1 AND o.ts >= $3 AND o.properties ->> '{PROPERTY}' = m.d)
                     FROM m ORDER BY m.last DESC"
                ),
                &[&workspace, &profile_id, &since],
            )
            .map_err(db)?;
        let mut devices = Vec::new();
        let mut usable: Vec<String> = Vec::new();
        for r in &mine {
            let id: String = r.get(0);
            let people: i64 = r.get(4);
            let shared = people > MAX_SHARE;
            if !shared {
                usable.push(id.clone());
            }
            devices.push(json!({
                "device": fingerprint(workspace, &id),
                "events": r.get::<_, i64>(1),
                "first_seen": r.get::<_, DateTime<Utc>>(2).to_rfc3339(),
                "last_seen": r.get::<_, DateTime<Utc>>(3).to_rfc3339(),
                "people": people,
                "shared_widely": shared,
            }));
        }
        let linked = if usable.is_empty() {
            Vec::new()
        } else {
            self.client
                .query(
                    &format!(
                        "SELECT e.profile_id, count(DISTINCT e.properties ->> '{PROPERTY}'), max(e.ts)
                         FROM {s}.customer_events e
                         WHERE e.workspace = $1 AND e.profile_id <> $2 AND e.ts >= $3
                           AND e.properties ->> '{PROPERTY}' = ANY($4)
                         GROUP BY e.profile_id ORDER BY 2 DESC, 3 DESC, 1 LIMIT 50"
                    ),
                    &[&workspace, &profile_id, &since, &usable],
                )
                .map_err(db)?
        };
        let linked: Vec<Value> = linked
            .iter()
            .map(|r| {
                json!({
                    "profile_id": r.get::<_, String>(0),
                    "shared_devices": r.get::<_, i64>(1),
                    "last_seen": r.get::<_, DateTime<Utc>>(2).to_rfc3339(),
                })
            })
            .collect();
        Ok(json!({
            "days": days,
            "property": PROPERTY,
            "max_people_per_device": MAX_SHARE,
            "devices": devices,
            "linked": linked,
        }))
    }
}
