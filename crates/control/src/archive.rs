//! The Parquet archive of old event days (E16-4).
//!
//! [`Control::archive_events`] moves a workspace's events for each day before
//! a cut-off out of the day partitions and into one Parquet file per
//! workspace and day (`<dir>/<workspace>/<YYYYMMDD>.parquet`, zstd), recorded
//! in `event_archives`. The file is written and renamed into place before the
//! rows leave the database, in the same transaction that records it, so an
//! event is always in one place or the other.
//!
//! An archive is a copy of event properties, so erasure has to reach it:
//! [`erase_from_archives`] rewrites every archive of the workspace without the
//! erased ids (a temporary file, then a rename) and the erasure refuses to
//! commit if a file cannot be rewritten. It reads every archive of the
//! workspace, so an erasure costs time in proportion to the archive's size.
use crate::customers::valid_workspace;
use crate::events::Event;
use crate::{Control, db_error};
use arrow::array::{Array, ArrayRef, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, Duration, NaiveDate, Utc};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use platform_core::Diagnostic;
use postgres::GenericClient;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Rows read from the database and written to a file at a time.
const CHUNK: i64 = 10_000;
/// The most archived events one lookup returns.
pub const MAX_LOOKUP: usize = 500;

fn fail(code: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("archive", message).with_code(code)
}

fn io(what: &str, e: &dyn std::fmt::Display) -> Diagnostic {
    fail("PLAT-ARC-002", format!("{what}: {e}"))
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Utf8, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new("profile_id", DataType::Utf8, false),
        Field::new("kind", DataType::Utf8, false),
        Field::new("properties", DataType::Utf8, false),
        Field::new("source", DataType::Utf8, true),
    ]))
}

fn batch(events: &[Event]) -> Result<RecordBatch, Diagnostic> {
    let text = |f: fn(&Event) -> String| -> ArrayRef {
        Arc::new(StringArray::from(events.iter().map(f).collect::<Vec<_>>()))
    };
    let columns: Vec<ArrayRef> = vec![
        text(|e| e.id.clone()),
        Arc::new(
            TimestampMicrosecondArray::from(
                events
                    .iter()
                    .map(|e| e.ts.timestamp_micros())
                    .collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        text(|e| e.profile_id.clone()),
        text(|e| e.kind.clone()),
        text(|e| e.properties.to_string()),
        Arc::new(StringArray::from(
            events.iter().map(|e| e.source.clone()).collect::<Vec<_>>(),
        )),
    ];
    RecordBatch::try_new(schema(), columns).map_err(|e| io("build a batch", &e))
}

fn events_of(b: &RecordBatch) -> Result<Vec<Event>, Diagnostic> {
    let bad = || {
        fail(
            "PLAT-ARC-002",
            "an archive file does not have the expected columns",
        )
    };
    let col = |i: usize| b.column(i).as_any().downcast_ref::<StringArray>();
    let (Some(id), Some(profile), Some(kind), Some(props), Some(source)) =
        (col(0), col(2), col(3), col(4), col(5))
    else {
        return Err(bad());
    };
    let ts = b
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(bad)?;
    (0..b.num_rows())
        .map(|i| {
            Ok(Event {
                id: id.value(i).to_owned(),
                profile_id: profile.value(i).to_owned(),
                kind: kind.value(i).to_owned(),
                ts: DateTime::from_timestamp_micros(ts.value(i)).ok_or_else(bad)?,
                properties: serde_json::from_str(props.value(i)).unwrap_or(Value::Null),
                source: (!source.is_null(i)).then(|| source.value(i).to_owned()),
            })
        })
        .collect()
}

/// Calls `each` with the events of the file, a batch at a time.
fn read_file(
    path: &Path,
    mut each: impl FnMut(Vec<Event>) -> Result<(), Diagnostic>,
) -> Result<(), Diagnostic> {
    let file = std::fs::File::open(path).map_err(|e| io("open an archive", &e))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .and_then(|b| b.with_batch_size(8192).build())
        .map_err(|e| io("read an archive", &e))?;
    for b in reader {
        each(events_of(&b.map_err(|e| io("read an archive", &e))?)?)?;
    }
    Ok(())
}

struct Out {
    writer: ArrowWriter<std::fs::File>,
    tmp: PathBuf,
    rows: u64,
}

impl Out {
    fn create(final_path: &Path) -> Result<Self, Diagnostic> {
        if let Some(dir) = final_path.parent() {
            std::fs::create_dir_all(dir).map_err(|e| io("create the archive directory", &e))?;
        }
        let tmp = final_path.with_extension("parquet.tmp");
        let file = std::fs::File::create(&tmp).map_err(|e| io("create an archive", &e))?;
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .build();
        let writer = ArrowWriter::try_new(file, schema(), Some(props))
            .map_err(|e| io("write an archive", &e))?;
        Ok(Self {
            writer,
            tmp,
            rows: 0,
        })
    }

    fn add(&mut self, events: &[Event]) -> Result<(), Diagnostic> {
        if events.is_empty() {
            return Ok(());
        }
        self.writer
            .write(&batch(events)?)
            .map_err(|e| io("write an archive", &e))?;
        self.rows += events.len() as u64;
        Ok(())
    }

    /// Closes the file and moves it to `final_path`; the size and hash.
    fn finish(self, final_path: &Path) -> Result<(u64, String), Diagnostic> {
        let file = self
            .writer
            .into_inner()
            .map_err(|e| io("write an archive", &e))?;
        file.sync_all().map_err(|e| io("sync an archive", &e))?;
        drop(file);
        std::fs::rename(&self.tmp, final_path).map_err(|e| io("place an archive", &e))?;
        let bytes = std::fs::read(final_path).map_err(|e| io("read an archive back", &e))?;
        Ok((
            bytes.len() as u64,
            Sha256::digest(&bytes)
                .iter()
                .fold(String::new(), |mut s, b| {
                    use std::fmt::Write as _;
                    let _ = write!(s, "{b:02x}");
                    s
                }),
        ))
    }

    fn discard(self) {
        drop(self.writer);
        let _ = std::fs::remove_file(&self.tmp);
    }
}

fn day_path(dir: &Path, workspace: &str, day: NaiveDate) -> PathBuf {
    dir.join(workspace)
        .join(format!("{}.parquet", day.format("%Y%m%d")))
}

/// An archive's record in the catalog.
fn archive_view(row: &postgres::Row) -> Value {
    json!({
        "day": row.get::<_, NaiveDate>(0).to_string(),
        "rows": row.get::<_, i64>(1),
        "bytes": row.get::<_, i64>(2),
        "sha256": row.get::<_, String>(3),
        "archived_at": row.get::<_, DateTime<Utc>>(4),
    })
}

/// Rewrites each archive of `workspace` without the events of `ids`. Returns
/// the events removed. Runs inside the erasure's transaction.
///
/// # Errors
/// `PLAT-ARC-002` when a file cannot be read or rewritten: the erasure must
/// then not commit.
pub(crate) fn erase_from_archives<C: GenericClient>(
    client: &mut C,
    schema_name: &str,
    workspace: &str,
    ids: &[String],
) -> Result<u64, Diagnostic> {
    let rows = client
        .query(
            &format!("SELECT day, path FROM {schema_name}.event_archives WHERE workspace = $1 ORDER BY day"),
            &[&workspace],
        )
        .map_err(|e| db_error("list archives", &e))?;
    let wanted: HashSet<&str> = ids.iter().map(String::as_str).collect();
    let mut removed = 0_u64;
    for row in rows {
        let (day, path): (NaiveDate, String) = (row.get(0), row.get(1));
        let path = PathBuf::from(path);
        let mut hit = false;
        read_file(&path, |events| {
            hit |= events
                .iter()
                .any(|e| wanted.contains(e.profile_id.as_str()));
            Ok(())
        })?;
        if !hit {
            continue;
        }
        let mut out = Out::create(&path)?;
        let copied = read_file(&path, |events| {
            let (gone, keep): (Vec<Event>, Vec<Event>) = events
                .into_iter()
                .partition(|e| wanted.contains(e.profile_id.as_str()));
            removed += gone.len() as u64;
            out.add(&keep)
        });
        if let Err(e) = copied {
            out.discard();
            return Err(e);
        }
        if out.rows == 0 {
            out.discard();
            std::fs::remove_file(&path).map_err(|e| io("remove an emptied archive", &e))?;
            client
                .execute(
                    &format!(
                        "DELETE FROM {schema_name}.event_archives WHERE workspace = $1 AND day = $2"
                    ),
                    &[&workspace, &day],
                )
                .map_err(|e| db_error("forget an archive", &e))?;
        } else {
            let rows = i64::try_from(out.rows).unwrap_or(i64::MAX);
            let (bytes, hash) = out.finish(&path)?;
            client
                .execute(
                    &format!("UPDATE {schema_name}.event_archives SET rows = $3, bytes = $4, sha256 = $5 WHERE workspace = $1 AND day = $2"),
                    &[
                        &workspace,
                        &day,
                        &rows,
                        &i64::try_from(bytes).unwrap_or(i64::MAX),
                        &hash,
                    ],
                )
                .map_err(|e| db_error("update an archive", &e))?;
        }
    }
    Ok(removed)
}

impl Control {
    /// Archives the workspace's events for every day before `before` that
    /// still has events in the database, appending to a day's file if one
    /// exists. Returns one entry per day archived.
    ///
    /// # Errors
    /// `PLAT-ARC-001` for a bad workspace; `PLAT-ARC-002` for a file that
    /// cannot be written (the day's events then stay in the database).
    pub fn archive_events(
        &mut self,
        workspace: &str,
        dir: &Path,
        before: NaiveDate,
    ) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(fail(
                "PLAT-ARC-001",
                "workspace: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let days: Vec<NaiveDate> = self
            .client
            .query(
                &format!(
                    "SELECT DISTINCT (ts AT TIME ZONE 'UTC')::date FROM {s}.customer_events
                     WHERE workspace = $1 AND (ts AT TIME ZONE 'UTC')::date < $2 ORDER BY 1"
                ),
                &[&workspace, &before],
            )
            .map_err(|e| db_error("find old days", &e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        let mut done = Vec::new();
        for day in days {
            done.push(self.archive_day(workspace, dir, day)?);
        }
        Ok(done)
    }

    #[allow(clippy::too_many_lines)] // write the file, then record it and move the rows
    fn archive_day(
        &mut self,
        workspace: &str,
        dir: &Path,
        day: NaiveDate,
    ) -> Result<Value, Diagnostic> {
        let s = self.s().to_owned();
        let path = day_path(dir, workspace, day);
        let start = day.and_hms_opt(0, 0, 0).unwrap_or_default().and_utc();
        let end = start + Duration::days(1);
        let mut out = Out::create(&path.with_extension("new.parquet"))?;
        let new_path = path.with_extension("new.parquet");
        // What the day's file already holds comes first; its ids keep a late
        // retry of an archived event from being written twice.
        let mut seen: HashSet<(String, i64)> = HashSet::new();
        let existed = path.exists();
        let result = (|| -> Result<u64, Diagnostic> {
            if existed {
                read_file(&path, |events| {
                    for e in &events {
                        seen.insert((e.id.clone(), e.ts.timestamp_micros()));
                    }
                    out.add(&events)
                })?;
            }
            let mut moved = 0_u64;
            let mut after: Option<(DateTime<Utc>, String)> = None;
            loop {
                let (t, i) = after.clone().unwrap_or((start, String::new()));
                let rows = self
                    .client
                    .query(
                        &format!(
                            "SELECT event_id, profile_id, kind, ts, properties, source
                             FROM {s}.customer_events
                             WHERE workspace = $1 AND ts >= $2 AND ts < $3
                               AND (ts, event_id) > ($4, $5)
                             ORDER BY ts, event_id LIMIT $6"
                        ),
                        &[&workspace, &start, &end, &t, &i, &CHUNK],
                    )
                    .map_err(|e| db_error("read events to archive", &e))?;
                if rows.is_empty() {
                    break;
                }
                let events: Vec<Event> = rows
                    .iter()
                    .map(|r| Event {
                        id: r.get(0),
                        profile_id: r.get(1),
                        kind: r.get(2),
                        ts: r.get(3),
                        properties: r.get(4),
                        source: r.get(5),
                    })
                    .collect();
                if let Some(last) = events.last() {
                    after = Some((last.ts, last.id.clone()));
                }
                moved += events.len() as u64;
                let fresh: Vec<Event> = events
                    .into_iter()
                    .filter(|e| seen.insert((e.id.clone(), e.ts.timestamp_micros())))
                    .collect();
                out.add(&fresh)?;
            }
            Ok(moved)
        })();
        let moved = match result {
            Ok(m) => m,
            Err(e) => {
                out.discard();
                return Err(e);
            }
        };
        let rows = i64::try_from(out.rows).unwrap_or(i64::MAX);
        let (bytes, hash) = out.finish(&new_path)?;
        // The new file replaces the old one only now that it is complete.
        std::fs::rename(&new_path, &path).map_err(|e| io("place an archive", &e))?;
        let recorded = (|| -> Result<(), Diagnostic> {
            let mut tx = self
                .client
                .transaction()
                .map_err(|e| db_error("begin archive", &e))?;
            tx.execute(
                &format!(
                    "INSERT INTO {s}.event_archives (workspace, day, path, rows, bytes, sha256, archived_at)
                     VALUES ($1, $2, $3, $4, $5, $6, now())
                     ON CONFLICT (workspace, day) DO UPDATE
                       SET rows = $4, bytes = $5, sha256 = $6, archived_at = now()"
                ),
                &[
                    &workspace,
                    &day,
                    &path.to_string_lossy().into_owned(),
                    &rows,
                    &i64::try_from(bytes).unwrap_or(i64::MAX),
                    &hash,
                ],
            )
            .map_err(|e| db_error("record an archive", &e))?;
            tx.execute(
                &format!(
                    "DELETE FROM {s}.customer_events WHERE workspace = $1 AND ts >= $2 AND ts < $3"
                ),
                &[&workspace, &start, &end],
            )
            .map_err(|e| db_error("move events to the archive", &e))?;
            tx.commit().map_err(|e| db_error("commit archive", &e))
        })();
        if let Err(e) = recorded {
            // The events are still in the database; a file that only holds a
            // copy of them is harmless, but not left lying about when new.
            if !existed {
                let _ = std::fs::remove_file(&path);
            }
            return Err(e);
        }
        Ok(
            json!({ "day": day.to_string(), "moved": moved, "rows": rows, "bytes": bytes, "sha256": hash }),
        )
    }

    /// Workspaces that may hold events: those with ingestion counters or
    /// sources. For the scheduler's archive policy.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn event_workspaces(&mut self) -> Result<Vec<String>, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(|e| db_error("scheduler scope", &e))?;
        let rows = self.client.query(
            &format!("SELECT workspace FROM {s}.ingest_stats UNION SELECT workspace FROM {s}.data_sources ORDER BY 1"),
            &[],
        );
        let _ = self
            .client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[]);
        Ok(rows
            .map_err(|e| db_error("list workspaces", &e))?
            .iter()
            .map(|r| r.get(0))
            .collect())
    }

    /// Drops the day partitions before `day` that no longer hold any event,
    /// whichever workspace's: what is left once every workspace's days are
    /// archived. Returns the days dropped.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn drop_empty_event_partitions_before(
        &mut self,
        day: NaiveDate,
    ) -> Result<Vec<NaiveDate>, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(|e| db_error("scheduler scope", &e))?;
        let outcome = self.drop_empty_before(&s, day);
        let _ = self
            .client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[]);
        outcome
    }

    fn drop_empty_before(&mut self, s: &str, day: NaiveDate) -> Result<Vec<NaiveDate>, Diagnostic> {
        let names: Vec<String> = self
            .client
            .query(
                "SELECT c.relname FROM pg_inherits i
                 JOIN pg_class c ON c.oid = i.inhrelid
                 JOIN pg_class p ON p.oid = i.inhparent
                 JOIN pg_namespace n ON n.oid = p.relnamespace
                 WHERE p.relname = 'customer_events' AND n.nspname = $1",
                &[&s],
            )
            .map_err(|e| db_error("list event partitions", &e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        let mut dropped = Vec::new();
        for name in names {
            let Some(d) = name
                .strip_prefix("customer_events_")
                .and_then(|d| NaiveDate::parse_from_str(d, "%Y%m%d").ok())
            else {
                continue;
            };
            if d >= day {
                continue;
            }
            let held = self
                .client
                .query_opt(&format!("SELECT 1 FROM {s}.{name} LIMIT 1"), &[])
                .map_err(|e| db_error("look in an event partition", &e))?;
            if held.is_none() {
                self.client
                    .batch_execute(&format!("DROP TABLE {s}.{name}"))
                    .map_err(|e| db_error("drop an event partition", &e))?;
                dropped.push(d);
            }
        }
        dropped.sort();
        Ok(dropped)
    }

    /// The archives of a workspace, oldest first.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn event_archives(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(fail(
                "PLAT-ARC-001",
                "workspace: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        Ok(self
            .client
            .query(
                &format!("SELECT day, rows, bytes, sha256, archived_at FROM {s}.event_archives WHERE workspace = $1 ORDER BY day"),
                &[&workspace],
            )
            .map_err(|e| db_error("list archives", &e))?
            .iter()
            .map(archive_view)
            .collect())
    }

    /// A customer's archived events, newest first, at most `limit`
    /// (capped at [`MAX_LOOKUP`]). Reads each archive of the workspace.
    ///
    /// # Errors
    /// `PLAT-ARC-002` when an archive cannot be read.
    pub fn archived_events(
        &mut self,
        workspace: &str,
        profile_id: &str,
        limit: usize,
    ) -> Result<Vec<Event>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(fail(
                "PLAT-ARC-001",
                "workspace: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let paths: Vec<String> = self
            .client
            .query(
                &format!(
                    "SELECT path FROM {s}.event_archives WHERE workspace = $1 ORDER BY day DESC"
                ),
                &[&workspace],
            )
            .map_err(|e| db_error("list archives", &e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        let limit = limit.clamp(1, MAX_LOOKUP);
        let mut found: Vec<Event> = Vec::new();
        for path in paths {
            read_file(Path::new(&path), |events| {
                found.extend(events.into_iter().filter(|e| e.profile_id == profile_id));
                Ok(())
            })?;
            if found.len() >= limit {
                break;
            }
        }
        found.sort_by(|a, b| b.ts.cmp(&a.ts).then_with(|| b.id.cmp(&a.id)));
        found.truncate(limit);
        Ok(found)
    }
}
