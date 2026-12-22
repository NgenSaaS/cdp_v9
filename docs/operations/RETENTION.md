# Retention policies

A policy says how long a class of data is kept in a workspace. A run deletes what is older and
records how many rows it removed (never a value).

| Class | What it covers |
|---|---|
| `events` | Customer events |
| `failed_rows` | Rows that failed ingestion (kept masked) and rejected stream messages |
| `warnings` | Ingestion warnings kept with a profile |
| `history` | Profile and quality snapshots |

Not offered: the audit log, consent history, identity decisions and segment or audience versions.
They are append-only records and the platform does not delete them.

| Step | Route | Role |
|---|---|---|
| See classes, policies, last runs | `GET /v1/retention` | audit |
| Keep a class N days (1-3650) | `PUT /v1/retention/{class}` `{"days": 90}` | admin |
| Keep it without limit again | `POST /v1/retention/{class}/clear` | admin |
| Count, or run now | `POST /v1/retention/run` `{"dry_run": true}` (the default) | admin |

- **Scheduler.** The scheduler runs each workspace's policies about once a day (not twice within
  23 hours) as `scheduler`, and audits each run.
- **Report.** Each run writes one line per class: when, the cutoff, the rows removed, whether it
  was a dry run and whether it was manual or scheduled. Dry runs are listed but do not count as
  a class's last run.
- **Events.** Rows are deleted from the database. Day files already archived to Parquet are not
  touched (erasure rewrites those; retention does not). With archiving on, an archive age shorter
  than the retention age moves events to files first, so set the retention to match what you
  intend to keep in files too.
- **Large deletes.** A run deletes in one statement per table. For a very large backlog, set the
  policy long first and shorten it in steps.

## The Privacy page

The Privacy page (Data Management, admin) shows the privacy report and the retention policies:
consent by purpose and channel, withdrawals over 7, 30, 90 or 365 days, requests by state with the
overdue count, erasures in the period, and each retention class with its policy and last run. An
admin can set or clear a policy, count what a run would remove, and run now. `GET
/v1/privacy-report?days=30` gives the same report; it holds counts only. The Overview page shows
how many requests are open and how many are overdue.
