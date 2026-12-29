# Usage metering per client (E38-4)

The platform records, for each client and each day (UTC), what its runs did: runs that finished,
how many of them failed, rows read and written, bytes written, and seconds of running. A run
counts on the day it finished; a failed run that will be retried counts when its last attempt
ends. The records are kept after the runs themselves are pruned, so they can back a bill.

- **Recording.** The scheduler records today and yesterday at most once a minute. A day's row is
  therefore final shortly after midnight UTC, and recording a day again changes nothing.
- **A client sees its own days** on the console's **Usage** page (GOVERN), or with
  `GET /v1/usage?from=2026-12-01&to=2026-12-31` (the last 30 days by default; at most 400).
- **Platform administrators** get every client's days with `GET /v1/usage/clients`. The billing
  export is `GET /v1/usage/export?from=&to=`, or **Export usage (CSV)** on the Clients page: one
  line per client and day, with columns `workspace,day,runs,failed,rows_read,rows_written,bytes_written,run_seconds`.

The records count what the platform ran. Runs on a client's own agent count like any other run.
Portable and sealed runs on a client's machine are counted only when run with `--report`
(E39-8): they then count like any other run, with seconds from the reported start to the report.
