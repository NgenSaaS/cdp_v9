# Control plane

## The control database is unavailable

`CdpControlDatabaseDown` fires when the API cannot read the control database. When that happens:

- The scheduler queues nothing.
- Workers cannot claim jobs.
- The API answers 503.

Runs already in progress finish writing their data. Their workers retry the completion once the database is back. If a worker cannot heartbeat, its lease lapses and the job is requeued; the state store's lease and fencing token prevent a double commit.

1. **Check the database itself.** Check that it is up, has free connections, and has disk space. The API, scheduler and every worker slot each hold connections.
2. **Check from the platform side.** Run `pipeline-cli jobs --limit 1` with the platform's `CDP_CONTROL_URL`. A `PLAT-CTL-001` error carries the database's own message.
3. **Recover.** Once the database is back, the processes recover by themselves. Restart a scheduler or worker that exited.

## The secret store is sealed

`CdpSecretStoreSealed` fires when the API's `/metrics` finds the store at `VAULT_ADDR` sealed (`pipeline-cli secret-store status` shows the same). A sealed store reads nothing, so every run that resolves a `secret://vault/...` reference fails with `PLAT-SECRET-007`; runs that need no stored secret go on.

1. **Why is it sealed?** A restart without auto-unseal, an operator's `bao operator seal`, or a KMS key it cannot reach. Its own log says which.
2. **Unseal.** With Shamir keys, the key holders run `bao operator unseal` until the threshold is met. With KMS auto-unseal, fix the KMS access (key policy, network) and restart it.
3. **Afterwards.** Failed runs follow their retries; replay the ones out of attempts ([REPLAY.md](REPLAY.md)).

## The API is down

`CdpApiDown` fires when Prometheus cannot scrape `/metrics`.

1. **Check the process.** Run `curl -s localhost:8080/healthz` on the host. `/readyz` also checks the control database.
2. **Check the logs.** A process that exits at start-up names the reason in its last log line. Common causes:
   - `PLAT-API-001`: a public address with neither OIDC nor `CDP_API_TOKEN` configured.
   - `PLAT-API-503`: the OIDC issuer cannot be reached.
   - `PLAT-CTL-001`: the control database cannot be reached.
3. **Keep the work going.** Scheduled runs and workers do not need the API, so pipelines keep running while it is down.

## The scheduler is not queueing runs

`CdpScheduleOverdue` fires when an enabled schedule is more than 15 minutes past its fire time.

1. **Check the process.** At least one `pipeline-cli scheduler` must be running. Several are safe, because one acts at a time.
2. **Read its log.** At `info` level it logs each queued fire time.
3. **Missed fire times** are queued, on restart, according to the schedule's `misfire` policy:
   - `run_once` queues the latest missed time;
   - `catch_up` queues up to 100 missed times;
   - `skip` queues none.
4. **A paused schedule** does not alert. `cdp_schedule_enabled == 0` shows it, and `pipeline-cli resume <name>` restarts it from the next fire time.

## Jobs are waiting

`CdpQueueBacklog` fires when a runnable job has waited more than 10 minutes.

1. **Are workers running?** Check the processes, or `cdp_jobs{state="running"}`.
2. **Are they all busy?** If running equals the total worker slots, add workers or raise `--concurrency`.
3. **Is the job blocked?**
   - A job does not start while another run of the same pipeline is running.
   - It does not start until each `depends_on` pipeline has succeeded for the same fire time.
   - `pipeline-cli jobs` shows both.
4. **Is a run stuck?** A worker that died has its job requeued when its lease expires. A run that is going but taking too long can be stopped: see below.

## No worker is running

`CdpNoWorkers` fires when jobs are queued and no worker slot has polled for work in two minutes. Each slot records itself at most every 30 seconds while it waits for work (`worker_slots`), and a slot holding a running job's lease counts too.

1. **Check the processes.** `pipeline-cli worker` (or the chart's worker deployment). A worker that exits names the reason in its last log line; `PLAT-CTL-001` means it cannot reach the control database.
2. **Agents.** Pipelines with `runs_on` an agent are run by that agent, not by cloud workers, and its idle slots are not counted here; if only agent pipelines are queued, check the agent (`pipeline-cli agents`).

## The workers are saturated

`CdpWorkersSaturated` fires when nine in ten worker slots have been busy for 15 minutes. Runs still start, but each new one waits for a slot.

1. **Is it one client?** The Usage page and `cdp_jobs` show who is running. A per-client limit on runs at once (`max_concurrent_runs`, see DEPLOYMENT.md) keeps one client's backfill from taking every slot.
2. **Add capacity.** Raise `--concurrency` on the workers or add worker replicas. Each slot holds one control-database connection and the connections its pipelines open.
3. **Long runs.** `CdpRunsSlow` and the run history show runs that hold slots for hours; a `spec.timeout` on the pipeline bounds them.

## Workers keep losing their leases

`CdpLeasesExpiring` fires when more than two runs in 30 minutes were reclaimed because their worker stopped renewing its lease (`cdp_lease_reaps_total`). The run is requeued (or fails when out of attempts); the state store's fencing keeps a second commit out.

1. **Find the worker.** A reclaimed job's error names the lease owner (`the worker stopped responding (lease host/slot expired)`).
2. **Usual causes:** the process was killed (out of memory: look for OOM kills; a node drained without a graceful stop), the host paused, or the worker could not reach the control database for longer than the lease (60 s).
3. **Graceful stops** (SIGTERM) let running jobs finish and do not reap.

## The control database is near its connection limit

`CdpControlConnectionsHigh` fires above 80% of `max_connections` for 10 minutes. The API, each scheduler and each worker slot hold connections; pipelines that write to the same server add their own.

1. **See who holds them:** `SELECT application_name, client_addr, state, count(*) FROM pg_stat_activity GROUP BY 1, 2, 3 ORDER BY 4 DESC`.
2. **Fix:** put a pooler (PgBouncer, transaction mode) in front of the database, lower worker `--concurrency`, or raise `max_connections` with memory to match.

## The control database is growing fast

`CdpControlDatabaseGrowing` fires when, at the rate of the last six hours, the database would double within a week (`cdp_control_database_bytes`). Free disk space itself is not a platform metric: alert on it from the host or volume too.

1. **Find the tables:** `SELECT relname, pg_size_pretty(pg_total_relation_size(relid)) FROM pg_statio_user_tables ORDER BY pg_total_relation_size(relid) DESC LIMIT 10`.
2. **Usual causes:** job logs and failed records from a pipeline that fails every minute, event collection, or the audit log under heavy API use. Retention is in [RETENTION.md](../operations/RETENTION.md); a pipeline failing every minute is fixed first.
3. **WAL archive.** The WAL archive is on its own volume and is pruned by `scripts/base-backup.sh` (see BACKUP.md); it is not counted here.

## An event stream is falling behind

`CdpStreamLagging` fires when the broker holds more than 100,000 messages beyond an event stream's checkpoint for 15 minutes.

1. **Is the stream's pipeline running?** It must be scheduled or kept running; a failed run stops consumption.
2. **Is it keeping up?** Compare its rows per run with the inflow; raise the source's `max_messages` (Kafka) or run it more often.

## Stopping a run that is going

`pipeline-cli cancel <job>`, `POST /v1/runs/{id}/cancel` or **Stop** on the run's page (operator) asks a running run to stop (E37-1). The worker or agent sees the request at its next heartbeat (a third of the lease, 20 seconds by default), and the run stops at its next batch:

- Nothing it wrote is committed and its checkpoint does not move, so the next run reads the same range again, as after a crash.
- It ends `cancelled`, with who asked in its error and in `stop_requested_by`. It is not retried.
- A queued run is cancelled at once, as before. A finished run cannot be cancelled (`PLAT-CTL-004`, 409).
- Cancelling a job run stops the pipelines of it that are going in the same way.
- A PostgreSQL, MySQL or SQL Server source still working on its first rows (a long query) stops within a second, and its query is cancelled on the server (E37-7). Other sources (ODBC, REST, files) stop at their next batch; if one hangs, stop the worker process: the lease lapses and the run is cancelled, not requeued.

Every run also has a time limit: the pipeline's `spec.timeout` (`30m`, `6h`), else the worker's `CDP_MAX_RUN_SECONDS` (default 86400, a day; `0` sets no default). The worker's value is also the ceiling a pipeline cannot pass. A streaming pipeline without a `timeout` has no default limit. A run past its limit stops the same way, fails with `PLAT-CTL-007`, and follows the pipeline's retries like any other failure.

## Requests are being refused

`CdpRefusedRequests` fires on more than 20 refused API requests in 10 minutes.

1. **See who is refused.** `pipeline-cli audit --limit 100` lists refused requests as `denied`, with the actor (or `anonymous`), the route and the code:
   - `PLAT-API-401`: no valid token. An expired client credential, a wrong audience or issuer, or a scanner.
   - `PLAT-API-403`: valid, but the role is too low. Check the identity provider's group mapping (`CDP_OIDC_ROLE_MAP`).
2. **Repeated anonymous refusals** from one source: block it at the network edge.

## Audit log integrity

Run `pipeline-cli audit --verify` (admin) after an incident and as part of each drill. `PLAT-AUDIT-001` names the first entry that does not match the hash chain. The usual cause is that someone with database owner rights disabled the trigger and changed or removed rows. Treat it as a security incident, and keep a copy of the table before doing anything else.

A superuser can also rewrite the whole table and recompute the chain, which `--verify` cannot see. With an archive set up (see [AUDIT_ARCHIVE.md](../operations/AUDIT_ARCHIVE.md)), run `pipeline-cli audit --check-copy <archive URL>` too: `PLAT-AUDIT-002` names the first entry removed, changed or added since it was shipped. The archive is the record; keep it, and the table, before anything else.

## The audit log is not being shipped

`CdpAuditNotShipped` fires when an audit entry has waited more than 30 minutes to reach the archive (`CDP_AUDIT_ARCHIVE_URL`, shipped by the scheduler every `CDP_AUDIT_ARCHIVE_SECONDS`).

1. **Read the scheduler's log** for `could not ship the audit log`:
   - `PLAT-AUDIT-003`: the archive cannot be reached or written (credentials, bucket policy, a full or read-only mount), or a file already exists because two shippers ran.
   - `PLAT-AUDIT-002`: the table no longer follows what was shipped. Shipping stops on purpose. Treat it as a security incident: run `audit --check-copy` and keep both copies.
2. **Ship by hand** once fixed: `pipeline-cli audit --ship-to <archive URL>`.
