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
