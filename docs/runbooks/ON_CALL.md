# On-call guide

This guide is for whoever carries the pager for the platform. It covers what runs where, where to look first, and which runbook each alert opens.

## What runs

| Process | Command | If it stops |
| --- | --- | --- |
| API | `pipeline-cli serve` | No API, no `/metrics`; runs already queued still run. |
| Scheduler | `pipeline-cli scheduler` (one or more; one acts at a time) | Scheduled runs are not queued (`CdpScheduleOverdue`). |
| Workers | `pipeline-cli worker --concurrency N` | Queued runs wait (`CdpQueueBacklog`). A run in flight is requeued once its lease (60 s by default) expires. |
| Control database | PostgreSQL, schema `cdp_control` | Everything above stops (`CdpControlDatabaseDown`). |
| State store | `CDP_STATE_URL` (PostgreSQL) or `CDP_STATE_DIR` | Runs fail to start or commit (`PLAT-STATE-*`). |

## The first five minutes

1. **Open the alert's runbook.** Its `runbook_url` points to the section for that alert.
2. **Check the dashboard.** The Grafana dashboard *CDP pipelines* shows whether the problem is one pipeline or all of them.
3. **Read the failing run.** `pipeline-cli jobs --pipeline <name>` lists recent runs, and the `error` column starts with the diagnostic code. `GET /v1/runs/{id}` gives the same, with its evidence at `/v1/runs/{id}/artifacts/evidence.html`.
4. **Find the trace.** The trace id is the run's OpenLineage run id. Look it up in the trace backend under `cdp.run_id`, or by `cdp.job_id`.
5. **Act on the code.** The code decides the action; see [FAILURES.md](FAILURES.md#what-the-code-means).

## Alerts

| Alert | Severity | Runbook |
| --- | --- | --- |
| `CdpControlDatabaseDown` | critical | [The control database is unavailable](CONTROL_PLANE.md#the-control-database-is-unavailable) |
| `CdpSecretStoreSealed` | critical | [The secret store is sealed](CONTROL_PLANE.md#the-secret-store-is-sealed) |
| `CdpApiDown` | critical | [The API is down](CONTROL_PLANE.md#the-api-is-down) |
| `CdpScheduleOverdue` | critical | [The scheduler is not queueing runs](CONTROL_PLANE.md#the-scheduler-is-not-queueing-runs) |
| `CdpQueueBacklog` | warning | [Jobs are waiting](CONTROL_PLANE.md#jobs-are-waiting) |
| `CdpRefusedRequests` | warning | [Requests are being refused](CONTROL_PLANE.md#requests-are-being-refused) |
| `CdpRunFailed` | warning | [A run failed](FAILURES.md#a-run-failed) |
| `CdpDataStale` | warning | [Data is stale](FAILURES.md#data-is-stale) |
| `CdpCheckpointNotAdvancing` | warning | [The checkpoint is not advancing](FAILURES.md#the-checkpoint-is-not-advancing) |
| `CdpRunsSlow` | warning | [Runs are slow](FAILURES.md#runs-are-slow) |
| `CdpNoWorkers` | critical | [No worker is running](CONTROL_PLANE.md#no-worker-is-running) |
| `CdpWorkersSaturated` | warning | [The workers are saturated](CONTROL_PLANE.md#the-workers-are-saturated) |
| `CdpLeasesExpiring` | warning | [Workers keep losing their leases](CONTROL_PLANE.md#workers-keep-losing-their-leases) |
| `CdpControlConnectionsHigh` | warning | [The control database is near its connection limit](CONTROL_PLANE.md#the-control-database-is-near-its-connection-limit) |
| `CdpControlDatabaseGrowing` | warning | [The control database is growing fast](CONTROL_PLANE.md#the-control-database-is-growing-fast) |
| `CdpAuditNotShipped` | warning | [The audit log is not being shipped](CONTROL_PLANE.md#the-audit-log-is-not-being-shipped) |
| `CdpStreamLagging` | warning | [An event stream is falling behind](CONTROL_PLANE.md#an-event-stream-is-falling-behind) |
| `CdpClientRunsFailing` | warning | [Many runs of one client fail](FAILURES.md#many-runs-of-one-client-fail) |

## Everyday operations

| Task | Runbook |
| --- | --- |
| Run a failed pipeline again, or replay a period | [REPLAY.md](REPLAY.md) |
| Reload a range of an incremental source | [BACKFILL.md](BACKFILL.md) |
| Upgrade to a new release | [UPGRADE.md](UPGRADE.md) |
| Go back to the previous release | [ROLLBACK.md](ROLLBACK.md) |
| What a crash or restart leaves behind | [RECOVERY.md](RECOVERY.md) |

## Drill

Run this once per quarter, and with every new on-call engineer, on the test environment.

1. Stop every worker. Wait for `CdpQueueBacklog`, then follow its runbook to bring the workers back.
2. Point one pipeline at a missing source file and trigger it. Wait for `CdpRunFailed` (after its retries), read the code, fix the path, and [replay](REPLAY.md#run-a-failed-pipeline-again) it.
3. [Backfill](BACKFILL.md) one day of an incremental pipeline, and check that its live cursor did not move.
4. Run `pipeline-cli audit --verify`, and find the drill's actions in `pipeline-cli audit --limit 50`.

Record the date, who ran the drill, and anything that was unclear, then fix the runbook.
