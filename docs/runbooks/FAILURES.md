# Pipeline failures

## A run failed

`CdpRunFailed` fires when a run fails on its last attempt. Earlier attempts are retried automatically, with a backoff of 30 s that doubles each time, up to an hour.

1. **Find the run.** Run `pipeline-cli jobs --pipeline <name> --limit 5`. The `error` column starts with the diagnostic code.
2. **Read the evidence.** Open `GET /v1/runs/{id}/artifacts/evidence.html`, or read the bundle under `CDP_EVIDENCE_DIR/<pipeline>/<run id>/` for a run started from the command line. It shows the diagnostics, quality rules, quarantine and timings.
3. **Act on the code**, using the table below.
4. **Run it again** once fixed: see [REPLAY.md](REPLAY.md#run-a-failed-pipeline-again).

### What the code means

The exit code of `pipeline-cli run` and the job's `exit_code` follow the code.

| Code | Exit | Meaning | Action |
| --- | --- | --- | --- |
| `PLAT-CONFIG-*`, `PLAT-VALIDATION-*`, `PLAT-PLAN-*`, `PLAT-EXPR-*` | 3 | The document is invalid or cannot be planned. | Fix the pipeline and register a new version. Retrying does not help. |
| `PLAT-SECRET-*` | 3 | A secret reference cannot be resolved. | Check the secret store and the workload's identity ([SECRETS.md](../operations/SECRETS.md)). |
| `PLAT-TLS-*` | 3 | A connection would not be encrypted. | Fix the URL or certificates. Do not disable TLS. |
| `PLAT-SRC-*`, `PLAT-PG-*`, `PLAT-MY-*`, `PLAT-MS-*`, `PLAT-ODBC-*`, `PLAT-OBJ-*`, `PLAT-SFTP-*`, `PLAT-SINK-*` | 4 | A source, target or store is unavailable or refused the call. | Check that the system is up, the credentials and the network path. The run retries by itself, so replay only after the last retry. |
| `PLAT-QUAL-*` | 5 | A quality rule with `on_fail: fail` stopped the run. | Check the source data, and the quarantine file named in the evidence. Fix the data or the rule. |
| `PLAT-RECON-001` | 5 | Source and target totals differ after the load. | The data is committed. The evidence lists the ranges that differ. Investigate before the next run. |
| `PLAT-DRIFT-001` | 5 | The source schema changed, and the policy says fail. | Map the change with a `project` or `cast` step, or set `schema_drift`. |
| `PLAT-STATE-001` | 6 | Another run of this pipeline holds its lease. | Usually a slow previous run, so wait. If no run is alive, the lease frees itself when the dead process's lock goes. |
| `PLAT-STATE-002` | 1 | A stale runner tried to commit after losing its lease. | No data was double-counted. Check for two schedulers or workers with skewed clocks. |
| `PLAT-EVID-001` | 1 | The evidence bundle could not be written. | The data **was** committed. Fix `CDP_EVIDENCE_DIR` (disk, permissions), and keep the job's error as the record. |
| `PLAT-MEM-001` (warning) | 0 | Peak memory went over the profile's limit. | Lower `batch_size` or `in_flight`, or raise `CDP_MEMORY_LIMIT_MB`. |

## Many runs of one client fail

`CdpClientRunsFailing` fires when more than one run in five of one client failed in the last hour (at least five runs). The client is the part of the pipeline's name before `/`; the platform's own pipelines have none.

1. **Look for one cause.** On the client's Runs page, group the failures by code: a source that is down or refusing (`PLAT-SRC-*`, `PLAT-TLS-*`, or the connector's own code such as `PLAT-MY-*`), a rotated or missing secret (`PLAT-SECRET-*`), a quota (`PLAT-QUOTA-*`).
2. **Tell the client** when the cause is theirs (their source, their credentials); the status page and notifications reach them.
3. **One pipeline failing every few minutes** can trip this alone; pause its schedule while it is fixed.

## Data is stale

`CdpDataStale` fires when a pipeline has not succeeded for longer than its limit, which is 26 hours by default.

1. **Did it run?** Check `pipeline-cli jobs --pipeline <name>`.
   - No recent jobs: the schedule did not fire. Check [the scheduler](CONTROL_PLANE.md#the-scheduler-is-not-queueing-runs), and whether the schedule is paused: `cdp_schedule_enabled == 0`, or `GET /v1/pipelines/<name>`. Resume it with `pipeline-cli resume <name>`.
   - Jobs `queued` for a long time: see [jobs are waiting](CONTROL_PLANE.md#jobs-are-waiting). A job also waits while one of its `depends_on` pipelines has not succeeded for the same fire time.
   - Jobs `failed`: see [a run failed](#a-run-failed).
2. **Did it run but load nothing?** An incremental pipeline whose source has no new rows succeeds with 0 rows written. That is not stale data; check the source.

## The checkpoint is not advancing

`CdpCheckpointNotAdvancing` needs the PostgreSQL state store (`CDP_STATE_URL`). It fires when a pipeline has committed no checkpoint for two days.

- **No successful runs:** see [data is stale](#data-is-stale).
- **Successful runs that read 0 rows:** the cursor column may have stopped increasing, for example after a source system change that rewrote timestamps. Check the source, then [backfill](BACKFILL.md) the gap.
- **Successful backfills only:** backfills never move the live cursor, by design.

## Runs are slow

`CdpRunsSlow` fires when the 95th-percentile run time of a pipeline exceeds an hour.

1. **Compare with history.** Compare the evidence `timings_ms` and `resources.rows_per_second` with an earlier run. In a trace, the slow stage is the longest child span of `pipeline.run`.
2. **Find the slow stage.**
   - `read_transform_write` is slow: check whether the source is slower, whether more rows came in (`cdp_rows_read_total`), and whether pushdown still applies (`pipeline-cli explain` shows a `Pushdown:` line).
   - `sink_commit` is slow: the target is slow. Check its locks and indexes.
3. **Use the memory policy.** If memory is the limit (`PLAT-MEM-001` warnings), use a larger `batch_size` and the `standard` profile.
