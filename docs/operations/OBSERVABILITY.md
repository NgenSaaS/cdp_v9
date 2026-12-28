# Observability

Logs, traces, metrics, alerts and a dashboard (E10-1, E10-2, E10-3).

## Logs

Every process logs structured events to standard error.

| Variable | Effect |
| --- | --- |
| `CDP_LOG` | Filter: `info`, `debug`, `warn`, or per module (`pipeline_cli=debug`). Default: `info` for `serve`, `worker` and `scheduler`, `warn` for other commands. |
| `CDP_LOG_FORMAT=json` | One JSON object per line, for a log collector. |

- **Run events:** each run logs `run started` and `run succeeded` or `run failed`, with `run_id`, `pipeline` and, under a worker, `job_id`.
- **Worker events:** workers log each claimed job with its attempt.
- **Stage events:** at `debug`, each stage logs its duration.

## Traces

Each run sends one trace over OTLP/HTTP in the JSON encoding. An OpenTelemetry Collector accepts it on its HTTP port, 4318.

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318   # or OTEL_EXPORTER_OTLP_TRACES_ENDPOINT for the full URL
export OTEL_SERVICE_NAME=cdp-pipeline                         # default
export OTEL_RESOURCE_ATTRIBUTES=deployment.environment=prod
export OTEL_EXPORTER_OTLP_HEADERS=x-api-key=…                 # if the collector needs it
```

| Span | Attributes |
| --- | --- |
| `pipeline.run` (root) | `cdp.run_id`, `cdp.pipeline`, `cdp.job_id`, `cdp.status`, `cdp.executor`, `cdp.plan_hash`, rows read, written and quarantined; error status with the first diagnostic |
| one per stage: `plan`, `read_transform_write`, `sink_commit`, `checkpoint`, … | `cdp.stage`, the run's ids; `read_transform_write` also has `cdp.operators` (each step's node id, kind and `spec.transformations[i]`) |

- **Events:** diagnostics become span events, with their code, severity and path. The path names the step a diagnostic came from. Each quality rule is also an event, with its checked and failed counts.
- **Correlation:** the trace id equals the run's OpenLineage run id (without dashes). One identifier therefore links the trace, its lineage events, its evidence bundle and its job.
- **Failures:** a trace that cannot be sent is a `PLAT-OTEL-001` warning in the evidence, and the run is not affected. `OTEL_EXPORTER_OTLP_PROTOCOL=grpc` is not supported (`PLAT-OTEL-002`); use the HTTP port.

## Metrics

`pipeline-cli serve` serves Prometheus metrics at `/metrics`. They are read from the control database at scrape time, so every worker is counted once and nothing is lost on a restart. The bearer token `CDP_METRICS_TOKEN` reads `/metrics` and nothing else. Any role from viewer up can read it too.

| Metric | Labels | Meaning |
| --- | --- | --- |
| `cdp_up` | | 1 when the control database answered |
| `cdp_runs_total` | pipeline, outcome | Finished runs: `succeeded`, `failed` (after the last retry), `cancelled` |
| `cdp_rows_read_total`, `cdp_rows_written_total` | pipeline | Rows moved by succeeded runs |
| `cdp_bytes_written_total` | pipeline | In-memory bytes of the batches written |
| `cdp_run_duration_seconds` | pipeline | Histogram of run time, 1 s to 3 h |
| `cdp_last_success_timestamp_seconds`, `cdp_freshness_lag_seconds` | pipeline | When the pipeline last succeeded, and how long ago |
| `cdp_schedule_overdue_seconds`, `cdp_schedule_enabled` | pipeline | Lateness of an enabled schedule; paused schedules |
| `cdp_jobs` | state | Queued and running jobs |
| `cdp_queue_lag_seconds` | | Wait of the oldest runnable job |
| `cdp_checkpoint_age_seconds` | pipeline | Age of the last checkpoint. Needs a PostgreSQL state store (`CDP_STATE_URL`). |
| `cdp_audit_denied_total` | | Refused API requests |
| `cdp_ingest_accepted_total` | workspace, channel | Events collection stored (all time; the per-minute table is folded into totals after `CDP_INGEST_STATS_DAYS`, default 30) |
| `cdp_ingest_duplicates_total` | workspace, channel | Events skipped as already stored |
| `cdp_ingest_invalid_batches_total` | workspace, channel | Batches refused as invalid |
| `cdp_ingest_rate_limited_total` | workspace, channel | Batches refused by the rate limit |
| `cdp_stream_lag` | workspace, stream | Messages a Kafka or NATS broker holds beyond an event stream's checkpoint (E19-4) |
| `cdp_worker_slots` | state | Worker slots alive (`total`: polled in the last two minutes or holding a lease) and running a job (`busy`) (E39-1) |
| `cdp_lease_reaps_total` | | Jobs reclaimed because their worker stopped renewing its lease (E39-1) |
| `cdp_control_connections`, `cdp_control_connections_max` | | Connections to the control database's database, and the server's `max_connections` (E39-1) |
| `cdp_control_database_bytes` | | Size of the control database's database (E39-1) |

`deploy/monitoring/prometheus.yml` is an example scrape configuration.

## Alerts and dashboard

- `deploy/monitoring/alerts.yaml`: Prometheus rules. Each alert's `runbook_url` opens its section of the [runbooks](../runbooks/ON_CALL.md). A test checks that every alert and dashboard query uses only metrics the platform exports, and that every runbook link resolves.
- `deploy/monitoring/grafana/cdp-pipelines.json`: the *CDP pipelines* dashboard. Import it and choose the Prometheus data source. It shows the control plane, runs by outcome, rows and bytes per second, p95 duration, freshness, checkpoint age and schedules, filterable by pipeline.

## Volume checks (E31-1)

Each source with a pipeline compares its latest successful run's row count with the average of the
runs before it (up to seven, at least three). A run below the source's floor, 50 percent by default, shows
as `volume.breached` in `GET /v1/sources/health` and as a `volume_drop` line in the activity feed. The
feed is what the activity webhook and email digests send, so the alert reaches people outside the
console. Set the floor with `PUT /v1/sources/{name}/volume` `{"min_percent": 30}`; `0` turns the check
off and `null` restores the default. The line holds counts only. A source fed only through the events
API has no pipeline runs, so it has no volume check.
