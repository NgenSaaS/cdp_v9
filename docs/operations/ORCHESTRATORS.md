# Running pipelines from Airflow, Dagster or any scheduler

CDP runs under its own scheduler (`pipeline-cli scheduler` and `worker`), and it also fits under the pilot's existing one. Any scheduler can call `pipeline-cli run --json`. The exit code tells it what to do next, and stdout carries one JSON report.

## Exit codes

| Code | Meaning | What the scheduler should do |
| --- | --- | --- |
| 0 | Succeeded | Continue |
| 1 | Internal or unclassified failure | Alert |
| 2 | Command-line usage error | Fix the call |
| 3 | Invalid pipeline, configuration or secret | Fix it; do not retry |
| 4 | A source, target or service is unavailable, or an input has not arrived | Retry later |
| 5 | Data rejected: a quality rule, reconciliation or schema drift | Fix the data or the rules |
| 6 | Another run of this pipeline holds the lease | Retry later |

The codes are a stable interface: new ones may be added, existing ones never change meaning.

## The JSON report

```sh
pipeline-cli run pipelines/orders.yaml --json
pipeline-cli backfill pipelines/orders.yaml --from 2026-11-01 --to 2026-12-01 --json
```

```json
{"status":"succeeded","exit_code":0,"run_id":"18ee5066…","rows_read":1200,"rows_written":1200,"rows_affected":1200,"quarantined":0,"checkpoint":"2026-12-05 02:00:00","evidence":"/var/cdp/evidence/orders/18ee5066…"}
{"status":"failed","exit_code":4,"diagnostics":[{"code":"PLAT-SRC-003","severity":"error","message":"…","path":"csv.path","remediation":null}]}
```

Messages are redacted, so the report never contains credentials.

## Python package

`integrations/python` holds the `cdp-orchestration` package. It has no dependencies; install the extra for your scheduler:

```sh
pip install "./integrations/python[airflow]"   # or [dagster]
```

### Airflow

```python
from cdp_orchestration.airflow import CdpRunOperator

load_orders = CdpRunOperator(
    task_id="load_orders",
    pipeline="/opt/cdp/pipelines/orders-nightly.yaml",
    env={"CDP_STATE_URL": "{{ conn.cdp_state.get_uri() }}"},
    retries=3,
)
backfill = CdpRunOperator(
    task_id="backfill_orders",
    pipeline="/opt/cdp/pipelines/orders-nightly.yaml",
    backfill={"from": "{{ params.start }}", "to": "{{ params.end }}"},
)
```

- **Retries:** codes 4 and 6 raise `AirflowException`, so the task's `retries` apply. Every other failure raises `AirflowFailException` and fails the task at once.
- **XCom:** the run report is the task's XCom.

### Dagster

```python
from dagster import Definitions, asset
from cdp_orchestration.dagster import CdpResource

@asset
def orders(cdp: CdpResource):
    return cdp.run("/opt/cdp/pipelines/orders-nightly.yaml")

defs = Definitions(assets=[orders], resources={"cdp": CdpResource(env={"CDP_STATE_DIR": "/var/cdp/state"})})
```

- **Retries:** codes 4 and 6 raise `RetryRequested`, using `max_retries` and `retry_seconds`.
- **Failures:** other failures raise `Failure`, with the diagnostics as metadata.

### Anything else

`cdp_orchestration.run_pipeline(path, cli=..., backfill=..., env=...)` returns a `RunResult`. When the run fails, it raises `CdpRunError`, with `exit_code`, `retryable` and `diagnostics`.

### Secrets

Secrets the scheduler holds reach the run through `env`: `CDP_SECRET_*` and `CDP_STATE_URL`. They are passed only to the child process and are never written to disk.
