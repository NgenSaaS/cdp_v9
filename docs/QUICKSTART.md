# Five-minute quickstart

You need a built `pipeline-cli` (`cargo build -p pipeline-cli`, or the container image). Nothing else: this run reads a CSV file and writes a Parquet file, with no database.

## 1. Write a pipeline

Save this as `pipeline.yaml`, beside a file `employees.csv`:

```csv
employee_id,first_name,status
1,Ada,ACTIVE
2,Grace,LEFT
3,Edsger,ACTIVE
```

```yaml
apiVersion: platform/v2
kind: Pipeline
metadata:
  name: active-employees
spec:
  solution: one-time-ingestion
  profile: lean
  source:
    connector: csv
    config:
      path: ./employees.csv
  transformations:
    - type: filter
      predicate: { field: status, operator: equals, value: ACTIVE }
    - type: project
      mapping:
        employee_id: employee_id
        first_name: first_name
  sink:
    connector: parquet
    config:
      path: ./out/active.parquet
```

The document says *what* to do. The planner decides *how*.

## 2. Check it

```bash
pipeline-cli validate pipeline.yaml
pipeline-cli explain pipeline.yaml
```

`validate` reports errors with a code and the place in the document. `explain` prints the plan, the workload class, the executor chosen and the executors rejected, each with its reason.

## 3. Run it

```bash
pipeline-cli run pipeline.yaml
```

Expected: `rows_read=3 rows_written=2`. The output is `out/active.parquet`. Every run also writes an evidence bundle under `.cdp-evidence/<pipeline>/<run id>/`: `evidence.json`, `evidence.html` (open it in a browser) and `plan.json`.

## 4. Where next

| You want to | Read |
| --- | --- |
| Load into PostgreSQL, MySQL or SQL Server | the connector sections of the [README](../README.md) and the [connector reference](reference/connectors.md) |
| Keep secrets out of the document | [Secrets](operations/SECRETS.md) |
| Load only what changed, and rerun safely | "Run state, incremental loads and reruns" in the [README](../README.md) |
| Schedule it | [Orchestrators](operations/ORCHESTRATORS.md) and [Deployment](operations/DEPLOYMENT.md) |
| Watch runs in a browser | [Console](operations/CONSOLE.md) |
| Replace a Kettle estate | [Kettle migration](migration/KETTLE.md) |

Exit codes: `0` success, `3` the document is invalid, `4` a dependency is unavailable, `5` data was rejected, `6` busy.
