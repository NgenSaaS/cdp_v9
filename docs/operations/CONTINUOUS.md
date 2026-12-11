# Continuous pipelines

A pipeline with `lifecycle: continuous` and `execution: batch` polls its incremental source on a fixed interval:

```yaml
spec:
  lifecycle: continuous
  execution: batch
  poll_interval: 30s        # s, m or h
  state: { checkpoint: true }
  source: { connector: postgresql, config: { url: secret://crm, table: orders, incremental: { column: updated_at } } }
  sink: { connector: postgresql, config: { url: secret://warehouse, table: orders, keys: [id] } }
```

```sh
pipeline-cli run-continuous orders.yaml          # runs until SIGTERM or Ctrl-C
pipeline-cli run-continuous orders.yaml --json   # one JSON line per run
```

## What the loop guarantees

- **Every poll is an ordinary run.** It resumes from the committed cursor, writes evidence and holds the pipeline's lease, so two copies of the loop cannot both write (the second fails with exit code 6 and backs off).
- **Graceful shutdown.** On SIGTERM or Ctrl-C the run in flight finishes and commits, then the process exits 0. Kubernetes' default grace period (30 s) is enough for polls that finish in that time; raise `terminationGracePeriodSeconds` for longer ones.
- **Steady cadence.** The next poll starts one interval after the previous one started. A poll longer than the interval is followed immediately.
- **Failures.** An unavailable source or an internal error is retried with the interval doubled each time (up to five minutes); `--max-failures` (default 10) failures in a row end the process with the last error, so the orchestrator restarts it and alerts. A configuration or data problem (exit codes 3 and 5) ends it at once, because retrying cannot fix it.
- **No growth.** Nothing but counters is carried between polls; `tests/continuous.rs` checks that memory stays flat over 400 polls.

## Operating notes

- Each poll writes an evidence bundle. At a short interval that is a lot of small bundles: point `CDP_EVIDENCE_DIR` at a volume with a retention job, or lengthen the interval.
- This mode polls. Low-latency change capture uses a CDC source (`execution: streaming`), which is a separate runner.
- The 7-day soak (E11-1 acceptance) needs a real source and a week; the in-repo test covers the leak and shutdown behaviour, not the duration.
