# Replay

## Run a failed pipeline again

Once the cause is fixed (see [FAILURES.md](FAILURES.md#a-run-failed)), queue a new run:

```sh
pipeline-cli trigger <name>              # or POST /v1/pipelines/<name>/runs (operator)
pipeline-cli jobs --pipeline <name>      # watch it
```

- **What the run reads:**
  - An incremental pipeline resumes after its last committed cursor. A failed run committed no cursor, so nothing is skipped and nothing is loaded twice.
  - A full-load pipeline reloads everything.
- **Fixed documents:** if the fix was in the document, `pipeline-cli register <file>` first. The run uses the version that is current when it is queued.
- **Cancelling:** a queued run can be cancelled with `pipeline-cli cancel <job>`. A running one finishes or times out.

## Replay a period

Reloading a past range of an incremental source, for example after the source corrected its data, is a backfill. See [BACKFILL.md](BACKFILL.md). A backfill does not move the live cursor, so scheduled runs carry on as before.

## What a replay writes

How a replay writes depends on the sink mode:

| Sink mode | Effect |
| --- | --- |
| upsert (`keys:` set) | Rows with the same key are updated, so replaying a range is safe. |
| replace | The table is emptied and reloaded in one transaction. |
| append | Rows are added again. Replay only ranges the target does not already hold, or clear them first. |
| Parquet dataset (`partition_by`) | Each run adds files and a manifest, and nothing is overwritten. Delete the affected partitions before replaying them. |

## After a crash

A run that stopped part-way, because its process was killed or its machine lost, leaves no partial commit. See [RECOVERY.md](RECOVERY.md).
