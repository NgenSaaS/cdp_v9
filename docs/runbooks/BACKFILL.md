# Backfill

A backfill reloads a range of an incremental source, for example after the source corrected last month's data, or after a new target was added.

```sh
pipeline-cli backfill pipeline.yaml --from 2026-11-01 --to 2026-12-01 --json
```

- **The range:** `from` is inclusive and `to` exclusive. Leave out `--to` to read up to the latest row. Values are compared using the cursor column's own type, whether that is a date, a timestamp, a number or text.
- **The live cursor:** it is neither read nor moved. The backfill takes its own lease, so scheduled runs of the pipeline continue at the same time.
- **Refusals:** the platform refuses a backfill that would lose or duplicate rows (`PLAT-BKF-002`), and one of a source that is not incremental (`PLAT-BKF-001`). A loss or duplicate would come from a `replace` sink, which would empty the table, or a database sink without `keys`, which would append duplicates.
- **Parquet datasets:** a backfill into a dataset adds a second copy of its range. Delete the affected partitions first.
- **Evidence:** the evidence bundle records the range. With lineage and tracing configured, the run appears like any other.

## Steps

1. **Confirm the gap.** Check the target row counts per day against the source, or read the reconciliation in the last runs' evidence.
2. **Plan without writing.** Run `pipeline-cli dry-run pipeline.yaml`; it reads and transforms without writing.
3. **Load a short range first.** Backfill one day, and check it in the target.
4. **Backfill the rest.** For a large range, split it into ranges that each finish within your maintenance window, because each range is one run.
5. **Keep the output.** Keep the `--json` output of each range as the record, together with the job's evidence.
