# Recovery after a crash

What happens when a process or machine stops in the middle of work, and what, if anything, to do.

| What stopped | During | What happens | Action |
| --- | --- | --- | --- |
| Worker | a run, before the sink committed | Nothing is committed. The lease lapses, the job is requeued, and another worker runs it from the last checkpoint. | None |
| Worker | after the sink committed, before the checkpoint | The data is committed but the cursor is not. The next run reads the same range again: upsert sinks absorb it, and append sinks get duplicates. The nightly recovery suite tests this. | For append sinks, check the target for the run's range. |
| Worker | writing a Parquet dataset | The files stay in `_staging/` with no manifest. The next run removes them (`PLAT-SINK-002` in its evidence). | None |
| Scheduler | any time | Another scheduler takes over. Fire times missed while none ran follow the `misfire` policy. | None |
| API | any time | Requests in flight fail. Privileged calls have their intent audited; an outcome may be missing from the audit log. | Check `pipeline-cli jobs` for the call's effect. |
| Control database | any time | Everything waits. Workers whose lease lapsed have their jobs requeued; the state store's fencing token rejects a stale commit (`PLAT-STATE-002`). | See [CONTROL_PLANE.md](CONTROL_PLANE.md#the-control-database-is-unavailable). |

The recovery suite (`tests/recovery.rs`, run nightly) crashes runs at each of these points and checks the outcome.
