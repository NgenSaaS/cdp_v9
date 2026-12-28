# Rollback

Go back to the previous release when the new one misbehaves after an [upgrade](UPGRADE.md).

## Binary rollback

The usual case is a rollback that leaves the database as it is.

1. **Stop the processes.** Stop the scheduler, then the workers (their running jobs are requeued when the leases expire), then the API.
2. **Deploy the previous version.**
3. **Keep the database.** Migrations so far only add tables and columns, and older versions read the columns they know by name. The previous version therefore runs against the upgraded control database; it sees the newer migrations as already applied and leaves them alone.
4. **Check.** Run `/readyz`, then trigger one run per critical pipeline.

This path is tested on every change (E10-6): `scripts/upgrade-rollback-test.sh <previous-cli> <current-cli>` has the previous release create the control database and run a job, the current release migrate it in place and run more, the previous release run against the upgraded database again, and the current release finish, verifying the audit hash chain at each step. CI runs it with the base of the pull request as the previous release. Run it yourself against your own control database server, with the release you are leaving and the one you are installing, before relying on a rollback in production.

## Database restore

Restore the database only when a release corrupted data in the control or state database. You need the backup taken before the upgrade ([BACKUP.md](BACKUP.md)); rehearse the restore with its drill first.

1. **Stop every platform process.**
2. **Restore** `cdp_control`, and `cdp_state` if it is PostgreSQL, from the backup.
3. **Deploy the previous version, and start it.**
4. **Reconcile.** Runs made after the backup are not in the restored database:
   - Checkpoints go back to the backup: incremental pipelines reload from there. This is safe for upsert sinks; for append sinks, clear the range first ([REPLAY.md](REPLAY.md#what-a-replay-writes)).
   - The audit log and the catalog lose the entries made since the backup. Keep an export of the newer audit entries (`pipeline-cli audit --json --limit 10000`) taken before the restore.

## Pipeline rollback

To return a single pipeline to its previous document, register that version again. `GET /v1/pipelines/<name>/versions/<v>` returns the document. Registering it creates a new version with the old content, so the history is kept.
