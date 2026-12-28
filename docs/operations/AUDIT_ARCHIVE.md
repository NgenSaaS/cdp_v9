# The audit log's copy outside the database (E39-2)

The audit table refuses updates and deletes, and each entry's hash is chained to the one before it, so `pipeline-cli audit --verify` finds an entry changed or removed with the trigger turned off. What the chain alone cannot catch is a database superuser who removes the newest entries, or rewrites the whole table and recomputes the chain. The fix is to ship each entry, soon after it is written, to storage that the database's owners cannot change, and compare the table with that copy.

## Set it up

1. **Make write-once storage.** Use one of these:
   - an S3 bucket with Object Lock and a default retention rule (compliance mode);
   - a GCS bucket with a locked retention policy;
   - an Azure container with an immutability policy;
   - a write-once mounted folder.

   Make the retention the bucket's default, so every object gets it. The platform writes each file once and never overwrites or deletes one.
2. **Point the scheduler at it.**

   ```sh
   CDP_AUDIT_ARCHIVE_URL=s3://acme-audit/cdp     # or gs://, az://, file:///mnt/worm/cdp, /mnt/worm/cdp
   CDP_AUDIT_ARCHIVE_SECONDS=300                 # how often; default 300
   ```

   Object storage credentials come from the environment, as for the object storage connector: `AWS_*`, `GOOGLE_*` or `AZURE_*`. Give the scheduler's identity permission to write and list objects under that prefix, and no permission to delete them.
3. **Ship once by hand** to start: `pipeline-cli audit --ship-to s3://acme-audit/cdp`.

The scheduler ships every `CDP_AUDIT_ARCHIVE_SECONDS`. Each file is `audit-<first id>-<last id>.jsonl`, with up to 10,000 entries a file, one JSON entry per line.

## Check

```sh
pipeline-cli audit --check-copy s3://acme-audit/cdp
```

It reads the whole archive and checks its own hash chain. Then it compares every archived entry with the table. `PLAT-AUDIT-002` names the first entry that is:

- in the archive but not in the table (removed);
- different from the archived copy (changed);
- in the table among archived entries but not in the archive (added later).

When everything matches, it reports how many entries are archived and how many are not shipped yet. Run it after an incident, in each drill, and on a schedule from somewhere outside the platform.

## What can still happen

- **Entries not shipped yet.** An entry written since the last ship and removed before the next one leaves no trace in the copy. Shorten `CDP_AUDIT_ARCHIVE_SECONDS` to narrow that window.
- **The log changed between ships.** Before shipping, the shipper checks that the first new entry follows the last shipped one in the chain. If it does not, the log was changed after it was shipped. Nothing more is shipped, the scheduler logs `PLAT-AUDIT-002`, and `CdpAuditNotShipped` fires after 30 minutes. Treat it as a security incident.
- **A delay in shipping** shows in `cdp_audit_unshipped_age_seconds` and in the `CdpAuditNotShipped` alert. That metric appears only after the first successful ship.
- **The workspace column** is copied but is not part of the hash. It is compared like every other field.
- **Write-once is the bucket's job.** The platform cannot tell whether the bucket's retention is really set. Check it in the cloud console when you set up the archive.
