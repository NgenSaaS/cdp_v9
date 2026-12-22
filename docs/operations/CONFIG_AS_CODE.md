# Configuration as code

A workspace's sources, mappings, segments, audiences and tracking plan can be written out as one JSON document,
kept in version control, reviewed like code, and applied by a pipeline.

```
GET  /v1/config/export?workspace=acme          -> the document
POST /v1/config/apply?workspace=acme           <- a document; add "dry_run": true to only report
```

Both need the engineer role. Apply is audited as `config.apply`.

```json
{
  "version": 1,
  "sources":  [{ "name": "crm", "connector": "csv", "config": { "path": "crm.csv" }, "description": "CRM" }],
  "mappings": [{ "source": "crm", "id_column": "id", "mapping": { "email": "email_addr" } }],
  "audiences": [{ "name": "oslo-mail", "segment": "locals", "purpose": "marketing", "destination": { "kind": "pull" } }],
  "segments": [{ "name": "locals", "definition": { "filter": { "field": "city", "op": "eq", "value": "Oslo" } } }],
  "tracking_plan": { "mode": "warn", "events": [{ "event": "order", "required": ["total"] }] }
}
```

## What apply does

1. **Checks the whole document first.** Source names and settings, segment names and
   definitions, event types and the plan mode are validated with the same rules as the API. If
   anything is wrong every problem is returned (`PLAT-CFG-001`) and nothing is changed.
2. **Creates what is new, updates what differs, leaves what is the same.** A segment gets a new
   version only when its definition changed, so applying the same document twice is a no-op.
3. **Reports** each item as `create`, `update`, `apply` or `unchanged`.

## What it deliberately does not do

- It never deletes. Something left out of the document stays in the workspace.
- It never publishes a segment. A changed definition becomes a new, unpublished version; going
  live stays a separate, reviewed step.
- It does not apply in one database transaction. Because the document is checked first, a
  failure partway means a database fault, and applying the document again finishes the job.
- Secrets are not part of the document. Connection settings that need a credential carry a
  `secret://` reference, as everywhere else in the platform.

A mapping gets a new version only when it differs; an audience that is the same gets none. An audience must name a segment in the document or already in the workspace. Not yet covered: pruning, and a Terraform provider.
