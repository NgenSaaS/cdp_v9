# Schema changes

When a pipeline run reports a dataset's columns, the platform compares them with the columns
it saw on the dataset's previous run. Each difference becomes a schema change:

| Kind | Meaning |
|---|---|
| `added` | a column that was not there before |
| `dropped` | a column that is gone |
| `retyped` | the same column with a different type |

The first schema a dataset reports is a starting point, not a change. A run that reports no
schema changes nothing.

- `GET /v1/schema-changes` lists the open changes, newest first (`?days=0` includes the reviewed ones).
- `POST /v1/schema-changes/{id}/dismiss` marks one as reviewed (engineer role, audited as `schema.dismiss`).
- Open changes appear in the activity feed as `schema_change` items, so the webhook and email
  digests (`CDP_ACTIVITY_WEBHOOK`, SMTP settings) carry them like freshness and volume alerts.
  A reviewed change leaves the feed.

Limits: the catalog is shared by all workspaces, so changes are too. Only datasets that report a
schema are compared, and a change in a source's own columns before a pipeline reads them is seen
only where a pipeline reports them. Nested fields are compared as one column by name and type.
