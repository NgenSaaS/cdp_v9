# Mapping workbooks

Analysts often keep source-to-target mappings in a spreadsheet. `generate-from-mapping` turns that workbook into pipelines, so the workbook stays the place where mappings are maintained and the YAML is regenerated from it, not edited by hand.

```sh
pipeline-cli generate-from-mapping mappings.xlsx --out pipelines/
```

Each pipeline that validates is written as `<pipeline>.yaml`. `mapping-report.md` lists every pipeline and what was wrong with the ones that were not written. The command exits with 3 if any pipeline had a problem, and writes the rest anyway.

## Sheet `Pipelines`

One row per pipeline. The first row holds the column names (case and spaces do not matter).

| Column | Meaning |
| --- | --- |
| `pipeline` | Pipeline name (required, unique) |
| `lifecycle` | `one_time` (default), `scheduled` or `continuous` |
| `schedule` | Cron expression, for `scheduled` |
| `source_connector`, `source_location` | Connector and its path (files) or table (databases) |
| `source_url` | A `secret://` reference to the connection (databases) |
| `incremental_column` | Cursor column for incremental reads |
| `filter` | Row filter, in the [expression language](../reference/expressions.md) |
| `sink_connector`, `sink_location`, `sink_url` | The same for the target |
| `sink_mode` | `append`, `upsert` or `replace` |
| `sink_keys` | Comma-separated key columns, for `upsert` |

## Sheet `Columns`

One row per target column.

| Column | Meaning |
| --- | --- |
| `pipeline` | Which pipeline the column belongs to |
| `target` | Name of the column in the target |
| `source` | A source column to copy, or |
| `expression` | An [expression](../reference/expressions.md) to compute it (give one of the two) |
| `type` | Optional cast: `integer`, `decimal(12,2)`, `date`, ... |
| `notes` | Ignored; keep your own comments here |

Columns become one `project` step, after the `filter`. A column with a `source` and a `type` becomes ``cast(`source` as type)``; with an `expression` and a `type`, `cast((expression) as type)`.

## Checks

Every generated document goes through the same validation as `pipeline-cli validate`, so a bad connector, an inline password (use `secret://`), or an expression that does not parse is reported against its pipeline. A column mapped twice, a pipeline listed twice and columns for a pipeline that is not on the first sheet are reported as `PLAT-MAP-001`.

The sample `apps/pipeline-cli/tests/fixtures/mapping.xlsx` shows the layout.

## Customer mapping workbooks

The customer mapping of a source (which column feeds which customer attribute) can be taken out as a workbook, edited and sent back:

```sh
curl -H "Authorization: Bearer $TOKEN" -o crm-mapping.xlsx \
  "$API/v1/sources/crm/mapping/workbook?workspace=default"            # ?version=N for an older one
curl -X PUT -H "Authorization: Bearer $TOKEN" --data-binary @crm-mapping.xlsx \
  "$API/v1/sources/crm/mapping/workbook?workspace=default"            # engineer role
```

Sheet `Mapping` has a row for every attribute of the customer model (`attribute`, `source_column`, then `class`, `type` and `notes` for the reader); a blank `source_column` means not mapped. Sheet `Source` has an `id_column` row (the other rows are informational). Import checks the workbook like any saved mapping and creates a new version only if it differs from the latest; a repeated attribute, an unknown attribute or a bad column name is refused with every reason, and nothing is saved. Cells are written as text, never as formulas.
