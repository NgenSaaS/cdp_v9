# Migrating from Pentaho Kettle (PDI)

## Size the estate first

`pipeline-cli assess-kettle` inventories an estate and scores every file, so the migration can be planned before anything is converted. It reads the files only; passwords are never read and no pipelines are written.

```sh
pipeline-cli assess-kettle /srv/kettle/repository --out assessment/ --hours-per-point 0.5
# 58 files: 31 low, 18 medium, 7 high, 2 very high; 1240 points, about 620 hours
```

`--out` gets three files:
- `assessment.md`: the summary for the project plan: totals, files by size, the most complex files, every step and job-entry type in use, database connections, and the files that use variables;
- `assessment.json`: everything, for tooling;
- `assessment.csv`: one row per file, for a spreadsheet.

**How a file is scored.** Each step or job entry adds points by how hard it is to reproduce, and the extras below add more:

| What | Points |
| --- | --- |
| A step `convert-kettle` handles | 1 (2 for calculators, mappers and insert/update; 3 for lookups, joins and grouping) |
| Script or Java steps (`ScriptValueMod`, `UserDefinedJavaClass`, …) | 8 each: the logic has to be rewritten |
| External calls (shell, web service, mail, SQL execution) | 5 each |
| A step the converter does not know | 6 each |
| Job entries | 0 for the START, transformation and success entries; 4 for shell, SQL, mail and file entries; 6 for evaluations; 5 if unknown |
| A branch (a step with more than one output) | 2 per extra output |
| A conditional job hop | 2 each |
| A Kettle variable | 2 each |
| A database connection | 3 each |
| Long SQL | 1 per 400 characters, up to 6 per step |
| A manual edit left after conversion | 2 each |

Size is **low** below 15 points, **medium** below 40, **high** below 100 and **very high** above that. Effort is points × `--hours-per-point` (default 0.5). That figure is only a starting point: convert a few low and medium files, see how long they really take, and set it from that. The report also names the connections to create as secrets and the variables that become run parameters.

## Convert

`pipeline-cli convert-kettle` turns Kettle transformations (`.ktr`) and jobs (`.kjb`) into CDP pipelines, plus a report of what still needs an engineer.

```sh
pipeline-cli convert-kettle /srv/kettle/repository --out migrated/ --timezone Asia/Kolkata
# transformations: 41/58 converted without edits (70%), 15 need edits, 2 not converted
# jobs: 9/14 converted without edits (64%), 5 need edits, 0 not converted
```

The command searches directories recursively. In `--out` it writes:
- one `<pipeline>.yaml` per pipeline;
- `conversion-report.md`, for people;
- `conversion-report.json`, for tracking progress across waves.

Every generated pipeline is validated, and planned when the build has the DataFusion executor. A pipeline that fails either check counts as needing edits.

## How files map

- **Transformations:**
  - Each output step becomes one pipeline, covering the steps from the source to that output.
  - If a transformation has several outputs, it becomes several pipelines, named `<transformation>-<output step>`, and each one reads the source.
  - A lookup's or join's second input becomes the `with` dataset of the `lookup` or `join`.
- **Jobs:**
  - The START entry's schedule becomes `spec.schedule` on every pipeline the job runs.
  - Success hops between TRANS entries become `depends_on`, which the scheduler enforces (see the README's scheduling section).
  - Kettle fires schedules in the server's local time, so give that time zone with `--timezone`.
- **Connections:**
  - Each Kettle connection becomes `secret://kettle-<name>`. Store its URL in the organisation's secret store; see [SECRETS.md](../operations/SECRETS.md).
  - PostgreSQL, MySQL/MariaDB and SQL Server use their native connectors. Other databases go through `odbc`.
  - Kettle passwords are never read.
- **Paths:**
  - `${Internal.Transformation.Filename.Directory}` and the job directory variables resolve to the input file's folder.
  - Other `${NAME}` variables stay in place and are declared as run parameters read from the `NAME` environment variable, as Kettle reads them. Set the variable, or pass `--param NAME=<value>`. The report lists each one as a warning.
  - `%%NAME%%` variables, and names that are not plain identifiers, are flagged as manual edits.

## Steps

| Kettle step | CDP | Notes |
| --- | --- | --- |
| Table input | `postgresql`, `mysql`, `sqlserver` or `odbc` source with `query` | The row limit is dropped with a warning; queries with parameters from another step need edits |
| CSV file input, Text file input | `csv` or `fixed_width` source | Typed fields become casts. A simple file-mask regex (`.*\.csv`) becomes a wildcard |
| Microsoft Excel input | `excel` source | One sheet, with a header row |
| Table output | sink with `table` | `truncate` → `mode: replace`; specified fields → `project` |
| Insert / update | sink with `keys` (upsert) | Columns Kettle only set on insert are updated too (warning). The ODBC sink cannot upsert |
| Select values | `project`, `derive` casts | The Remove tab and renames on the Meta tab need edits |
| Filter rows | `filter` | The false branch becomes `not coalesce(condition, false)`. Conditions combine left to right, as in Kettle |
| Calculator | `derive` | 29 calculation types. Fields marked "remove" need edits |
| Add constants, Value mapper, String operations, If field value is null | `derive` | Only "replace by field" is supported for If null |
| Sort rows | `sort` | A sort that only feeds a Merge join or Group by is dropped |
| Unique rows, Unique rows (HashSet) | `deduplicate` | |
| Group by, Memory group by | `aggregate` | Sum, average, min, max, the counts, first and last |
| Stream lookup, Database lookup | `lookup` | A key that repeats in the reference fails the run (warning) |
| Merge join | `join` | One input must be a plain source |
| Add sequence | `window` `row_number` | Database sequences need edits |
| Dummy, Blocking step | dropped | |

Pipelines with joins, lookups, aggregates or windows get `profile: standard` so that they run on the DataFusion executor.

## What needs an engineer

Every other step type is left out of the pipeline. Where it would have been, a `# TODO:` line is added at the top of the YAML, and the report counts it under **What blocks conversion**. The most common blockers are:
- JavaScript;
- Execute SQL script;
- Set or Get variables;
- sub-transformations;
- streams merged with Append streams.

Run the converter over the whole estate before a migration wave. The report shows which blockers decide the most files, and those are where to spend the effort.
