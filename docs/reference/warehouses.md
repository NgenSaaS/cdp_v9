# Snowflake, Databricks and BigQuery as sources and sinks (E38-3)

Pipelines read from and write to the three cloud warehouses over their HTTPS SQL APIs with a bearer token: the Snowflake SQL API (`/api/v2/statements`), the Databricks SQL Statement Execution API (`/api/2.0/sql/statements`) and BigQuery `jobs.query`. No driver is installed.

```yaml
source:
  connector: snowflake            # or databricks, bigquery
  config:
    url: https://acme-xy12345.snowflakecomputing.com
    token: secret://vault/warehouse/snowflake-token
    warehouse: ANALYTICS_WH
    query: SELECT id, email, lifetime_value FROM ANALYTICS.PUBLIC.CUSTOMERS
sink:
  connector: databricks
  config:
    url: https://adb-1234567890.12.azuredatabricks.net
    token: secret://vault/warehouse/databricks-token
    warehouse_id: 1a2b3c4d5e6f
    table: main.sales.customers
    mode: upsert
    keys: [id]
```

| Setting | Meaning |
| --- | --- |
| `url` | The account or workspace address, `https://...` (`http://` only for this machine, for tests). |
| `token` | A secret reference. Snowflake: a programmatic access token by default; `token_type: KEYPAIR_JWT` or `OAUTH` for others. Databricks: a personal access or OAuth token. BigQuery: a Google OAuth access token. Tokens are not refreshed, so a short-lived token must outlive the run. |
| `table` | Up to three names joined with dots, letters, digits and `_` (BigQuery also `-`). |
| `query` | Source only, instead of `table`: one SQL statement. |
| Snowflake | `warehouse`, `role`, `database`, `schema`. |
| Databricks | `warehouse_id` (required), `catalog`, `schema`. |
| BigQuery | `project` (required), `location`, `page_size` (default 10,000). |
| `mode`, `keys` | Sink: `append` (default) or `upsert` on `keys`. |
| `rows_per_statement` | Sink: rows per `INSERT` into the staging table (default 500, at most 5,000). |

## Reading

The query runs once and its result is read page by page (Snowflake partitions, Databricks chunks, BigQuery pages), so one page is held at a time. Columns are typed from the result's metadata: integers (Snowflake `NUMBER` with scale 0) as 64-bit integers, floating numbers as numbers, booleans as booleans, everything else as text. Snowflake dates and times and BigQuery timestamps, which the APIs send as numbers, become `YYYY-MM-DD` and `YYYY-MM-DD HH:MM:SS.ffffff` (UTC). Databricks results are read inline, which the API limits to 25 MiB per statement; larger results need a narrower query.

## Writing

The table must exist. The run's rows go to a staging table made like it (`<table>__cdp_<run>`, `CREATE TABLE ... AS SELECT * FROM <table> WHERE 1 = 0`), many rows per `INSERT`, every value a bound parameter. At commit one statement moves them in (`INSERT ... SELECT` for `append`, `MERGE` on `keys` for `upsert`) and the staging table is dropped. So the table changes once, at commit; a run that fails earlier leaves it as it was and drops the staging table (a staging table left by a crash holds only that run's rows and can be dropped). In `upsert` the last row of each key in the run wins; those rows are held in memory until the commit. The account needs to create and drop tables in the table's schema.

A statement still running when the first answer comes back is asked about until it ends, for at most two minutes. Errors show the warehouse's own message (`PLAT-WH-002`), redacted; settings are `PLAT-WH-001`, a value that does not fit its column `PLAT-WH-003`.

## Tested

Against a local server that speaks each API's request and answer shapes and keeps tables in memory (`apps/pipeline-cli/tests/warehouse_connectors.rs`): reading over three pages with types, append, upsert with a repeated key, values never inside statement text, a failed run leaving the table unchanged with no staging table left, and a refused token. This does not prove behaviour against the live services: run the live check below with a test account before relying on them.

## Checking against your own accounts (E39-4)

CI has no warehouse accounts, so the live check runs where you have them. For each warehouse you want checked, set its variables (the list is at the top of `apps/pipeline-cli/tests/warehouse_live.rs`): an address, a token, a schema the token may create tables in, and the warehouse's own setting (Snowflake `WAREHOUSE`, Databricks `WAREHOUSE_ID`, BigQuery `PROJECT`). Then run:

```sh
cargo test -p pipeline-cli --test warehouse_live -- --nocapture
```

For each configured warehouse the check:

1. creates a table with a unique name;
2. appends two rows through a pipeline and reads them back through a source query;
3. upserts with a repeated key and checks that the last row wins;
4. runs a pipeline with a column the table lacks, and checks the table is unchanged;
5. drops the table.

It prints `passed` or the failure for each warehouse, and `skipped` for any warehouse whose variables are not all set. Use a test account or schema: the check creates and drops tables there. The token is passed to the pipelines as `secret://env/...` and never written to a file.

## Not done

- No `deletes` on the sink; no schema changes (the table's columns are not altered).
- Databricks external-link results and Snowflake key-pair signing inside the platform (bring a JWT as the token).
- No incremental reads (`incremental` cursor) for these sources; filter in `query`.
