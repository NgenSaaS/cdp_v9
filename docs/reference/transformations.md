# Relational transformations (DataFusion executor)

The DataFusion executor runs `join`, `lookup`, `aggregate`, `window`, `normalize` and `denormalize`, plus `sort` and `deduplicate`. Plans that use them need a build with `--features datafusion` (the container image is one) and the `standard`, `analytical` or `enterprise` profile. The `lean` profile refuses them with `PLAT-PLAN-004` before it reads anything.

Prefer SQL? [A `type: sql` step](sql.md) is rewritten into these steps.

The row-level transformations (`filter`, `project`, `derive`, `cast`, `quality`) behave the same on both executors. They are described in [expressions.md](expressions.md).

```yaml
- type: join          # inner (default), left, right, full, semi or anti
  with: { connector: postgresql, config: { url: secret://crm, table: customers } }
  on: [customer_id]   # or { customer_id: id } when the names differ
  how: left
  prefix: customer_   # for right columns whose names clash (default right_)
- type: lookup        # adds fields by a key that is unique in the reference
  with: { connector: parquet, config: { path: /ref/regions.parquet } }
  key: region_code    # or { region_code: code }
  fields: [region_name]   # or { region: region_name }
  on_missing: keep    # keep (nulls), drop or fail
- type: aggregate
  group_by: [department]
  measures:          # a map gives columns in name order; a list keeps its order
    - { name: employees, function: count }    # rows; with field: non-null values
    - { name: average_salary, function: avg, field: salary }
- type: window
  partition_by: [customer_id]
  order_by: [{ field: ordered_at }]          # or [ordered_at]; order: desc
  columns:
    n: { function: row_number }
    previous: { function: lag, field: amount, offset: 1, default: 0 }
    running_total: { function: sum, field: amount }
- type: normalize     # columns to rows
  columns: [q1, q2, q3, q4]
  name: quarter       # default name
  value: amount       # default value
  keep_nulls: false
- type: denormalize   # rows to columns
  group_by: [id]
  name: quarter
  value: amount
  columns: [q1, q2, q3, q4]
  function: first     # first (default), last, sum, avg, min, max or count
```

Window aggregates (`sum`, `avg`, `min`, `max`, `count`) run row by row
in the declared order, ties in input order, or over the whole partition
without an order; `first_value` and `last_value` see the whole partition.

Orders: sort is stable (nulls last ascending, first descending);
deduplicate, lookup and window keep the input order; join keeps the left
order, then the right order, with right-only rows last; aggregate and
denormalize are ordered by their group keys (nulls last); normalize gives
each input row's columns in the listed order. Join keys never match nulls.

## References

A join or lookup reads another dataset through the platform's connectors. Its `with` takes the same `{ connector, config }` as a source, with `secret://` references. A lookup reads only its key and the fields it adds from `postgresql`, `mysql`, `sqlserver`, `odbc` and `parquet` references.

A lookup reference must have unique keys, or the run fails with `PLAT-EXEC-004`. `on_missing: fail` also fails with `PLAT-EXEC-004` and gives the number of unmatched rows.

## Limits

- **Memory and disk:**
  - The input and each intermediate result are written to Arrow IPC files in `CDP_SPILL_DIR` (default: the system temporary directory). The files are removed when the run ends.
  - DataFusion works within a memory pool of `CDP_DATAFUSION_MEMORY_MB` (default 2048). Sorts, aggregates and windows spill to disk beyond it.
  - The output streams back from disk to the sink.
  - The join or lookup reference itself is held in memory, so keep references to lookup-sized tables.
- **Output column order:**
  - A map of measures or window columns gives the columns in name order. A list keeps the order you write.
  - `project` mappings are also in name order.
- **Join keys:** nulls never match.
