# SQL authoring

A `type: sql` step lets analysts write a transformation as one `SELECT`. The platform rewrites it into the declarative steps (`filter`, `project` or `derive`, `aggregate`, `join`, `sort`) while the pipeline loads, so a SQL pipeline and its YAML twin produce the same plan, the same plan hash and the same evidence.

```yaml
transformations:
  - type: sql
    query: >
      SELECT department, count(*) AS employees, avg(salary) AS average_salary
      FROM input
      WHERE active = true
      GROUP BY department
      HAVING count(*) > 1
      ORDER BY average_salary DESC
```

`FROM input` names the data flowing in; the name is only a label (an alias such as `FROM input o` works too).

## Supported

| SQL | Becomes |
| --- | --- |
| `WHERE cond` | `filter` |
| `SELECT a, b AS c, expr AS d` | `project` (computed columns need `AS`) |
| `SELECT *, expr AS d` | `derive` |
| `GROUP BY cols` with `count`, `sum`, `avg`, `min`, `max` | `aggregate` |
| `HAVING` over the selected aggregates | `filter` after the aggregate |
| `ORDER BY a, b DESC` | stable `sort` steps, last key first |
| `[INNER \| LEFT \| RIGHT \| FULL] JOIN t ON x.a = t.b [AND ...]` | `join` |
| `CASE`, `CAST`, `IN`, `BETWEEN`, `LIKE`, `\|\|` and the platform's functions | the same [expressions](expressions.md) |

Expressions are the platform's expression language, so function names and cast targets are the ones listed there. Column qualifiers (`t.col`) are dropped outside `ON`.

A join reads another dataset, so declare it beside the query and use its name in SQL:

```yaml
- type: sql
  query: SELECT * FROM input o LEFT JOIN customers c ON c.id = o.customer_id
  tables:
    customers: { connector: postgresql, config: { url: secret://crm, table: customers } }
```

Like the YAML `join`, this needs the DataFusion executor and the `standard` profile or above.

## Ordering

Without `GROUP BY`, `ORDER BY` may name a column the `SELECT` leaves out; the sort then runs before the projection. When it names a column the query computes, it runs after.

## Not supported

`LIMIT`/`OFFSET`, `DISTINCT` (use `deduplicate`), `WITH`, subqueries, set operations (`UNION`), window functions (use `window`), `CROSS` and non-equi joins, several statements. The platform refuses them with `PLAT-SQL-001` (exit code 3) and says which clause.
