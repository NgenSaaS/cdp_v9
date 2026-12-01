# CSV → PostgreSQL
Lean profile. Source schema is validated, fields are mapped, filters applied, and the sink uses an upsert strategy keyed by the business identifier.

```yaml
profile: lean
source: {connector: csv, path: ./employees.csv}
transformations:
  - type: filter
    predicate: {field: status, operator: equals, value: ACTIVE}
sink: {connector: postgresql, table: employees, mode: upsert, keys: [employee_id]}
```
