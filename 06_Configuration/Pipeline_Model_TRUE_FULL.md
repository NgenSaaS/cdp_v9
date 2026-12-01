# Pipeline Model — TRUE FULL
## 1. Purpose
Defines the versioned declarative contract for sources, transformations, sinks, execution policy, state and governance.
## 2. Structure
`apiVersion`, `kind`, metadata, profile, sources, transformations, sinks, state, quality, security and operational policy.
## 3. Example
```yaml
apiVersion: platform/v1
kind: Pipeline
metadata:
  name: employee-load
spec:
  profile: lean
  source:
    connector: csv
    config: {path: ./employees.csv}
  transformations:
    - type: filter
      predicate: {field: status, operator: equals, value: ACTIVE}
    - type: project
      mapping:
        employee_id: {source: employee_id}
        full_name: {expression: concat(first_name, " ", last_name)}
  sink:
    connector: postgresql
    table: employees
    mode: upsert
    keys: [employee_id]
```
## 4. Validation
Validate version, references, schemas, types, connector capability compatibility, profile compatibility, security references and state configuration before planning.
## 5. Compatibility
Pipeline schema versions are explicit. Changes that alter semantics require migration rules and regression tests.
