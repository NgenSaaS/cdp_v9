# Transformation DSL — TRUE FULL
## Operators
Project/mapping, filter, cast, join, lookup, normalize, denormalize, aggregate, deduplicate, sort and window.
## Expressions
Typed function calls, field references, literals, boolean predicates, CASE expressions and casts.
## Semantics
Null behavior, invalid-record policy, ordering and determinism are explicit.
## Example
```yaml
aggregate:
  group_by: [department]
  measures:
    employee_count: {function: count, field: employee_id}
    average_salary: {function: avg, field: salary}
```
