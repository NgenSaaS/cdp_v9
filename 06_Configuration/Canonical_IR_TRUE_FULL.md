# Canonical IR — TRUE FULL
## Nodes
Scan, Filter, Project, Cast, Join, Lookup, Normalize, Denormalize, Aggregate, Deduplicate, Sort, Window, Sink.
## Node contract
`node_id`, `operator`, `inputs`, `output_schema`, `expressions`, `properties`, `provenance`.
## Purpose
The IR is the semantic stability boundary between authoring and execution. It supports lineage, planning, optimization and executor conformance.
