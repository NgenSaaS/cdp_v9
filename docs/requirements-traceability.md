# Requirements traceability

The SRS assigns five requirements to each capability: versioned contract, pre-execution validation, structured diagnostics, operational evidence, and compatibility. The following matrix is the release-evidence source of truth; every row is exercised by its named test class and must have a release-artifact link before promotion.

| SRS requirement range | Capability | Required automated evidence |
|---|---|---|
| FR-001–005 | Platform configuration | unit, contract, compatibility |
| FR-006–010 | Pipeline lifecycle | integration, recovery |
| FR-011–015 | Pipeline definition | schema, golden, compatibility |
| FR-016–020 | Connector registry | contract, negative capability |
| FR-021–025 | Connector capabilities | contract, planner |
| FR-026–040 | Schema discovery and I/O | connector contract, PostgreSQL integration |
| FR-041–050 | DSL and expression engine | unit, property, fuzz, golden |
| FR-051–060 | Canonical IR and validation | golden IR, conformance |
| FR-061–085 | Planner and physical optimization | planner golden, property, negative |
| FR-086–125 | Executors and relational operators | executor conformance, integration |
| FR-126–150 | Incremental, checkpoints, CDC, streaming | recovery, replay, fault injection |
| FR-151–180 | Quality, metadata, lineage, schema, telemetry, security | governance, security, integration |
| FR-181–210 | Reliability, performance, compatibility, testing, control plane | release certification, benchmark, E2E |

Release evidence is stored per increment under `artifacts/<increment>/` and includes the test report, coverage report, compatibility assessment, known limitations, and rollback/recovery guidance.
