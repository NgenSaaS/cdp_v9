# Documentation

Start with the [five-minute quickstart](QUICKSTART.md): a pipeline running with no database.

| Section | What is in it |
| --- | --- |
| [Concepts](CONCEPTS.md) | The model in one page: document, planner, executor, profile, lifecycle, evidence |
| Reference | [Connectors and their capabilities](reference/connectors.md) (generated, checked in CI), [expressions](reference/expressions.md), [SQL steps](reference/sql.md), [transformations](reference/transformations.md), [Iceberg](reference/iceberg.md), [ODBC](reference/odbc.md). The JSON Schema for editors is `schemas/platform-v2.schema.json` (`pipeline-cli schema`) |
| Operations | [Deployment](operations/DEPLOYMENT.md), [secrets](operations/SECRETS.md), [API](operations/API.md), [console](operations/CONSOLE.md), [continuous runs](operations/CONTINUOUS.md), [catalog and lineage](operations/CATALOG.md), [observability](operations/OBSERVABILITY.md), [promotion](operations/PROMOTION.md), [orchestrators](operations/ORCHESTRATORS.md), [data products](operations/DATA_PRODUCTS.md), [releasing](operations/RELEASING.md) |
| Runbooks | [Failures](runbooks/FAILURES.md), [recovery](runbooks/RECOVERY.md), [replay](runbooks/REPLAY.md), [backfill](runbooks/BACKFILL.md), [upgrade](runbooks/UPGRADE.md), [rollback](runbooks/ROLLBACK.md), [control plane](runbooks/CONTROL_PLANE.md), [on call](runbooks/ON_CALL.md) |
| Migration | [Kettle](migration/KETTLE.md), [mapping workbooks](migration/MAPPING.md) |
| Security | [Security review](security/SECURITY_REVIEW.md), [test data governance](TEST_DATA_GOVERNANCE.md) |
| Policy | [Editions, licence, versioning and support](policy/EDITIONS_AND_SUPPORT.md) |
| Release | [Release gate](release/RELEASE_GATE.md), [known limitations](release/KNOWN_LIMITATIONS.md) |
| Design | [Target architecture](TARGET_ARCHITECTURE.md), [deployment profiles](DEPLOYMENT_PROFILES.md), [implementation plan](IMPLEMENTATION_PLAN.md), [requirements traceability](requirements-traceability.md), [contributing](CONTRIBUTING.md) |

These pages are plain Markdown and read the same on GitHub and in an editor. The generated pages (connector reference, JSON Schema) are rebuilt by tests that fail when they drift from the code, so they cannot go stale.
