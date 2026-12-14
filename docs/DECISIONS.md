# Product and scope decisions

Taken by the founder on 13 December 2026, in answer to the list of open questions. Each row
says what was decided and where it shows up. Source of truth for the stories is
`docs/CUSTOMER_MODULES_PLAN.md`.

| # | Question | Decision | Effect |
| --- | --- | --- | --- |
| 1 | Customer-module scope cuts for GA | Lifted for the customer modules only | Stories cut from GA are built; other areas keep their scope |
| 2 | Probabilistic matching: auto-merge or review | Scored matching with a review queue; auto-merge only if a workspace sets a threshold | E21-5/6/8/9; ADR-0014 update |
| 3 | Failed rows | Keep masked only; no raw retention | E19-7, E22-6 closed as decided |
| 4 | Kafka / NATS ingestion | Deferred, then reversed on 14 December: build it | E19-4 built (event streams) |
| 5 | Audiences | Pull-only, then reversed on 14 December: build the push | E26-3 (in progress; see the plan) |
| 6 | Search over text | Accept the substring ("contains") limit; no OpenSearch | Documented in the explorer report |
| 7 | Editions | Open core (7.b) | `docs/EDITIONS.md` |
| 8 | First release | Tag and publish `v0.1.0` now (8.a) | Tagged after CI is green on main |
| 9 | Approver notifications | Console always, plus an optional webhook channel | `GET /v1/approvals`, Approvals page, `CDP_APPROVAL_WEBHOOK` |
| 9 | Custom attributes | Removal allowed only when nothing uses the attribute; no rename | `DELETE /v1/customers/model/attributes/{name}` |
| 9 | Composite indexes | Not built for now | Deep filtered paging is measured in `docs/BENCHMARKS.md` |

Where a decision was read rather than stated in full, the reading is the one written here;
a correction from the founder overrides this file.
