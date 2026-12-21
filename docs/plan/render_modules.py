import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import modules as m

by_rel, by_epic = m.totals()
_pts = {i[0]: i[2] for e in m.EPICS for i in e[3]}
done_pts = sum(_pts[k] for k, v in m.STATUS.items() if v[0] == 'done')
done_n = sum(1 for v in m.STATUS.values() if v[0] == 'done')
part_n = sum(1 for v in m.STATUS.values() if v[0] == 'partial')
test_n = sum(1 for v in m.STATUS.values() if v[0] == 'testing pending')
total = sum(by_rel.values()); n = sum(len(e[3]) for e in m.EPICS)
cap = {r[0]: r[4] for r in m.RELEASES}
o = []; w = o.append

w(f"""# Customer data modules: epics and backlog

Status: Draft for founders' review, 2026-12-11. Companion to `docs/IMPLEMENTATION_PLAN.md` (R0–R4, GA 1.0 on 16 Jul 2027), `docs/TARGET_ARCHITECTURE.md` and the Zorvek design mock-ups in `mockups/zorvek`.

## 1. What is being added, and what it changes

Ten modules in two groups, shown in the console navigation:

- **Workspace:** Overview, Customer 360, Customer Explorer, Segments, Audiences.
- **Data management:** Data Sources, Data Ingestion, Data Mapping, Identity Resolution, Data Quality.

The platform today moves and checks data (pipelines, runs, evidence, lineage). These modules add what a customer data platform needs on top: a **unified customer profile**, **identity resolution**, and the screens and APIs to explore, segment and activate it. The plan has **{len(m.EPICS)} epics (E16–E{15+len(m.EPICS)}), {n} stories, {total} points**, in {len(m.RELEASES)} releases after GA.

**This conflicts with two scope cuts in the GA plan (section 3 there) and needs a founders' decision:**

1. *"No visual pipeline designer / console is read-mostly"* — the wizard, mapping editor and segment builder are authoring screens. They write registry rows and generated pipelines, not hand-drawn pipeline graphs, but they do move the console past read-mostly.
2. *"No AI/ML training, registry or inference"* — nothing here needs it. Mapping suggestions are deterministic rules, not a model. The mock-up's AI assistant panel is **not** in this plan.

The plan is therefore scheduled **after GA** so the pilot timeline is not touched. Starting earlier means taking people from R1–R4, which have ~14% slack.

## 2. Requirements

**Functional (summary; each module's detail is its epic):**

| Module | The user can… |
|---|---|
| Overview | see platform and customer-data health, recent activity and what to set up next |
| Data Sources | register, test, pause and remove sources without exposing credentials |
| Data Ingestion | load by batch, API and stream; see lag and backlog; replay and reprocess failures |
| Data Mapping | map source fields to the customer model, preview, version and roll back |
| Identity Resolution | merge records into one person, see why, review doubtful matches, undo a merge |
| Data Quality | see scores and failing rules, inspect and reprocess failed records |
| Customer Explorer | filter millions of profiles, save searches, export under policy |
| Customer 360 | see one customer's attributes with provenance, identity graph, timeline and consent |
| Segments | define, estimate, publish and keep segments current |
| Audiences | send a segment to a destination with consent applied and a reconciliation |

**Non-functional (targets to confirm in M1; they drive the stories' acceptance criteria):**

| Area | Target |
|---|---|
| Scale | 10M unified profiles, 1B events, 50 live segments (reference size) |
| Read latency | profile point read p95 < 50 ms; Explorer filter p95 < 2 s at 10M |
| Ingestion | 5,000 events/s sustained through the collection API |
| Freshness | segment refresh hourly; event to profile < 5 minutes |
| Privacy | PII masked by default; every reveal audited; erasure across all stores |
| Isolation | workspace isolation enforced in the database, not only in the API |
| Security | credentials only as `secret://` references; same OIDC/RBAC as the rest of the platform |
| Operability | each module exposes metrics and run evidence like any pipeline |

## 3. Planning assumptions

| Area | Assumption |
|---|---|
| Start | Sprint 16 begins Monday 19 Jul 2027, the week after GA. 2-week sprints. |
| Team | The same 5 engineers (about 35 points a sprint) plus a front-end engineer and a part-time designer from M1. Without these the console stories (about 40% of points) double in length. |
| Sizing | 1 point ≈ 1 ideal engineer-day, as in the GA plan. |
| Architecture | ADR-0009 to ADR-0012 stand. New: ADR-0013 (customer data stores, accepted with the first slice of M1) and ADR-0014 (identity resolution) are the first stories of E16 and E21. |
| Hosting | Self-hosted, as in 1.0. No multi-tenant SaaS. |

## 4. High-level design

```
 Sources (DB, files, SaaS, Kafka)      Web / app SDKs
        |                                   |
        v                                   v
  [E18 Source registry] --test/discover--> [E19 Collection API]
        |                                   |
        v                                   v
  [E19 Ingestion jobs = platform/v2 pipelines]   <- existing planner, runner, evidence
        |  mapping (E20)  |  quality rules (E22)        |  quarantine / DLQ
        v                 v                              v
  +---------------------------------------------------------------+
  |  Profile store (PostgreSQL)   Event store (partitioned + Parquet)|
  |  Identity graph (PostgreSQL)  Search index (behind an interface) |
  +---------------------------------------------------------------+
        ^  identity resolution (E21) rewrites clusters incrementally
        |
  /v1/customers  /v1/segments  /v1/audiences  /v1/sources ...   (OpenAPI, RBAC, audit)
        |
  Console modules: Overview, Explorer, 360, Segments, Audiences, Sources, Mapping, Identity, Quality
        |
  [E26 Audience sync = platform/v2 pipelines] --> destinations (files, DB, Kafka, REST)
```

Principle: **everything that moves data is a pipeline**, so it inherits plans, run evidence, lineage, retries and audit. The new code is the customer model, the stores, identity resolution, the query/segment engine and the screens.

## 5. Core data model (v1, to be finalised in E16-2)

| Entity | Key fields |
|---|---|
| `profile` | `profile_id`, `workspace_id`, attributes (typed, classified), `created_at`, `updated_at`, `confidence` |
| `identity` | `identity_id`, `profile_id`, `type` (email, phone, device, crm id…), `value_normalised`, `source`, `first_seen`, `confidence` |
| `match_decision` | `decision_id`, `rule`, `score`, `outcome` (auto, review, rejected), `decided_by`, `evidence`, `reversed_by` |
| `event` | `event_id`, `workspace_id`, `profile_id`, `type`, `ts`, `properties`, `source`, `idempotency_key` |
| `consent` | `profile_id`, `purpose`, `state`, `basis`, `ts`, `source`, history rows are append-only |
| `segment` / `segment_version` / `segment_member` | definition JSON, version, status; membership with entered/exited timestamps |
| `audience` / `audience_sync` | segment version, destination, schedule; each sync links to its run |
| `source` / `mapping_version` | registry record with secret references; immutable mapping versions |

## 6. Decisions and trade-offs

| Decision | Chosen for M1–M4 | Alternative | Why / what we give up | Revisit when |
|---|---|---|---|---|
| Profile and graph store | PostgreSQL | Dedicated graph or document database | One datastore the pilot already runs; we lose graph traversal speed and horizontal write scale | > 50M profiles or p95 targets missed |
| Event store | Partitioned PostgreSQL + Parquet archive | ClickHouse or a lakehouse engine | Fewer moving parts; slower analytics on a billion events | Behavioural segments exceed refresh window |
| Search | PostgreSQL trigram/FTS behind an interface | OpenSearch from day one | Faster to ship, less operational burden; weaker fuzzy search | Explorer p95 > 2 s at 10M |
| Identity matching | Deterministic first, probabilistic second, human review | ML entity resolution | Explainable and auditable; lower recall on messy data | Review queue grows faster than it is cleared |
| Mapping suggestions | Rules over names, types, samples | LLM-based suggestions | No data leaves the platform; fewer suggestions | After GA, as an optional module |
| Segment evaluation | Scheduled batch into a membership table | Real-time evaluation | Cheap and predictable; up to an hour stale | A client needs triggered journeys |
| Segment editing | Visual builder; SQL view read-only | Free SQL editing | SQL injection and PII leakage risk avoided | Demand from analysts, then with a validated, allow-listed SQL subset |
| Workspace isolation | Row-level security in the database | API-level checks only | Stronger guarantee; more care in every query | — |

## 7. What is reused from the platform

| Existing | Used for |
|---|---|
| Connectors and secret providers | Sources, discovery, destinations |
| Planner, runner, worker queue | Ingestion and audience-sync pipelines |
| Quality operators and evidence | Quality scores and failed records |
| Lineage catalog | Per-attribute lineage on Customer 360 |
| RBAC, OIDC, audit chain | Permissions, PII reveal, approvals |
| Backfill, retries, scheduler | Replay and refresh |
| Console shell | All new screens (no new framework) |

## 8. Releases and gates
""")
w("| Release | Name | Sprints | Dates | Points (load) | Exit gate |")
w("|---|---|---|---|---|---|")
for rid, name, spr, dates, c, gate in m.RELEASES:
    w(f"| {rid} | {name} | {spr} | {dates} | {by_rel[rid]} / {c} ({round(100*by_rel[rid]/c)}%) | {gate} |")
w(f"""
Done: {done_pts} of {total} points ({done_n} stories done, {part_n} partly, {test_n} testing pending). Total {total} points against {sum(cap.values())} of capacity. Year-end holidays fall in M3, which is why its capacity is for six sprints. There is no pilot-change buffer in this plan; client change requests beyond ~10% push M4 out.

## 9. Epics
""")
w("| Epic | Name | Purpose | Points | Releases |")
w("|---|---|---|---|---|")
for eid, name, purpose, items in m.EPICS:
    w(f"| {eid} | {name} | {purpose} | {by_epic[eid]} | {', '.join(sorted({i[3] for i in items}))} |")
w("""
## 10. Backlog by epic

Priority: M1 is P0 for everything after it. Console stories need the matching API story merged first. Stories that touch customer data also need E17-2 (workspace isolation) and E16-5 (PII masking) done.
""")
for eid, name, purpose, items in m.EPICS:
    w(f"### {eid} — {name}\n\n{purpose}\n")
    w("| ID | Story | Pts | Release | Acceptance | Status |"); w("|---|---|---|---|---|---|")
    for sid, t, p, r, a in items:
        st, note = m.STATUS.get(sid, ("", ""))
        w(f"| {sid} | {t} | {p} | {r} | {a} | {(st + ': ' + note) if st else ''} |")
    w("")
w("""## 11. Order of work inside each release

| Release | Order |
|---|---|
| M1 | E16-1/2 (decide and fix the model) → E16-3/4/6 (stores and API) → E17-2/3/4/5 (isolation, permissions, audit) → E18-1/2/3 (registry) → E19-1/2 (ingestion as pipelines) → E18-4, E17-1/6 (first screens) |
| M2 | E20-1/2 and E21-1..4 (mapping and deterministic identity) → E19-3..7 (API, stream, DLQ) → E22-2..5 (quality) → E18-5 (wizard) → E20-3..5 (editor) |
| M3 | E21-5..8 (probabilistic, review, unmerge) → E23 (Explorer) → E24 (Customer 360) → E16-8 (search) → E17-8, E20-6, E22-6 |
| M4 | E25 (Segments) → E26 (Audiences) → deferred hardening: E16-9 erasure, E23-7, E21-9/10, E19-8, E22-7/8, E20-7 |

Erasure (E16-9) is deliberately in M4 but **must be done before any real personal data is loaded in production**. If a client loads real data earlier, pull it forward.

## 12. Risks

| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| Scope grows past GA while the pilot is still running | High | High | Start only after the R4 gate; founders decide in section 13 |
| Identity resolution quality is poor on real data | Medium | High | Labelled-set precision/recall gate (E21-9); human review queue; unmerge |
| PostgreSQL does not meet 10M-profile latency | Medium | Medium | Load tests in M1 (E16-3, E16-7); search behind an interface |
| Privacy incident (PII shown, not erased) | Low | Very high | Masking by default, audited reveal, erasure, isolation tests before real data |
| Front-end effort underestimated | High | Medium | Dedicated front-end engineer; reuse the existing shell and component set |
| Segment evaluation too slow on behavioural rules | Medium | Medium | Hourly batch, incremental evaluation, event-store partitioning |
| Consent honoured in the app but not in syncs | Low | High | Consent applied inside the sync pipeline (E26-2) with a test per destination |

## 13. Decisions needed from the founders

1. Take on these modules after GA, at all, given the GA scope cuts (section 1). Needed before any M1 work.
2. Staffing: a front-end engineer and part-time designer from 19 Jul 2027, or accept roughly twice the duration.
3. Who owns real customer data in the pilot (controller vs processor), and whether production data is loaded before M4 (it forces E16-9 forward).
4. Whether destinations in M4 are files, databases, Kafka and REST only, or a named ad/marketing tool (each one is a separate connector story, not in these totals).
5. The AI assistant panel in the mock-ups is out of scope; confirm it stays out.

## 14. Not in this plan

AI assistant and model-based suggestions; predictive models and recommendations; campaigns and journeys; a billing module; free SQL editing of segments; multi-tenant SaaS hosting; named third-party marketing destinations; real-time (per-event) segment membership.

---
Generated from `docs/plan/modules.py` by `python docs/plan/render_modules.py`; edit the data there and re-render to keep totals consistent.
""")
open(sys.argv[1] if len(sys.argv) > 1 else 'docs/CUSTOMER_MODULES_PLAN.md', 'w', encoding='utf-8').write("\n".join(o))
print("ok", total, n)
