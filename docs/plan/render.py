import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import backlog as b

CAP = {'R0': 50, 'R1': 140, 'R2': 140, 'R3': 105, 'R4': 105}
by_rel, by_epic = b.totals()
total = sum(by_rel.values())
nstories = sum(len(e[3]) for e in b.EPICS)

out = []
w = out.append

w("""# Implementation Plan — CDP to market with a pilot client

Status: Draft for founders' review, 2026-12-04. Companion to `docs/TARGET_ARCHITECTURE.md` and ADR-0009/0010/0011.
Supersedes the release sequence in `docs/PRODUCTION_BACKLOG.md` (its epics are folded in below).

## 1. Goal

Ship **CDP 1.0 (GA) by 16 July 2027**, proven in production at one pilot client, with batch, incremental and CDC pipelines running under the evidence, lineage and recovery guarantees the architecture promises — and with everything a second client needs to onboard without the founding engineers.

Plan at a glance: **5 releases, 16 two-week sprints, 16 epics, %d stories, %d points** against ~540 points of capacity (86%% loaded; the slack sits in R3–R4 for pilot change requests).

## 2. Planning assumptions

| Area | Assumption (change these and the plan moves) |
|---|---|
| Pilot client | Mid-market, legacy ETL estate (Kettle or similar), 20–40 batch jobs, 2–5 CDC feeds. Sources: one legacy RDBMS (Oracle/SQL Server/HANA via ODBC), MySQL or PostgreSQL, files over SFTP. Targets: PostgreSQL + Parquet on object storage. Real-time testing happens in the pilot's environment (R3). |
| Team | 5 engineers: 2 core Rust (planner, executors), 1 connectors, 1 platform/DevOps/security, 1 full-stack (API from R2, console in R4). CTO as architect/reviewer. A separate delivery lead runs the pilot workstream. |
| Sizing | 1 point ≈ 1 ideal engineer-day. ~7 points per engineer per sprint after meetings and pilot support → 35/sprint; 25/sprint in S0–S1 (setup, year-end holidays). |
| Calendar | Sprint 0 starts Monday 7 Dec 2026; 2-week sprints; GA at the end of S15 (16 Jul 2027). |
| Architecture | ADR-0009 Arrow batches, ADR-0010 lifecycle/execution split, ADR-0011 RisingWave as external engine are accepted and not revisited. |
""" % (nstories, total))

w("""## 3. What we are deliberately not building before GA

Opinionated cuts — each one protects the pilot timeline:

- **No visual pipeline designer.** YAML + SQL + the Kettle translator cover the pilot. The console is read-mostly.
- **No home-grown streaming engine.** Stateless CDC replication runs natively; anything stateful goes to RisingWave (ADR-0011).
- **No full orchestrator.** A small cron + dependency scheduler, plus hooks for the pilot's existing Airflow/Dagster/Control-M.
- **No hand-written joins/aggregates.** DataFusion executes them; the native runtime keeps only simple Arrow-kernel operators.
- **No long-tail SaaS connectors.** One REST source in R3; a Singer/Airbyte bridge is a post-GA option.
- **No AI/ML training, registry or inference.** The platform stops at reproducible feature/training datasets.
- **No multi-tenant SaaS hosting.** 1.0 is self-hosted (Compose, Helm, air-gapped bundle).

## 4. Releases and gates
""")
w("| Release | Name | Sprints | Dates | Points (load) | Exit gate |")
w("|---|---|---|---|---|---|")
for rid, name, spr, dates, gate in b.RELEASES:
    w(f"| {rid} | {name} | {spr} | {dates} | {by_rel[rid]} / {CAP[rid]} ({round(100*by_rel[rid]/CAP[rid])}%) | {gate} |")

w("""
## 5. Pilot workstream (runs in parallel, owned by the delivery lead)

| Step | When | Output | Feeds |
|---|---|---|---|
| P1 Discovery and inventory | S0 | Pipeline inventory (sources, volumes, schedules, SLAs, transformations), top-15 legacy steps, CDC candidates, security constraints | Fixes the E5 connector list and E14-1 step list |
| P2 Environments and access | S0–S1 | UAT and prod access, secret store, network paths, sample data agreement | E8-2, E10-4 |
| P3 Acceptance criteria | S1 | Per-pipeline reconciliation rules, lag SLO for CDC, support hours, Sev definitions | E7-3, E11-7 |
| P4 Migration wave 1 (5 pipelines) | S4–S5 | Running in UAT with evidence and reconciliation | R1 gate |
| P5 Waves 2–3 (remaining batch) | S6–S9 | Production cut-over, legacy jobs retired | R2 gate |
| P6 CDC feeds | S10–S12 | Live CDC with lag/replay drills | R3 gate |
| P7 Hypercare and case study | S13–S15 | Metrics before/after, approved case study | E15-4 |

**Feedback loop:** every pilot defect or change request enters the backlog with a `pilot` label and is triaged weekly; R3–R4 carry ~60 points of buffer for them.

## 6. Epics
""")
w("| Epic | Name | Purpose | Points | Releases |")
w("|---|---|---|---|---|")
for eid, name, purpose, items in b.EPICS:
    rels = sorted({i[3] for i in items})
    w(f"| {eid} | {name} | {purpose} | {by_epic[eid]} | {', '.join(rels)} |")

w("""
## 7. Backlog by epic

Priority: everything in R0–R2 is P0 for the pilot; R3 is P0 for CDC sign-off; R4 is P0 for GA except where marked post-GA.
""")
for eid, name, purpose, items in b.EPICS:
    w(f"### {eid} — {name}\n\n{purpose}\n")
    w("| ID | Story | Pts | Release | Acceptance |")
    w("|---|---|---|---|---|")
    for sid, title, pts, rel, acc in items:
        w(f"| {sid} | {title} | {pts} | {rel} | {acc} |")
    w("")

w("""## 8. Sprint plan

| Sprint | Dates | Engineering focus | Points | Pilot |
|---|---|---|---|---|
| S0 | 7–18 Dec 2026 | Repo clean-up, CI, crate consolidation, test infra, Arrow type mapping (E0-1..5, E1-1) | 20 | P1 discovery |
| S1 | 21 Dec – 1 Jan | Async BatchStream, Arrow operators, v2 schema, secret refs (E1-2/3, E2-1/4) | 21 | P2 environments, P3 criteria |
| S2 | 4–15 Jan 2027 | Planner-driven runner, expressions, CSV/JSON on Arrow, v1→v2 migrator, state store, DataFusion table providers (E3-1, E1-4/5, E2-2, E6-1, E4-2) | 34 | Wave-1 mappings |
| S3 | 18–29 Jan | IR → DataFusion translator, PostgreSQL COPY, incremental cursors, idempotent sinks, TLS (E4-1, E5-1, E6-2/3, E8-1) | 34 | Wave-1 build |
| S4 | 1–12 Feb | Pilot DB and file connectors, quality operators, redaction audit (E5-2/3/4/5, E7-2, E8-3) | 34 | Wave-1 UAT starts |
| S5 | 15–26 Feb | Evidence bundle, reconciliation, secret providers, conformance and contract suites, executor selection, explain (E7-1/3, E8-2, E4-3, E5-8, E3-3/5) | 36 | **R1 gate: 5 pipelines in UAT** |
| S6 | 1–12 Mar | Registry, API, worker queue; release pipeline, schema export, workload classifier, plan persistence (E9-1/2/3, E0-6, E2-5, E3-2/6) | 34 | Wave 2 |
| S7 | 15–26 Mar | Kettle translator, scheduler, orchestrator hooks, RBAC/OIDC, audit, solution templates (E14-1, E9-4/5, E8-4/5, E2-3) | 35 | Wave 2 |
| S8 | 29 Mar – 9 Apr | OTel, metrics, alerts, Helm/air-gapped, runbooks; object storage, SFTP, Parquet sink, memory policy (E10-1..5, E5-6/7, E12-1, E1-6) | 35 | Prod cut-over prep |
| S9 | 12–23 Apr | Lineage, catalog, drift, recovery suite, backfill, pushdown (E7-4/5/6, E6-4/5, E3-4) | 28 | **R2 gate: batch in production** |
| S10 | 26 Apr – 7 May | Continuous runner, PostgreSQL CDC, NATS/Kafka; run parameters, assessment report (E11-1/2/4, E2-6, E14-3) | 29 | CDC environment |
| S11 | 10–21 May | Debezium path, RisingWave adapter, SQL authoring (E11-3/5, E4-4) | 29 | CDC in UAT |
| S12 | 24 May – 4 Jun | Streaming conformance, pilot CDC drills; REST source, env promotion, mapping generator (E11-6/7, E5-9, E9-6, E14-2) | 28 | **R3 gate: CDC live** |
| S13 | 7–18 Jun | Console runs/evidence, Iceberg sink, docs site (E13-1, E12-2, E15-1) | 24 | Hypercare |
| S14 | 21 Jun – 2 Jul | Console catalog/lineage/actions, data-product manifests, security review, upgrade tests (E13-2/3, E12-3, E8-6, E10-6) | 26 | Case-study metrics |
| S15 | 5–16 Jul | Benchmark, packaging/licence, onboarding kit, demo env, release hardening (E15-2..6) | 16 | **R4 gate: GA 1.0** |

## 9. Definition of done (every story)

- Code reviewed, `cargo fmt`, `clippy -D warnings`, tests green in CI on a clean checkout.
- New behaviour has unit tests; connectors pass the contract suite; operators pass the conformance suite.
- Diagnostics have stable codes; no secrets in logs, evidence or errors (redaction test).
- Persisted artifacts are versioned; breaking changes ship with a migration and fixture.
- Docs page or reference entry updated; ADR written if architecture changed.
- For pilot-facing stories: demonstrated on pilot UAT data or a sanitized copy.

## 10. Risks and mitigations

| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| Arrow rewrite (E1) overruns and starves R1 | Medium | High | Start in S1; keep native operators minimal and push everything else to DataFusion; weekly burn-down check, cut E1-4 functions to the pilot's list if late |
| Pilot's legacy DB is awkward over ODBC (types, drivers, performance) | Medium | High | Driver/type spike in S0 against a pilot sample; fall back to bulk export files + file connector |
| Kettle translator coverage too low | Medium | Medium | Measure on real pilot jobs in S7; target 60%; manual mapping via spreadsheet generator as backup |
| RisingWave operational burden at the pilot | Medium | Medium | Use native stateless CDC where possible; offer RisingWave as managed-by-us; ADR-0011 keeps it optional |
| Scope creep from pilot requests | High | Medium | Weekly triage; ~60 points buffer in R3–R4; change requests beyond buffer move post-GA |
| Key-person dependency on Rust engineers | Medium | High | Pairing on planner/executor, ADRs, recorded design sessions; hire a 6th engineer if R1 burn-down < 85% by S4 |
| Security finding blocks production | Low | High | TLS/secrets/redaction in R1; RBAC/audit in R2; external review in R4 |

## 11. Success metrics

| Metric | Target at GA |
|---|---|
| Pilot pipelines in production | 100% of agreed batch scope; agreed CDC feeds |
| Reconciliation | 100% of migrated pipelines signed off with automated reports |
| Reliability | ≥ 99% successful scheduled runs over the last 30 days; zero data-loss incidents |
| CDC | Lag within pilot SLO for 95% of the time; replay drill passed |
| Performance | Published benchmark; 10M-row PostgreSQL load in bounded memory |
| Delivery speed | New pipeline from YAML/translator to UAT in ≤ 1 day (median) |
| Onboarding | Client #2 installs from docs in < 1 day without founder help |

## 12. Decisions needed from the founders

1. Confirm the pilot's actual source/target systems (fixes E5 and the ODBC/Debezium scope) — needed by end of S0.
2. Licence and editions: Apache-2.0 Lean runtime with commercial Standard/Enterprise, or fully open with paid support (E15-2) — needed by S12.
3. Who operates RisingWave at the pilot: the client or us (ADR-0011) — needed by S9.
4. Hiring: approve a 6th engineer if the R1 gate slips.

## 13. Decisions log

| Date | Decision | Owner |
|---|---|---|
| 4 Dec 2026 | R1 staffing: keep 5 engineers and the minimal native runtime (DataFusion runs everything else). Hire a 6th engineer if R1 burn-down is under 85% at the S4 review (12 Feb 2027). Don't cut evidence or reconciliation to recover time. | Founders |
| 4 Dec 2026 | Pilot discovery runs in S0 (7–18 Dec). Its inventory confirms source/target systems and the legacy tool, and fixes E5 and E14-1. | Delivery lead |
| 4 Dec 2026 | Scope cuts accepted: no visual designer, full scheduler, home-grown streaming engine or hosted SaaS before GA. The pilot contract must not promise them. | Founders |

---
Generated from `docs/plan/backlog.py` by `python docs/plan/render.py`; edit the data there and re-render to keep totals consistent.
""")

open(sys.argv[1] if len(sys.argv) > 1 else 'docs/IMPLEMENTATION_PLAN.md', 'w', encoding='utf-8').write("\n".join(out))
print("ok", total, nstories)
