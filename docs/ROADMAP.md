# Roadmap: enhancements and future features

Status: **proposal for the founders**, 19 December 2026. Nothing here is built or scheduled. Sizes are
S (days), M (a sprint), L (several sprints); they are guesses to order the work, not estimates.
The backlog of record is `docs/CUSTOMER_MODULES_PLAN.md`; once a theme is chosen, its items become
epics there (E27 onward).

## Where we are

The customer modules (E16 to E26) are built: profiles, identity resolution with a review queue,
ingestion (API, files, databases, object stores, Kafka, NATS), mapping with suggestions, data quality,
Explorer, Customer 360, segments, audiences that push to destinations, erasure, audit, and open-core
editions (documented, not yet enforced). Three production-size tests (E19-8, E21-10, E23-7) are
**testing pending** until a 32 to 64 core server is ready. Everything below builds on that base.

## Themes, in the order I suggest

### 1. Computed traits and event-time profiles (M, high value)
Today a profile holds attributes and events. Teams expect traits that are computed from events:
total spend, last purchase date, orders in 30 days, days since last visit.
- Trait definitions as saved, versioned rules over events (sum, count, last, first, distinct count,
  with a time window), computed in batch and kept current as events arrive.
- Traits usable in the Explorer, segments and audience payloads like any attribute.
- Why first: segments and audiences are only as good as the fields they can filter on.

### 2. Activation depth (M to L)
- More destinations: email service providers, ad platforms (customer-match lists), a generic webhook
  with templating, warehouse write-back.
- Audience sync status per member (sent, failed, retrying), retry and rate-limit policy per destination.
- Suppression and frequency rules (do not send to anyone contacted in the last N days).
- Triggered audiences: act when a profile enters a segment, not only on a schedule.

### 3. Consent and privacy workflow (M)
- Consent as a first-class model per purpose and channel, enforced when audiences are built (a member
  without consent for the purpose is excluded, and the exclusion is counted and audited).
- A request workflow for access and deletion requests: intake, approval, evidence file, deadline tracking.
  Erasure itself already exists (E16-9).
- Retention policies per data class, with a report of what each run removed.

### 4. Data contracts and observability (M)
- Freshness and volume checks per source, with alerts to webhook and email, not only the console.
- Schema-change detection on connected sources: a new, dropped or retyped column raises a review item
  instead of silently breaking a mapping.
- A tracking plan (the events and fields the business expects), checked at ingestion.

### 5. Developer platform (M)
- Client libraries for the ingestion API (JavaScript, Python, Java; mobile later).
- Configuration as code: export and apply sources, mappings, segments and audiences as files, so a
  change goes through review and a pipeline; a Terraform provider afterwards.
- OpenAPI published and versioned, with a compatibility promise.

### 6. Identity graph, second generation (L)
- Household and account grouping above the person (B2B accounts and contacts).
- Cross-device linking from the signals we already see; the graph shown in Customer 360.
- Tunable match weights per workspace with a "what would change" preview before saving.

### 7. Enterprise readiness (L, needs decisions below)
- Licence key and edition enforcement (design in `docs/EDITIONS.md`), single sign-on, named users.
- High availability and backup/restore: tested failover for the API and database, point-in-time
  recovery drill, rolling upgrade with migrations. The failover and network-latency test scenarios
  noted earlier belong here.
- Multi-region data residency (a workspace pinned to a region).

### 8. Analytics and prediction (L, scope decision)
- Funnels, cohorts and journeys over events (rule-based, no model).
- Scores such as churn risk or purchase propensity. This needs the founders to lift the "no ML" scope
  cut for a bounded case; I would start with a simple, explainable model per workspace.

### 9. Warehouse-native mode (L)
Read profiles and events in place from a customer's warehouse (Snowflake, BigQuery, Databricks)
instead of copying them in, for customers who will not move data. This changes where row-level
security and masking are enforced, so it needs a design review first.

## Smaller enhancements worth doing alongside

- Console: bulk actions in the review queue, saved Explorer views shared across a workspace.
- Mapping: reuse a mapping across sources of the same kind; import and export a mapping.
- Search: an optional external search index for substring search (decision 6 accepted the current
  limit, so this stays optional and off by default).
- Documentation: retire or rewrite `docs/PRODUCTION_BACKLOG.md` and `docs/release/KNOWN_LIMITATIONS.md`
  (both predate the customer modules); correct the "TLS cannot be switched off" wording in the deck
  and architecture diagram; add the database-permission note (the platform's migration needs CREATE on
  its database).
- Performance: tune from the 32 to 64 core results once they exist, and publish them with the
  hardware named.

## Suggested next three sprints

1. Computed traits (theme 1), with the documentation clean-up above.
2. Activation depth, first pass (theme 2): webhook templating, sync status and retries, suppression.
3. Consent enforcement in audiences (theme 3, first half) and schema-change detection (theme 4).

## Decisions I need from you

1. Which themes, in what order? (My order is above.)
2. Is scoring in or out of scope (theme 8)?
3. Which destinations matter to your first customers (theme 2)? Name two or three.
4. Is warehouse-native (theme 9) a requirement for any prospect, or a later idea?
5. Do you want enterprise enforcement (theme 7) before or after the first paying customer?
