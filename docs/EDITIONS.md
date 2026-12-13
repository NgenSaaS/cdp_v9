# Editions (open core)

Decision 7.b (13 December 2026): the platform is open core. The community edition is the
code in this repository under Apache-2.0. A paid edition adds enterprise features that are
licensed separately.

**Status: a product decision, not yet enforced in code.** Nothing in this repository checks a
licence or hides a feature today. The split below says what the commercial edition will
contain and what stays open; the licence terms and the mechanism that enforces them still
have to be written (see "Not decided yet").

## What is in each edition

| Area | Community (Apache-2.0) | Enterprise (separate licence) |
| --- | --- | --- |
| Pipelines, connectors, transformations, quality rules, lineage | all | all |
| Customer modules: explorer, segments, audiences, data sources, ingestion, mapping, data quality | all | all |
| Identity resolution: exact keys, scored matching, review queue, unmerge | all | all |
| Roles | viewer, operator, engineer, admin with a shared token | the same roles with named users |
| Sign-in | shared API token | single sign-on (OIDC) for the console and the API |
| Audit | audit log written and readable by an administrator | tamper-evident export and retention controls for the audit log |
| Approvals | an administrator approves exports with personal data and backfills | a separate second approver (the requester can never approve their own request) and approver notifications by webhook |
| Personal-data controls | masking by default, hashing, erasure | clear (unmasked) export workflow with approval, retention policies |
| Secret managers | environment, files | the three cloud secret managers |
| Support | community issues | SLA and security advisories |

The lines above are the intended split. A feature moves to the open column if the community
asks for it enough; features do not move from open to enterprise once released.

## Rules that keep the split honest

- Anything needed to run the platform safely stays open: authentication by token, masking of
  personal data, the audit log itself, and security fixes.
- Enterprise features are additive. A community deployment must keep working when it upgrades.
- The enterprise code lives outside this repository or behind a separate crate, so the open
  code never contains a licence check that can lock someone out of their own data.

## Not decided yet

- The enterprise licence text and price.
- How a deployment proves it holds a licence (a signed key checked at start-up is the
  likely route; none exists yet).
- Whether the named-user roles are enterprise-only or open. Today a non-admin role needs
  OIDC, so in practice they arrive together.
