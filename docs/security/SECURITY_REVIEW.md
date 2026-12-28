# Security review (E8-6)

An internal review of the platform by reading the code and running the existing checks. It is **not** a penetration test. Section 5 prepares one. Reviewed on the `r4` branches, which stack on `main` at release R3.

## 1. Scope and trust boundaries

| Boundary | What crosses it | Controls |
| --- | --- | --- |
| Caller to the API | Pipeline documents, run requests, evidence reads | Bearer token or OIDC access token, five roles (E8-4), every call audited (E8-5) |
| Platform to databases | Credentials, row data | TLS required for non-local hosts (E8-1), secrets by reference (E8-2) |
| Platform to REST APIs and object stores | Credentials, row data | https or loopback only, secrets by reference |
| Platform to the control database | Job queue, evidence, audit log | Append-only audit trigger with a hash chain, schema name validated |
| Pipeline author to the platform | YAML, SQL, expressions | Typed schema, sandboxed expression language, SQL rewritten to declarative steps |

## 2. What was checked

| Area | Result |
| --- | --- |
| Authentication | Token compare is constant time over equal lengths. A missing or malformed header is `PLAT-API-401`. Without any configured authentication the server refuses a non-loopback address (`PLAT-API-001`). |
| Authorisation | Each route names a permission; roles are ordered, the highest wins. The scraper role reads `/metrics` only. |
| SQL injection | Every statement against the control database binds values as parameters. The only interpolated part is the schema name, validated as letters, digits and underscores in `Control::connect`. User SQL (`type: sql`) is parsed, never executed: it is rewritten into steps. |
| Stored artefacts | Served with `Content-Security-Policy: default-src 'none'`, so evidence pages cannot script the API origin. They are looked up by job id and name in the database, never by file path. |
| Transport | `danger_accept_invalid_certs` appears once, for TLS to a local server where plaintext is already allowed. Remote hosts verify certificates, or the connection is refused unless the operator sets the documented override. |
| Secrets | Configuration holds references. Values are resolved at run time and are not written to evidence, logs or the audit log. |
| Memory safety | `unsafe_code` is forbidden workspace-wide. |
| Supply chain | `cargo deny` licences pass in CI; advisories and the SBOM run in the `supply-chain` job. |

## 3. Findings

| ID | Severity | Finding | Status |
| --- | --- | --- | --- |
| S-1 | Low | The token comparison returns early when the lengths differ, so it reveals the length of a shared token. | Accepted. Use long random tokens (for example 32 random bytes, hex encoded); prefer OIDC. |
| S-2 | Low | The shared `CDP_API_TOKEN` acts as admin and has no expiry or per-caller identity (audit subject is `token`). | Accepted for break-glass use, documented. Rotate it after each use. |
| S-3 | Low | The audit chain proves tampering after the fact; it does not stop a database superuser from rewriting the whole chain. | Addressed (E39-2): the scheduler ships entries to write-once storage (`CDP_AUDIT_ARCHIVE_URL`) and `audit --check-copy` compares the table with the copy; see operations/AUDIT_ARCHIVE.md. Entries removed before they are shipped (within `CDP_AUDIT_ARCHIVE_SECONDS`) are still not caught. |
| S-4 | Info | The API did not rate limit callers. | Fixed (E37-6): each signed-in caller has a budget of requests (`CDP_API_RATE`, default 50 a second, burst `CDP_API_BURST` 500), and an address that keeps failing to sign in gets 429 instead of an audited 401 (`CDP_API_AUTH_FAIL_RATE` 1 a second, burst 30). With several replicas, `CDP_API_RATE_SCOPE=shared` keeps the budgets in the control database (E37-8); for limits across services, keep the gateway's own. |
| S-5 | Info | Advisories (`cargo deny check advisories`) could not run in the review sandbox (no network). | Runs in CI once Actions is available again. **Must be clean before GA.** |
| S-6 | Info | The review was done by the authors. | An independent pen test is part of the R4 gate (section 5). |

No high or medium finding is open.

## 4. Data handling (DPDP Act, 2023)

These are engineering notes for the data protection officer, not legal advice. The client decides the lawful purpose and notices; the platform's job is to make the controls possible.

| DPDP topic | How the platform helps | Gap or client duty |
| --- | --- | --- |
| Purpose limitation, data minimisation | `project` and `select` drop columns a pipeline does not need; the plan lists each column's lineage | The client defines which columns may be processed |
| Security safeguards (s. 8(5)) | TLS, secret references, roles, audit chain, no plaintext databases by default | The client runs the platform inside its own network controls |
| Pseudonymisation | Expressions such as `sha256(lower(trim(email)))` (see the expressions reference); use a salted or keyed hash for low-entropy values | A plain hash of a phone number can be reversed by enumeration |
| Retention and erasure | Evidence holds counts, hashes and schema, **not row values**. Staged files and sink tables hold data and are the client's to expire. Keyed deletes (`deletes:`) and CDC propagate source deletions to PostgreSQL sinks | The client sets retention for staged files, sink tables and backups |
| Data principal requests (access, correction, erasure) | Lineage tells which pipelines and tables carry a column | Finding a person's rows in a sink is the client's query |
| Breach notification | The audit log records privileged actions with time, actor and outcome | The client runs the notification process |
| Cross-border transfer | Data leaves the deployment only through configured connectors; metrics and logs are served or written locally (see OBSERVABILITY.md) and the code sends them nowhere itself | The client chooses regions for any cloud connector and secret manager |
| Children's data | No special handling | Blocked by the client's own rules if relevant |

Test data: see `docs/TEST_DATA_GOVERNANCE.md`; production extracts must not be used in tests.

## 5. Penetration-test preparation

Give the testers: a staging deployment (profile in `docs/DEPLOYMENT_PROFILES.md`) with OIDC enabled and one account per role; at least two client accounts (`POST /v1/accounts`), each with a customer key per role, a registered source and a secret of its own; the OpenAPI document (`GET /v1/openapi.json`); this document; the audit log, so that every test action can be matched afterwards. Tell them the rate limits in force (S-4) so that their tools are not mistaken for an attack, or raise them for the test window.

What changed since the first review and deserves a look (December 2026):

- Client isolation (E36): one client's keys, pipelines, runs, sources, secrets and catalog entries must never reach another's. Try every `/v1` route with a client key and another client's `?workspace=`, ids and names.
- Secret scope (E36-3, E37-3): a client's pipeline, connection test, preview, stream or delivery must not resolve another client's `secret://` reference, including references put together from run parameters and paths that change meaning in a URL (`..`, `%2e`).
- Stopping runs (E37-1) and quotas (E37-2): an operator of one client must not stop or flood another client's runs; refusals carry `PLAT-QUOTA-*` with 429.
- Sealed and portable downloads (E36-30, E36-31): a sealed file opens only on its machine, before its expiry, and holds no other client's secret.
- Agents (E36-24 to 26): an agent token works only on the agent routes and only for its own client's pipelines.
- Rate limits (E37-6): per caller and per address; check that a good token is never shut out by another caller's failures.

Suggested scope: authentication and role escalation on every `/v1` route; token and OIDC validation (audience, expiry, algorithm); evidence and artefact serving (content type, CSP); pipeline documents as input (oversized, deeply nested, malicious expressions and SQL); connector configuration as an SSRF vector (the API source only allows https or loopback, and the question is whether an internal https host is reachable); secret-reference resolution; the control database (schema name, migrations); container and Helm hardening.

Out of scope: the client's identity provider, network and cloud accounts; denial of service against shared infrastructure.

Exit criterion for GA: all high and medium findings fixed or accepted in writing by the owner, advisories clean (S-5).
