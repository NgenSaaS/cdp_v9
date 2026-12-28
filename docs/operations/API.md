# REST API

`pipeline-cli serve` serves the control plane over HTTP. The OpenAPI 3.1 description is at `GET /v1/openapi.json` (source: `apps/pipeline-cli/src/openapi.json`).

## Running it

```sh
export CDP_CONTROL_URL=postgres://…   # the control database (as for scheduler and workers)
export CDP_API_TOKEN=…                # required unless listening on loopback
pipeline-cli serve --listen 0.0.0.0:8080
```

- The API queues runs; `pipeline-cli worker` processes execute them, as for scheduled runs.
- It refuses a non-loopback address unless OIDC or a shared token is configured (`PLAT-API-001`). On loopback with neither, every caller is a local admin.
- `GET /healthz` answers while the process runs; `GET /readyz` also checks the control database. Neither needs the token.
- `SIGTERM` or Ctrl-C stops it after in-flight requests finish.

## Access control (E8-4)

Every `/v1` call sends `Authorization: Bearer <token>`: an OIDC access token from the configured issuer, or the shared `CDP_API_TOKEN`.

```sh
export CDP_OIDC_ISSUER=https://login.example.com/realms/cdp   # discovery and keys are read from here
export CDP_OIDC_AUDIENCE=cdp                                 # the aud claim tokens must carry
export CDP_OIDC_ROLES_CLAIM=realm_access.roles               # default: roles
export CDP_OIDC_ROLE_MAP=admin=cdp-admins,engineer=cdp-engineers,operator=cdp-ops,viewer=cdp-users
```

| Role | May |
| --- | --- |
| viewer | read pipelines, versions, runs and evidence; validate and plan documents; `GET /v1/me` |
| operator | as viewer, and queue, cancel, pause and resume runs |
| engineer | as operator, and register pipeline versions |
| admin | as engineer, and read the audit log |

- **Tokens:** the signature must verify against the issuer's published keys (RS256/384/512, PS256, ES256/384 or EdDSA; never HMAC or unsigned), with `iss`, `aud`, `sub` and `exp` present and valid (60 s clock skew). An unknown key id makes the API refetch the issuer's keys, so key rotation needs no restart.
- **Roles:** the roles claim is a list or a space-separated string. Without a role map its values are role names; with one, they are mapped. The highest role wins. A token with no role is refused with 403.
- **A client's own provider (E37-4):** a token from an issuer recorded for a client (`PUT /v1/accounts/{id}/identity`) works only in that client's workspace, as `<client>:<name>`, with at most the engineer role. See [CLIENT_SIGN_IN.md](CLIENT_SIGN_IN.md).
- **Shared token:** `CDP_API_TOKEN` acts as admin, as actor `token`. Keep it for break-glass access and automation without an identity provider.
- The issuer must use HTTPS, except on this machine.
- Each endpoint's role is in the OpenAPI document as `x-required-role`.

## Rate limits (E37-6)

- **Per caller.** Each signed-in caller (a person, a customer key, the shared token) may make `CDP_API_RATE` requests a second (default 50), with bursts up to `CDP_API_BURST` (default 500). Beyond that the answer is 429 `PLAT-API-429` with `Retry-After` in seconds. Write keys keep their own event rate (`rate_per_sec`), and agents are not counted; their concurrency bounds them.
- **Failed sign-ins.** An address that sends more failed sign-ins than `CDP_API_AUTH_FAIL_RATE` a second (default 1, bursts up to `CDP_API_AUTH_FAIL_BURST`, default 30) gets 429 for the next ones. These are no longer written to the audit log, so a flood of bad tokens cannot fill it. A good token from the same address is never refused for this, because behind a proxy every caller shares one address.
- A rate of `0` turns that limit off. By default each API process keeps its own budgets. With several replicas, set `CDP_API_RATE_SCOPE=shared` on all of them: the budgets are then kept in the control database, so a caller has one budget across the replicas (E37-8). This costs one short database write per request; if the database cannot answer, a process falls back to its own budget.

## Audit log (E8-5)

The control database keeps an append-only, hash-chained log of privileged actions.

- **What is recorded:** registering, queueing, cancelling, pausing and resuming (`pipeline.register`, `run.trigger`, `run.cancel`, `schedule.pause`, `schedule.resume`), reading the audit log (`audit.read`), and every refused request (`denied`, with `PLAT-API-401` or `PLAT-API-403`). The scheduler records each run it queues (`run.schedule`).
- **When:** an `allowed` entry is written before the action runs, and a `succeeded` or `failed` entry with its outcome after. If the first entry cannot be written, the action does not run.
- **Who:** the token's `sub` and role for the API; for the CLI, `CDP_ACTOR` or the operating-system user, with source `cli`.
- **Append-only:** the table rejects `UPDATE`, `DELETE` and `TRUNCATE`. Each entry's SHA-256 hash covers the entry and the previous hash, so a change made with the trigger disabled is detected:

```sh
pipeline-cli audit --limit 20              # newest first; --actor, --action, --json
pipeline-cli audit --verify                # PLAT-AUDIT-001 names the first entry that does not match
```

`GET /v1/audit?actor=&action=&limit=` (admin) returns the same entries.

## Interactive reference (`/docs`)

An interactive page for developers to read the API and try calls, built on [RapiDoc](https://rapidoc.io) (MIT; the library is bundled in the binary, so the page loads nothing from outside).

- **Off by default.** Set `CDP_API_DOCS=1` (also `true`, `on`, `yes`) on the API and restart it. When it is off, `/docs` does not exist and answers 404 like any unknown path.
- **Sign-in.** The page holds no data. It asks for a bearer token (`CDP_API_TOKEN` or an OIDC access token), loads `/v1/openapi.json` with it and sends the same token with every call. The token stays in the page's memory only; it is never stored.
- **Try it.** Every operation has a **TRY** button with the request, status, headers, body and a copy-as-curl tab. A call that is not a GET asks for confirmation first, and cancelling sends nothing.
- **Same rules as the API.** The roles decide what a try-it call may do. A banner warns that the calls are real, so switch it on for development and QA, and think twice before switching it on where the data matters.
- **Policy.** The page is served with the console's content security policy (scripts from this origin only).
- Compose: set `CDP_API_DOCS=1` in `.env`. The VPS deploy workflow has an `api_docs` checkbox.

## Endpoints

| Method | Path | Same as |
| --- | --- | --- |
| GET | `/v1/me` | — (the caller and their role) |
| POST | `/v1/validate` (YAML body) | `pipeline-cli validate --json` |
| POST | `/v1/plan` (YAML body) | `pipeline-cli explain --json` |
| GET | `/v1/pipelines` | — |
| POST | `/v1/pipelines` (YAML body) | `pipeline-cli register --json` |
| GET | `/v1/pipelines/{name}` | — (includes versions) |
| GET | `/v1/pipelines/{name}/versions/{version}` | — (the document) |
| POST | `/v1/pipelines/{name}/runs` | `pipeline-cli trigger --json`; optional body `{"parameters": {"from": "2026-11-01"}}`, checked against the current version (422 with `PLAT-PARAM-*`) |
| POST | `/v1/pipelines/{name}/pause`, `/resume` | `pipeline-cli pause`, `resume` |
| GET | `/v1/runs?pipeline=&limit=` | `pipeline-cli jobs --json` |
| GET | `/v1/runs/{id}` | — (includes the artifacts kept) |
| POST | `/v1/runs/{id}/cancel` | `pipeline-cli cancel --json`; a queued run is cancelled at once, a running one stops at its next batch without committing (`stop_requested_at`, `stop_requested_by` in the answer; see [CONTROL_PLANE.md](../runbooks/CONTROL_PLANE.md#stopping-a-run-that-is-going)) |
| GET | `/v1/audit` | `pipeline-cli audit --json` |
| GET | `/v1/datasets`, `/v1/datasets/{id}`, `/v1/datasets/{id}/lineage` | `pipeline-cli catalog --json` (see [CATALOG.md](CATALOG.md)) |
| GET | `/v1/runs/{id}/artifacts/{name}` | the run's `evidence.json`, `evidence.html` or `plan.json` (the plan it executed) |

## Errors

A failure is the CLI's `--json` failure document:

```json
{ "status": "failed", "exit_code": 3, "diagnostics": [{ "code": "PLAT-CONFIG-002", "severity": "error", "message": "…", "path": "spec.source", "remediation": null }] }
```

| Status | When |
| --- | --- |
| 401 | missing, invalid or expired token (`PLAT-API-401`) |
| 403 | the caller's role does not allow the call (`PLAT-API-403`) |
| 404 | unknown pipeline, version, run, artifact or route |
| 409 | the run has already finished (cancel), or another run holds the lease |
| 429 | the caller made more requests than its rate allows, or its address failed to sign in too often (`PLAT-API-429`, with `Retry-After` in seconds); a client is over a quota (`PLAT-QUOTA-*`) |
| 422 | invalid document, configuration or secret; data rejected |
| 503 | the control database, a connector or the identity provider is unavailable |
| 500 | anything else |

Diagnostics are redacted, as in CLI output, and artifacts are stored with registered secrets removed.
