# REST API

`pipeline-cli serve` serves the control plane over HTTP. The OpenAPI 3.1 description is at `GET /v1/openapi.json` (source: `apps/pipeline-cli/src/openapi.json`).

## Running it

```sh
export CDP_CONTROL_URL=postgres://…   # the control database (as for scheduler and workers)
export CDP_API_TOKEN=…                # required unless listening on loopback
pipeline-cli serve --listen 0.0.0.0:8080
```

- The API queues runs; `pipeline-cli worker` processes execute them, as for scheduled runs.
- It refuses a non-loopback address without a token (`PLAT-API-001`). With a token, every `/v1` call must send `Authorization: Bearer <token>`. OIDC login and roles replace the shared token in E8-4.
- `GET /healthz` answers while the process runs; `GET /readyz` also checks the control database. Neither needs the token.
- `SIGTERM` or Ctrl-C stops it after in-flight requests finish.

## Endpoints

| Method | Path | Same as |
| --- | --- | --- |
| POST | `/v1/validate` (YAML body) | `pipeline-cli validate --json` |
| POST | `/v1/plan` (YAML body) | `pipeline-cli explain --json` |
| GET | `/v1/pipelines` | — |
| POST | `/v1/pipelines` (YAML body) | `pipeline-cli register --json` |
| GET | `/v1/pipelines/{name}` | — (includes versions) |
| GET | `/v1/pipelines/{name}/versions/{version}` | — (the document) |
| POST | `/v1/pipelines/{name}/runs` | `pipeline-cli trigger --json` |
| POST | `/v1/pipelines/{name}/pause`, `/resume` | `pipeline-cli pause`, `resume` |
| GET | `/v1/runs?pipeline=&limit=` | `pipeline-cli jobs --json` |
| GET | `/v1/runs/{id}` | — (includes the artifacts kept) |
| POST | `/v1/runs/{id}/cancel` | `pipeline-cli cancel --json` |
| GET | `/v1/runs/{id}/artifacts/{name}` | the run's `evidence.json` or `evidence.html` |

## Errors

A failure is the CLI's `--json` failure document:

```json
{ "status": "failed", "exit_code": 3, "diagnostics": [{ "code": "PLAT-CONFIG-002", "severity": "error", "message": "…", "path": "spec.source", "remediation": null }] }
```

| Status | When |
| --- | --- |
| 401 | missing or wrong bearer token (`PLAT-API-401`) |
| 404 | unknown pipeline, version, run, artifact or route |
| 409 | the run is not queued (cancel), or another run holds the lease |
| 422 | invalid document, configuration or secret; data rejected |
| 503 | the control database or a connector is unavailable |
| 500 | anything else |

Diagnostics are redacted, as in CLI output, and artifacts are stored with registered secrets removed.
