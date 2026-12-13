# Console (E13)

A web console for operators, served by the API itself at `/console`. It is a single page that calls the same `/v1` endpoints as every other client, so it needs no other service, and every action it takes is authorised by role and written to the audit log like any API call.

```sh
pipeline-cli serve --listen 127.0.0.1:8080 ...
# open http://127.0.0.1:8080/console
```

## Signing in

On a server with a token or OIDC configured, the page asks for a bearer token (the shared `CDP_API_TOKEN` or an OIDC access token). It is kept in `sessionStorage`, so it lasts for the tab and goes when the tab closes. A server on loopback with no authentication opens without a prompt. A refused token returns you to the sign-in form.

**Browser sign-in (OIDC).** With `--oidc-client-id` (`CDP_OIDC_CLIENT_ID`) the sign-in form also offers "Sign in with your organisation account": the authorization-code flow with PKCE (S256) and a `state` check. Register the client at your identity provider with the redirect URI `<console address>/console` (for example `https://cdp.example.org/console`), and let it issue access tokens for the audience the server expects (`--oidc-audience`) with the role claim `--oidc-roles-claim` reads. The server trades the code for the token (`POST /console/oidc/token`), so the page makes no cross-origin call to the provider and a confidential client keeps `--oidc-client-secret` (`CDP_OIDC_CLIENT_SECRET`) on the server; a public client leaves it unset. The token is kept like a pasted one (tab-only `sessionStorage`) and the code is removed from the address bar. Scopes default to `openid profile` (`--oidc-scope`). There is no refresh token handling: when the access token expires the API refuses it and the page returns to sign-in.

Tested against a local identity provider (`cargo test -p pipeline-cli --test oidc_login`, and `scripts/oidc-console-smoke.py` drives the real page in Chrome against a local identity provider: sign-in, a tampered state refused, sign-out, and what an operator does and does not see on the Data Model, Exports and Erasures pages; the `console` CI job runs it). Not tested against a particular product (Keycloak, Entra ID, Okta and the like): their token endpoints, audience and role claims differ in setup, so expect to adjust `--oidc-audience` and `--oidc-roles-claim` for yours.

## What it shows

| View | Content | Stories |
| --- | --- | --- |
| Runs | Recent runs with state, rows and start time; filter by pipeline; refreshes every 3 s while anything is queued or running | E13-1 |
| Run | Summary, attempts, parameters, the error of a failed attempt, diagnostics and failed quality rules from the evidence, stage timings, the evidence page itself and `evidence.json` | E13-1 |
| Pipelines | Registered pipelines, schedule and next fire time | E13-2 |
| Pipeline | Versions, the registered document, the plan (operator graph and the planner's explanation) and recent runs | E13-2 |
| Datasets | The catalog, and for each dataset its owner, tags, schema with classification, and a lineage graph that links to the neighbouring datasets and the pipelines that write it | E13-2 |

## Actions (E13-3)

| Action | Needs | Audited as |
| --- | --- | --- |
| Run now, with `name=value` parameters | operator | `run.trigger` |
| Cancel a queued run | operator | `run.cancel` |
| Backfill a range (`from`, optional `to`) of an incremental source | operator | `run.trigger` |
| Pause or resume a schedule | operator | `schedule.pause`, `schedule.resume` |

The buttons are shown to operators and above; the API enforces the role regardless of what the page shows. A viewer sees the same pages without the buttons.

A backfill is queued as a run whose range travels with the job (`backfill: {from, to}` in the trigger body). The API checks the range against the current version before queuing, with the same refusals as `pipeline-cli backfill` (`PLAT-BKF-001`/`-002`), and the worker applies it like the CLI does (tests/backfill_queue.rs queues a range through the API, runs a worker, and checks that only the range was reloaded and the live cursor stayed put); the run page shows the range. It holds its own lease, so the live schedule keeps running.

**Logs:** a worker keeps each run's log with its job (`GET /v1/runs/{id}/logs?after=N`; at most 5000 lines of 4000 bytes) and the run page shows it, refreshing while the run is queued or running. The log holds the job claim, backfill range, stage timings, diagnostics and outcome: names, counts and redacted messages, never secrets. It is a run log, not captured process output, and stage lines are written when the run ends, not as each stage finishes. Runs from before this change, and runs started by the CLI directly, have no log.

## Security

- The page's data is only ever inserted as text nodes. The code never uses `innerHTML` or similar, and a test fails if it does.
- The files are served with `script-src 'self'` (no inline script, no `eval`), `frame-ancestors 'none'`, `connect-src 'self'` and `nosniff`.
- The evidence page is shown in an iframe with `sandbox=""` (no scripts, no same-origin access), made from a `blob:` URL of the fetched document.
- The console files carry no data and need no token; every `/v1` call carries the user's.

## Checking it

`cargo test -p pipeline-cli --test api` checks the headers and the no-`innerHTML` rule. `scripts/console-smoke.py` drives a real Chrome through sign-in (wrong token, then right), a run with its evidence, a pipeline's plan, run and cancel, and a dataset's lineage; it needs `pip install playwright` and Chrome, and queues one run on the server you point it at. Set `CDP_CONSOLE_SHOTS=dir` to save screenshots. It is not part of CI. `scripts/console-modules-smoke.py` is: the `console` CI job starts the server on a scratch schema and drives the customer-module pages in Chrome (every page opens without an error; Customer Explorer filter, sort and saved search; the segment builder through save, publish and evaluate; Data Model, Identity rules, segment schedule, mapping rollback, export approval, erasures and the attribute profile). Run it locally the same way, against a server with no `CDP_API_TOKEN` and `SMOKE_PG_URL` set to a database URL (a mapped source needs the secret to exist, but it is never connected to).
