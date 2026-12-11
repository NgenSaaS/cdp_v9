# Console (E13)

A web console for operators, served by the API itself at `/console`. It is a single page that calls the same `/v1` endpoints as every other client, so it needs no other service, and every action it takes is authorised by role and written to the audit log like any API call.

```sh
pipeline-cli serve --listen 127.0.0.1:8080 ...
# open http://127.0.0.1:8080/console
```

## Signing in

On a server with a token or OIDC configured, the page asks for a bearer token (the shared `CDP_API_TOKEN` or an OIDC access token). It is kept in `sessionStorage`, so it lasts for the tab and goes when the tab closes. A server on loopback with no authentication opens without a prompt. A refused token returns you to the sign-in form.

The console does not run an OIDC login flow: it uses an access token you already hold. A browser sign-in flow would need a client registration at the identity provider and is not built.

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

A backfill is queued as a run whose range travels with the job (`backfill: {from, to}` in the trigger body). The API checks the range against the current version before queuing, with the same refusals as `pipeline-cli backfill` (`PLAT-BKF-001`/`-002`), and the worker applies it like the CLI does; the run page shows the range. It holds its own lease, so the live schedule keeps running.

**Logs:** a worker keeps each run's log with its job (`GET /v1/runs/{id}/logs?after=N`; at most 5000 lines of 4000 bytes) and the run page shows it, refreshing while the run is queued or running. The log holds the job claim, backfill range, stage timings, diagnostics and outcome: names, counts and redacted messages, never secrets. It is a run log, not captured process output, and stage lines are written when the run ends, not as each stage finishes. Runs from before this change, and runs started by the CLI directly, have no log.

## Security

- The page's data is only ever inserted as text nodes. The code never uses `innerHTML` or similar, and a test fails if it does.
- The files are served with `script-src 'self'` (no inline script, no `eval`), `frame-ancestors 'none'`, `connect-src 'self'` and `nosniff`.
- The evidence page is shown in an iframe with `sandbox=""` (no scripts, no same-origin access), made from a `blob:` URL of the fetched document.
- The console files carry no data and need no token; every `/v1` call carries the user's.

## Checking it

`cargo test -p pipeline-cli --test api` checks the headers and the no-`innerHTML` rule. `scripts/console-smoke.py` drives a real Chrome through sign-in (wrong token, then right), a run with its evidence, a pipeline's plan, run and cancel, and a dataset's lineage; it needs `pip install playwright` and Chrome, and queues one run on the server you point it at. Set `CDP_CONSOLE_SHOTS=dir` to save screenshots. It is not part of CI.
