# Console (E13)

A web console for operators, served by the API itself at `/console`. It is a single page that calls the same `/v1` endpoints as every other client, so it needs no other service, and every action it takes is authorised by role and written to the audit log like any API call.

```sh
pipeline-cli serve --listen 127.0.0.1:8080 ...
# open http://127.0.0.1:8080/console
```

## Signing in

On a server with a token or OIDC configured, the page asks for a bearer token (the shared `CDP_API_TOKEN` or an OIDC access token). It is kept in `sessionStorage`, so it lasts for the tab and goes when the tab closes. A server on loopback with no authentication opens without a prompt. A refused token returns you to the sign-in form.

**Browser sign-in (OIDC).** With `--oidc-client-id` (`CDP_OIDC_CLIENT_ID`) the sign-in form also offers "Sign in with your organisation account": the authorization-code flow with PKCE (S256) and a `state` check. Register the client at your identity provider with the redirect URI `<console address>/console` (for example `https://cdp.example.org/console`), and let it issue access tokens for the audience the server expects (`--oidc-audience`) with the role claim `--oidc-roles-claim` reads. The server trades the code for the token (`POST /console/oidc/token`), so the page makes no cross-origin call to the provider and a confidential client keeps `--oidc-client-secret` (`CDP_OIDC_CLIENT_SECRET`) on the server; a public client leaves it unset. The token is kept like a pasted one (tab-only `sessionStorage`) and the code is removed from the address bar. Scopes default to `openid profile` (`--oidc-scope`). There is no refresh token handling: when the access token expires the API refuses it and the page returns to sign-in.

Tested against a local identity provider (`cargo test -p pipeline-cli --test oidc_login`, and `scripts/oidc-console-smoke.py` drives the real page in Chrome against a local identity provider: sign-in, a tampered state refused, sign-out, and what an operator does and does not see (no builder, no keys, no enrolment, no approvals, no platform pages); the `console` CI job runs it). Not tested against a particular product (Keycloak, Entra ID, Okta and the like): their token endpoints, audience and role claims differ in setup, so expect to adjust `--oidc-audience` and `--oidc-roles-claim` for yours.

## What it shows (Zorvek 1.0)

The menu is the storyboard's (the Zorvek 1.0 mockup). A person works in one client at a time, chosen in the header; a platform administrator (role admin, not limited to some clients) also has a "View as: Platform admin" switch for the installation's own pages. Pages a role cannot use are left out of the menu, and the API refuses the action regardless of what the page shows.

| Menu | Page | What it does | API it uses |
| --- | --- | --- | --- |
| Workspace | Overview | Pipelines and how many are due in the next hour; runs and rows moved in the last 24 hours; open issues and approvals waiting; what needs attention; recent runs | `/v1/pipelines`, `/v1/runs`, `/v1/activity`, `/v1/approvals` |
| Connect | Connections and secrets | Every connection with its type, what pipelines use it as, its secret reference, its last test and how it is doing (from its pipelines' latest runs). Open one to test it, list its tables (with primary keys), move many tables from it, pause it, or see what disconnecting would stop. The client's secrets (values never shown). Event intake: streams and write keys | `/v1/sources…`, `/v1/secrets`, `/v1/event-streams`, `/v1/write-keys` |
| Connect | Add connection | Name, type, secret reference and the settings of the type; saved and tested | `PUT /v1/sources/{name}`, `…/test` |
| Build | Pipelines | Every pipeline with what it reads and writes, write mode, schedule, where it runs, version and last run; filter; import Kettle or Talend files (converted in the server, shown, registered only when asked) | `/v1/pipelines`, `POST /v1/convert` |
| Build | Pipeline | Run now, download it to run elsewhere (portable: connections filled in, secrets as references; or sealed: the secret values inside, for one registered machine), pause the schedule, choose where it runs, backfill, recent runs, lineage, versions with changes, the document | `/v1/pipelines/{name}…`, `/v1/backfills` |
| Build | Jobs | Pipelines that run together in stages: pipelines in one stage run side by side, the next stage starts when they all succeeded, the first failure stops the job. Make and edit a job, run it (or from a later stage), give it a schedule, choose where all its pipelines run; a job run shows each stage and each pipeline's run, and is cancelled or resumed from the stage that failed. Portable and sealed downloads as for a pipeline. A Kettle `.kjb` import becomes a job | `/v1/jobs…`, `/v1/job-runs/{id}…` |
| Build | Pipeline builder | Steps Read (table from discovery, optional incremental column), Filter, Map and cast (keep, rename, change type per column), Quality gate (rules that set a row aside, warn, or stop the run), Write (mode; upsert keys filled from the primary key; create the MySQL table), Run (name, schedule, where). Check validates and plans; Save version registers | `/v1/sources/{name}/schema`, `/v1/validate`, `/v1/plan`, `POST /v1/pipelines` |
| Build | Move many tables | From, to, schema, all base tables or a chosen list, mode for tables without a key, prefix, schedule. The review lists one pipeline per table, upserted on its primary key where it has one; nothing is created until confirmed | `POST /v1/sources/{name}/migration` |
| Operate | Runs and Run | Every run with where it ran (`ran_on`), rows and time; a run's log, quality rules, diagnosis, evidence; run again, cancel a queued run or stop a running one, download the log | `/v1/runs…` |
| Operate | Where it runs | The cloud workers for this client; its agents with health; enrolment keys; key rotation; choose where a pipeline runs; machines for sealed files (add by public key, revoke) | `/v1/agents…`, `PUT /v1/pipelines/{name}/runs-on`, `/v1/machines…` |
| Operate | Data quality | The rules in this client's pipelines: rows checked and failing, rows set aside (masked), rules failing now, pass rate per rule; source column changes to review | `/v1/quality/results`, `/v1/quality/failed`, `/v1/schema-changes` |
| Govern | Approvals and requests | Backfills and exports waiting for a second person; requests from the people the data is about; how long each kind of data is kept | `/v1/approvals`, `/v1/subject-requests`, `/v1/retention` |
| Govern | Team and API keys | Who you are signed in as and the roles; the client's API keys (shown once, with expiry); configuration as code (export, preview, apply) | `/v1/me`, `/v1/accounts/{id}/keys`, `/v1/config/…` |
| Govern | Appearance | The client's look: one of five themes, a font, an accent colour, the menu style, density and corners; a preview as you choose; settings the platform locks are shown but cannot change. See [THEMING.md](THEMING.md) | `/v1/appearance` |
| Platform | Clients | Every client with pipelines, runs in 24 hours, runs at once, agents and state; create, open, suspend, resume, archive | `/v1/accounts` (with `usage`) |
| Platform | Workers and agents | Cloud workers (known by the runs they took in the last 7 days), every client's agents, the queue and the failed share | `GET /v1/fleet` |
| Platform | Platform settings | Health, the secret manager, sign-in, alerts and approval settings (by presence: no secret is shown), and the audit trail | `GET /v1/platform/settings`, `/readyz`, `/v1/audit` |
| Platform | Appearance | The admin console's own look; the look every client starts with; which settings clients may not change | `/v1/appearance?workspace=default` |

The customer-profile pages of earlier versions (Customer Explorer, Identity Resolution, Customer Attributes, Traits, Groups, Vector Sync, Segments, Audiences, Exports, Erasures, Data Contracts) are not in the console. Their API routes are unchanged.

Not in the console yet: a dry run of a pipeline on a sample of rows (the CLI's `dry-run` reads the source on the machine that runs it, and the API has no such route); a list of the people who have signed in; a Join step in the builder; editing an existing pipeline in the builder (open it, change the document, register it through the API).

## Actions and roles

| Action | Needs | Audited as |
| --- | --- | --- |
| Run now, run again | operator | `run.trigger` |
| Cancel a queued run, or stop a running one | operator | `run.cancel` |
| Request a backfill | operator | `backfill.request` |
| Pause or resume a schedule | operator | `schedule.pause`, `schedule.resume` |
| Test, pause or resume a connection | engineer | `source.test`, `source.pause`, `source.resume` |
| Save a pipeline (builder, import), choose where it runs | engineer | `pipeline.register`, `pipeline.runs_on` |
| Make, edit or delete a job | engineer | `job.save`, `job.delete` |
| Run a job, pause or resume its schedule, cancel or resume a job run | operator | `job.run`, `job.pause`, `job.resume`, `job.run_action` |
| Plan or create many tables' pipelines | engineer | `migration.plan` (and `pipeline.register` for each) |
| Add or delete a secret | engineer | `secret.put`, `secret.delete` |
| Preview or apply configuration | engineer | `config.apply` |
| Enrol, rotate or revoke an agent; make or revoke a key; approve; change retention | admin | `agent.enrol`, `agent.rotate`, `account.key.create`, `account.key.revoke`, `backfill.decide`, `export.decide`, `retention.set` |
| Clients (create, suspend, resume, archive, limits) | platform administrator | `account.create`, `account.suspend`, `account.resume`, `account.archive`, `account.limits` |

## Security

- The page's data is only ever inserted as text nodes. The code never uses `innerHTML` or similar, and a test fails if it does.
- The files are served with `script-src 'self'` (no inline script, no `eval`), `frame-ancestors 'none'`, `connect-src 'self'` and `nosniff`.
- The evidence page is shown in an iframe with `sandbox=""` (no scripts, no same-origin access), made from a `blob:` URL of the fetched document.
- The console files carry no data and need no token; every `/v1` call carries the user's.

## Checking it

`cargo test -p pipeline-cli --test api` checks the headers and the no-`innerHTML` rule. `scripts/console-smoke.py` is run by the `console` CI job: it starts from a scratch control schema, makes two small PostgreSQL schemas, runs one pipeline with a worker, and drives every screen in Chrome: the menu is the storyboard's and has no customer-profile pages; each page opens without an error; a run shows where it ran and its quality rule; a connection is tested; a job of two stages is made and run by the worker to the end; the builder makes a pipeline with a renamed column, a quality rule and the upsert key read from the primary key; Move many tables plans three tables (two upserted on their keys, one appended) and creates them; Data quality shows the masked rows; keys and enrolment keys are shown once; the platform pages open; another client sees none of this client's pipelines or rows; and a viewer key sees no builder, cannot make keys and is refused the platform pages. Run it locally against a server with no `CDP_API_TOKEN`, with `SMOKE_PG_URL` set to the database (in the server's environment and the script's) and `CDP_CONTROL_URL`, `CDP_CONTROL_SCHEMA` set for the worker it starts. `scripts/oidc-console-smoke.py` checks browser sign-in and what an operator does not see. `scripts/console-shots.py DIR` saves a picture of every page.
