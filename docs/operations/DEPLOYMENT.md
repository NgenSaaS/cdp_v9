# Deployment

Three ways to install the platform (E10-4). Each one is installed from scratch and smoke-tested on every change by the *Deployment* workflow, `.github/workflows/deploy.yml`.

| Way | For | Files |
| --- | --- | --- |
| Docker Compose, Lean | one machine | `deploy/compose` |
| Docker Compose, Standard | one machine, with Prometheus, the alerts and Grafana | `deploy/compose`, `--profile standard` |
| Helm chart | Kubernetes | `deploy/helm/cdp` |
| Offline bundle | sites without internet access | `scripts/airgap-bundle.sh` |

Every way runs the same image, `ghcr.io/ngensaas/cdp:<version>`, as the same processes: the API (`serve`), one or more schedulers and the workers. They all share one PostgreSQL database, which holds the control plane, the state store, the catalog and the audit log. TLS to that database is always verified.

## Docker Compose

```sh
cd deploy/compose
cp .env.example .env              # set POSTGRES_PASSWORD, CDP_API_TOKEN, CDP_METRICS_TOKEN (and GRAFANA_ADMIN_PASSWORD)
docker compose up -d --wait                       # Lean
docker compose --profile standard up -d --wait    # Standard
```

- **Database:** PostgreSQL makes a private CA and its own certificate on first start. The platform verifies TLS against that CA through `CDP_PG_CA_FILE`.
- **Files:** `./data` (`CDP_DATA_DIR`) is mounted at `/data` for file sources and sinks. Evidence bundles go to the `work` volume, and successful runs also keep theirs in the database.
- **Scaling:** `CDP_WORKERS` sets the number of worker containers and `CDP_WORKER_CONCURRENCY` the runs per worker. A stopping worker finishes its runs; Compose waits up to 5 minutes.
- **Standard profile:**
  - Prometheus scrapes `/metrics` with `CDP_METRICS_TOKEN` and loads `deploy/monitoring/alerts.yaml`.
  - Grafana has the *CDP pipelines* dashboard. Point Alertmanager at Prometheus to receive the alerts.
- **Sign-in:** OIDC, OpenLineage and OTLP are set in `.env` (see `.env.example`).

Check the installation with the smoke test, which registers, runs and checks a pipeline:

```sh
printf 'id,amount\n1,10\n2,20\n' > data/orders.csv
../../scripts/deploy-smoke.sh http://localhost:8080 "$CDP_API_TOKEN" "$CDP_METRICS_TOKEN" /data/orders.csv /work/smoke.parquet
```

## Kubernetes (Helm)

The chart deploys the API, the schedulers and the workers. The database is not part of it: use the pilot's managed or existing PostgreSQL.

```sh
kubectl create secret generic cdp-database --from-literal url='postgres://cdp:…@db.internal:5432/cdp'
kubectl create secret generic cdp-database-ca --from-file ca.crt=db-ca.pem        # if the CA is private
kubectl create secret generic cdp-auth --from-literal api-token=… --from-literal metrics-token=…
helm install cdp deploy/helm/cdp \
  --set controlDatabase.existingSecret=cdp-database \
  --set controlDatabase.caSecret=cdp-database-ca \
  --set auth.existingSecret=cdp-auth \
  --set auth.oidc.issuer=https://login.example.com/realms/cdp \
  --set auth.oidc.roleMap='admin=cdp-admins,engineer=cdp-engineers,operator=cdp-ops,viewer=cdp-users'
helm test cdp
```

| Value | Default | Notes |
| --- | --- | --- |
| `api.replicas`, `scheduler.replicas`, `worker.replicas` | 2, 2, 2 | Schedulers take turns; workers share the queue. |
| `worker.concurrency`, `worker.resources` | 2, 1 Gi request / 4 Gi limit | Size these to the profiles in use. |
| `worker.extraVolumes`, `worker.extraVolumeMounts` | none | File sources and sinks. |
| `env`, `envFrom` | none | Secret-manager settings, such as `CDP_SECRET_PROVIDERS` and `AWS_REGION`. |
| `serviceAccount.annotations` | none | Workload identity for AWS, Azure and GCP secret managers. |
| `api.ingress.*` | off | Ingress for the API. |
| `metrics.serviceMonitor.enabled` | off | Needs the Prometheus Operator and `metrics-token` in `auth.existingSecret`. |
| `metrics.prometheusRule.enabled` | off | The alert rules, from `deploy/monitoring/alerts.yaml`. |
| `metrics.grafanaDashboard.enabled` | off | A dashboard ConfigMap for the Grafana sidecar. |
| `openlineage.url`, `otel.endpoint` | none | Lineage and traces. |

- **Security:** pods run as user 10001, with a read-only root filesystem and every capability dropped.
- **Workers:** a worker stops claiming on SIGTERM and finishes its runs, within `worker.terminationGracePeriodSeconds` (300 by default).

## Offline (air-gapped)

On a machine with internet access:

```sh
scripts/airgap-bundle.sh 0.1.0          # writes dist/cdp-airgap-0.1.0.tar.gz and its .sha256
```

- **Contents:** the bundle holds:
  - the images (platform, PostgreSQL, Prometheus, Grafana) and their ids;
  - the Compose files, the Helm chart, the monitoring files, the runbooks and these documents;
  - an installer, and SHA-256 checksums of every file.
- **Before transfer:** verify the platform image's signature ([RELEASING.md](RELEASING.md)).

On the site:

```sh
sha256sum -c cdp-airgap-0.1.0.tar.gz.sha256
tar xzf cdp-airgap-0.1.0.tar.gz && cd cdp-airgap-0.1.0
./install.sh                                  # check the files, load the images
./install.sh --registry registry.internal     # or also push them to a private registry
```

Then install with Compose or Helm as above. With `--registry`, the installer prints the values to set: `CDP_IMAGE` (with `POSTGRES_IMAGE`, `PROMETHEUS_IMAGE` and `GRAFANA_IMAGE`) for Compose, and `image.repository` and `image.tag` for Helm.

## After installing

- **Operate:** [the on-call guide](../runbooks/ON_CALL.md) and [observability](OBSERVABILITY.md).
- **Upgrade:** [UPGRADE.md](../runbooks/UPGRADE.md).
- **Secret managers:** [SECRETS.md](SECRETS.md).
- **Promote between environments:** [PROMOTION.md](PROMOTION.md).

## File source discovery

`GET /v1/sources/{name}/schema` for a CSV source reads the file's header and first rows. It only reads files under the directory named by `CDP_SOURCE_FILE_ROOT`; when the variable is unset the endpoint refuses (`PLAT-DSRC-100`). Mount the files you want discovered there.

## Event archive

Set `CDP_ARCHIVE_DIR` to a directory on durable storage to turn event archiving on. `POST /v1/events/archive` (`{"before": "YYYY-MM-DD"}`) moves whole days of one workspace to Parquet files there; set `CDP_ARCHIVE_AFTER_DAYS` as well and the scheduler does it for every workspace daily. Erasing a customer rewrites the archive files of the workspace, so keep the directory writable by the server and back it up like the database: an erasure refuses to complete if a file cannot be rewritten.

## Activity alerts

The activity feed (Overview) can also be pushed. The scheduler sends one digest per workspace and channel, at most every `CDP_ACTIVITY_NOTIFY_MINUTES` (default 5), holding the warnings and errors that are new since the last one (`CDP_ACTIVITY_NOTIFY_LEVEL=error` keeps only errors). Delivery starts when a workspace is first seen; the existing feed is not replayed. A digest carries the feed's one-line texts, never an error message, a record or a person. A failed send is logged without the address and tried again on the next pass.

- Webhook: `CDP_ACTIVITY_WEBHOOK` (a URL or a `secret://` reference). The body is `{"event": "activity_digest", "workspace", "count", "items": [{kind, level, at, text}]}`.
- Email: `CDP_SMTP_URL` (`smtps://user:pass@host` or `smtp://user:pass@host` with STARTTLS; plain `smtp://` is accepted only for a relay on this machine; use a `secret://` reference so the password is not in the environment), `CDP_ACTIVITY_EMAIL_FROM` and `CDP_ACTIVITY_EMAIL_TO` (comma-separated). One message goes to all recipients.

Recipients and the webhook are the same for every workspace; the subject and body name the workspace.

## Ingesting files

A CSV or Parquet source (`"connector": "csv"`, `"config": {"path": "/data/in/people.csv"}`) can be planned and scheduled like a database table. The file must sit under `CDP_SOURCE_FILE_ROOT` on the host that runs the worker, and the plan names it by its resolved path. Files are loaded in full on each run; an empty CSV cell lands as empty text, which promotion treats as missing.

## Event collection from browsers and from several servers

A write key's rate limit is kept in the control database, so every server process shares one budget per key (a burst of two seconds, then the rate). If the database cannot be reached for the bucket, that request falls back to the process's own bucket. `CDP_RATE_LIMIT_SCOPE=process` keeps the buckets in each process only, which saves one short transaction per batch.

A web page can send events with a write key when its origin is listed in `CDP_CORS_ORIGINS` (comma-separated, or `*`). Only `POST /v1/events` is opened this way; the console and the rest of the API never answer a page from another origin. Put the key's rate and event types (`kinds`) to work as the limit on what a leaked browser key can do: it can send events to one workspace and nothing else.

### Audience deliveries (push destinations)

An audience whose destination is `file`, `sftp`, `postgresql`, `mysql`, `sqlserver`, `snowflake`, `databricks`, `bigquery`, `kafka` or `rest` is sent its changes by the process that runs `pipeline scheduler`, after each sync. File destinations write only under `CDP_AUDIENCE_FILE_ROOT` and are off while it is unset. Addresses and credentials are `secret://` references. A delivery that fails is tried again after 30 seconds, doubling up to an hour, for 5 attempts (`max_attempts` in the destination changes that; `retry_base_seconds` and `retry_max_seconds` set the first wait and the ceiling, and `max_batches_per_minute` slows the batches down for a system that limits its callers; a REST endpoint that answers 429 or 503 with a `Retry-After` header, in seconds or as a date, is waited for: the delivery waits the longer of that and its own backoff, at most a day); a failed delivery stays visible on the audience page and `POST /v1/audiences/{name}/syncs/{id}/delivery/run` sends it again. A destination can hold back additions with `suppress_segments` (members of those segments, as last evaluated, are not sent) and `frequency_cap` (`{"max_adds": 1, "per_hours": 24}`: a member already sent that many times in that period is not sent again); removals are never held, and the count is in the delivery evidence as `withheld_by_destination_rules`. An audience whose destination sets `sync_after_segment: true` is synced right after an evaluation of its segment finds members entered or left, whether the scheduler ran it (put a refresh schedule on the segment) or someone ran `POST /v1/segments/{name}/evaluate` (the answer lists `audiences_synced`). A segment can also follow events: `PUT /v1/event-refresh/{segment}` with `{"min_interval_seconds": 300}` (60 to 86400) marks it when events arrive, and the scheduler evaluates it once that interval has passed since its last run, then syncs the audiences set to follow it. This is a debounce, not a per-event evaluation: a change waits up to the interval plus a scheduler tick, every following segment in the workspace is marked by any event, and profile attribute writes do not mark (use a refresh schedule for those). It has not been timed at scale. A database destination needs a table that already exists with the id column (and the audience column, when one is set); the platform adds and removes rows and never creates or alters the table. The database account needs only insert and delete on that table. Snowflake and Databricks are reached over HTTPS with a token (`token` is a `secret://` reference; Snowflake also takes `warehouse`, `role` and `token_type`, Databricks a `warehouse_id`); the table is `database.schema.table`. BigQuery takes `url` (normally `https://bigquery.googleapis.com`), an OAuth access token in `token` (an expired token fails the delivery with BigQuery's own message; a short-lived token must be refreshed in the secret store) and the table as `project.dataset.table`, plus an optional `location`. A REST destination can shape each change with `item_template` (a JSON object whose text values may hold `{{id}}`, `{{change}}`, `{{audience}}`, `{{sync_id}}`, `{{delivery_id}}`, `{{batch}}`) and sign each body with `signing_secret` (a `secret://` reference): the request then carries `X-CDP-Timestamp` and `X-CDP-Signature: sha256=<hex>`, an HMAC-SHA256 of `<timestamp>.<body>`; a receiver should check it and reject old timestamps. Kafka destinations need an image built with `--features kafka` (the container image has it). Erasing a customer sends a removal to every push destination they were in.

### Event streams (Kafka and NATS)

`PUT /v1/event-streams/{name}` (or the Event streams panel on the Data Ingestion page) reads a Kafka topic partition or a NATS stream subject into the event store. The process that runs `pipeline scheduler` polls every stream that is not paused; run it from an image built with `--features kafka,nats` (the container image has both), otherwise a stream's state shows the error and nothing is read. Connection settings are `secret://` references. `CDP_STREAM_POLL_SECONDS` (default 5) is the beat and `CDP_STREAM_BATCH` (default 2000) the most messages one poll takes. A stream's lag is `cdp_stream_lag{workspace,stream}` on `/metrics`; alert on it growing. To read a stream again, `POST /v1/event-streams/{name}/replay`: events already stored are recognised and not stored twice.

## One server with HTTPS (GitHub Actions)

For a single VPS with a public name, the **Deploy to VPS** workflow
(`.github/workflows/deploy-vps.yml`) installs or upgrades the platform over
SSH, with Caddy getting the certificate. The API listens on 127.0.0.1 only;
`/metrics` is not served through Caddy.

1. Point an A record for the name (for example `cdp.ngensaas.shop`) at the server and open ports 80 and 443.
2. Make a key for deployments only: `ssh-keygen -t ed25519 -f cdp-deploy -N ""`; add `cdp-deploy.pub` to the server login's `~/.ssh/authorized_keys`.
3. Add repository secrets: `VPS_HOST`, `VPS_USER`, `VPS_SSH_KEY` (the private key), `VPS_KNOWN_HOSTS` (output of `ssh-keyscan -t ed25519 <host>`), and `VPS_SSH_PORT` if not 22. Create a `qa` environment with a required reviewer if you want an approval step.
4. Actions > Deploy to VPS > Run workflow, with the name and the released version.

The first run installs Docker if it is missing and writes `/opt/cdp/.env` with
generated secrets (mode 600). Later runs keep those secrets and only change the
version. Read the admin token on the server: `grep CDP_API_TOKEN /opt/cdp/.env`.


## Change feed for outside copies (E29-2)

A separate service that keeps a copy of customer data elsewhere (the vector writer, E29) reads two endpoints with an ordinary API token that may read:

- `GET /v1/feed/profiles?purpose=<purpose>&after=<place>&limit=<n>&fields=<a,b>` lists profiles changed after a place in one sequence, oldest first, and says where to ask next. A customer who has agreed to the purpose comes as an `upsert` with personal values masked (only the named fields when `fields` is set). A customer who has not, or has withdrawn, comes as a `remove` with nothing else.
- `GET /v1/feed/ids?purpose=<purpose>&after=<id>&limit=<n>` lists the ids that are eligible now, in id order. A reader that compares this with the ids it holds finds customers who were erased or merged away. The platform keeps no list of erased ids, so an erasure reaches a copy at the reader's next sweep rather than at once.

The feed holds back changes of the last two seconds so a change that commits late is not skipped. Events can repeat; a reader must write them in a way that repeating changes nothing.

## Customer accounts

A customer account is an organisation whose data is moved, or on whose behalf a services team works. Its id is also the name of its workspace. With `CDP_CUSTOMER_ACCOUNTS=required` (the compose file's default; the Helm chart takes it through `env`) the API refuses any request that names a workspace without an active account, with `PLAT-ACCT-002` (403). Without the setting any workspace name works, as before.

A platform admin manages accounts through `GET` and `POST /v1/accounts`, `GET /v1/accounts/{id}` and `POST /v1/accounts/{id}/suspend`, `resume` and `archive`. Every change is audited. The `default` account exists from the start and cannot be closed. Archiving is for good.

Upgrading an install that already uses other workspace names: create an account for each one (`POST /v1/accounts` with the workspace name as `id`) before you set `required`, or the API refuses them. The server does not find them for you.

### A customer's pipelines

Pipelines, their versions, runs, logs and audit entries belong to a customer's workspace (E36-2). Give `?workspace=<customer>` on the pipeline, run and audit routes, or `--workspace <customer>` (or `CDP_WORKSPACE`) on the CLI commands `register`, `trigger`, `jobs`, `cancel`, `pause`, `resume` and `audit`. Without it the `default` workspace is used, and existing pipelines stay there. Two customers can each have a pipeline of the same name: they are separate pipelines with separate versions, schedules, run history and checkpoints. A run that belongs to another customer is answered as not found, and the audit log can be read per customer. Upgrade note: migration 69 adds the workspace column; every existing pipeline and audit entry becomes `default`.

### A customer's secrets

A pipeline of a customer workspace may only use that customer's `secret://` references (E36-3): `secret://vault/<mount>/<customer>/...`, `secret://aws|gcp|azure/<customer>/...`, or a file secret named `<customer>.<name>` (`secret://file/<customer>.<name>`; a file secret's name may hold no slash). The short form `secret://name` is `secret://env/CDP_SECRET_NAME`. `secret://env/<NAME>` is refused unless you list the name (or `PREFIX*`) in `CDP_CUSTOMER_ENV_ALLOW`. Anything else is refused with `PLAT-SECRET-020` when the pipeline is registered and again before a worker runs it. The `default` workspace is not limited. Secrets are added with `PUT /v1/secrets/<name>?workspace=<customer>`.

The same rule is applied a third time where a customer's run resolves a reference, after its parameters are filled in (E37-3), so a reference put together at run time is held to the customer too. The connection test, schema discovery, mapping previews, event streams and audience deliveries apply it to the sources and destinations they read (E36-11). A reference whose path could mean a different path once it is put in a URL (a `.` or `..` segment, an empty segment, `%`, `?` or `\`) is never a customer's, and the Vault/OpenBao provider refuses such a path for every workspace (`PLAT-SECRET-003`) before it sends a request. Notification settings (`CDP_ALERT_WEBHOOK`, `CDP_SMTP_URL`) are the operator's, read from the platform's environment, and need no customer check.

### Naming a registered source

A pipeline in a customer workspace can use that customer's registered sources by name (E36-4): `source: { ref: warehouse, config: { table: orders } }`, and the same for `sink`. The connector and its settings, including the `secret://` references, come from the source registered with `PUT /v1/sources/<name>?workspace=<customer>`; keys under `config` are added to or replace them. The stored pipeline keeps the `ref`, and the source is read again at each run, so updating the source updates the next run. A source that is unknown, paused, another customer's, or that holds another customer's secret is refused when the pipeline is registered and again when a job starts. Works through the API and `register`, `trigger` and the workers; the plain `validate` and `run` commands do not know `ref`.

### Limiting a user to some customers

Set `CDP_OIDC_CUSTOMERS_CLAIM` to the name of the claim in your sign-in tokens that lists the customers a person may work in (a list, or space-separated; `*` for every customer, which platform admins should have). A person whose token lacks the claim gets no customer. A request that works in any other customer's workspace, or names none while `default` is not listed, is refused with `PLAT-ACCT-005` and audited. Such a person cannot manage accounts and reads only their customer's audit log. Without the setting nothing changes. Write keys belong to one workspace as before. The `CDP_API_TOKEN` is still one platform admin for every customer. The CLI's control commands take `--workspace`, and with `CDP_CUSTOMER_ACCOUNTS=required` they refuse a customer without an active account; they connect with the database URL, so protect it as you do the database.

## Building a pipeline in the console

Work in a customer (the switcher at the top), then open **Build a pipeline** under Data. Choose the registered source and the registered target, type the two table names, pick the write mode (an upsert needs its key columns) and, to run on a schedule, a cron. The page shows the document it will register; both ends are written as `ref:`, so the connection stays in the customer's source registry and the secret stays in the secret store. **Validate** asks the platform to read it in that customer's workspace (an unknown or paused source, or a secret of another customer, is refused with the same codes as registering). **Register pipeline** stores it and opens the pipeline. The page moves a whole table; column mapping and transformations are written in the document by hand for now.

## Limiting a customer's share of the workers

All customers share one worker pool. To stop one customer from filling it, give its account a limit on runs going at once (`PUT /v1/accounts/{id}/limits` with `{"max_concurrent_runs": 2}`; `null` removes the limit). Runs over the limit stay queued and start as its running ones finish; other customers' runs are not held back. Runs of a suspended or archived customer are never started; they wait in the queue and run after the customer is resumed. Among the runs that may start, a customer with fewer runs going goes first, so a customer with a long queue does not keep others waiting for the next free worker. A customer with no limit can still use every worker that is free.

Two quotas bound what a customer asks for (E37-2), set with the same route (`{"max_queued_runs": 50, "max_rows_per_day": 100000000}`; a limit left out keeps its value, `null` removes it) or on the Clients page:

- `max_queued_runs`: a run asked for by hand (API, CLI, console, starting a job) while the customer already has that many runs waiting is refused with `PLAT-QUOTA-001` (HTTP 429).
- `max_rows_per_day`: once the customer's runs that ended in the last 24 hours wrote that many rows, a run asked for by hand is refused with `PLAT-QUOTA-002` (429), and its queued runs wait until the 24-hour window has room again. A run already going is not stopped.

The scheduler's fire times are never refused by a quota: they are queued and wait like any other run, so a schedule is not lost to a busy hour. New customers start with the limits in `CDP_CLIENT_MAX_CONCURRENT_RUNS`, `CDP_CLIENT_MAX_QUEUED_RUNS` and `CDP_CLIENT_MAX_ROWS_PER_DAY` on the API server (unset: no limit). `GET /v1/accounts` shows each customer's `usage`, with `running`, `queued` and `rows_24h` beside its limits.

## Moving an install that already uses workspaces

Before `CDP_CUSTOMER_ACCOUNTS=required`, a workspace needed no account. To turn the setting on without losing access to existing workspaces, ask the platform what it holds: `POST /v1/accounts/adopt` (admin) is a dry run and lists each workspace that has data but no account, with the tables it appears in. Check the list, then `POST /v1/accounts/adopt?dry_run=false` creates an active account for each; its name is its id, so give it a proper name afterwards. A workspace whose name is not a valid account id is listed under `skipped` and has to be dealt with by hand. Then set `CDP_CUSTOMER_ACCOUNTS=required`.


### Connecting REST API, Delta, S3 and ODBC sources from the console

The connect page now has forms for a REST API (endpoint, where the records sit, and a key or token that must be a `secret://` reference), a Delta table (a path), S3 object files (a path and csv, json or parquet) and ODBC (a table). Anything else a connector accepts, such as `max_pages`, pagination or a `query`, goes into the extra-settings JSON box. A key typed in plainly is refused. A `s3://` path is saved but the test does not read the bucket; check it with a dry run.


### File folders and a database on the host (compose and Helm)

The compose file sets `CDP_SOURCE_FILE_ROOT=/data`, so a CSV placed in the data folder next to the compose file (or `CDP_DATA_DIR`) is read with `"path": "/data/people.csv"` and no other setting. Audience files are written under `/work/audience-files`. A database running on the same machine as compose is reached at `host.docker.internal` (for example `mysql://...@host.docker.internal:3306/db` in a secret). In Helm, set `fileRoots.source` and `fileRoots.audience` and mount a volume at that path (`worker.extraVolumes` and `extraVolumeMounts`); they are empty by default.


### Demo data on an installed platform

`CDP_URL=http://localhost:8080 CDP_API_TOKEN=<the admin token from .env> python3 scripts/seed_demo.py` fills every console page with made-up data. It first checks that the platform answers and the token is accepted, and says which if not. Use the copy of the script from the same release as the platform: against an older platform it skips what the platform refuses and lists it at the end (a 404 or 405 means the platform is older than the script). The console shows the same cause when a page needs a route the platform does not have.


### Suspending a customer and its schedules

While a customer is suspended its scheduled pipelines are not queued at all, and runs already queued wait. When the customer is made active again, each schedule follows its misfire policy for the fire times it missed: `run_once` (the default) queues one run, `catch_up` queues every missed one, `skip` queues none.


### Fair use of the workers between customers

When several customers have runs waiting, a free worker takes the next run of the customer with the fewest runs going now; inside one customer the oldest fire time goes first. The run limit (above) is still the way to cap a customer. This ordering is not weighted and not measured on large queues.


### The data catalog per customer

`/v1/datasets` (and a dataset's detail and lineage) show only datasets that runs of the working customer's pipelines read or wrote; ask with `?workspace=<customer>`. A dataset another customer's runs touched answers "no such dataset". If two customers' pipelines touch the same path, that one dataset shows for both. The `catalog` CLI command is the operator's view of everything. Schema-change lists are not scoped yet.


### Renaming and choosing columns in the builder

The Build page has an optional Columns box: one `source_column -> target_column` per line, or just a name to keep it. When it is filled in, only those columns are copied. "Only rows where" takes a filter expression such as `amount > 0`. Both become transformations in the generated document, which Validate checks as usual. The page does not read the source's columns for you yet, so the names are typed.


### Customer API keys

A customer's own scripts and people use a key instead of the platform admin token. The platform admin makes one per customer with `POST /v1/accounts/<customer>/keys` and a body like `{"name": "ci", "role": "engineer"}`. The role is `viewer`, `operator` or `engineer`. The reply holds the key (`cdpk_...`) once; it is not stored and cannot be read again. `GET /v1/accounts/<customer>/keys` lists keys without the key text, and `DELETE /v1/accounts/<customer>/keys/<id>` revokes one.

A key only sees its own customer's workspace, even when a request names no workspace. It cannot name another customer or use the platform account routes, and it stops working while the customer is suspended. Tested against a local PostgreSQL only; there are no per-customer logins or console page for keys yet.


### Moving many tables

`POST /v1/sources/{name}/migration` plans one pipeline per table, from a registered source to a registered target:

```bash
curl -X POST -H "Authorization: Bearer $CDP_API_TOKEN" -H "Content-Type: application/json" \
  "$CDP_URL/v1/sources/shop/migration?workspace=acme" -d '{
    "target": "warehouse",
    "schema": "shop",
    "keys": { "orders": ["id"] },
    "create_table": true,
    "register": true
  }'
```

- Leave out `tables` to take every base table the source shows (at most 2000 a request; use `schema` to split).
- A table named in `keys` is upserted on those columns; the others use `mode` (`append` by default, or `replace`). `mode: update` changes only rows already in the target.
- `create_table` (MySQL targets) makes a missing table from the first rows, with the keys as primary key. An empty source table makes no target table.
- Without `register` the pipelines come back as YAML to read first. With it they are registered, and a failure on one table is reported without stopping the rest. Add a `schedule` to make them scheduled.
- Primary keys are not read from the source: give `keys` for the tables that need them.

The `csv` sink writes one file per run: `sink: { connector: csv, config: { path: /data/out-{run_id}.csv, delimiter: ",", header: true } }`.
### Connect forms for CDC and Iceberg, and column types in the builder

The Connect page has two more connectors. **PostgreSQL changes (CDC)** asks for the connection reference, the table, a replication slot and a publication; the source database needs `wal_level=logical` and a role with `REPLICATION`, and an unread slot holds back WAL there. **Apache Iceberg** is a target only: it asks for the catalog address (a secret reference), the table as `namespace.table`, the catalog type, an optional warehouse and an optional token reference; it always writes in append mode, and the Iceberg writer exists only in images built with the `iceberg` feature. The platform has no connection test for either, so the page saves the source and tells you to check it with `--dry-run`.

In **Build a pipeline**, a line in Column mapping can end with `: integer` (or `string`, `float`, `boolean`, `date`) to convert that column, for example `amount -> total : float`. The builder writes a `cast` step after the mapping, on the target column's name. An Iceberg target is refused any mode except append.
### Customer keys: expiry and the console

`POST /v1/accounts/<customer>/keys` also takes `"expires_in_days"` (1 to 3650). Leave it out for a key that does not expire. An expired key answers 401 like a revoked one, and the list shows `expires_at`. In its last 14 days the client's activity feed shows a `key_expiring` warning naming the key, and a `key_expired` notice for 7 days after (E39-5). They reach the feed's email and webhook delivery like other items (`CDP_ACTIVITY_WEBHOOK`, `CDP_ACTIVITY_EMAIL_*`, at warning level and above). The Customers page has an "API keys of <customer>" panel for the customer you are working in: it lists keys with their state, makes a key (the key is shown once, at the top of the page, and is gone after a reload) and revokes one.

A customer signs in to the console by pasting one of these keys, or an identity-provider token whose customers claim names them (`CDP_OIDC_CUSTOMERS_CLAIM`). The platform does not keep user names and passwords.


### Converting Talend jobs

```bash
pipeline-cli convert-talend /path/to/talend/workspace --out converted/
```

Each job that is one straight flow (an input, an optional `tMap`, an output) becomes `converted/talend-<job>.yaml`; `converted/report.md` lists what was converted and what was not, with the reason. Database components get a `secret://` reference: create the secret as the report says (the password is never read from the job). Read each pipeline and run `pipeline-cli validate` before registering it. The converter was written from the `.item` layout and has not been checked against a real Talend export, so treat the first conversions as drafts.

### Running a customer's pipelines in the customer's own network (client agents)

A pipeline can run on the platform's workers (the default) or on a client agent: a program in the
customer's network that asks the platform for that customer's jobs, runs them there, and reports.
Only the agent calls out, so no port needs to be opened into the customer's network.

1. A platform admin makes the agent: console page **Where it runs**, or
   `POST /v1/agents?workspace=<customer>` with `{ "name": "acme-dc1" }`. The answer holds the token
   once (`cdpa_...`); only its hash is kept.
2. On the customer's machine, put the token on the first line of a file and start the agent:
   `pipeline-cli agent --server https://<platform> --token-file <file>` (`--concurrency`, `--lease`,
   `--once` and `--overlay` work as for `worker`). The server must be `https`; `http` is accepted only
   for the same machine. Run it under a service manager; it stops claiming on SIGTERM and finishes
   the runs in progress.
3. Set a pipeline to run on it: console **Where it runs**, or
   `PUT /v1/pipelines/<name>/runs-on?workspace=<customer>` with `{ "agent": "acme-dc1" }`
   (`{ "agent": null }` goes back to the cloud workers). Cloud workers never take a pipeline that
   runs on an agent, so while the agent is offline its jobs wait.
4. Revoke with `DELETE /v1/agents/<name>`; refused while a pipeline is set to run on it. A
   suspended or archived customer's agents are refused.

**Behind a proxy (E39-9).** The agent, `pipeline-cli remote`, `remote login` and `run --report`
use the customer's HTTP proxy: `CDP_PROXY` if set, else `HTTPS_PROXY` (or `https_proxy`) for an
https platform, `HTTP_PROXY` for http, then `ALL_PROXY`. `NO_PROXY` lists hosts reached directly
(`example.com` also covers its subdomains; `*` means all). The usual variables never apply to this
machine's own addresses; `CDP_PROXY` does. `CDP_PROXY=none` turns the proxy off. Only `http://`
proxies are supported: the agent asks the proxy for a CONNECT tunnel, so TLS runs from the agent to
the platform and the proxy sees only the host name. Proxy credentials go in the address
(`http://user:password@proxy.corp:3128`, sent as basic proxy authorization; never printed); keep
them in the service's environment file, not on a command line. A proxy that inspects TLS needs its
certificate authority in the machine's trust store (on Linux, `SSL_CERT_FILE` can point at a
bundle that holds it). A malformed proxy setting stops the agent with PLAT-NET-001, which names the
variable but not its value.

**Windows.** The agent and the command line are built and tested on Windows in CI (`windows`
workflow): the agent integration tests run there against PostgreSQL. A token file's permissions
are not narrowed on Windows; keep it in a folder only the service account can read.

**Enrolling instead of copying a token (E36-25).** A long-lived token copied by hand is the weak
point, so an admin can hand over a one-time enrolment instead: console **Where it runs**, "Enrol a
new agent", or `POST /v1/agents/enrolments?workspace=<customer>` with
`{ "name": "acme-dc2", "expires_minutes": 60 }` (5 minutes to 7 days). The answer holds the
enrolment token once (`cdpe_...`); it works once and stops working at the time shown, and an admin can
withdraw it before then (`DELETE /v1/agents/enrolments/<id>`). On the customer's machine, put it in a
file and start the agent with a token file that does not exist yet:
`pipeline-cli agent --server https://<platform> --enrol-token-file <enrol file> --token-file <new file>`.
The agent trades the enrolment for its own token, writes it to the new file (readable by its account
only; an existing file is never overwritten) and starts. An enrolment token opens nothing else.

**Rotating the token.** An admin can rotate it (console **Rotate token**, or
`POST /v1/agents/<name>/rotate` with `{ "grace_minutes": 60 }`, 0 to 1440). The new token is shown
once; the old one keeps working for the grace period so the file can be replaced without a gap. An
agent that is refused its token re-reads its token file before giving up, so replacing the file is
enough. An agent can also rotate itself: `--rotate-every-days <n>` (default 0, never) asks for a new
token on that schedule, uses it at once, and writes it to the token file; the previous token works
for ten more minutes.

**Health.** The agent tells the platform its version and host when it starts and about every half
minute, and every call counts as being heard from. The console shows, per agent: `online` (heard
within 2 minutes), `online, last run failed`, `quiet for minutes` (2 to 10 minutes), `offline`,
`not connected yet` or `revoked`; version and host; runs done and failed since it was made; the last
error (secrets removed); the jobs waiting for it and since when; and when its token was last rotated.
An agent that is offline with jobs waiting is the case to watch for, and it raises an alert: once an
agent has been quiet for ten minutes and a job has waited for it for ten minutes, the customer's
activity feed (console Overview) shows an error "Agent <name> is offline and <n> job(s) are waiting
for it". The same feed goes out by the activity webhook or email when `CDP_ACTIVITY_WEBHOOK` or the
SMTP settings are set (see the activity feed section); each outage is sent once, and the item goes
when the agent is heard from again. An agent that is switched off with nothing waiting raises none.

**A report that cannot be delivered.** When a run ends, the agent writes its report to a spool folder
(`--spool-dir`, env `CDP_AGENT_SPOOL_DIR`, default `agent-spool` under `CDP_STATE_DIR` or the
current directory; private to the agent's account) before sending it, and removes it once the platform
has taken it. If the platform is away, the report stays and is sent again on the agent's next idle
pass and when it starts, so a restart loses nothing. A report is dropped, with a log line, when the
platform no longer holds the job for this agent (it was given to another worker after its lease ran
out) or refuses the report as not acceptable. The platform keeps a job's lease for `--lease` seconds
after the last heartbeat and then queues the job again, so choose a lease at least as long as the
outage a finished run should survive; a run whose lease ran out is run again, which for a sink that
is not idempotent can write twice.

What goes to the platform: the job's status, its log lines, the counts of rows read and written, the
run's evidence files (`evidence.json`, `evidence.html`, `plan.json`, as for a worker) and its lineage
(the datasets read and written, with columns). None of these holds rows. Evidence and lineage that
would not fit in one request (about 1.5 MB and 0.4 MB) are left out and the job's log says so. Lineage
that names a dataset another customer's runs already catalogued is left out too, and the log says so,
because an agent speaks for its own customer only. What stays on the agent's machine: the data, the
secrets (a pipeline names them by `secret://` reference and the agent resolves them from its own
environment), the rows a quality rule set aside, and the checkpoints of incremental sources (the
agent's state location, `CDP_STATE_DIR`).

Not done: a long-running source on an agent is not supported; no test has been run on a real customer
network or as a Windows service.

Not done yet (epic E36): datasets and the data catalog have no workspace; a key bound to one workspace can still name another in `?workspace=`; the console still works in the `default` workspace; and a request that names no workspace uses the default account without a check.
