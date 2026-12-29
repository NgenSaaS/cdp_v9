# Working from a terminal: `pipeline-cli remote`

`pipeline-cli remote` works with the platform through its API, with a client's own key. It needs no access to the control database, so a client can use it from any machine that can reach the platform over HTTPS. Every command is an API request, authorised and audited like the console's, so a key sees and changes only its own client.

## Set up

1. In the console, open **Team and API keys** and make a key with the role the person needs: viewer reads, operator runs, engineer registers. The key is shown once.
2. Save it in a file that only you can read, for example `~/.zorvek/key`.
3. Tell the program where the platform is and where the key is:

```
export CDP_URL=https://zorvek.example.com
export CDP_API_KEY_FILE=~/.zorvek/key
```

`--server` and `--key-file` do the same for one command. `CDP_API_KEY` holds the key itself when a file is not practical. A key that may work in several clients takes `--workspace <client>`; a client's own key needs none.

The program refuses a plain `http` address unless it is this machine, so a key never crosses the network in the clear.

## Signing in as yourself (E39-7)

Instead of a shared key, a person can sign in through the identity provider: the platform's, or their own company's with `--client`.

```
pipeline-cli remote --server https://zorvek.example.com login --client acme
To sign in, open https://login.acme.example/activate?user_code=WDJB-MJHT
and check that it shows the code WDJB-MJHT
signed in to https://zorvek.example.com as a person of acme; kept in /home/ada/.config/cdp/login.json
```

Approve in a browser, on any device. From then on `remote` commands act as you, with the role your groups give, and the audit log names you.

- **The token is kept** in `CDP_LOGIN_FILE`, or in `login.json` in your configuration folder (`$XDG_CONFIG_HOME/cdp`, `~/.config/cdp`, or `%APPDATA%\cdp` on Windows). On Unix the file is readable by you only.
- **Renewal.** When the token expires it is renewed with the provider's refresh token, if the provider gave one; otherwise run `login` again.
- **Signing out.** `remote logout` forgets the sign-in.
- **A key still wins.** `--key-file` or `CDP_API_KEY` takes precedence over a saved sign-in, which is used only for the server it was made for.

**What the provider needs.** It must offer the OAuth device flow: a `device_authorization_endpoint` in its discovery document. Okta, Entra ID, Auth0 and Keycloak do, but the app must allow the device code grant. The client id is the console's sign-in client (`client_id` in the client's sign-in setting, or `CDP_OIDC_CLIENT_ID` for the platform), so allow the device code grant for that app, and the refresh token grant if tokens should renew. Without a device flow, `login` says so and a key is the way.

## Commands

| Command | What it does |
| --- | --- |
| `remote login [--client <client>]` | Sign in as yourself through the provider (above) |
| `remote logout` | Forget the saved sign-in |
| `remote whoami` | Who the key signs in as, its role and client |
| `remote connections` | The client's connections and whether their last test passed |
| `remote pipelines` | The client's pipelines: what each reads and writes, its mode, version and last run |
| `remote validate <file>` | Checks a pipeline document on the platform, against the client's connections |
| `remote register <file>` | Registers it as a new version |
| `remote run <pipeline> [--param name=value] [--wait]` | Starts it; with `--wait`, follows it and exits with 1 if it fails |
| `remote runs [--pipeline <name>] [--limit n]` | The latest runs, with where each ran |
| `remote logs <run>` | A run's log lines |
| `remote jobs` | The client's jobs and their stages |
| `remote run-job <job> [--from-stage n] [--wait]` | Starts a job; with `--wait`, follows each stage and exits with 1 if it fails |
| `remote resume-job <job run> [--wait]` | Starts a failed job run again from the stage that failed |

| `remote download <pipeline> [--out file]` | Saves the pipeline to run on a machine of your own (see below) |
| `remote download-job <job> [--out file]` | Saves a whole job as one file |

`--json` prints the platform's JSON answer instead of text, for scripts.

## Running on a machine of your own (portable pipelines and jobs)

A downloaded pipeline is its current version with each connection filled in. It holds no password: every secret stays a `secret://` reference, and the download says which ones. On the machine that runs it, make each one readable:

- `secret://env/NAME`: set the environment variable `NAME`;
- `secret://vault/...`: give the machine `VAULT_ADDR` and a read-only token for that path.

Then, with only the `pipeline-cli` program and the file:

```
pipeline-cli validate orders.yaml
pipeline-cli dry-run orders.yaml
pipeline-cli run orders.yaml
```

A downloaded job is one file holding its stages and every pipeline. `pipeline-cli run nightly-load.job.yaml` runs the stages in order (the pipelines of a stage one after another), stops at the first failure, and says how to start again from that stage with `--from-stage N`.

By default a run on your own machine reports nothing to the platform, and a schedule is yours to set (cron, Task Scheduler, an orchestrator). Add `--report` to tell the platform how the run went:

```sh
CDP_URL=https://cdp.example.com CDP_API_KEY_FILE=~/.cdp-key pipeline-cli run orders.yaml --report
```

The run then appears in the pipeline's run history as **Own machine · <host>** (reason `external`), with its row counts, its `evidence.json`, its lineage in the catalog, and in usage and anomaly checks; a failed run is recorded as failed with its error. A job file reports each pipeline as it finishes. It uses the same address and key, or saved sign-in, as `remote`, and needs the operator role. The host name is `CDP_HOST_NAME`, else `HOSTNAME` or `COMPUTERNAME`. Only the outcome is sent, never the file or its secrets; logs and set-aside rows stay on your machine. If the report cannot be sent, the run's own result is unchanged and a warning is printed. The API is `POST /v1/pipelines/{name}/reports`. For runs in your own network that the platform schedules and watches, use an agent (console, Where it runs). The console's pipeline and job pages have the same **Download portable** button.

## Sealed: the secrets inside, for one machine

To give a machine a pipeline or job that carries its secret values, so that the machine needs no secret store, use a sealed download (`remote seal`, `remote seal-job`, `remote machines`, `remote add-machine`, `remote revoke-machine`). Only one registered machine can open the file, until it expires. See [SEALED_DOWNLOADS.md](SEALED_DOWNLOADS.md).

## In a scheduler of your own

`run --wait` and `run-job --wait` exit with 0 only when the run succeeded, so cron, Windows Task Scheduler or an orchestrator can start a pipeline or a job on the platform and act on the result:

```
pipeline-cli remote run-job nightly-load --wait || notify-team "nightly load failed"
```
