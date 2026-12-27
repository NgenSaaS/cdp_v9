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

## Commands

| Command | What it does |
| --- | --- |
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

A run on your own machine reports nothing to the platform: no run history, logs, set-aside rows or lineage appear in the console, and a schedule is yours to set (cron, Task Scheduler, an orchestrator). For runs in your own network that do report back, use an agent (console, Where it runs). The console's pipeline and job pages have the same **Download portable** button.

## Sealed: the secrets inside, for one machine

To give a machine a pipeline or job that carries its secret values, so that the machine needs no secret store, use a sealed download (`remote seal`, `remote seal-job`, `remote machines`, `remote add-machine`, `remote revoke-machine`). Only one registered machine can open the file, until it expires. See [SEALED_DOWNLOADS.md](SEALED_DOWNLOADS.md).

## In a scheduler of your own

`run --wait` and `run-job --wait` exit with 0 only when the run succeeded, so cron, Windows Task Scheduler or an orchestrator can start a pipeline or a job on the platform and act on the result:

```
pipeline-cli remote run-job nightly-load --wait || notify-team "nightly load failed"
```
