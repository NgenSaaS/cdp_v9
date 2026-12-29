# Sealed downloads (E36-31)

A sealed download is a pipeline or a whole job **with its secret values**, encrypted so that only one of the client's registered machines can open it, and only until it expires. On that machine it runs with nothing but `pipeline-cli`, the file and the machine's key. The machine needs no secret store, no environment variables and no connection to Zorvek.

Use it to hand a migration machine a job that just runs, the way a built Talend job carries its context. To keep secrets on the machine instead, use a [portable download](REMOTE_CLI.md#running-on-a-machine-of-your-own-portable-pipelines-and-jobs): it holds references only. For runs that report back to the console, use an agent.

## 1. Register the machine (once)

On the machine:

```
pipeline-cli machine init --out machine.key
```

This writes the machine's private key to `machine.key`. On Linux and macOS only the file's owner can read it. On Windows it gets the folder's usual permissions, so keep it in a folder only the run account can read. An existing file is never replaced. The command then prints the public key, `zvk1:…`. The private key never leaves the machine: do not copy it.

An **admin** of the client then adds the public key in one of two ways:
- the console: **Where it runs → Machines for sealed files → Add machine**;
- the CLI: `pipeline-cli remote add-machine migration-laptop --public-key zvk1:…`.

The platform keeps the public key and its fingerprint (16 hex digits). `pipeline-cli machine public-key --key machine.key` prints the public key again.

## 2. Seal and download

An engineer of the client can seal from:
- the console: **Download sealed** on a pipeline's or a job's page, then choose the machine and how many days;
- the CLI:

```
pipeline-cli remote seal orders --machine migration-laptop --days 7
pipeline-cli remote seal-job nightly-load --machine migration-laptop
```

A file lasts 7 days by default, and from 1 to 90 days. It holds the version current when it was sealed. To get a later version, seal again.

## 3. Run it on that machine

```
pipeline-cli run orders.migration-laptop.sealed --machine-key machine.key
pipeline-cli run nightly-load.job.migration-laptop.sealed --machine-key machine.key --from-stage 2
```

`CDP_MACHINE_KEY` can name the key file instead of `--machine-key`. The file is opened in memory and nothing decrypted is written to disk. Each `secret://` reference is resolved from the values inside first. The run is refused in these cases:
- after the file expires (`PLAT-SEAL-004`);
- on another machine (`PLAT-SEAL-003`);
- when any byte of the file, its header included, was changed (`PLAT-SEAL-003`).

## How it works

- **Who reads the secrets.** A separate **seal service** (`pipeline-cli sealer`) is the only process that reads secret values for a sealed file. The API process builds the document, checks the machine, and sends both to the seal service with the service's token (`CDP_SEALER_TOKEN`). It gets back only the encrypted file. The seal service:
  1. checks that every reference belongs to the client (the same rule as the client's runs, `PLAT-SECRET-020`);
  2. resolves the references with its own secret store credentials;
  3. encrypts the file;
  4. logs the client, what was sealed, the machine, who sealed it and the secret **names**.
- **What it can reach.** Give the seal service a read-only token for the clients' secret paths. For a stronger split, run one seal service per client, with a token limited to that client's path.
- **The encryption.**
  - Key agreement: X25519, with a new key for every file.
  - Key derivation: HKDF-SHA256.
  - Encryption: AES-256-GCM.
  - The header (format, machine, key fingerprint, kind, name, expiry, ephemeral key) is bound to the ciphertext as associated data.
  - Libraries: `x25519-dalek`, plus `ring` for HKDF and AES-GCM.
- **The audit trail.** It records `pipeline.seal` or `job.seal`, with who sealed it, the client, the pipeline or job and version, the machine and key fingerprint, the expiry and the secret names. No value is ever recorded. `machine.add` and `machine.revoke` are recorded too.
- **The rules.** A client seals only its own pipelines and secrets, and only for its own active machines. A revoked machine gets no new file (409). Registering and revoking machines needs an admin; sealing needs an engineer.
- **When it is not set up.** Without `CDP_SEALER_URL`, sealing answers 501, "not set up".

## Deploying the seal service

```
# .env: CDP_SEALER_TOKEN=<openssl rand -hex 32>
docker compose -f docker-compose.yml -f compose.sealer.yml up -d
# with secrets in OpenBao:
docker compose -f docker-compose.yml -f compose.openbao.yml -f compose.sealer.yml -f compose.sealer-openbao.yml up -d
```

The service has no published port. The API reaches it inside the compose network at `http://sealer:8090`.

## What to know before relying on it

- **Revoking does not recall a file.** A file already copied stays readable on its machine until it expires. If a machine is lost, revoke it **and rotate the secrets** its files held. The download and the audit trail name those secrets.
- **The machine's clock decides expiry.** Someone who controls that machine can set its clock back. Expiry limits accidents, not a determined holder of the machine's key.
- **The machine holds the values while it runs.** The values are in that process's memory during a run, as with any program that connects to a database.
- **A sealed run reports nothing to Zorvek unless asked.** With `pipeline-cli run <file> --report` (and a key with the operator role) it records its outcome, row counts, evidence and lineage in the run history, as run on `own:<host>`; never its secrets, logs or set-aside rows. See [REMOTE_CLI.md](REMOTE_CLI.md).
- **In the OpenBao compose overlay, the API process also has the read token**, for connection tests on the Connections page. Sealing never uses it: the values for a sealed file are read only by the seal service. Removing the API's read token would stop connection tests from resolving secrets.
- **Not yet tested:** the compose overlay as a running stack, the seal service against OpenBao, and a sealed run on a Windows machine. The integration test runs the seal service against environment-variable secrets on Linux.
