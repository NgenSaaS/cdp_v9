# Secrets for each organisation and cloud

Pipelines hold references such as `secret://aws/pilot/orders-db#url`, never the secrets themselves. The runner resolves a reference when it connects and registers the value for redaction. The value never appears in configuration, logs, explain output or evidence bundles.

The pilot has three organisations, each on its own cloud. Run one deployment for each organisation and limit it to that organisation's providers:

| Organisation's cloud | Reference | `CDP_SECRET_PROVIDERS` |
|---|---|---|
| AWS | `secret://aws/<secret-id or ARN>[#field]` | `aws` (add `file` for mounted certificates) |
| Azure | `secret://azure/<vault>/<name>[/<version>][#field]` | `azure` |
| Google Cloud | `secret://gcp/<project>/<secret>[/<version>][#field]` | `gcp` |

A reference to a provider outside the list fails with `PLAT-SECRET-006` before any network call. This stops a pipeline copied from another organisation from reaching for that organisation's secrets.

Store a database connection as one secret: either the whole URL, or a JSON object whose fields `#field` selects, such as `{"url": "...", "user": "...", "password": "..."}`.

Every call is HTTPS. The exceptions are the clouds' link-local metadata endpoints and localhost.

## AWS Secrets Manager

- **Region:** from `AWS_REGION` or `AWS_DEFAULT_REGION`. A secret referenced by its full ARN uses the region in the ARN.
- **Endpoint:** `AWS_ENDPOINT_URL_SECRETS_MANAGER` or `AWS_ENDPOINT_URL` overrides it, for example for a VPC endpoint.
- **Credentials,** tried in this order:
  1. `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and optionally `AWS_SESSION_TOKEN`.
  2. EKS IAM roles for service accounts: `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`, exchanged through STS.
  3. EKS Pod Identity and ECS task roles: `AWS_CONTAINER_CREDENTIALS_FULL_URI` or `..._RELATIVE_URI`, with the authorization token or token file.
  4. The EC2 instance profile through IMDSv2. Set `AWS_EC2_METADATA_DISABLED=true` to skip this step.

Least privilege for the runner's role:

```json
{
  "Effect": "Allow",
  "Action": "secretsmanager:GetSecretValue",
  "Resource": "arn:aws:secretsmanager:<region>:<account>:secret:cdp/*"
}
```

If the secrets are encrypted with a customer-managed key, also allow `kms:Decrypt` on that key.

## Azure Key Vault

- **Vault:** `secret://azure/<vault>/<name>` reads `https://<vault>.vault.azure.net/secrets/<name>`. In sovereign clouds, give the vault's full host name instead, such as `myvault.vault.azure.cn`.
- **Credentials,** tried in this order:
  1. A service principal: `AZURE_TENANT_ID`, `AZURE_CLIENT_ID` and `AZURE_CLIENT_SECRET`.
  2. AKS workload identity: `AZURE_FEDERATED_TOKEN_FILE`, with the tenant and client IDs that the webhook injects.
  3. App Service, Container Apps or Functions managed identity: `IDENTITY_ENDPOINT` and `IDENTITY_HEADER`.
  4. VM or node managed identity through instance metadata. `AZURE_CLIENT_ID` picks a user-assigned identity.
- **Authority:** `AZURE_AUTHORITY_HOST` changes the sign-in authority (default `https://login.microsoftonline.com`).

Least privilege: assign the **Key Vault Secrets User** role to the runner's identity, on the vault or on individual secrets. With vault access policies instead of RBAC, grant secret **Get** only.

## Google Cloud Secret Manager

- **Secret:** `secret://gcp/<project>/<secret>` reads the `latest` version. Pin a version as `secret://gcp/<project>/<secret>/<n>`.
- **Credentials,** tried in this order:
  1. `GOOGLE_OAUTH_ACCESS_TOKEN`, a token the platform injects.
  2. User application default credentials from `gcloud auth application-default login`, or the file named by `GOOGLE_APPLICATION_CREDENTIALS`. Use these for development.
  3. The metadata server: GKE workload identity, Compute Engine or Cloud Run. `GCE_METADATA_HOST` overrides the host.
- **Not supported:** service-account key files and external-account (federation) files are refused. Use workload identity, which needs no keys.

Least privilege: grant **Secret Manager Secret Accessor** (`roles/secretmanager.secretAccessor`) to the runner's service account, on the individual secrets or on the project.

## Errors

| Code | Meaning |
|---|---|
| `PLAT-SECRET-003` | The reference is malformed. The message shows the expected form. |
| `PLAT-SECRET-004` | No credentials were found, the cloud refused the request (the message gives the HTTP status), or the secret or `#field` is missing. |
| `PLAT-SECRET-005` | Unknown provider. |
| `PLAT-SECRET-006` | The provider isn't in `CDP_SECRET_PROVIDERS` for this deployment. |
| `PLAT-SECRET-007` | The OpenBao or Vault secret store is sealed. Unseal it. |
| `PLAT-SECRET-008` | The token may not do that to the secret store (`secret-store rotate`). |
| `PLAT-SECRET-009` | The store accepted a rotation, but its key term did not move. |
| `PLAT-TLS-001` | A secret endpoint uses plain HTTP to a remote host. |

Error messages give the HTTP status only, never the cloud's response body, because a body can echo the request.

## Rotation

Credentials and tokens are cached for at most their lifetime, minus five minutes. A secret is read when a run connects, so a rotated database password takes effect from the next run.

## A customer's secrets in OpenBao (or Vault)

A platform admin or engineer can set a customer's secrets from the API (the console form follows in E36-6) without editing `.env` or restarting anything. The platform stores them in `OpenBao`, an open-source (MPL-2.0) fork of Vault that speaks the same API, and a pipeline reads them through the `secret://vault/...` references it already understands.

| Call | What it does |
|---|---|
| `PUT /v1/secrets/{name}?workspace=acme` | Writes a new version. Body `{"value": "..."}` (stored as the field `value`) or `{"fields": {"url": "...", "user": "..."}}`. The answer holds the references to use, for example `secret://vault/cdp/acme/orders-db#url`, never the value. |
| `GET /v1/secrets?workspace=acme` | The customer's secrets: name, version, time and reference. Never a value. |
| `DELETE /v1/secrets/{name}?workspace=acme` | Deletes the secret and every version. |

All three need the engineer role and are audited (`secret.put`, `secret.delete`) with the name and version only. A name is 1 to 64 lower-case letters, digits, `-`, `_` or `.`; a secret has up to 20 fields of up to 64 KB each.

**Two tokens, so the API cannot read a value back.** The API writes with `CDP_SECRETS_WRITE_TOKEN` (or `CDP_SECRETS_WRITE_TOKEN_FILE`), whose policy may create, update, delete and list but not read. Pipelines and workers read with `VAULT_TOKEN` (or `VAULT_TOKEN_FILE`), whose policy may only read. Both use `VAULT_ADDR`, and optionally `VAULT_NAMESPACE` and `VAULT_CACERT`. `CDP_SECRETS_MOUNT` names the KV v2 mount (default `cdp`). Without `VAULT_ADDR` the routes answer 501 `PLAT-SECRET-011`. The store must be https unless it is on this machine, or `VAULT_ALLOW_HTTP=1` allows plain http to the secret store only (not to any other connector).

**Start it.** `deploy/compose/compose.openbao.yml` adds OpenBao with Raft storage, a static unseal key file, and a one-shot bootstrap (`deploy/openbao/bootstrap.sh`) that mounts KV v2 at `cdp`, writes the two policies and creates the two token files:

```
cd deploy/compose
mkdir -p secrets && printf '%s' "$(openssl rand -hex 32)" > secrets/openbao_unseal_key   # 64 hex characters, no newline; keep a copy off this host
docker compose -f docker-compose.yml -f compose.openbao.yml up -d
```

**What is tested and what is not.** The write path, the policies and the two-token split are tested in CI against a real OpenBao in dev mode (`apps/pipeline-cli/tests/secret_store.rs`). The compose file, the production `config.hcl` (static seal, Raft storage, file audit device) and `bootstrap.sh` were not run by the project's CI or by the author: the first start is the first test. The unseal key sits on the same host as the data, which protects about as much as a master key in an environment variable; for a hosted service use a cloud key service to unseal instead. Back up OpenBao's volume together with the unseal key and recovery key, kept apart.

**Rotating the unseal key (static seal).** OpenBao's static seal takes a current and a previous key, each with an id that must stay the same for as long as that key exists. To rotate: make a new key file (`printf '%s' "$(openssl rand -hex 32)" > secrets/openbao_unseal_key_2`), mount it next to the old one, and change `seal "static"` in `config.hcl` to `current_key_id = "2"`, `current_key = "file:///run/secrets/openbao_unseal_key_2"`, `previous_key_id = "1"`, `previous_key = "file:///run/secrets/openbao_unseal_key"`; then restart OpenBao and check that it unseals (`bao status`). Keep the old key file until you have confirmed that, and keep both copies off the host as well. The OpenBao documentation says when the previous key can be dropped; read it before removing it. Rotating OpenBao's own internal encryption key is a separate, online operation that needs no re-encryption, because older keys stay in its keyring: `pipeline-cli secret-store rotate` does it (below).

**Rotating the encryption key and checking the store (E39-3).** The platform holds no master key; OpenBao does. With `VAULT_ADDR` and an operator's `VAULT_TOKEN` (`sudo` on `sys/rotate`, `read` on `sys/key-status`):

```sh
pipeline-cli secret-store status   # sealed or not, version, key term and when it was installed
pipeline-cli secret-store rotate   # adds a new key to the keyring; the term moves by one
```

Secrets written before a rotation stay readable; new writes use the new key. Record the term and install time for your key-rotation evidence. Without a token, `status` shows only the seal state. A token that may not rotate is refused with `PLAT-SECRET-008`, and the term is left unchanged. The token is never printed.

A sealed store fails every read with `PLAT-SECRET-007`, not a generic error. The API's `/metrics` reports `cdp_secret_store_sealed` (checked at most every 30 seconds), and `CdpSecretStoreSealed` alerts on it.

**Unsealing with a cloud key service.** `deploy/openbao/config.hcl` carries commented `awskms` and `gcpckms` stanzas. With one of them the key never sits on the host, and revoking the cloud key revokes the unseal. Moving an install that already runs on the static seal is an OpenBao seal migration, not an edit; follow OpenBao's seal-migration documentation. None of this has been run by the project.

**What the platform does when OpenBao is sealed or unreachable.** The platform holds no master key of its own: the secret values and their encryption stay in OpenBao. A sealed or unreachable store makes secret writes and reads fail with the store's error; the platform has no separate refuse-to-start check for it, and that has not been tested against a sealed OpenBao.

**Not done yet (epic E36-3).** A pipeline still names its secret path itself. Nothing yet stops a pipeline of one customer from naming another customer's path, because the runner does not know which customer a pipeline belongs to until pipelines carry an account (E36-2). Until then, give each customer's deployment its own read token limited to that customer's path.

## A token per client (E37-10)

By default the workers read every client's secrets with one read token (`VAULT_TOKEN`), and the
platform's scope check keeps each client to its own paths. To have the store itself refuse, give
each client its own read token:

```sh
pipeline-cli secret-policy --workspace acme > acme.hcl    # read cdp/data/acme/* and nothing else
bao policy write cdp-client-acme acme.hcl
bao token create -policy=cdp-client-acme -orphan -period=768h -field=token > /run/cdp/client-tokens/acme.token
```

Set `CDP_VAULT_CLIENT_TOKEN_DIR=/run/cdp/client-tokens` on the workers, the scheduler, the API
and the seal service (on Kubernetes, mount a Secret holding one `<client>.token` file per
client). A client's `secret://vault/...` references are then read with `<client>.token`
wherever they are read: in runs, connection tests, previews, event streams, audience deliveries
and sealed downloads. A client with no token file is refused (`PLAT-SECRET-021`); the platform's
own token is never used for a client. The `default` workspace keeps `VAULT_TOKEN`. A changed token
file is picked up at the next read. Renew periodic tokens before their period ends.

This is checked by `tests/client_tokens.rs` against a local KV v2 server that records each
read's token, and against OpenBao itself under `docker compose --profile it`: the policy
`secret-policy` prints lets a client's token read its own secrets, and OpenBao refuses it another
client's (403).
