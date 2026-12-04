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
| `PLAT-TLS-001` | A secret endpoint uses plain HTTP to a remote host. |

Error messages give the HTTP status only, never the cloud's response body, because a body can echo the request.

## Rotation

Credentials and tokens are cached for at most their lifetime, minus five minutes. A secret is read when a run connects, so a rotated database password takes effect from the next run.
