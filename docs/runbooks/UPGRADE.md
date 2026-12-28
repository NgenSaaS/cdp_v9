# Upgrade

Releases are images on `ghcr.io/ngensaas/cdp:<version>`, signed and with an SBOM attestation ([RELEASING.md](../operations/RELEASING.md)).

## Before

1. **Read the release notes**, especially any line marked *breaking*.
2. **Verify the image:**

   ```sh
   cosign verify ghcr.io/ngensaas/cdp:<version> \
     --certificate-identity-regexp '^https://github.com/NgenSaaS/cdp_v9/.github/workflows/release.yml@' \
     --certificate-oidc-issuer https://token.actions.githubusercontent.com
   ```

3. **Back up the control database** (`cdp_control` schema), and the state store if it is PostgreSQL (`cdp_state`). Use `scripts/backup.sh` ([BACKUP.md](BACKUP.md)); its role needs `BYPASSRLS`, or the platform's row-level security leaves rows out.
4. **Validate the pipelines.** Run `pipeline-cli validate` with the new version on every registered pipeline: `GET /v1/pipelines/{name}/versions/{v}` returns each document.

## Upgrade

1. **Stop the scheduler.** No new runs are queued.
2. **Let the workers finish.** Either let running jobs finish (`pipeline-cli jobs` shows none `running`), or stop the workers: their jobs are requeued when their leases expire.
3. **Deploy the new version.** Deploy the API first, then the workers, then the scheduler.
4. **Migrate.** The first process to connect migrates the control database. Migrations:
   - run forward only, in one transaction, under an advisory lock, so several processes starting together are safe;
   - so far have only added tables and columns.
5. **Check.** `/readyz` should answer, `pipeline-cli audit --verify` should pass, and one triggered run per critical pipeline should succeed.

## Rehearse it

`scripts/upgrade-rollback-test.sh <previous-cli> <current-cli>` rehearses the whole sequence, including the rollback, against a scratch schema (`CDP_CONTROL_URL` must point at a PostgreSQL where it may create one).

## If the upgrade fails

See [ROLLBACK.md](ROLLBACK.md).
