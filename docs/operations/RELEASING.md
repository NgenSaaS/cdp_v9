# Releasing

A release is a semver tag on `main`. The `release` workflow does the rest.

1. Set the version in the workspace `Cargo.toml` (`[workspace.package] version`), and merge that change. Use the same version in three more places, each checked by `tests/deploy.rs`:
   - `deploy/helm/cdp/Chart.yaml` (`version` and `appVersion`);
   - the image default in `deploy/compose/docker-compose.yml`;
   - `info.version` in `apps/pipeline-cli/src/openapi.json`.
2. Tag the merge commit and push the tag:

   ```sh
   git tag -a v0.2.0 -m "v0.2.0"
   git push origin v0.2.0
   ```

   A pre-release uses a suffix, such as `v0.2.0-rc.1`. It is published under its own tag only, never as `latest`.

## What the workflow does

1. **Checks the version.** The tag must match the workspace version, or nothing is published.
2. **Builds the image** natively for `linux/amd64` and `linux/arm64`, with ODBC, DataFusion and object storage. Each image must run `--version`, and must generate and validate a template, before it is used.
3. **Publishes** one multi-arch image as `ghcr.io/ngensaas/cdp`, tagged `X.Y.Z`, `X.Y` and `latest`.
4. **Signs the image** keylessly with cosign, using the workflow's GitHub OIDC identity, so there is no key to store or leak. It verifies the signature before going on.
5. **Attests the SBOM.** It generates a CycloneDX SBOM and attests it to the image.
6. **Creates the GitHub release.**
   - **Notes:** generated from the merged pull requests and grouped by label (`breaking`, `security`, `bug`, everything else) by `.github/release.yml`. Label a PR `skip-changelog` to leave it out.
   - **Attachments:** the `pipeline` binaries for both architectures, the SBOM, and `SHA256SUMS`.

Pull requests that change the workflow or the `Dockerfile` run steps 1 and 2 as a dry run. Nothing is pushed, signed or released.

## Verifying an image

```sh
cosign verify ghcr.io/ngensaas/cdp:0.2.0 \
  --certificate-identity-regexp '^https://github.com/NgenSaaS/cdp_v9/.github/workflows/release.yml@' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
cosign verify-attestation --type cyclonedx ghcr.io/ngensaas/cdp:0.2.0 \
  --certificate-identity-regexp '^https://github.com/NgenSaaS/cdp_v9/.github/workflows/release.yml@' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

An air-gapped site mirrors the image together with its signature and attestation, using `cosign copy`.
