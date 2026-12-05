# Deployment profiles

How to install the platform (Docker Compose Lean and Standard, the Helm chart, offline bundles) is in [operations/DEPLOYMENT.md](operations/DEPLOYMENT.md).

- The repository's root `docker-compose.yml` is disposable test infrastructure for the integration suites, not a deployment.
- The image runs as a non-root `platform` user (uid 10001), and its entrypoint is the `pipeline` CLI. Build it from the repository root with `docker build -t cdp:local .`; `--build-arg FEATURES=""` gives a Lean binary without ODBC, DataFusion or object storage.
