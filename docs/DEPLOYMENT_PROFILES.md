# Deployment profiles

## Lean single node

Run the `pipeline` image with an immutable pipeline configuration and read-only input mount. Use PostgreSQL for the sink and a local filesystem checkpoint directory only for a single active runner. Supply credentials through the environment secret provider or an injected provider; do not bake them into images.

The supplied `docker-compose.yml` is an acceptance environment, not a production deployment. It initializes PostgreSQL deterministically for the documented CSV/JSON example.

## Managed batch, analytical, realtime, and enterprise

These profiles require durable shared state, identity/RBAC integration, managed object storage, production connectors, worker orchestration, telemetry exporters, and the corresponding certification suites. They are not currently supported production profiles.

## Image build

Build the Lean CLI image from repository root:

```text
docker build -t configurable-rust-data-platform:local .
```

The image runs as a non-root `platform` user and exposes the `pipeline` CLI entrypoint.
