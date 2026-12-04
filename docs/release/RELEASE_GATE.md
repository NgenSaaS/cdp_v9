# Release gate

A release candidate is promotable only when all commands below pass on a clean checkout:

```text
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
docker compose up -d --wait postgres
CDP_SECRET_LEAN_PG_URL=postgres://platform:platform@localhost:55432/platform_test \
  cargo run -p pipeline-cli -- run configs/lean-csv-to-postgres.yaml
```

Attach the requirement traceability matrix, dependency/security scan, coverage report, benchmark delta, compatibility assessment, known limitations, and rollback evidence to every release candidate.

Compatibility guarantees: pipeline configuration, canonical IR, checkpoints, dataset manifests, and control-plane records carry an explicit version. A breaking change requires a migration and regression fixture.
