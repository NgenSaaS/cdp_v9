# Release gate

A release candidate is promotable only when all commands below pass on a clean checkout:

```text
python3 scripts/check-deps.py
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
docker compose --profile it up -d --wait
(set -a; . infra/it.env; set +a; CDP_IT_REQUIRE_ALL=1 cargo test -p pipeline-cli --features it -- --test-threads=1)
docker compose up -d --wait postgres
CDP_SECRET_LEAN_PG_URL=postgres://platform:platform@localhost:55432/platform_test \
  cargo run -p pipeline-cli -- run configs/lean-csv-to-postgres.yaml
```

`cargo deny check` must pass too. Re-justify each advisory exception in `deny.toml` at every release, and remove any that no longer apply.

Attach the requirement traceability matrix, dependency/security scan, coverage report, benchmark delta, compatibility assessment, known limitations, and rollback evidence to every release candidate.

Compatibility guarantees: pipeline configuration, canonical IR, checkpoints, dataset manifests, and control-plane records carry an explicit version. A breaking change requires a migration and regression fixture.
