$ErrorActionPreference = "Stop"

cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
docker compose up -d --wait postgres
try {
    cargo run -p pipeline-cli -- validate configs/lean-csv-to-postgres.yaml
    cargo run -p pipeline-cli -- run configs/lean-csv-to-postgres.yaml
    docker compose exec -T postgres psql -U platform -d platform_test -c "SELECT employee_id, first_name, last_name FROM employees ORDER BY employee_id;"
}
finally {
    docker compose down -v
}
