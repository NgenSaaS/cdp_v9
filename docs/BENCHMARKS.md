# Benchmark: CSV to PostgreSQL (E15-3)

`benchmarks/run.sh` loads a generated CSV of 1M and 10M rows (four columns, fixed seed) into PostgreSQL and records the time and the row count that arrived. It always measures this platform. It measures Sling only when `sling` is on `PATH` and `BENCH_SLING=1`.

## Status

**No comparison numbers are published yet.** The script was checked here against this platform only, on a debug build, so those figures mean nothing and are not recorded. Sling and faucet-stream could not be installed in the build environment (no network beyond package registries), so no result for either exists. A published table needs a run on a stated machine with a release build and each tool's version.

The faucet-stream command line is deliberately not guessed: `run.sh` prints a notice where it belongs, and the vendor's documented invocation has to be added there.

## In CI (E39-10)

The `benchmarks` workflow (`.github/workflows/benchmarks.yml`) runs this on a release build, three
loads of each size per tool, with Sling pinned to a release (`SLING_VERSION`). It runs monthly, on
demand, and when the script or the workflow changes. Each run uploads the per-load results and
`<timestamp>.machine.json`: the CPU model and count, memory, PostgreSQL version and settings, each
tool's version and the commit. The numbers are in the run's summary.

GitHub's hosted runners are shared virtual machines and the CPU model can differ between runs, so a
result belongs to the machine its run recorded. Compare tools within one run, not across runs on
different machines. A dedicated, unshared machine would need a self-hosted runner, which this
repository does not have.

## How to run

```bash
cargo build --release -p pipeline-cli
docker compose up -d --wait postgres
export BENCH_PG_URL=postgres://platform:platform@localhost:55432/platform_test
benchmarks/run.sh                 # 1M and 10M rows
BENCH_SLING=1 benchmarks/run.sh   # also Sling, when installed
```

Results go to `benchmarks/results/<timestamp>.json`, and the machine to `<timestamp>.machine.json` (`BENCH_REPEAT=3` loads each size three times). When you publish a run, record beside the numbers: the machine (CPU, memory, disk), PostgreSQL version and settings, each tool's version, and the exact command.

## What is measured, and what is not

- Wall time from start to exit, for one load into an empty table, and the row count found in the table afterwards. A run that loads fewer rows than it read is a failure, not a fast result.
- The platform column types are text because a CSV carries no types; Sling creates its own table and chooses its own types. Say so when you compare.
- The platform's own acceptance run (10M rows, release build, in CI on every change) is separate: it checks the platform against its target, not against other tools. See `apps/pipeline-cli/tests/performance.rs`.
