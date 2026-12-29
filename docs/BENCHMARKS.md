# Benchmark: CSV to PostgreSQL (E15-3)

`benchmarks/run.sh` loads a generated CSV of 1M and 10M rows (four columns, fixed seed) into PostgreSQL and records the time and the row count that arrived. It always measures this platform. It measures Sling only when `sling` is on `PATH` and `BENCH_SLING=1`.

## Results

From the `benchmarks` workflow, GitHub Actions run 52430877348 (commit 553194e, 29 Dec 2026): a
release build, three loads of each size per tool into an empty table; the median is shown, the
range in brackets. The run's printed table and machine record are in
`benchmarks/results/ci-52430877348.txt`.

| Rows | This platform | Sling 1.6.10 |
|---|---|---|
| 1,000,000 | 0.84 s, 1.19M rows/s (0.83 to 0.85 s) | 3.58 s, 0.28M rows/s (3.23 to 3.66 s) |
| 10,000,000 | 7.37 s, 1.36M rows/s (7.02 to 8.92 s) | 32.81 s, 0.30M rows/s (30.81 to 34.55 s) |

Every load arrived in full (the row count in the table equals the rows in the file).

**Machine:** GitHub-hosted `ubuntu-24.04` runner, Intel Xeon 6975P-C, 4 CPUs, 16 GB memory;
PostgreSQL 17.12 (the compose `postgres:17-alpine` image) on the same machine with its defaults
(`shared_buffers` 128MB, `synchronous_commit` on, `fsync` on, `wal_level` logical).

**Read with care:**

- One run, on a shared virtual machine. An earlier run on the same day gave numbers within a few
  percent, but the CPU of a hosted runner can change between runs.
- The tools do not do identical work. This platform appends into a table made beforehand with four
  `text` columns. Sling creates its own table and chooses its own column types, with its default
  settings. Neither was tuned.
- Wall time includes each program's start-up; at 1M rows that is a visible share.
- faucet-stream has not been measured: its command line is not wired into `run.sh`.

The faucet-stream command line is deliberately not guessed: `run.sh` prints a notice where it belongs, and the vendor's documented invocation has to be added there.

## How the numbers are made (E39-10)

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
