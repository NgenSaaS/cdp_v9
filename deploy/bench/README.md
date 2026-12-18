# Benchmark runs (E19-8, E21-10, E23-7)

Three self-contained scripts. Each starts only what it needs, measures, tears down, and writes its
results under `bench-out/<time>-<scenario>/`. Nothing here runs in CI and nothing publishes a port
outside the machine. The plan and the reasons are in `docs/plan/STAGE_TEST_PLAN.md`.

| Script | Machine (GitHub Codespaces) | Disk | Time |
|---|---|---|---|
| `run_e23_7.sh` Explorer at 10M, write cost with 1, 4 and 16 writers, events timeline | 8-core, 32 GB | 30 GB | about 2 h |
| `run_e19_8.sh` ingestion soak, API restarted at the half | 8-core, 32 GB | 40 GB | 4.5 h |
| `run_e21_10.sh` scored matching on 10M profiles | 16-core, 64 GB | 60 GB | 2 to 4 h |

Each script reads the machine first and stops if it has fewer cores than the scenario needs or less
free disk than the scenario plus 10 GB. Choose the 8-core machine with the 64 GB disk. Run one at a time.

## Full size on a rented machine (AWS, OVH, any Ubuntu 24.04 host)

For the planned 10M sizes (a 16 vCPU / 64 GB machine is enough; an AWS m6a.8xlarge with a 300 GB gp3 disk
was chosen). On the fresh machine: run `deploy/bench/ec2_bootstrap.sh` (installs tools, clones the repo),
log out and in once, then `cd ~/cdp_v9 && deploy/bench/run_all.sh`. It runs E23-7, E19-8 and E21-10 in
order inside tmux (about 12 to 14 hours in all), then zips `bench-out` to `~/bench-results.zip`. Copy it
back with `scp`, then stop and delete the instance and its disk. Use On-Demand, not Spot: a reclaimed
instance loses a 4.5 h soak.

## Automated: one command from your computer

`deploy/bench/codespace.sh e23-7` (or `e19-8`, `e21-10`, `all`) creates the Codespace, installs `psql`,
brings the code up to date, starts the run so it survives a dropped connection, waits (each check is an
ssh connection, which keeps the Codespace awake), copies `bench-out/` back to `./bench-results/`, and
deletes the Codespace. It gives up and deletes after a hard time limit so quota is not burnt.

One-time: install the GitHub CLI, then `gh auth login` and `gh auth refresh -h github.com -s codespace`.
It runs in your own fork (`<you>/cdp_v9`, created if missing): Codespaces on an organisation's repository
are billed to the organisation, which has no free quota, while a fork bills your personal free quota.
It was written without access to a Codespace and has not been run; if a step fails, the message says
which, and the manual steps below still work.

## Run one by hand

In a Codespace on this repository (open it with a Rust toolchain, Docker, `psql` and Python 3):

```
deploy/bench/run_e23_7.sh
```

The first run builds a release `pipeline-cli` (10 to 20 minutes). When it ends, send the whole
`bench-out/<time>-<scenario>/` folder back (it is small: logs and numbers).

## Staying awake and staying within quota

- In Codespaces settings set the idle timeout to the maximum. A background process alone does not count
  as activity: keep the terminal or the browser tab open, or use `gh codespace ssh`. The script prints a
  line every four minutes as a best effort.
- Stop the codespace when the run ends; a running codespace uses quota. Delete it after the last run.
- A 4.5 h soak on an 8-core machine is 36 core-hours of the 120 a month the free plan gives.

## What a run does not prove

Single node, release build, a shared cloud VM (numbers are for that machine only), no failover, no real
network latency. The report states the machine and these limits next to the numbers.

## Rehearsal

`BENCH_REHEARSAL=1` skips the size check so a script can be tried on a small machine with small numbers
(`BENCH_HOURS=0.0167`, `BENCH_PROFILES=50000`, `TL_EVENTS=20000`). Those numbers mean nothing and are
never reported. `BENCH_PG_URL` and `BENCH_APP_URL` point the scripts at a database that already exists;
without them a labelled PostgreSQL 17 container is started and removed again (`docker compose down -v`,
then a check that no container or volume labelled `cdp.bench` is left).
