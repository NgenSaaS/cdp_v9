# Plan: production-standard tests (E19-8, E21-10, E23-7)

Status, 19 Dec: **testing pending**. The Codespace route is dropped and the VPS is too small. The three
runs wait for a dedicated test server of 32 to 64 cores (founder is arranging it). The scripts are in
`deploy/bench/` (`run_all.sh` runs the three in order; `terraform/` can create an AWS machine with a
hard cost cap). The first Codespace attempts found and fixed script faults, but no result at full size
was produced. Nothing below starts without the founder's go-ahead for that run.

_Original plan follows (the VPS parts are superseded)._

## What changed since the groups were drawn up

1. **Group 1 does not need the VPS.** The servers I said were missing here (MySQL, SQL Server, SFTP,
   an S3 store) already run in CI: `docker compose --profile it` starts them and the "Integration
   services" job tests the connectors against them. E18-3 and E19-1 are code the platform does not
   have yet (discovery and a plan generator for those sources). I can build and test them in CI. No
   VPS container is needed for that.
2. **E16-8 may not need it either.** E23-7 already measured an Explorer with 10,000,000 profiles on the
   development machine (2.3 GB table, 37 GB disk free now). The note saying 10M "does not fit this
   machine" was wrong. What E16-8 lacks is the search figures (id prefix, text prefix, substring) at
   10M. I can run those here, with a release build.

So the VPS is for the runs that are too long or too big for this machine: E19-8, E21-10 and the
concurrent-writer and release-build parts of E23-7.

## Item by item

| Item | Where it runs | Needs from you |
|---|---|---|
| E18-3 discovery for MySQL, SQL Server, SFTP | CI (existing `it` services) | nothing |
| E19-1 plan generator for MySQL, SQL Server, SFTP, object store | CI (existing `it` services) | nothing |
| E16-8 Explorer p95 at 10M | this machine, release build | nothing |
| E20-3 independent labelled data | no container | schema files (below) |
| E19-8 hours-long soak, restart, slowdown | VPS | approval per run |
| E21-10 10M identities | VPS | approval per run, VPS size |
| E23-7 release build, concurrent writers, behaviour filters | VPS | approval per run |

**E20-3.** An attempt to fetch public sample schemas (Chinook, Northwind) was blocked by a safety check in
this session and I will not retry it. Two ways forward: you attach a few real or public schema files
(DDL or a column list with the attribute each column should map to), or I write more labelled sets
myself, which stays "my own data" and does not close the item. Say which.

## How a VPS run is approved

A run is a manual GitHub Actions workflow, `stage-bench`, not a shell on your server. Two gates:

1. **The scenario is reviewed once, in the repository.** Each scenario is a file under `deploy/bench/`
   that lists exactly what it starts: the images (pinned), CPU and memory limits, the data size, the
   duration, the ports (none published), and the clean-up. You approve the plan by merging it.
2. **Each run is approved by you at run time.** The workflow uses a GitHub environment, `qa-bench`, with
   you as required reviewer. The run does not start until you press Approve in GitHub. You can say no.

What a run does on the VPS, and nothing else:

- Reads the VPS size and free disk first and stops if the scenario does not fit (it needs its own
  disk plus 10 GB spare).
- Uses its own compose project, `cdp-bench-<scenario>-<run id>`, its own network and its own volumes, all
  labelled `cdp.bench=true`. It never stops, restarts or reads the `cdp.ngensaas.shop` stack.
- Caps itself below the VPS size so the QA stack keeps one core and 2 GB.
- Publishes no ports; the load generator runs in the same project.
- Has a hard time limit and always tears down (`down -v`, plus a check that no `cdp.bench` container or
  volume is left).
- Sends the results back as a workflow artifact. I turn them into the report and a pull request. The VPS
  never pushes anything.

The secrets are the ones the deploy workflow already uses (`VPS_HOST`, `VPS_USER`, `VPS_SSH_KEY`,
`VPS_KNOWN_HOSTS`). I add no new secret and the key is not shared with any other repository.

## The runs

| Run | What it starts | Load | Time | Disk | Reads as done when |
|---|---|---|---|---|---|
| E19-8 soak | release `cdp` api, PostgreSQL 17, load generator | `benchmarks/ingest_load.py`, 4 threads, 200-event batches, 4 hours; api restarted once at 2 h; a reader polling profiles and the monitor the whole time; PostgreSQL statistics and table size sampled every minute | about 4.5 h | 40 GB | stored rows equal accepted rows, no errors, p99 steady, restart recovers with no loss or duplicate, and the slowdown seen in the 25-minute soak is explained (table or index growth, vacuum, or something in the api) or shown not to recur |
| E21-10 identities | release `cdp`, PostgreSQL 17 | 10,000,000 profiles loaded in the shape `match_scale.rs` uses, one full scan, one incremental scan, memory of the scanning process | 2 to 4 h | 60 GB | full-scan time, incremental time and peak memory are measured at 10M |
| E23-7 release | release `cdp`, PostgreSQL 17 | the Explorer scale benchmarks at 10M on a release build; `profile_write_cost.py` with 1, 4 and 16 concurrent writers; the behaviour filters | 1 to 2 h | 30 GB | p95 per query type, write cost per writer count, behaviour filters timed |

The disk and time figures are estimates from the 10M table (2.3 GB plus indexes) and the 25-minute soak;
the first run of each corrects them.

### What the stage VPS (2 vCPU, 8 GB RAM, 100 GB NVMe) means for these runs

You gave the size on 18 Dec. Reading it against the scenarios:

- **Cores: a run gets 1 core, not 2.** The QA stack keeps one core and 2 GB, so a run is capped at
  1 core and 6 GB. Every figure is therefore a one-core figure, and the report says so. The 25-minute
  soak I measured here used two shared vCPUs, so throughput will read lower and is not comparable to
  it. Concurrent-writer results (E23-7 at 1, 4 and 16 writers) will show where one core saturates,
  which is a useful number but not a statement about a larger server.
- **Memory: 6 GB is enough for all three**, with PostgreSQL's shared buffers set to about 1.5 GB. The
  10M-profile scan (E21-10) will run mostly from disk, so its times are cold-cache times.
- **Disk: this is the tight one.** 100 GB less the operating system and the QA stack's own data, less
  the 10 GB spare, leaves roughly 55 to 65 GB, and I do not know the QA stack's share. E23-7 (30 GB) and
  E19-8 (40 GB) fit. E21-10 (60 GB estimate) may not. The workflow reads the free disk first and stops
  rather than fill the volume. If it does not fit I will say so and run E21-10 at the largest size that
  does (for example 5M), labelled as that size, not extrapolated. Running `df -h` on the VPS and
  telling me the free figure would settle this before any run.
- **Runs go one at a time**, in the order below, so no two scenarios share the disk or the core.
- **Time:** about 4.5 h for the soak on one core is unchanged, since it is a fixed duration; the load
  generator's thread count (4) is the part that will saturate one core, so I will report the achieved
  rate, not assume the target rate.

## Order

1. Build E18-3 and E19-1 in CI, one PR each, merged on green.
2. Run E16-8 at 10M here; write up and update the plan status.
3. After you approve this plan: add `stage-bench` and the three scenario files in one PR (no container is
   started by merging it).
4. You create the `qa-bench` environment with yourself as reviewer. I start E23-7 first (shortest), then
   E19-8, then E21-10, one at a time, each waiting for your Approve.
5. After each run: report, plan status updated, containers confirmed gone.

## What I will not do

- Start anything on the VPS that is not in a scenario file you have merged and a run you have approved.
- Touch the QA stack, its volumes or its Caddy.
- Mark an item done on a smaller run than the story asks for. A run that did not fit is reported as
  what it was.
- Put a credential in a workflow input, a scenario file or a log.

## Update, 18 Dec: run in a Codespace

On the founder's suggestion the three runs use GitHub Codespaces on the personal free plan (120
core-hours a month) instead of the stage VPS, so the QA stack is never at risk and the runs get 8 or
16 cores, not 1. The `stage-bench` workflow is not needed: the runs are `deploy/bench/run_e23_7.sh`,
`run_e19_8.sh` and `run_e21_10.sh`, started by hand (README in that folder). Machine sizes (8-core
32 GB with a 64 GB disk, 16-core 64 GB with 128 GB) are from the founder's list of Codespaces
configurations. Estimated use: about 52 core-hours for E23-7 and E19-8, E21-10 at 5M about 24, E21-10 at
10M on 16 cores 32 to 64; the full 10M fits in a month's quota on its own. The VPS section above no
longer applies to these runs.
