# Ingestion load and soak report (E19-8)

Measured 12 December 2026 with `benchmarks/ingest_load.py` against `POST /v1/events`.
The raw result is `benchmarks/results/ingest-soak-2026-12-12.json`.

## What was run

| | |
|---|---|
| Build | **debug** build of `pipeline-cli` (not a release build) |
| Machine | 2 vCPU, 8 GB; the load generator, the API and PostgreSQL all shared it |
| Clients | 4 threads, 200 events per request, keep-alive connections |
| Events | unique ids, fixed timestamps, 500 profiles, page_view and order types |
| Duration | a 30 s warm-up pass, then a **240 s** soak into the same workspace |

## Results of the 240 s soak

| Measure | Value |
|---|---|
| Requests | 41,914 |
| Events sent and accepted | 8,382,800 (0 errors, 0 duplicates, 0 rate-limited) |
| Throughput | **34,925 events/s** |
| Request latency (200 events) | p50 21.7 ms, p95 30.9 ms, p99 39.3 ms, max 639 ms |
| Re-send of 4 first batches | 0 accepted, 800 duplicates (idempotent under load) |
| API process peak memory | 87 MB (VmHWM) |
| Rows stored for the workspace | **9,278,800**, equal to everything accepted in both passes |
| Table and indexes on disk | about 2.5 GB for those rows |

The 30 s warm-up pass reached 29,373 events/s with p99 37.7 ms and one 3.4 s
request (a partition being created); the 240 s soak's worst request was 639 ms.

## What this does and does not show

* It shows the ingestion path is exact under concurrent load: every event is
  either accepted or counted as a duplicate, and the stored count equals the
  accepted count.
* The numbers come from a debug build on a shared 2-core machine. A release
  build on dedicated hardware should be faster; this report does not claim
  how much.
* Four minutes is not a soak in the sense of hours or days. Memory stayed
  flat at 87 MB over the run, but slow leaks, partition rotation over weeks,
  vacuum behaviour and failover are **not** covered.
* One node, one PostgreSQL, no Kafka or NATS source (E19-4 is not built), no
  mixed read load while ingesting, and no profile-store writes.
* The 10 million profile targets (E16-3, E23-7) are not measured here.

## Release build, 13 December 2026

The same script against a **release** build (`cargo build --release -p pipeline-cli`), same
machine (2 shared vCPUs, 8 GB, PostgreSQL local), 4 threads, 200 events per request. The raw
result is `benchmarks/results/ingest-soak-release-2026-12-13.json`.

| Measure | Debug (12 Dec) | Release (13 Dec) |
|---|---|---|
| Duration | 240 s | 240 s (after a 30 s warm-up of 52,419 events/s) |
| Events accepted | 8,382,800 | **12,170,000** (0 errors, 0 duplicates, 0 rate-limited) |
| Throughput | 34,925 events/s | **50,706 events/s** |
| p50 / p95 / p99 | 21.7 / 30.9 / 39.3 ms | **15.0 / 21.1 / 24.4 ms** |
| Worst request | 639 ms | 251.8 ms |
| Re-send of 4 first batches | 800 duplicates | 800 duplicates |
| API peak memory (VmHWM, sampled each minute) | 87 MB | **36 MB** |

Every event was accounted for, the re-send was recognised as duplicates and the monitor
totals matched the client's count. The run was held to four minutes because the disk had 6 GB
free and 12 million events take about 3.3 GB: this is still **minutes, not a soak of hours**,
and the other limits above (one node, no failover, no mixed read load, no streaming source,
no weeks of partition rotation) still stand.

## Repeat it

```
CDP_API_TOKEN=t0ken pipeline-cli serve --listen 127.0.0.1:8080 &
python3 benchmarks/ingest_load.py --url http://127.0.0.1:8080 --token t0ken --seconds 240 --threads 4 --batch 200
```

The script exits non-zero if any event is unaccounted for, a re-send is not
recognised as a duplicate, or a request fails.

## A 25-minute soak on a release build (14 December 2026)

Run to answer the main limit above (four minutes, debug build). Same machine (2 vCPU, 8 GB; load
generator, API and PostgreSQL share it), same client (4 threads, 200 events per request), but a
**release** build, **1,500 s** in one go into a fresh schema, with the per-minute rate and tail
recorded (`benchmarks/ingest_load.py` now prints `per_minute`). Raw result:
`benchmarks/results/ingest-soak-25min-2026-12-14.json`. Nothing else was compiled or run on the
machine during the measurement.

| Measure | Value |
|---|---|
| Requests | 342,586 |
| Events sent and accepted | 68,517,200 (0 errors, 0 duplicates, 0 rate-limited, 0 invalid batches) |
| Throughput over the 25 minutes | **45,678 events/s** |
| Request latency (200 events) | p50 16.5 ms, p95 23.9 ms, p99 29.1 ms, max 510.7 ms |
| Re-send of 4 first batches | 0 accepted, 800 duplicates (idempotent) |
| Rows stored for the workspace | 68,517,200, equal to everything accepted |
| API process memory (RSS, every 30 s) | 24 MB at start, 40 MB at the highest, 30 MB at the end: it settled in the first minutes and stayed flat |

Does the rate hold? Mostly. Per-minute throughput ran between 38,940 and 52,783 events/s. The
first five minutes averaged 46,800 events/s with a p99 of 27 ms; the last five (with 60 million
rows already in the table) averaged 42,300 events/s with a p99 of 34 ms, about 10% slower and a
slightly longer tail. The worst minute was the 22nd (38,940 events/s, p99 46.5 ms). The report
does not know why (a partition being created or the database's checkpoint and vacuum work are the
likely candidates; it was not investigated). No request failed and no event was lost or
duplicated.

Still not shown: hours or days; a longer run would tell whether the 10% drift continues; read
load alongside the writes; a streaming source; failover or a restart in the middle; dedicated
hardware or a network between the client and the API.
