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

## Repeat it

```
CDP_API_TOKEN=t0ken pipeline-cli serve --listen 127.0.0.1:8080 &
python3 benchmarks/ingest_load.py --url http://127.0.0.1:8080 --token t0ken --seconds 240 --threads 4 --batch 200
```

The script exits non-zero if any event is unaccounted for, a re-send is not
recognised as a duplicate, or a request fails.
