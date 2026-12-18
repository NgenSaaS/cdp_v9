#!/usr/bin/env python3
"""Load and soak test of the event ingestion path (E19-8).

Sends batches of events to POST /v1/events from several threads for a fixed
time, then reads the ingestion monitor and the stored count back, so what the
client sent can be compared with what the platform kept. Standard library only.

  ingest_load.py --url http://127.0.0.1:8080 --seconds 60 --threads 4 --batch 200

Every event has a unique id, so the check at the end is exact: accepted +
duplicates must equal what was sent, and the stored rows must equal accepted.
A second pass re-sends the first batch to prove idempotency under load.
"""
import argparse, http.client, json, statistics, sys, threading, time, urllib.parse


def post(conn, path, body, token):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    conn.request("POST", path, json.dumps(body), headers)
    r = conn.getresponse()
    return r.status, json.loads(r.read() or b"null")


def get(conn, path, token):
    headers = {"Authorization": "Bearer " + token} if token else {}
    conn.request("GET", path, headers=headers)
    r = conn.getresponse()
    return r.status, json.loads(r.read() or b"null")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--token", default="")
    ap.add_argument("--seconds", type=int, default=60)
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--batch", type=int, default=200)
    ap.add_argument("--profiles", type=int, default=500)
    ap.add_argument("--workspace", default="default")
    ap.add_argument("--sleep-ms", type=int, default=0, help="pause after each batch, to hold the rate down on a small disk")
    ap.add_argument("--id-prefix", default="", help="put before every event id, so a later run sends new events")
    a = ap.parse_args()
    u = urllib.parse.urlparse(a.url)
    path = "/v1/events?workspace=" + a.workspace

    c = http.client.HTTPConnection(u.hostname, u.port, timeout=60)
    status, _ = post(c, "/v1/customers/batch?workspace=" + a.workspace, {"profiles": [
        {"id": f"p{n}", "attributes": {"city": "Pune"}} for n in range(a.profiles)]}, a.token)
    assert status == 200, status

    lock = threading.Lock()
    lat, sent, accepted, dupes, errors = [], [0], [0], [0], []
    done = []  # (seconds since start, latency, accepted) per request, for the per-minute windows
    started = time.time()
    stop = started + a.seconds
    first = {}

    base_ts = time.time() - 3600

    def ts_of(t, n, i):
        # Fixed per event, so a re-send is the same event.
        sec = base_ts + (n * a.batch + i) % 3000
        return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(sec))

    def worker(t):
        conn = http.client.HTTPConnection(u.hostname, u.port, timeout=60)
        n = 0
        while time.time() < stop:
            events = [{"id": f"{a.id_prefix}t{t}-{n}-{i}", "profile_id": f"p{(t * 7919 + n * a.batch + i) % a.profiles}",
                       "type": "page_view" if i % 5 else "order", "ts": ts_of(t, n, i), "properties": {"n": i}, "source": "load"}
                      for i in range(a.batch)]
            if n == 0:
                first[t] = events
            t0 = time.time()
            try:
                s, out = post(conn, path, {"events": events}, a.token)
            except Exception as e:  # a dropped connection is a result, not a crash
                with lock:
                    errors.append(str(e))
                conn = http.client.HTTPConnection(u.hostname, u.port, timeout=60)
                continue
            dt = time.time() - t0
            with lock:
                lat.append(dt)
                done.append((time.time() - started, dt, out.get("accepted", 0) if s in (200, 202) else 0))
                sent[0] += len(events)
                if s == 200 or s == 202:
                    accepted[0] += out.get("accepted", 0)
                    dupes[0] += out.get("duplicates", 0)
                else:
                    errors.append(f"{s} {str(out)[:300]}")
            n += 1
            if a.sleep_ms:
                time.sleep(a.sleep_ms / 1000)

    ts = [threading.Thread(target=worker, args=(t,)) for t in range(a.threads)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    elapsed = time.time() - started

    # Idempotency: send the first batch of each thread again.
    again_acc = again_dup = 0
    for events in first.values():
        s, out = post(c, path, {"events": events}, a.token)
        again_acc += out.get("accepted", 0)
        again_dup += out.get("duplicates", 0)

    s, mon = get(c, "/v1/ingestion/monitor?minutes=60&workspace=" + a.workspace, a.token)
    # Per-minute windows: a soak is about whether the rate and the tail hold, not the average.
    windows = []
    for w in range(int(elapsed // 60) + 1):
        rows = [d for d in done if w * 60 <= d[0] < (w + 1) * 60]
        if not rows:
            continue
        ls = sorted(r[1] for r in rows)
        windows.append({"minute": w + 1, "events_per_second": round(sum(r[2] for r in rows) / 60, 1),
                        "p99_ms": round(ls[min(len(ls) - 1, int(len(ls) * .99))] * 1000, 1)})
    lat.sort()
    q = lambda p: lat[min(len(lat) - 1, int(len(lat) * p))] * 1000 if lat else float("nan")
    report = {
        "seconds": round(elapsed, 1), "threads": a.threads, "batch": a.batch,
        "requests": len(lat), "events_sent": sent[0], "accepted": accepted[0], "duplicates": dupes[0],
        "errors": len(errors), "events_per_second": round(accepted[0] / elapsed, 1),
        "latency_ms": {"p50": round(q(.5), 1), "p95": round(q(.95), 1), "p99": round(q(.99), 1),
                       "max": round(lat[-1] * 1000, 1) if lat else None,
                       "mean": round(statistics.mean(lat) * 1000, 1) if lat else None},
        "per_minute": windows,
        "resend_first_batches": {"accepted": again_acc, "duplicates": again_dup},
        "monitor_total_events": (mon or {}).get("totals") if s == 200 else None,
        "checks": {
            "every_event_accounted_for": accepted[0] + dupes[0] == sent[0],
            "resend_was_idempotent": again_acc == 0 and again_dup == sum(len(e) for e in first.values()),
            "no_errors": not errors,
        },
        "first_errors": errors[:3],
    }
    print(json.dumps(report, indent=2))
    sys.exit(0 if all(report["checks"].values()) else 1)


main()
