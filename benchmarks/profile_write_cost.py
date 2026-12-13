#!/usr/bin/env python3
"""Profile write cost against the number of indexed attributes (E23-7).

Needs a running `pipeline-cli serve --listen 127.0.0.1:18941` (no CDP_API_TOKEN) on a schema that
already holds the profiles to write against (docs/EXPLORER_SCALE_REPORT.md has the load SQL).
Writes through PUT /v1/customers/{id}: updates of existing profiles, then inserts of new ones.
Run it once per indexing level; the script indexes the next attributes itself when asked.
"""
import json, sys, time, urllib.request, statistics
B = 'http://127.0.0.1:18941'
LEVELS = [[], ['city', 'country'], ['city', 'country', 'lifecycle_stage', 'lifetime_value']]

def call(method, path, body=None):
    req = urllib.request.Request(B + path, data=None if body is None else json.dumps(body).encode(), method=method)
    t = time.perf_counter()
    urllib.request.urlopen(req, timeout=120).read()
    return (time.perf_counter() - t) * 1000

def pct(xs, q):
    xs = sorted(xs); return xs[min(len(xs) - 1, int(len(xs) * q))]

def attrs(i):
    return {'city': f'city{i % 500}', 'country': ['NO', 'IN', 'GB', 'DE'][i % 4],
            'lifecycle_stage': ['new', 'active', 'lapsed'][i % 3], 'lifetime_value': i % 5000}

def measure(label, ids, n):
    ts = [call('PUT', f'/v1/customers/{pid}', {'attributes': attrs(i + 7)}) for i, pid in enumerate(ids[:n])]
    print(f'{label:46s} n={n} p50={pct(ts, .5):6.1f} p95={pct(ts, .95):6.1f} mean={statistics.mean(ts):6.1f} ms  ~{1000 / statistics.mean(ts):5.0f} writes/s', flush=True)

n = int(sys.argv[1]) if len(sys.argv) > 1 else 1000
base = int(sys.argv[2]) if len(sys.argv) > 2 else 1
done = []
for level in LEVELS:
    for a in level:
        if a not in done:
            call('POST', '/v1/customers/indexes', {'attribute': a}); done.append(a)
    tag = f'{len(level)} indexed'
    measure(f'update existing, {tag}', [f'p{base + k * 37}' for k in range(n)], n)
    measure(f'insert new, {tag}', [f'w{len(level)}_{time.time_ns()}_{k}' for k in range(n)], n)
