#!/usr/bin/env python3
"""Explorer timings on a second, skewed dataset (E23-7): 3M profiles with a long-tailed city
(50,000 values, a few huge), one country holding 95%, a loyalty tier that is missing for 40%, a
log-spread lifetime_value. Load it as in docs/EXPLORER_SCALE_REPORT.md (second dataset section),
start `pipeline-cli serve --listen 127.0.0.1:18940`, then run: `explorer_skew.py before`, index
the four attributes with POST /v1/customers/indexes, then `explorer_skew.py after`."""
import json, sys, time, urllib.request
B = 'http://127.0.0.1:18940'
def call(path, body=None):
    req = urllib.request.Request(B + path, data=None if body is None else json.dumps(body).encode(),
                                 method='GET' if body is None else 'POST')
    t = time.perf_counter()
    try:
        d = json.loads(urllib.request.urlopen(req, timeout=300).read())
    except urllib.error.HTTPError as e:
        d = json.loads(e.read())
    return (time.perf_counter() - t) * 1000, d
def p(xs, q):
    xs = sorted(xs); return xs[min(len(xs) - 1, int(len(xs) * q))]
def run(name, body, n):
    ts = []; last = None
    for _ in range(n):
        t, last = call('/v1/customers/search?workspace=acme', body); ts.append(t)
    extra = ''
    if 'total' in last:
        extra = f" total={last['total']} exact={last.get('total_exact')}"
    print(f"{name:52s} n={n:2d} p50={p(ts,.5):8.1f} p95={p(ts,.95):8.1f}{extra}", flush=True)
f = lambda c, o, v: {'field': c, 'op': o, 'value': v}
L = {'limit': 50}
run('country=US limit 50 (95% match)', {**L, 'filter': f('country', 'eq', 'US')}, 10)
run('country=DE limit 50 (2% match)', {**L, 'filter': f('country', 'eq', 'DE')}, 10)
run('city=city0 limit 50 (head of the tail)', {**L, 'filter': f('city', 'eq', 'city0')}, 10)
run('city=city49000 limit 50 (rare)', {**L, 'filter': f('city', 'eq', 'city49000')}, 10)
run('tier=gold AND country=IN limit 50', {**L, 'filter': {'and': [f('loyalty_tier', 'eq', 'gold'), f('country', 'eq', 'IN')]}}, 10)
run('tier is missing limit 50 (40%)', {**L, 'filter': {'field': 'loyalty_tier', 'op': 'is_null', 'value': True}}, 10)
run('ltv>2900 limit 50 (rare)', {**L, 'filter': f('lifetime_value', 'gt', 2900)}, 10)
run('city=zzz limit 50 (nothing)', {**L, 'filter': f('city', 'eq', 'zzz')}, 3)
run('sort ltv desc limit 50', {**L, 'sort': {'field': 'lifetime_value', 'direction': 'desc'}}, 5)
run('sort tier (40% missing) limit 50', {**L, 'sort': {'field': 'loyalty_tier', 'direction': 'asc'}}, 5)
run('country=US count=estimate', {**L, 'filter': f('country', 'eq', 'US'), 'count': 'estimate'}, 5)
run('country=US count=true', {**L, 'filter': f('country', 'eq', 'US'), 'count': True}, 3)
run('city=city0 count=estimate', {**L, 'filter': f('city', 'eq', 'city0'), 'count': 'estimate'}, 5)
run('city=city0 count=true', {**L, 'filter': f('city', 'eq', 'city0'), 'count': True}, 3)
run('tier=silver count=estimate', {**L, 'filter': f('loyalty_tier', 'eq', 'silver'), 'count': 'estimate'}, 5)
run('tier=silver count=true', {**L, 'filter': f('loyalty_tier', 'eq', 'silver'), 'count': True}, 3)
