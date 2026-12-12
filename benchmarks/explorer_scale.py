#!/usr/bin/env python3
"""Explorer timings against a large profile table (E16-3, E23-7).

Load 10M synthetic profiles first (see docs/EXPLORER_SCALE_REPORT.md for the SQL), start
`pipeline-cli serve --listen 127.0.0.1:18940` on that schema, build the indexes with
POST /v1/customers/indexes for city, country, lifecycle_stage and lifetime_value, then run this.
"""
import json, time, urllib.request, statistics, sys
B='http://127.0.0.1:18940'
def call(path, body=None):
    req=urllib.request.Request(B+path, data=None if body is None else json.dumps(body).encode(), method='GET' if body is None else 'POST')
    t=time.perf_counter()
    try:
        r=urllib.request.urlopen(req, timeout=120); d=json.loads(r.read())
    except urllib.error.HTTPError as e:
        d=json.loads(e.read())
    return (time.perf_counter()-t)*1000, d
def p(xs,q): xs=sorted(xs); return xs[min(len(xs)-1,int(len(xs)*q))]
def run(name, fn, n):
    ts=[fn(i)[0] for i in range(n)]
    print(f"{name:55s} n={n:3d} p50={p(ts,.5):8.1f} p95={p(ts,.95):8.1f} max={max(ts):8.1f} ms", flush=True)
run('point read', lambda i: call(f'/v1/customers/p{1+(i*99991)%10000000}'), 200)
f=lambda c,o,v:{'field':c,'op':o,'value':v}
S=lambda flt,**k: (lambda i: call('/v1/customers/search',{'filter':flt,'limit':50,**k}))
run('country=NO limit 50 (12.5% match)', S(f('country','eq','NO')), 20)
run('city=city7 limit 50 (0.2% match)', S(f('city','eq','city7')), 20)
run('lifecycle=active AND country=IN limit 50', S({'and':[f('lifecycle_stage','eq','active'),f('country','eq','IN')]}), 20)
run('ltv>4990 limit 50 (rare)', S(f('lifetime_value','gt',4990)), 10)
run('city=zzz limit 50 (matches nothing)', S(f('city','eq','zzz')), 5)
run('no filter, sort ltv desc, limit 50', S(None, sort={'field':'lifetime_value','direction':'desc'}) if False else (lambda i: call('/v1/customers/search',{'limit':50,'sort':{'field':'lifetime_value','direction':'desc'}})), 5)
run('country=NO count=true', S(f('country','eq','NO'), count=True), 5)
run('city=city7 count=true', S(f('city','eq','city7'), count=True), 5)
