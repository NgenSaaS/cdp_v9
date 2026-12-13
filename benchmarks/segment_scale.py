#!/usr/bin/env python3
"""Segment evaluation at scale (E25-2): a first full pass, an incremental pass after 1% of the
profiles change, and a forced full pass, for several segments over the same profiles.

Run:  CDP_CONTROL_URL=... CDP_CONTROL_SCHEMA=sg ./target/release/pipeline-cli serve --listen 127.0.0.1:18971 &
      SG_SCHEMA=sg SG_PG_URL=... python3 benchmarks/segment_scale.py
Profiles are written straight (dated a day back, so the incremental pass's one-minute overlap
does not cover them all) to the table so this times evaluation, not collection. The local
role is an ordinary one, so row-level security applies.
"""
import json, os, subprocess, time, urllib.request
B = os.environ.get('SG_BASE', 'http://127.0.0.1:18971')
SCHEMA, URL = os.environ['SG_SCHEMA'], os.environ['SG_PG_URL']
N, SEGMENTS = int(os.environ.get('SG_PROFILES', 1_000_000)), int(os.environ.get('SG_SEGMENTS', 10))
def api(method, path, body=None):
    req = urllib.request.Request(B + path, data=None if body is None else json.dumps(body).encode(), method=method)
    t = time.perf_counter(); d = json.loads(urllib.request.urlopen(req, timeout=3000).read() or b'null')
    return (time.perf_counter() - t) * 1000, d
def psql(sql):
    subprocess.run(['psql', URL, '-v', 'ON_ERROR_STOP=1', '-q', '-c', "SELECT set_config('cdp.workspace','default',false);\n" + sql], check=True, stdout=subprocess.DEVNULL)
t0 = time.perf_counter()
psql(f"""INSERT INTO {SCHEMA}.customer_profiles (workspace, profile_id, attributes, created_at, updated_at)
SELECT 'default', 'p'||g, jsonb_build_object('city', (ARRAY['Pune','Oslo','Leeds','Lima','Kyiv'])[1 + g % 5],
  'country', (ARRAY['IN','NO','GB','PE','UA'])[1 + g % 5], 'lifetime_value', g % 1000), now() - interval '1 day', now() - interval '1 day' FROM generate_series(1, {N}) g;
ANALYZE {SCHEMA}.customer_profiles;""")
print(f'{N:,} profiles loaded in {time.perf_counter() - t0:.0f} s', flush=True)
names = []
for i in range(SEGMENTS):
    name = f'bench-{i}'; names.append(name)
    f = {'and': [{'field': 'city', 'op': 'eq', 'value': ['Pune', 'Oslo', 'Leeds', 'Lima', 'Kyiv'][i % 5]},
                 {'field': 'lifetime_value', 'op': 'gte', 'value': 100 * (i % 9)}]}
    api('PUT', f'/v1/segments/{name}', {'definition': {'filter': f}}); api('POST', f'/v1/segments/{name}/publish', {})
def run(label, query=''):
    total = 0.0; modes = set(); members = 0; entered = exited = 0
    for name in names:
        ms, d = api('POST', f'/v1/segments/{name}/evaluate{query}', {})
        total += ms; modes.add(d['mode']); members += d['members']; entered += d['entered']; exited += d['exited']
    print(f'{label:46s} {total / len(names):9.0f} ms per segment  ({total / 1000:6.1f} s for {len(names)}; mode {"/".join(sorted(modes))}; {members:,} members; +{entered:,} -{exited:,})', flush=True)
run('first evaluation (full)')
changed = N // 100
psql(f"""UPDATE {SCHEMA}.customer_profiles SET attributes = jsonb_set(attributes, '{{lifetime_value}}', to_jsonb((g.v + 500) % 1000)), updated_at = now(), version = version + 1
FROM (SELECT profile_id, (attributes->>'lifetime_value')::int AS v FROM {SCHEMA}.customer_profiles WHERE workspace = 'default' AND profile_id IN (SELECT 'p'||g FROM generate_series(1, {changed}) g)) g
WHERE customer_profiles.workspace = 'default' AND customer_profiles.profile_id = g.profile_id;""")
print(f'{changed:,} profiles changed (1%)', flush=True)
run('after 1% changed, incremental')
run('same data again, incremental')
run('forced full pass', '?full=true')
