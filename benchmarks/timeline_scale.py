#!/usr/bin/env python3
"""One customer with a million events (E24-2): time the timeline's pages through the API.

Run:  CDP_CONTROL_URL=... CDP_CONTROL_SCHEMA=tl ./target/release/pipeline-cli serve --listen 127.0.0.1:18961 &
      TL_SCHEMA=tl TL_PG_URL=... python3 benchmarks/timeline_scale.py
Events are written straight to the table (30 day partitions made by one API append each), so this
times reads, not the collection path. The local PostgreSQL role has row-level security applied.
"""
import json, os, subprocess, time, urllib.parse, urllib.request, datetime
B = os.environ.get('TL_BASE', 'http://127.0.0.1:18961')
SCHEMA, URL = os.environ['TL_SCHEMA'], os.environ['TL_PG_URL']
N, DAYS = int(os.environ.get('TL_EVENTS', 1_000_000)), 30
def api(method, path, body=None):
    req = urllib.request.Request(B + path, data=None if body is None else json.dumps(body).encode(), method=method)
    t = time.perf_counter(); d = json.loads(urllib.request.urlopen(req, timeout=300).read() or b'null')
    return (time.perf_counter() - t) * 1000, d
def psql(sql):
    subprocess.run(['psql', URL, '-v', 'ON_ERROR_STOP=1', '-q', '-c', sql], check=True)
today = datetime.datetime.now(datetime.timezone.utc).replace(hour=12, minute=0, second=0, microsecond=0)
if os.environ.get('TL_SKIP_LOAD'): DAYS_TO_MAKE = 0
else: DAYS_TO_MAKE = DAYS
for d in range(DAYS_TO_MAKE):
    ts = (today - datetime.timedelta(days=d)).isoformat()
    api('POST', '/v1/events?workspace=default', {'events': [{'id': f'seed{d}', 'profile_id': 'bench', 'type': 'visit', 'ts': ts, 'properties': {}}]})
if not os.environ.get('TL_SKIP_LOAD'): psql(f"""SELECT set_config('cdp.workspace','default',false);
INSERT INTO {SCHEMA}.customer_events (workspace, event_id, ts, profile_id, kind, properties, source)
SELECT 'default', 'b'||g, date_trunc('day', '{today.isoformat()}'::timestamptz) - (g % {DAYS}) * interval '1 day' + (g % 43000) * interval '1 second', 'bench',
       (ARRAY['visit','order','login','view'])[1 + g % 4], '{{}}', (ARRAY['shop','app','crm'])[1 + g % 3]
FROM generate_series(1, {N}) g; ANALYZE {SCHEMA}.customer_events;""")
def walk(label, extra, depths):
    before, pages = '', 0
    while pages < max(depths):
        ms, d = api('GET', f'/v1/customers/bench/events?workspace=default&limit=100{extra}{before}')
        pages += 1
        if pages in depths:
            print(f'{label:34s} page {pages:5d} (event ~{pages * 100:>8,d}) {ms:8.1f} ms', flush=True)
        if not d['next_before']: break
        before = f"&before={urllib.parse.quote(d['next_before'])}&before_id={urllib.parse.quote(d['next_before_id'])}"
print(f'{N:,} events for one customer over {DAYS} days')
walk('all events', '', [1, 10, 100, 1000, 3000])
walk('type=order', '&type=order', [1, 10, 100, 500])
walk('source=app', '&source=app', [1, 10, 100, 500])
walk('type=order and source=app', '&type=order&source=app', [1, 10, 100, 500])
