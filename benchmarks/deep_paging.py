#!/usr/bin/env python3
"""Cursor paging depth (E23-7): time a page after N pages of 500, by walking the cursor.

Run against `pipeline-cli serve --listen 127.0.0.1:18951` on a schema with millions of profiles
and city, country and lifetime_value indexed (see docs/EXPLORER_SCALE_REPORT.md).
"""
import json, sys, time, urllib.request
B = 'http://127.0.0.1:18951'
def search(body):
    req = urllib.request.Request(B + '/v1/customers/search', data=json.dumps(body).encode(), method='POST')
    t = time.perf_counter(); d = json.loads(urllib.request.urlopen(req, timeout=300).read())
    return (time.perf_counter() - t) * 1000, d
def walk(label, body, depths):
    cursor, pages, marks = None, 0, set(depths)
    while True:
        ms, d = search(dict(body, limit=500, **({'cursor': cursor} if cursor else {})))
        pages += 1
        if pages in marks:
            print(f'{label:44s} page {pages:5d} (row ~{pages * 500:>8,d}) {ms:8.1f} ms', flush=True)
        cursor = d['next']
        if not cursor or pages >= max(depths): break
f = lambda c, v: {'field': c, 'op': 'eq', 'value': v}
walk('no filter, by id', {}, [1, 100, 1000, 2000])
walk('no filter, by lifetime_value desc (indexed)', {'sort': {'field': 'lifetime_value', 'direction': 'desc'}}, [1, 100, 1000, 2000])
walk('country=NO, by id', {'filter': f('country', 'NO')}, [1, 100, 500, 800])
walk('country=NO, by lifetime_value (indexed)', {'filter': f('country', 'NO'), 'sort': {'field': 'lifetime_value', 'direction': 'asc'}}, [1, 100, 500, 800])
