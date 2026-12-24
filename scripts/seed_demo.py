#!/usr/bin/env python3
"""Fills a platform with made-up demo data so every console page has something to show.

    CDP_URL=http://localhost:8080 CDP_API_TOKEN=... scripts/seed_demo.py [--customers 300] [--workspace default]

Everything is invented: names, e-mail addresses (example.test) and phone numbers are generated
from a fixed seed, so a second run writes the same people again rather than more of them.
It uses only the public API, with the same token as the console, and never deletes anything.
Sources are registered with `secret://` references and are not connected to any real system, so
their connection tests will fail; they are there to be looked at. Needs only the standard library.
"""
import argparse
import json
import os
import random
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

BASE = os.environ.get("CDP_URL", "http://localhost:8080").rstrip("/")
TOKEN = os.environ.get("CDP_API_TOKEN", "")
FIRST = ["Asha", "Ravi", "Maria", "Liam", "Noor", "Chen", "Olga", "Sven", "Priya", "Omar", "Ines", "Tomas", "Aiko", "Zoe", "Karan", "Elena"]
LAST = ["Nair", "Patel", "Gonzalez", "Smith", "Haddad", "Wang", "Petrova", "Berg", "Iyer", "Khan", "Silva", "Novak", "Sato", "Brown", "Mehta", "Rossi"]
PLACES = [("Pune", "MH", "IN"), ("Mumbai", "MH", "IN"), ("Chennai", "TN", "IN"), ("Oslo", "03", "NO"),
          ("Berlin", "BE", "DE"), ("Austin", "TX", "US"), ("Leeds", "ENG", "GB"), ("Lyon", "ARA", "FR")]
STAGES = ["lead", "new", "active", "at_risk", "lapsed"]
TIERS = ["none", "silver", "gold", "platinum"]
CHANNELS = ["organic", "paid_search", "social", "referral", "email", "store"]


def call(method, path, body=None, soft=False):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(BASE + path, data=data, method=method)
    request.add_header("Content-Type", "application/json")
    if TOKEN:
        request.add_header("Authorization", "Bearer " + TOKEN)
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            text = response.read().decode()
    except urllib.error.HTTPError as e:
        text = e.read().decode()
        if soft:
            return {"error": f"{e.code} {text[:200]}"}
        raise SystemExit(f"{method} {path}: {e.code} {text[:400]}")
    except urllib.error.URLError as e:
        raise SystemExit(f"cannot reach {BASE}: {e.reason}")
    return json.loads(text) if text else None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--customers", type=int, default=300)
    ap.add_argument("--workspace", default="default")
    args = ap.parse_args()
    ws, n = args.workspace, max(20, min(args.customers, 5000))
    # Check the platform answers and the token works before writing anything, with the plain reason.
    try:
        urllib.request.urlopen(urllib.request.Request(BASE + "/healthz"), timeout=15).read()
    except (urllib.error.URLError, OSError) as e:
        raise SystemExit(f"cannot reach {BASE}/healthz: {getattr(e, 'reason', e)}. Is the platform up, and is CDP_URL right?")
    me = call("GET", "/v1/me", soft=True)
    if "error" in me:
        raise SystemExit(f"the platform refused the token: {me['error']}. Set CDP_API_TOKEN to the admin token from your .env.")
    skipped = []
    rnd = random.Random(20261223)
    now = datetime.now(timezone.utc)
    q = f"?workspace={ws}"

    # Customers
    profiles = []
    for i in range(n):
        first, last = rnd.choice(FIRST), rnd.choice(LAST)
        city, region, country = rnd.choice(PLACES)
        stage = rnd.choices(STAGES, [10, 15, 45, 18, 12])[0]
        profiles.append({"id": f"demo{i:05d}", "attributes": {
            "email": f"{first.lower()}.{last.lower()}.{i}@example.test",
            "phone": f"+1555{rnd.randrange(10**7):07d}",
            "first_name": first, "last_name": last,
            "birth_date": f"{rnd.randrange(1950, 2005)}-{rnd.randrange(1, 13):02d}-{rnd.randrange(1, 29):02d}",
            "postal_code": f"{rnd.randrange(10**5):05d}",
            "city": city, "region": region, "country": country,
            "language": "de" if country == "DE" else "fr" if country == "FR" else "en",
            "lifecycle_stage": stage, "loyalty_tier": rnd.choices(TIERS, [50, 25, 18, 7])[0],
            "acquisition_channel": rnd.choice(CHANNELS),
            "lifetime_value": round(rnd.random() ** 2 * 5000, 2),
            "email_verified": rnd.random() < 0.8}})
    for k in range(0, n, 500):
        out = call("POST", f"/v1/customers/batch{q}", {"profiles": profiles[k:k + 500]}, soft=True)
        if "error" in (out or {}):
            raise SystemExit(f"customers: {out['error']}. This platform cannot load profiles here, so there is nothing to show.")
    print(f"customers: {n}")

    # Events: visits, product views, orders and logins over the last 60 days
    events = []
    for i, p in enumerate(profiles):
        for j in range(rnd.choice([0, 1, 2, 3, 5, 8])):
            kind = rnd.choices(["visit", "product_view", "order", "login", "support_ticket"], [30, 30, 15, 20, 5])[0]
            props = {"device_id": f"dev-{i:05d}"}
            if kind == "order":
                props.update({"total": round(rnd.uniform(8, 400), 2), "items": rnd.randrange(1, 6)})
            events.append({"id": f"demo-ev-{i:05d}-{j}", "profile_id": p["id"], "type": kind,
                           "ts": (now - timedelta(days=rnd.random() * 60)).isoformat(),
                           "source": rnd.choice(["web", "app", "store"]), "properties": props})
    for k in range(0, len(events), 500):
        out = call("POST", f"/v1/events{q}", {"events": events[k:k + 500]}, soft=True)
        if "error" in (out or {}):
            skipped.append("events: " + out["error"])
            break
    print(f"events: {len(events)}")

    # Consent: most people grant e-mail, fewer SMS, a few withdraw. A platform older than the
    # channel feature (E30-6, after v0.1.0) refuses "marketing:email", so probe with one row and
    # fall back to plain purpose names there.
    probe = call("POST", f"/v1/consent/import{q}", {"source": "demo-seed", "records": [
        {"customer_id": profiles[0]["id"], "purpose": "marketing:email", "status": "granted"}]}, soft=True)
    channels = "error" not in probe and not probe.get("errors")
    email, sms = ("marketing:email", "marketing:sms") if channels else ("marketing_email", "marketing_sms")
    if not channels:
        print("this platform predates consent channels: using marketing_email and marketing_sms")
    rows = []
    for p in profiles:
        r = rnd.random()
        if r < 0.7:
            rows.append({"customer_id": p["id"], "purpose": email, "status": "granted"})
        elif r < 0.8:
            rows.append({"customer_id": p["id"], "purpose": email, "status": "withdrawn"})
        if rnd.random() < 0.35:
            rows.append({"customer_id": p["id"], "purpose": sms, "status": "granted"})
        if rnd.random() < 0.9:
            rows.append({"customer_id": p["id"], "purpose": "service", "status": "granted"})
    for k in range(0, len(rows), 1000):
        out = call("POST", f"/v1/consent/import{q}", {"source": "demo-seed", "records": rows[k:k + 1000]}, soft=True)
        if "error" in (out or {}):
            skipped.append("consent: " + out["error"])
            break
    print(f"consent rows: {len(rows)}")

    # Segments (published and evaluated) and audiences
    segments = {
        "high_value": {"filter": {"field": "lifetime_value", "op": "gte", "value": 2000}},
        "gold_and_up": {"filter": {"or": [{"field": "loyalty_tier", "op": "eq", "value": "gold"},
                                          {"field": "loyalty_tier", "op": "eq", "value": "platinum"}]}},
        "at_risk": {"filter": {"field": "lifecycle_stage", "op": "eq", "value": "at_risk"}},
        "indian_customers": {"filter": {"field": "country", "op": "eq", "value": "IN"}},
        "recent_buyers": {"filter": {"event": {"type": "order", "within_days": 30}}},
        "email_reachable": {"filter": {"consent": {"purpose": email, "status": "granted"}}},
    }
    for name, definition in segments.items():
        saved = call("PUT", f"/v1/segments/{name}{q}", {"definition": definition}, soft=True)
        if "error" in (saved or {}):
            print(f"segment {name}: skipped: {saved['error']}")
            skipped.append(f"segment {name}")
            continue
        call("POST", f"/v1/segments/{name}/publish{q}", {}, soft=True)
        result = call("POST", f"/v1/segments/{name}/evaluate{q}", {}, soft=True)
        print(f"segment {name}: {result['error'] if 'error' in (result or {}) else 'evaluated'}")
    for name, segment, purpose in [("winback_email", "at_risk", email),
                                   ("vip_email", "gold_and_up", email),
                                   ("buyers_service", "recent_buyers", "service")]:
        out = call("PUT", f"/v1/audiences/{name}{q}", {"segment": segment, "purpose": purpose,
                   "description": "Demo audience", "destination": {"kind": "pull"}}, soft=True)
        print(f"audience {name}: {'ok' if 'error' not in out else out['error']}")
        if "error" in out:
            skipped.append(f"audience {name}")

    # Sources: registered with secret references; none is connected to a real system
    sources = [
        ("crm", "postgresql", {"url": "secret://env/DEMO_CRM_URL", "table": "public.customers"}),
        ("orders_mysql", "mysql", {"url": "secret://env/DEMO_ORDERS_URL", "table": "shop.orders"}),
        ("erp_sqlserver", "sqlserver", {"url": "secret://env/DEMO_ERP_URL", "table": "dbo.accounts"}),
        ("partner_files", "sftp", {"url": "secret://env/DEMO_SFTP_URL", "path": "/drop/customers_*.csv"}),
    ]
    for name, connector, config in sources:
        out = call("PUT", f"/v1/sources/{name}", {"connector": connector, "config": config,
                   "description": "Demo source (not connected)", "owner": "data-team"}, soft=True)
        print(f"source {name} ({connector}): {'ok' if 'error' not in out else out['error']}")
        if "error" in out:
            skipped.append(f"source {name}")
        call("PUT", f"/v1/sources/{name}/mapping", {"id_column": "id", "mapping": {
            "email": "email", "first_name": "first_name", "last_name": "last_name", "city": "city"}}, soft=True)
    print("done" if not skipped else "done, but this platform refused: " + "; ".join(skipped)
          + ". A 404 or 405 there means the platform is older than this script: use the script from the same release.")


if __name__ == "__main__":
    sys.exit(main())
