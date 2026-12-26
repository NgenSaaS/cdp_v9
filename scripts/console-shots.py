#!/usr/bin/env python3
"""Screenshots every page of the console, in headless Chrome, into a folder.

    CDP_URL=http://127.0.0.1:18080 CDP_API_TOKEN=... scripts/console-shots.py mockups/console

Run it against a platform filled by scripts/seed_demo.py (and with a few pipelines run), so the pages
have something to show. It only reads; the pictures are the console as built, with sample data.
Needs `pip install playwright` and Chrome (CHROME=/path to override).
"""
import json, os, sys, urllib.request
from playwright.sync_api import sync_playwright

BASE = os.environ.get("CDP_URL", "http://127.0.0.1:8080").rstrip("/")
TOKEN = os.environ["CDP_API_TOKEN"]
OUT = sys.argv[1]
CHROME = os.environ.get("CHROME", "/usr/bin/google-chrome")


def get(path):
    r = urllib.request.Request(BASE + path, headers={"Authorization": "Bearer " + TOKEN})
    try:
        return json.load(urllib.request.urlopen(r))
    except Exception:
        return None


def first(items, key):
    return items[0][key] if isinstance(items, list) and items else None


runs = get("/v1/runs")
run = first(runs, "id")
pipelines = get("/v1/pipelines")
pipeline = first(pipelines, "name")
sources = get("/v1/sources")
source = first(sources, "name")

# The Zorvek 1.0 menu: the client workspace, then the platform administrator's pages.
PAGES = [
    ("overview", "#/overview"), ("connections", "#/connections"), ("connection-detail", source and f"#/connections/{source}"),
    ("add-connection", "#/connections/new"), ("pipelines", "#/pipelines"), ("pipeline-detail", pipeline and f"#/pipelines/{pipeline}"),
    ("pipeline-builder", "#/builder"), ("move-many-tables", "#/migration"), ("runs", "#/runs"), ("run-detail", run and f"#/runs/{run}"),
    ("where-it-runs", "#/runtime"), ("data-quality", "#/quality"), ("approvals-and-requests", "#/governance"),
    ("team-and-api-keys", "#/access"), ("clients", "#/clients"), ("workers-and-agents", "#/fleet"), ("platform-settings", "#/platform"),
]

os.makedirs(OUT, exist_ok=True)
done = []
with sync_playwright() as p:
    browser = p.chromium.launch(executable_path=CHROME, args=["--no-sandbox", "--proxy-bypass-list=*"])
    page = browser.new_context(viewport={"width": 1440, "height": 900}).new_page()
    page.add_init_script(f"try {{ sessionStorage.setItem('cdp-token', {json.dumps(TOKEN)}); }} catch (e) {{}}")
    for i, (name, hash_) in enumerate(PAGES, 1):
        if not hash_:
            print("skipped (nothing to open):", name)
            continue
        page.goto(BASE + "/console" + hash_)
        page.wait_for_selector("#nav a", timeout=15000)
        page.wait_for_timeout(1200)
        file = f"{i:02d}-{name}.png"
        page.screenshot(path=os.path.join(OUT, file), full_page=True)
        done.append((file, name, hash_))
        print("ok", file)
    browser.close()
json.dump(done, open(os.path.join(OUT, "pages.json"), "w"), indent=1)
