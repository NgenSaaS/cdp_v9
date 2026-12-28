#!/usr/bin/env python3
"""Browser test of the Zorvek 1.0 console, in a real Chrome.

    CDP_CONSOLE_URL=http://127.0.0.1:18080 SMOKE_PG_URL=postgres://... scripts/console-smoke.py

Point it at a server in the open loopback mode (no CDP_API_TOKEN, so the caller is a platform
administrator) on a scratch control schema, started with SMOKE_PG_URL in its environment (the
connections refer to it as secret://env/SMOKE_PG_URL). The script makes two small schemas in that
database (cdp_smoke_src, cdp_smoke_dst), runs one pipeline with a worker (CDP_BIN, default
./target/debug/pipeline-cli, with the same CDP_CONTROL_URL and CDP_CONTROL_SCHEMA), and drives
every screen of the menu. It exits non-zero on the first failed check or any script error.
"""
import json
import os
import subprocess
import tempfile
import sys
import time
import urllib.error
import urllib.request

from playwright.sync_api import sync_playwright

BASE = os.environ.get("CDP_CONSOLE_URL", "http://127.0.0.1:8080").rstrip("/")
CHROME = os.environ.get("CHROME", "/usr/bin/google-chrome")
BIN = os.environ.get("CDP_BIN", "./target/debug/pipeline-cli")
PG = os.environ["SMOKE_PG_URL"]
U = str(int(time.time()))[-6:]


def api(method, path, body=None, token=None):
    data = None if body is None else (body if isinstance(body, str) else json.dumps(body)).encode()
    request = urllib.request.Request(BASE + path, data=data, method=method)
    if token:
        request.add_header("Authorization", "Bearer " + token)
    try:
        with urllib.request.urlopen(request) as response:
            text = response.read().decode()
    except urllib.error.HTTPError as e:
        raise SystemExit(f"{method} {path}: {e.code} {e.read().decode()}")
    return json.loads(text) if text else None


def check(condition, what):
    print(("ok   " if condition else "FAIL ") + what)
    if not condition:
        sys.exit(1)


def seed():
    subprocess.run(["psql", PG, "-v", "ON_ERROR_STOP=1", "-q", "-c", """
        DROP SCHEMA IF EXISTS cdp_smoke_src CASCADE; DROP SCHEMA IF EXISTS cdp_smoke_dst CASCADE;
        CREATE SCHEMA cdp_smoke_src; CREATE SCHEMA cdp_smoke_dst;
        CREATE TABLE cdp_smoke_src.orders (id int PRIMARY KEY, sku text, price numeric, updated_at timestamptz DEFAULT now());
        INSERT INTO cdp_smoke_src.orders SELECT g, 'SKU' || g, CASE WHEN g % 10 = 0 THEN -1 ELSE g END, now() FROM generate_series(1, 50) g;
        CREATE TABLE cdp_smoke_src.products (sku text PRIMARY KEY, name text, stock int);
        INSERT INTO cdp_smoke_src.products SELECT 'SKU' || g, 'Product ' || g, g FROM generate_series(1, 20) g;
        CREATE TABLE cdp_smoke_src.notes (at timestamptz, body text);
        CREATE TABLE cdp_smoke_dst.orders (id int PRIMARY KEY, sku text, price double precision, updated_at timestamptz);
        CREATE TABLE cdp_smoke_dst.products (sku text PRIMARY KEY, product_name text, stock int);
    """], check=True)
    for name, table in (("smoke-src", "cdp_smoke_src.orders"), ("smoke-dst", "cdp_smoke_dst.orders")):
        api("PUT", f"/v1/sources/{name}", {"connector": "postgresql", "config": {"url": "secret://env/SMOKE_PG_URL", "table": table}})
    api("POST", "/v1/pipelines", """apiVersion: platform/v2
kind: Pipeline
metadata: { name: smoke-orders }
spec:
  lifecycle: one_time
  transformations:
    - { type: cast, field: price, to: float }
    - type: quality
      rules:
        - { name: price_positive, check: 'price >= 0', on_fail: quarantine }
  source: { ref: smoke-src, config: { table: cdp_smoke_src.orders } }
  sink: { ref: smoke-dst, config: { table: cdp_smoke_dst.orders, mode: upsert, keys: [id] } }
""")
    api("POST", "/v1/pipelines/smoke-orders/runs", {})
    out = subprocess.run([BIN, "worker", "--once"], capture_output=True, text=True, timeout=300)
    check("succeeded=1" in out.stdout, "a worker ran the seeded pipeline: " + out.stdout.strip()[-120:])
    if not any(a["id"] == "smoke-other" for a in api("GET", "/v1/accounts")):
        api("POST", "/v1/accounts", {"id": "smoke-other", "name": "Other Client"})


def main():
    seed()
    with sync_playwright() as p:
        browser = p.chromium.launch(executable_path=CHROME, args=["--no-sandbox", "--proxy-bypass-list=*"])
        page = browser.new_page(viewport={"width": 1360, "height": 900})
        problems = []
        page.on("pageerror", lambda e: problems.append(str(e)))
        page.on("dialog", lambda d: d.accept("checked at the source"))
        label = lambda text: page.get_by_label(text, exact=True)

        def open_page(route, heading):
            page.goto(f"{BASE}/console#/{route}")
            page.wait_for_selector(f"h1:text-is('{heading}')", timeout=15000)
            page.wait_for_function("() => !document.querySelector('.sk')", timeout=15000)

        # The menu is the storyboard's: the client workspace, and the platform admin's own pages.
        open_page("overview", "Overview")
        menu = page.locator("#nav a").all_inner_texts()
        check(menu == ["Overview", "Connections and secrets", "Pipelines", "Jobs", "Pipeline builder", "Move many tables", "Runs",
                       "Where it runs", "Data quality", "Approvals and requests", "Team and API keys", "Usage", "Appearance"], f"client menu: {menu}")
        check(page.locator("text=Customer 360").count() == 0, "no customer-profile pages in the console")
        for route, heading in [("connections", "Connections"), ("pipelines", "Pipelines"), ("runs", "Runs"), ("runtime", "Where it runs"),
                               ("quality", "Data quality"), ("governance", "Approvals and requests"), ("access", "Team and API keys"),
                               ("builder", "Pipeline builder"), ("migration", "Move many tables"), ("connections/new", "Add connection")]:
            open_page(route, heading)
            check(page.locator(".msg.err").count() == 0, f"{route} opens without an error")
        # Overview counts the run; Runs and the run page say where it ran.
        open_page("overview", "Overview")
        shown = page.evaluate("[...document.querySelectorAll('.brand img')].filter(i => i.offsetParent).map(i => i.naturalWidth)")
        check(len(shown) == 2 and all(w > 0 for w in shown), f"the Zorvek Labs logo shows in the menu: {shown}")
        check(page.locator("text=smoke-orders").count() >= 1, "overview: the run is listed")
        open_page("runs", "Runs")
        check(page.locator("tr:has-text('smoke-orders') >> text=Zorvek cloud").count() == 1, "runs: where it ran is shown")
        rows_head = page.locator("th:text-is('Rows')").first
        check("num" in (rows_head.get_attribute("class") or "") and page.evaluate("getComputedStyle(document.querySelector('th.num')).textAlign") == "right", "runs: the Rows column is right-aligned for comparison")
        page.click("tr:has-text('smoke-orders')")
        page.wait_for_selector("h1:has-text('smoke-orders')")
        check(page.locator(".log").count() == 1 and page.locator("text=price_positive").count() == 1, "run page: log and quality rule")
        # Connections: what each is used as, a test and table discovery with primary keys.
        open_page("connections/smoke-src", "Connections")
        check(page.locator("tr:has-text('smoke-src') >> text=Source").count() == 1, "connections: smoke-src is a source")
        page.click("button:has-text('Test connection')")
        page.wait_for_selector("h3:has-text('Connection test')", timeout=20000)
        check("passed" in page.locator("h3:has-text('Connection test')").inner_text(), "connections: the test passed")
        # The pipeline list shows what each pipeline reads and writes.
        open_page("pipelines", "Pipelines")
        row = page.locator("tr:has-text('smoke-orders')").inner_text()
        check("smoke-src" in row and "smoke-dst" in row and "upsert" in row, f"pipelines: from, to and mode: {row}")
        # The builder: a table from discovery, a renamed column, a quality rule, upsert on the found key.
        open_page("builder", "Pipeline builder")
        label("Table").fill("cdp_smoke_src.products")
        label("Table").press("Tab")
        page.wait_for_timeout(1500)
        page.click("button.st >> nth=2")
        page.fill("input[aria-label='Target name for name']", "product_name")
        page.click("button.st >> nth=3")
        page.click("button:has-text('Add a rule')")
        label("Name").fill("name_present")
        label("Each row must pass").fill("product_name is not null")
        page.click("button.st >> nth=4")
        label("Write mode").select_option("upsert")
        check(label("Key columns").input_value() == "sku", "builder: the key comes from the primary key")
        label("Table").fill("cdp_smoke_dst.products")
        page.click("button.st >> nth=5")
        label("Pipeline name").fill("smoke-products-" + U)
        page.click("#builder-check")
        page.wait_for_selector(".msg", timeout=15000)
        check("valid" in page.locator(".msg").first.inner_text(), "builder: check passes")
        doc = page.locator("#builder-yaml").text_content()
        check("product_name" in doc and "name_present" in doc and "keys: ['sku']" in doc, "builder: the document has the map, the rule and the key")
        page.click("#builder-save")
        page.wait_for_selector(f"h1:text-is('smoke-products-{U}')", timeout=15000)
        check(True, "builder: saved")
        # A job: the orders pipeline, then the products one; run by the worker stage by stage.
        open_page("jobs", "Jobs")
        page.click("a:has-text('New job')")
        page.wait_for_selector("h1:text-is('New job')")
        label("Name").fill("smoke-job-" + U)
        page.select_option("select[aria-label='Add a pipeline to stage 1']", "smoke-orders")
        page.click("button:has-text('Add a stage')")
        page.select_option("select[aria-label='Add a pipeline to stage 2']", "smoke-products-" + U)
        page.click("#job-save")
        page.wait_for_selector(f"h1:text-is('smoke-job-{U}')", timeout=15000)
        with page.expect_download() as got:
            page.click("button:has-text('Download portable')")
        check(got.value.suggested_filename == f"smoke-job-{U}.job.yaml", "job: downloaded as one file")
        check("pipeline-cli run" in page.locator(".msg.info").inner_text() and "secret://env/SMOKE_PG_URL" in page.locator(".msg.info").inner_text(),
              "job: the download says how to run it and which secrets it needs")
        page.click("button:has-text('Run now')")
        page.wait_for_selector("h1:has-text('Job run #')", timeout=15000)
        for _ in range(3):
            subprocess.run([BIN, "worker", "--once"], capture_output=True, text=True, timeout=300)
        page.reload()
        page.wait_for_selector("h1:has-text('Job run #')")
        page.wait_for_function("() => !document.querySelector('.sk')", timeout=15000)
        check(page.locator("h3:has-text('Stage 2')").count() == 1, "job run: two stages shown")
        check("Done" in page.locator(".sub").first.inner_text(), "job run: done: " + page.locator(".sub").first.inner_text())
        check(page.locator("td:has-text('smoke-products-" + U + "') ~ td >> text=Done").count() == 1, "job run: the second stage ran")
        # Move many tables: every base table, upserted where it has a key, created on confirm.
        open_page("migration?from=smoke-src", "Move many tables")
        label("Schema").fill("cdp_smoke_src")
        label("To").select_option("smoke-dst")
        label("Target name prefix").fill("m" + U + "_")
        page.click("button:has-text('Review the plan')")
        page.wait_for_selector("h3:has-text('Review the plan')", timeout=20000)
        check(page.locator("text=Upsert on the key").count() == 2, "migration: two tables with keys are upserted")
        check(page.locator("text=No key: append").count() == 1, "migration: the table without a key is appended")
        page.click("button:has-text('Create 3 pipelines')")
        page.wait_for_selector(".msg.ok", timeout=20000)
        check("3 pipelines created" in page.locator(".msg.ok").inner_text(), "migration: created")
        # Data quality: the rows the pipeline set aside, masked.
        open_page("quality", "Data quality")
        check(page.locator("tr:has-text('price_positive')").count() >= 1, "quality: the failed rows of the pipeline")
        check(page.locator("h3:text-is('Unusual runs')").count() == 1, "quality: the unusual runs card is shown")
        page.click("tr:has-text('price_positive') >> nth=0")
        page.wait_for_selector("h3:has-text('Rows set aside by')")
        check(True, "quality: masked rows shown")
        # Keys and enrolment keys are shown once.
        open_page("access", "Team and API keys")
        label("Name").fill("smoke")
        label("Role").select_option("viewer")
        page.click("button:has-text('Create key')")
        page.wait_for_selector("#shown-once", timeout=10000)
        viewer_key = page.locator("#shown-once").inner_text()
        check(viewer_key.startswith("cdpk_"), "access: a key is shown once")
        open_page("runtime", "Where it runs")
        label("Agent name").fill("smoke-" + U)
        page.click("button:has-text('Create enrolment key')")
        page.wait_for_selector("#shown-once", timeout=10000)
        check(page.locator("#shown-once").inner_text().startswith("cdpe_"), "runtime: an enrolment key is shown once")
        # A machine for sealed files, by the public key `machine init` printed on it.
        made = subprocess.run([BIN, "machine", "init", "--out", os.path.join(tempfile.mkdtemp(), "smoke.key")], capture_output=True, text=True, timeout=60)
        public = [l for l in made.stdout.splitlines() if l.startswith("zvk1:")][0]
        label("Machine name").fill("laptop-" + U)
        label("Public key").fill(public)
        page.click("button:has-text('Add machine')")
        page.wait_for_selector(f"tr:has-text('laptop-{U}')", timeout=10000)
        check(page.locator(f"tr:has-text('laptop-{U}') >> text=Active").count() == 1, "runtime: a machine is added by its public key")
        open_page("jobs/smoke-job-" + U, "smoke-job-" + U)
        page.click("button:has-text('Download sealed')")
        page.wait_for_selector("h3:text-is('Sealed download')", timeout=10000)
        page.click("button:has-text('Seal and download')")
        page.wait_for_selector(".msg.err", timeout=10000)
        check("not set up" in page.locator(".msg.err").inner_text(), "job: without a seal service, sealing says it is not set up")
        # The platform admin's view.
        page.click("#as-admin")
        page.wait_for_selector("h1:text-is('Clients')")
        check(page.locator("#nav a").all_inner_texts() == ["Clients", "Workers and agents", "Platform settings", "Appearance"], "admin menu")
        check(page.locator("tr:has-text('smoke-other')").count() == 1, "clients: listed")
        # Quotas (E37-2): an administrator sets a client's limits on its row; they are kept.
        page.fill("tr:has-text('smoke-other') input[aria-label='Runs waiting for smoke-other']", "7")
        with page.expect_response(lambda r: r.url.endswith("/v1/accounts/smoke-other/limits") and r.request.method == "PUT") as saved:
            page.click("tr:has-text('smoke-other') button:has-text('Set')")
        check(saved.value.status == 200, f"clients: the limits were saved ({saved.value.status})")
        page.reload()
        page.wait_for_selector("h1:text-is('Clients')")
        check(page.locator("tr:has-text('smoke-other') input[aria-label='Runs waiting for smoke-other']").input_value() == "7", "clients: a waiting-runs limit is set and kept")
        # Company sign-in (E37-11): the form opens, and a provider that cannot be reached is refused.
        page.click("tr:has-text('smoke-other') button:has-text('Sign-in')")
        page.wait_for_selector("h3:has-text('Company sign-in for')")
        label("Issuer").fill("http://127.0.0.1:9")
        label("Audience").fill("zorvek")
        page.click("button:has-text('Save')")
        page.wait_for_selector(".msg.err", timeout=15000)
        check(page.locator("h3:has-text('Company sign-in for')").count() == 1, "clients: the sign-in form refuses a provider it cannot reach")
        page.click("button:has-text('Close')")
        open_page("fleet", "Workers and agents")
        check(page.locator("text=Cloud worker").count() >= 1, "fleet: the worker that ran is listed")
        open_page("platform", "Platform settings")
        check(page.locator("h3:text-is('Audit trail')").count() == 1 and page.locator(".msg.err").count() == 0, "platform settings open")
        # Another client sees nothing of this one.
        open_page("clients", "Clients")
        page.click("tr:has-text('smoke-other') button:has-text('Open')")
        page.wait_for_selector("h1:text-is('Overview')")
        open_page("quality", "Data quality")
        check(page.locator("text=price_positive").count() == 0, "quality: another client does not see these rows")
        open_page("pipelines", "Pipelines")
        check(page.locator("text=smoke-orders").count() == 0, "pipelines: another client does not see these pipelines")
        # Usage (E38-4): the page opens with its totals.
        open_page("usage", "Usage")
        check(page.locator(".kl:text-is('Rows written')").count() == 1, "usage: the totals are shown")
        # Appearance (E36-32): a client picks a theme; the whole page takes it and keeps it.
        open_page("appearance", "Appearance")
        page.click("button.theme:has-text('Polar')")
        css = lambda name: page.evaluate(f"getComputedStyle(document.documentElement).getPropertyValue('{name}').trim()")
        check(page.evaluate("document.documentElement.dataset.menu") == "side-light" and css("--brand") == "#1d5bd8", "appearance: choosing Polar previews it at once")
        label("Density").select_option("compact")
        page.click("#look-save")
        page.wait_for_selector(".msg.ok", timeout=10000)
        page.reload()
        page.wait_for_selector("h1:text-is('Appearance')", timeout=15000)
        page.wait_for_function("() => document.documentElement.dataset.density === 'compact'", timeout=10000)
        check(css("--brand") == "#1d5bd8" and page.evaluate("getComputedStyle(document.body).fontFamily").startswith('"Zorvek IBM Plex Sans"'), "appearance: the saved look comes back, font included")
        weights = page.evaluate("[...document.querySelectorAll('body *')].map(e => +getComputedStyle(e).fontWeight)")
        check(max(weights) <= 500, f"appearance: no text heavier than 500 (thin type): {max(weights)}")
        radii = page.evaluate("[...document.querySelectorAll('.c,.b,.in,.p')].map(e => parseFloat(getComputedStyle(e).borderTopLeftRadius))")
        check(max(radii) <= 2, f"appearance: corners are sharp: {max(radii)}")
        page.click("button.theme:has-text('Graphite')")
        page.click("#look-save")
        page.wait_for_selector(".msg.ok", timeout=10000)
        check(not problems, f"no script errors: {problems}")

        # A viewer key: no building, no keys, no admin pages. The server above lets every caller in
        # as an administrator, so this part uses a second server on the same control schema that
        # asks for a key.
        port = 18000 + int(U) % 1000
        guarded = subprocess.Popen([BIN, "serve", "--listen", f"127.0.0.1:{port}"], env=dict(os.environ, CDP_API_TOKEN="smoke-" + U * 3),
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        base2 = f"http://127.0.0.1:{port}"
        for _ in range(100):
            try:
                urllib.request.urlopen(base2 + "/healthz")
                break
            except Exception:
                time.sleep(0.2)
        viewer = browser.new_page(viewport={"width": 1360, "height": 900})
        viewer.on("pageerror", lambda e: problems.append(str(e)))
        viewer.goto(f"{base2}/console#/overview")
        viewer.get_by_label("API key or access token").fill(viewer_key)
        viewer.click("button:has-text('Sign in with a key')")
        viewer.wait_for_selector("h1:text-is('Overview')", timeout=15000)
        menu = viewer.locator("#nav a").all_inner_texts()
        check("Pipeline builder" not in menu and "Move many tables" not in menu, f"viewer: no builder in the menu: {menu}")
        check(viewer.locator("#viewas").is_hidden(), "viewer: no platform admin view")
        viewer.goto(f"{base2}/console#/access")
        viewer.wait_for_selector("h1:text-is('Team and API keys')")
        check(viewer.locator("button:has-text('Create key')").count() == 0, "viewer: cannot make keys")
        viewer.goto(f"{base2}/console#/clients")
        viewer.wait_for_selector("text=This page is for platform administrators.")
        check(True, "viewer: the clients page is refused")
        check(not problems, f"no script errors: {problems}")
        browser.close()
        guarded.kill()
    print("console smoke passed")


if __name__ == "__main__":
    main()
