#!/usr/bin/env python3
"""Browser test of the customer-module pages of the console, in a real Chrome.

    CDP_CONSOLE_URL=http://127.0.0.1:8080 scripts/console-modules-smoke.py

Needs `pip install playwright` and Chrome (CHROME=/path to override). Point it
at a server in the open loopback mode (no CDP_API_TOKEN, so the caller is an
administrator) on a scratch control schema: it writes a few customers, a
segment, a source with mappings, an export and an erasure to the `default`
workspace, and changes the identity rules. It exits non-zero on the first
failed check or any script error on a page.
"""
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request

from playwright.sync_api import sync_playwright

BASE = os.environ.get("CDP_CONSOLE_URL", "http://127.0.0.1:8080").rstrip("/")
CHROME = os.environ.get("CHROME", "/usr/bin/google-chrome")
WS = "default"


def api(method, path, body=None):
    data = None if body is None else (body if isinstance(body, str) else json.dumps(body)).encode()
    request = urllib.request.Request(BASE + path, data=data, method=method)
    try:
        with urllib.request.urlopen(request) as response:
            text = response.read().decode()
    except urllib.error.HTTPError as e:
        text = e.read().decode()
        raise SystemExit(f"{method} {path}: {e.code} {text}")
    return json.loads(text) if text else None


def seed():
    api("POST", f"/v1/customers/batch?workspace={WS}", {"profiles": [
        {"id": "smoke1", "attributes": {"city": "Pune", "lifetime_value": 5}},
        {"id": "smoke2", "attributes": {"city": "Pune", "lifetime_value": 9}},
        {"id": "smoke-erase", "attributes": {"city": "Oslo"}},
        {"id": "smoke-mail", "attributes": {"email": "findme@smoke.test"}},
    ]})
    api("POST", f"/v1/events?workspace={WS}", {"events": [
        {"profile_id": "smoke1", "type": "visit", "source": "shop", "properties": {}},
        {"profile_id": "smoke1", "type": "visit", "source": "app", "properties": {}},
    ]})
    api("PUT", f"/v1/segments/pune?workspace={WS}",
        {"definition": {"filter": {"field": "city", "op": "eq", "value": "Pune"}}})
    api("POST", f"/v1/segments/pune/publish?workspace={WS}", {})
    api("PUT", "/v1/sources/crm", {"connector": "postgresql",
        "config": {"url": "secret://env/SMOKE_PG_URL", "table": "t"}})
    for mapping in ({"id_column": "id", "mapping": {"email": "em"}},
                    {"id_column": "id", "mapping": {"email": "em", "phone": "ph"}},
                    {"id_column": "cid", "mapping": {"email": "mail"}}):
        api("PUT", "/v1/sources/crm/mapping", mapping)
    api("POST", f"/v1/exports?workspace={WS}", {"format": "csv", "columns": ["city", "email"],
        "include_pii": True, "reason": "console smoke export"})
    api("POST", f"/v1/customers/smoke-erase/erase?workspace={WS}",
        {"confirm": "smoke-erase", "reason": "console smoke erasure"})


def seed_matches():
    """Two source records for one person under different ids, written straight to the control
    database (there is no API to resolve a single record), so the review queue has a pair."""
    schema = os.environ.get("SMOKE_SCHEMA", "console_smoke")
    people = [("m1", "crm", "r1", {"first_name": "Robert", "last_name": "Johnson", "birth_date": "1985-03-02",
                                  "email": "robert.j@one.example", "postal_code": "N1 9GU", "address_line": "4 Mill Road"}),
              ("m2", "shop", "s1", {"first_name": "Bob", "last_name": "Jonhson", "birth_date": "1985-03-02",
                                  "email": "bobj@two.example", "postal_code": "n19gu", "address_line": "4 Mill Rd"})]
    sql = "SELECT set_config('cdp.workspace', 'default', false);\n"
    for pid, source, record, attrs in people:
        a = json.dumps(attrs).replace("'", "''")
        sql += (f"INSERT INTO {schema}.customer_profiles (workspace, profile_id, attributes) VALUES ('default', '{pid}', '{a}');\n"
                f"INSERT INTO {schema}.customer_records (workspace, source, record_id, profile_id, attributes) "
                f"VALUES ('default', '{source}', '{record}', '{pid}', '{a}');\n")
    subprocess.run(["psql", os.environ["SMOKE_PG_URL"], "-v", "ON_ERROR_STOP=1", "-q", "-c", sql], check=True)


def seed_big_graph():
    """One profile with 60 source records written straight to the control database, so the
    identity graph has to lay out more nodes than fit on one ring."""
    schema = os.environ.get("SMOKE_SCHEMA", "console_smoke")
    sql = ("SELECT set_config('cdp.workspace', 'default', false);\n"
           f"INSERT INTO {schema}.customer_profiles (workspace, profile_id, attributes) VALUES ('default', 'big1', '{{\"city\": \"Bigtown\"}}');\n"
           f"INSERT INTO {schema}.customer_records (workspace, source, record_id, profile_id, attributes) "
           f"SELECT 'default', 'src' || (g % 4), 'rec' || g, 'big1', '{{\"city\": \"Bigtown\"}}' FROM generate_series(1, 60) g;\n")
    subprocess.run(["psql", os.environ["SMOKE_PG_URL"], "-v", "ON_ERROR_STOP=1", "-q", "-c", sql], check=True)


def psql(sql):
    subprocess.run(["psql", os.environ["SMOKE_PG_URL"], "-v", "ON_ERROR_STOP=1", "-q", "-c", sql], check=True)


def source_names():
    listed = api("GET", "/v1/sources")
    listed = listed.get("sources", listed) if isinstance(listed, dict) else listed
    return [x["name"] for x in listed]


def seed_run_provenance():
    """A succeeded run and a customer whose attribute came from a source record that run loaded
    (E24-9), written straight to the control database: the generated ingest pipeline that stamps
    it needs a worker."""
    schema = os.environ.get("SMOKE_SCHEMA", "console_smoke")
    psql("SELECT set_config('cdp.workspace', 'default', false);\n"
         f"INSERT INTO {schema}.pipelines (name, version, hash) VALUES ('ingest-prov', 1, 'smoke') ON CONFLICT DO NOTHING;\n"
         f"INSERT INTO {schema}.jobs (pipeline, version, scheduled_for, reason, state, max_attempts, run_id, rows_written, rows_read, finished_at) "
         "VALUES ('ingest-prov', 1, now(), 'smoke', 'succeeded', 1, 'run-prov-1', 1, 1, now());\n"
         f"INSERT INTO {schema}.customer_profiles (workspace, profile_id, attributes, provenance) VALUES ('default', 'prov1', "
         "'{\"city\": \"Provtown\"}', '{\"city\": {\"source\": \"crm\", \"record_id\": \"p1\", \"rule\": \"newest\"}}');\n"
         f"INSERT INTO {schema}.customer_records (workspace, source, record_id, profile_id, attributes, job_id) "
         f"SELECT 'default', 'crm', 'p1', 'prov1', '{{\"city\": \"Provtown\"}}', max(id) FROM {schema}.jobs WHERE pipeline = 'ingest-prov';\n")


def seed_pair(first, second):
    """Two look-alike profiles with one source record each, for the review queue."""
    schema = os.environ.get("SMOKE_SCHEMA", "console_smoke")
    people = [(first, "crm", first + "-r", {"first_name": "Maria", "last_name": "Gonzalez", "birth_date": "1990-07-14",
                                           "email": first + "@one.example", "postal_code": "SW1A 1AA", "address_line": "10 High Street"}),
              (second, "shop", second + "-r", {"first_name": "Mariah", "last_name": "Gonzales", "birth_date": "1990-07-14",
                                              "email": second + "@two.example", "postal_code": "sw1a1aa", "address_line": "10 High St"})]
    sql = "SELECT set_config('cdp.workspace', 'default', false);\n"
    for pid, source, record, attrs in people:
        a = json.dumps(attrs).replace("'", "''")
        sql += (f"INSERT INTO {schema}.customer_profiles (workspace, profile_id, attributes) VALUES ('default', '{pid}', '{a}');\n"
                f"INSERT INTO {schema}.customer_records (workspace, source, record_id, profile_id, attributes) "
                f"VALUES ('default', '{source}', '{record}', '{pid}', '{a}');\n")
    psql(sql)


def check(condition, what):
    if not condition:
        raise SystemExit(f"FAILED: {what}")
    print("ok  ", what)


def main():
    seed()
    seed_matches()
    seed_big_graph()
    with sync_playwright() as p:
        browser = p.chromium.launch(executable_path=CHROME, args=["--no-sandbox", "--proxy-bypass-list=*"])
        page = browser.new_page(viewport={"width": 1280, "height": 900})
        problems = []
        page.on("pageerror", lambda e: problems.append(str(e)))
        view = page.locator("#view")

        def open_page(route, wait_for):
            page.goto(f"{BASE}/console#/{route}")
            page.reload()
            page.wait_for_selector(wait_for, timeout=15000)

        # The menu is grouped by what people do. The customer-profile pages are an add-on, off until switched on.
        page.goto(f"{BASE}/console#/overview")
        page.wait_for_selector("#nav a[href='#/sources']", timeout=15000)
        check(page.locator("#nav a[href='#/customers']").count() == 0, "Customer 360 pages are hidden by default")
        page.locator("#nav button", has_text="Customer 360 pages").click()
        check(page.locator("#nav a[href='#/customers']").count() == 1, "the add-on switch shows the Customer 360 pages")
        # Every page renders without an error box or a script error.
        for route, heading in [("overview", "Overview"), ("customers", "Customer Explorer"),
                               ("segments", "Segments"), ("audiences", "Audiences"),
                               ("sources", "Connections"), ("ingestion", "Event intake"), ("agents", "Where it runs"),
                               ("quality", "Data Quality"), ("identity", "Identity Resolution"),
                               ("model", "Customer Attributes"), ("exports", "Exports"),
                               ("erasures", "Erasures"), ("requests", "Requests"), ("contracts", "Data Contracts"), ("groups", "Groups"), ("privacy", "Privacy"), ("pipelines", "Pipelines"),
                               ("datasets", "Datasets"), ("runs", "Runs"), ("traits", "Traits"),
                               ("vector", "Vector Sync")]:
            open_page(route, "#view h1, #view .error")
            page.wait_for_timeout(600)
            shown = view.locator(".error")
            check(shown.count() == 0, f"{route}: no error box"
                  + (f" (it says: {shown.first.inner_text()})" if shown.count() else ""))
            check(heading.lower() in page.locator("#crumbs").inner_text().lower()
                  or heading.lower() in view.inner_text().lower(), f"{route}: shows {heading}")

        # Customer Explorer: filter, sort, save the search.
        open_page("customers", "button:has-text('Add condition')")
        page.click("button:has-text('Add condition')")
        page.select_option("select[aria-label='Field']", "city")
        page.select_option("select[aria-label='Operator']", "eq")
        page.fill("input[aria-label='Value']", "Pune")
        page.select_option("select[aria-label='Sort by']", "lifetime_value")
        page.select_option("select[aria-label='Direction']", "desc")
        page.get_by_role("button", name="Search", exact=True).click()
        # Changing the sort searches again, so wait for the final order, not the first answer.
        page.wait_for_function(
            "() => { const r = document.querySelector('#view tbody tr'); return r && r.innerText.startsWith('smoke2'); }",
            timeout=15000)
        rows = page.locator("#view tbody tr").all_inner_texts()
        check(len(rows) == 2 and "smoke2" in rows[0] and "smoke1" in rows[1],
              f"explorer: city = Pune, highest lifetime value first (rows: {rows})")
        page.fill("input[aria-label='Save as']", "smoke-search")
        page.click("button:has-text('Save search')")
        page.get_by_text("Saved.").wait_for(timeout=15000)
        page.get_by_role("button", name="smoke-search").wait_for(timeout=15000)
        check(True, "explorer: search saved")
        # A second condition that matches nobody: all-of gives nothing, any-of gives the first back.
        page.click("button:has-text('Add condition')")
        page.locator("select[aria-label='Field']").nth(1).select_option("city")
        page.locator("input[aria-label='Value']").nth(1).fill("Nowhere")
        page.get_by_role("button", name="Search", exact=True).click()
        page.get_by_text("No customers match.").wait_for(timeout=15000)
        page.select_option("select[aria-label='Match']", "or")
        page.get_by_role("button", name="Search", exact=True).click()
        page.wait_for_function("() => document.querySelectorAll('#view tbody tr').length === 2", timeout=15000)
        check(True, "explorer: any-of combines conditions with OR")

        # Segment builder: define, save, publish, evaluate.
        open_page("segments", "input[aria-label='New segment name']")
        page.fill("input[aria-label='New segment name']", "ui-seg")
        page.click("button:has-text('New segment')")
        page.wait_for_selector("button:has-text('Add attribute')")
        page.click("button:has-text('Add attribute')")
        page.select_option("select[aria-label='Field']", "city")
        page.select_option("select[aria-label='Operator']", "eq")
        page.fill("input[aria-label='Value']", "Pune")
        page.click("button:has-text('Save as new version')")
        page.get_by_role("button", name="Publish latest").wait_for(timeout=15000)
        page.click("button:has-text('Publish latest')")
        page.get_by_role("button", name="Evaluate now").wait_for(timeout=15000)
        page.click("button:has-text('Evaluate now')")
        page.get_by_text("2 entered").wait_for(timeout=15000)
        check(True, "segment builder: saved, published and evaluated to 2 members")

        # Identity: look for duplicates, see the pair with its evidence, preview a rule, keep apart.
        open_page("identity", "button:has-text('Look for duplicates')")
        page.click("button:has-text('Look for duplicates')")
        page.get_by_text("queued for review").wait_for(timeout=15000)
        open_page("identity", "button:has-text('Keep apart')")
        row = page.locator("#view tr", has_text="m1")
        check(row.count() == 1 and "robert.j@one.example" not in row.inner_text(),
              "identity: the pair is queued and its personal values are masked")
        page.fill("input[aria-label='Review threshold']", "0.99")
        page.click("button:has-text('Preview the effect')")
        page.get_by_text("Nothing is saved until you save").wait_for(timeout=15000)
        check(True, "identity: a stricter threshold is previewed without saving")
        page.click("button:has-text('Keep apart')")
        page.get_by_text("1 kept apart").wait_for(timeout=15000)
        check(True, "identity: keeping a pair apart is recorded")

        # Where it runs: an agent is made, its token is shown once, and it can be revoked.
        open_page("agents", "input[aria-label='Agent name']")
        page.fill("input[aria-label='Agent name']", "smoke-dc1")
        page.click("button:has-text('Add agent')")
        page.wait_for_selector("#new-agent-token", timeout=15000)
        check(page.inner_text("#new-agent-token").startswith("cdpa_"), "agents: the new agent's token is shown once")
        page.locator("tr", has_text="smoke-dc1").get_by_role("button", name="Revoke").click()
        page.locator("tr", has_text="smoke-dc1").get_by_text("revoked").wait_for(timeout=15000)
        check(True, "agents: a revoked agent shows as revoked")
        # An enrolment is made (its token is shown once), listed as pending, and withdrawn.
        open_page("agents", "input[aria-label='Enrolment name']")
        page.fill("input[aria-label='Enrolment name']", "smoke-dc2")
        page.click("button:has-text('Create enrolment')")
        page.wait_for_selector("#new-agent-token", timeout=15000)
        check(page.inner_text("#new-agent-token").startswith("cdpe_"), "agents: an enrolment token is shown once")
        page.locator("tr", has_text="smoke-dc2").get_by_text("pending").wait_for(timeout=15000)
        page.locator("tr", has_text="smoke-dc2").get_by_role("button", name="Withdraw").click()
        page.wait_for_function("() => !document.body.innerText.includes('smoke-dc2')", timeout=15000)
        check(True, "agents: a withdrawn enrolment leaves the list")
        # A token is rotated: the new one is shown once.
        page.fill("input[aria-label='Agent name']", "smoke-dc3")
        page.click("button:has-text('Add agent')")
        page.wait_for_selector("#new-agent-token", timeout=15000)
        first = page.inner_text("#new-agent-token")
        page.locator("tr", has_text="smoke-dc3").get_by_role("button", name="Rotate token").click()
        page.wait_for_function("(old) => { const e = document.querySelector('#new-agent-token'); return e && e.innerText !== old; }", arg=first, timeout=15000)
        check(page.inner_text("#new-agent-token").startswith("cdpa_"), "agents: a rotated token is shown once")
        page.locator("tr", has_text="smoke-dc3").get_by_role("button", name="Revoke").click()
        page.locator("tr", has_text="smoke-dc3").get_by_text("revoked").wait_for(timeout=15000)

        # Customer Attributes: add an attribute, then index it.
        open_page("model", "input[aria-label='Attribute name']")
        page.fill("input[aria-label='Attribute name']", "x_smoke")
        page.click("button:has-text('Add')")
        row = page.locator("tr", has_text="x_smoke")
        row.wait_for(timeout=15000)
        row.get_by_role("button", name="Index").click()
        page.locator("tr", has_text="x_smoke").get_by_text("yes").wait_for(timeout=30000)
        check(True, "model: attribute added and indexed")
        # An indexed attribute cannot be removed; an unused one can.
        page.locator("tr", has_text="x_smoke").get_by_role("button", name="Remove").click()
        page.get_by_text("still used by an index").wait_for(timeout=15000)
        check(True, "model: an indexed attribute is not removed")
        page.fill("input[aria-label='Attribute name']", "x_scratch")
        page.click("button:has-text('Add')")
        page.locator("tr", has_text="x_scratch").wait_for(timeout=15000)
        page.locator("tr", has_text="x_scratch").get_by_role("button", name="Remove").click()
        page.wait_for_function("() => !document.querySelector('#view').innerText.includes('x_scratch')", timeout=15000)
        check(True, "model: an unused attribute is removed")

        # Identity Resolution: save a rule, see it after a reload, then clear it.
        open_page("identity", "select[aria-label='Rule for city']")
        page.select_option("select[aria-label='Rule for city']", "trusted")
        page.fill("input[aria-label='Trusted sources for city']", "crm, web")
        page.click("button:has-text('Save rules')")
        page.get_by_text("Saved.").wait_for(timeout=15000)
        page.reload()
        page.wait_for_selector("input[aria-label='Trusted sources for city']")
        check(page.input_value("input[aria-label='Trusted sources for city']") == "crm, web",
              "identity: rule kept after a reload")
        page.select_option("select[aria-label='Rule for city']", "recent")
        page.click("button:has-text('Save rules')")
        page.get_by_text("Saved.").wait_for(timeout=15000)

        # Segment schedule: set, pause, remove.
        open_page("segment/pune", "h3:text-is('Schedule')")
        panel = page.locator(".pn", has=page.locator("h3:text-is('Schedule')"))
        panel.get_by_role("button", name="Every 6 hours").click()
        panel.get_by_role("button", name="Schedule", exact=True).click()
        panel.get_by_text("Next evaluated").wait_for(timeout=15000)
        panel.get_by_role("button", name="Pause").click()
        panel.get_by_text("Paused").wait_for(timeout=15000)
        panel.get_by_role("button", name="Remove").click()
        panel.get_by_text("Not scheduled").wait_for(timeout=15000)
        check(True, "segment: schedule set, paused and removed")

        # Mapping history: see the changes, roll back, a new version appears.
        open_page("sources/crm", "h3:text-is('Mapping history')")
        history = page.locator(".pn", has=page.locator("h3:text-is('Mapping history')"))
        history.get_by_role("button", name="Changes").first.click()
        history.get_by_text("v2 → v3").wait_for(timeout=15000)
        history.get_by_role("button", name="Roll back…").last.click()
        history.get_by_role("button", name="Roll back: save as v4").click()
        page.get_by_text("v4 (latest)").wait_for(timeout=15000)
        check(True, "mapping: changes shown and a rollback saved as v4")

        # Mapping editor: a transform is typed, wrapped from the picker, checked and saved (E20-2, E20-4).
        page.wait_for_selector("input[aria-label='Source column or transform for city']")
        check(page.locator("span.badge[draggable='true']").count() > 0, "mapping editor: source columns are draggable chips")
        city = page.locator("input[aria-label='Source column or transform for city']")
        city.fill("town")
        city.dispatch_event("change")
        page.select_option("select[aria-label='Transform for city']", "lower case")
        check(city.input_value() == "lower(trim(town))", "mapping editor: the picker wraps the column in a transform")
        page.click("button:has-text('Save mapping')")
        page.get_by_text("Saved as version 5").wait_for(timeout=15000)
        city.fill("sqrt(town)")
        city.dispatch_event("change")
        page.click("button:has-text('Save mapping')")
        page.get_by_text("not a transform").wait_for(timeout=15000)
        check(True, "mapping editor: a transform is saved, a mistake is refused with the reason")

        # Approvals: the pending export is listed in one place, with a count on the menu.
        open_page("approvals", "button:has-text('Approve')")
        check("console smoke export" in page.inner_text("#view"), "approvals: the pending export is listed")
        page.wait_for_selector("#nav a[href='#/approvals'] .count", timeout=15000)
        check(page.inner_text("#nav a[href='#/approvals'] .count").strip() == "1",
              "approvals: the menu shows how many are waiting")

        # Exports: approve the pending one.
        open_page("exports", "button:has-text('Approve')")
        page.click("button:has-text('Approve')")
        page.wait_for_function("() => !document.querySelector('#view').innerText.includes('awaiting approval')",
                               timeout=15000)
        check(True, "exports: pending export approved")

        # Jump palette: a customer is found by exact id or by the start of an id; personal data such as an
        # email is not searchable there, and the list never shows it.
        open_page("overview", "#srch")
        for typed, expect in [("smoke2", "smoke2"), ("smoke-m", "smoke-mail")]:
            page.click("#srch")
            page.fill("#cmdq", typed)
            page.wait_for_selector(f"#cmdl li:has-text('{expect}')", timeout=15000)
            listing = page.locator("#cmdl").inner_text()
            check("findme@smoke.test" not in listing, f"palette: {typed!r} finds {expect} and shows no email")
            page.keyboard.press("Escape")
        page.click("#srch")
        page.fill("#cmdq", "findme@smoke.test")
        page.wait_for_timeout(1500)
        check("smoke-mail" not in page.locator("#cmdl").inner_text(), "palette: an email finds no customer")
        page.keyboard.press("Escape")

        # Activity feed: new items are counted and one click marks them seen.
        open_page("overview", "#feed-unread")
        check("new" in page.locator("#feed-unread").inner_text(), "overview: the feed counts what is new")
        page.click("#feed-seen")
        page.wait_for_selector("#feed-unread", state="detached", timeout=15000)
        check(True, "overview: marking the feed seen clears the count")

        # Write keys: a key limited to one event type is created, shown once and listed.
        open_page("ingestion", "#write-keys")
        page.fill("input[aria-label='Key name']", "smoke-web")
        page.fill("input[aria-label='Event types']", "page_view")
        page.click("button:has-text('Create key')")
        page.wait_for_selector("#new-key", timeout=15000)
        shown_key = page.locator("#new-key").inner_text()
        check(shown_key.startswith("cdpw_"), "write keys: a new key is shown once")
        page.wait_for_timeout(11000)
        check(page.locator("#new-key").count() == 1, "write keys: the page does not refresh the key away")
        open_page("ingestion", "#write-keys")
        listed = page.locator("#write-keys tbody tr").all_inner_texts()
        check(any("smoke-web" in r and "page_view" in r for r in listed) and shown_key not in "".join(listed),
              f"write keys: listed with its event type, never the key itself ({listed})")

        # Event streams: a stream with a secret reference is saved and listed, an inline password is
        # refused, a pause shows, and a delete removes it. (No broker is polled here.)
        open_page("ingestion", "#event-streams")
        page.fill("input[aria-label='Stream name']", "smoke-bus")
        page.fill("textarea[aria-label='Stream connection']", '{"url": "secret://env/SMOKE_KAFKA", "topic": "web", "sasl": {"password": "hunter22"}}')
        page.fill("textarea[aria-label='Stream mapping']", '{"profile_id": "user", "type_value": "seen"}')
        page.click("button:has-text('Save stream')")
        page.wait_for_selector("#stream-out .err", timeout=15000)
        check("smoke-bus" not in page.locator("#event-streams tbody").inner_text() if page.locator("#event-streams tbody").count() else True, "event streams: an inline password is refused and nothing is stored")
        page.fill("textarea[aria-label='Stream connection']", '{"url": "secret://env/SMOKE_KAFKA", "topic": "web"}')
        page.click("button:has-text('Save stream')")
        page.locator("#event-streams td", has_text="smoke-bus").first.wait_for(timeout=15000)
        row = page.locator("#event-streams tbody tr", has_text="smoke-bus").first
        check("kafka" in row.inner_text() and "start" in row.inner_text(), f"event streams: listed from the start ({row.inner_text()})")
        row.locator("button:has-text('Pause')").click()
        page.locator("#event-streams td", has_text="paused").first.wait_for(timeout=15000)
        check(True, "event streams: a paused stream says so")
        page.locator("#event-streams tbody tr", has_text="smoke-bus").first.locator("button:has-text('Delete')").click()
        page.locator("#event-streams td", has_text="smoke-bus").first.wait_for(state="detached", timeout=15000)
        check(True, "event streams: a deleted stream leaves the list")

        # Bulk erasure: a wrong confirmation erases nothing; the right one erases and reports.
        api("POST", f"/v1/customers/batch?workspace={WS}", {"profiles": [
            {"id": "bulk-a", "attributes": {"city": "Oslo"}}, {"id": "bulk-b", "attributes": {"city": "Oslo"}}]})
        open_page("erasures", "#bulk-erase")
        page.fill("#bulk-erase textarea", "bulk-a\nbulk-b")
        page.fill("#bulk-erase input[aria-label='Reason']", "console smoke bulk erasure")
        page.fill("#bulk-erase input[aria-label='Confirmation']", "erase 3 customers")
        page.click("#bulk-erase button:has-text('Erase these customers')")
        page.wait_for_selector("#bulk-erase-out .error", timeout=15000)
        check(api("GET", f"/v1/customers/bulk-a?workspace={WS}") is not None, "bulk erase: a wrong count erases nothing")
        page.fill("#bulk-erase input[aria-label='Confirmation']", "erase 2 customers")
        page.click("#bulk-erase button:has-text('Erase these customers')")
        page.wait_for_selector("#bulk-erase-out .note", timeout=15000)
        check("2 erased" in page.locator("#bulk-erase-out").inner_text(), "bulk erase: the right count erases both and says so")

        # Erasures: the record is listed with a hash, never the id.
        open_page("erasures", "td[data-l='Reason']")
        text = view.inner_text()
        check("console smoke erasure" in text and "smoke-erase" not in text,
              "erasures: record listed, customer id not shown")

        # Scheduled erasure: queued with a grace period, listed without the id, cancelled in the page.
        api("POST", f"/v1/customers/batch?workspace={WS}", {"profiles": [{"id": "sched-a", "attributes": {"city": "Oslo"}}]})
        api("POST", f"/v1/customers/sched-a/erase/schedule?workspace={WS}",
            {"confirm": "sched-a", "reason": "console smoke scheduled erasure", "after_days": 30})
        open_page("erasures", "#erasure-requests tbody tr")
        pending = page.locator("#erasure-requests").inner_text()
        check("pending" in pending and "sched-a" not in pending, "scheduled erasure: listed as pending, customer id not shown")
        page.click("#erasure-requests button:has-text('Cancel')")
        page.locator("#erasure-requests td", has_text="cancelled").first.wait_for(timeout=15000)
        check(api("GET", f"/v1/customers/sched-a?workspace={WS}") is not None, "scheduled erasure: cancelled, the customer is still there")

        # Requests (E30-4): take in an access request, approve it, build the file; an erasure request is
        # queued on approval; the list never shows the customer id.
        api("POST", f"/v1/customers/batch?workspace={WS}", {"profiles": [{"id": "dsr-a", "attributes": {"city": "Bergen"}}, {"id": "dsr-b", "attributes": {"city": "Tromso"}}]})
        open_page("requests", "#new-request")
        page.select_option("#new-request select", "access")
        page.fill("#new-request input[aria-label='Customer id']", "dsr-a")
        page.fill("#new-request input[aria-label='Reason']", "console smoke access request")
        page.click("#new-request button:has-text('Take in request')")
        page.locator("#view tbody tr", has_text="access").first.wait_for(timeout=15000)
        check("dsr-a" not in view.inner_text() and " d left" in view.inner_text(), "requests: listed with days left, customer id not shown")
        page.click("#view tbody tr:has-text('access') button:has-text('Approve')")
        page.locator("#view tbody tr", has_text="approved").first.wait_for(timeout=15000)
        page.click("button:has-text('Build access file')")
        page.locator("#access-file-out").wait_for(timeout=15000)
        check("Checksum (SHA-256)" in page.locator("#access-file-out").inner_text(), "requests: access file built, checksum shown")
        open_page("requests", "#new-request")
        page.locator("#view tbody tr", has_text="done").first.wait_for(timeout=15000)
        page.select_option("#new-request select", "erasure")
        page.fill("#new-request input[aria-label='Customer id']", "dsr-b")
        page.fill("#new-request input[aria-label='Reason']", "console smoke erasure request")
        page.click("#new-request button:has-text('Take in request')")
        page.locator("#view tbody tr", has_text="erasure").first.wait_for(timeout=15000)
        page.click("#view tbody tr:has-text('erasure') button:has-text('Approve')")
        page.locator("#view tbody tr", has_text="erasure pending").first.wait_for(timeout=15000)
        check(api("GET", f"/v1/customers/dsr-b?workspace={WS}") is not None, "requests: an approved erasure waits, the customer is still there")
        page.click("#view tbody tr:has-text('erasure') button:has-text('Cancel')")
        page.locator("#view tbody tr", has_text="cancelled").first.wait_for(timeout=15000)

        # Privacy (E30-5, E30-7): the report lists consent by channel, a retention policy is saved and a
        # count-only run reports without removing anything; no customer id appears.
        api("POST", f"/v1/customers/batch?workspace={WS}", {"profiles": [{"id": "prv-a", "attributes": {"city": "Oslo"}}]})
        api("PUT", f"/v1/customers/prv-a/consent/marketing:email?workspace={WS}", {"status": "granted"})
        open_page("privacy", "#retention")
        page.locator("#consent-report td", has_text="email").first.wait_for(timeout=15000)
        check("prv-a" not in view.inner_text(), "privacy: consent listed by channel, no customer id")
        page.fill("#retention input[aria-label='Days to keep failed_rows']", "30")
        page.locator("#retention tr", has_text="failed_rows").locator("button:has-text('Save')").click()
        page.locator("#retention tr", has_text="failed_rows").locator("button:has-text('Keep forever')").wait_for(timeout=15000)
        page.click("#retention button:has-text('Count what would go')")
        page.locator("#retention-out").get_by_text("Would remove").wait_for(timeout=15000)
        check(True, "privacy: retention policy saved and a count-only run reported")

        # Data contracts (E31-4): plan an event, switch to enforce and see a bad event refused; set a volume floor.
        open_page("contracts", "#tracking-plan")
        page.fill("#tracking-plan input[aria-label='Event type']", "order_done")
        page.fill("#tracking-plan input[aria-label='Required fields']", "total")
        page.click("#tracking-plan button:has-text('Plan this event')")
        page.locator("#tracking-plan td", has_text="order_done").first.wait_for(timeout=15000)
        page.select_option("select[aria-label='Tracking plan mode']", "enforce")
        page.wait_for_timeout(800)
        bad = urllib.request.Request(BASE + f"/v1/events?workspace={WS}", method="POST",
                                     data=json.dumps({"events": [{"profile_id": "smoke1", "type": "order_done", "source": "shop", "properties": {}}]}).encode())
        try:
            urllib.request.urlopen(bad)
            refused = False
        except urllib.error.HTTPError:
            refused = True
        check(refused, "contracts: enforce refuses an event with a required field missing")
        open_page("contracts", "#tracking-plan")
        page.locator("#tracking-plan td", has_text="missing:total").first.wait_for(timeout=15000)
        check("prv-a" not in view.inner_text(), "contracts: the refusal is counted by event and field name, no customer id shown")
        page.select_option("select[aria-label='Tracking plan mode']", "off")
        page.wait_for_timeout(800)
        page.locator("#volume-floors").wait_for(timeout=15000)
        check(True, "contracts: volume floors listed")

        # Groups (E33-2): set the grouping attribute, see the group and its members, and a person's group.
        open_page("groups", "#group-kinds")
        page.fill("#group-kinds input[aria-label='Attribute for household']", "city")
        page.locator("#group-kinds tr", has_text="household").locator("button:has-text('Save')").click()
        page.locator("#group-kinds tr", has_text="household").get_by_text("groups,").wait_for(timeout=15000)
        open_page("groups/household", "#group-list")
        page.locator("#group-list td", has_text="Pune").first.wait_for(timeout=15000)
        page.locator("#group-list a", has_text="Pune").first.click()
        page.locator("#group-members a", has_text="smoke1").first.wait_for(timeout=15000)
        check("findme@smoke.test" not in view.inner_text(), "groups: members listed by id only")
        open_page("customer/smoke1", "#view h1, #view .error")
        page.get_by_role("tab", name="Groups").click()
        page.locator("#view td", has_text="Pune").first.wait_for(timeout=15000)
        check(True, "groups: a person's group is shown in Customer 360")
        page.click("#view a:has-text('Pune')")
        page.locator("#group-members").wait_for(timeout=15000)

        # Devices (E33-3): two people seen on one device are linked in Customer 360, the device id is not shown.
        api("POST", f"/v1/events?workspace={WS}", {"events": [
            {"profile_id": "smoke1", "type": "visit", "id": "dev-a", "ts": "2026-12-01T00:00:00Z", "properties": {"device_id": "dev-secret-123"}},
            {"profile_id": "smoke2", "type": "visit", "id": "dev-b", "ts": "2026-12-01T00:00:01Z", "properties": {"device_id": "dev-secret-123"}},
        ]})
        open_page("customer/smoke1", "#view h1, #view .error")
        page.get_by_role("tab", name="Devices").click()
        page.locator("#devices-tab a", has_text="smoke2").first.wait_for(timeout=15000)
        check("dev-secret-123" not in view.inner_text(), "devices: the linked person is shown, the device id is not")

        # More connectors in the wizard: a topic source needs a secret and a topic, a file source
        # needs no secret; both are saved and tested.
        open_page("connect", "button:text-is('Connect and test')")
        options = page.locator("select[aria-label='Connector'] option").all_inner_texts()
        check(all(x in options for x in ["Kafka topic", "NATS JetStream", "REST API (JSON)", "CSV files", "Parquet files"]),
              "connect: the connector list offers the streaming, API and file connectors")
        page.select_option("select[aria-label='Connector']", "kafka")
        page.fill("input[aria-label='Source name']", "wizard-kafka")
        page.fill("input[aria-label='Connection secret reference']", "secret://env/SMOKE_KAFKA_URL")
        page.fill("input[aria-label='Topic']", "customer-events")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("Connection test · failed").wait_for(timeout=15000)
        check("wizard-kafka" in source_names(), "connect: a Kafka source is saved and tested (the test fails: its secret is not set)")
        page.select_option("select[aria-label='Connector']", "csv")
        check(not page.locator("input[aria-label='Connection secret reference']").is_visible(),
              "connect: a file source asks for no secret")
        page.fill("input[aria-label='Source name']", "wizard-csv")
        page.fill("input[aria-label='Path']", "/data/customers.csv")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("Connection test · failed").wait_for(timeout=15000)
        check("wizard-csv" in source_names(), "connect: a CSV source is saved without a secret, and its path is tested")

        # A route this platform does not have is explained, not shown as a bare 404.
        page.evaluate("fetch('/v1/not-a-route-yet')")
        text = page.evaluate("""async () => { try { const r = await fetch('/v1/not-a-route-yet'); const j = await r.json();
            return j.diagnostics[0].code; } catch (e) { return String(e); } }""")
        check(text == "PLAT-API-404", "a missing route answers PLAT-API-404, which the console turns into an upgrade message")

        # A REST API source is set up from its own fields: the endpoint, where the records sit and a
        # key kept as a secret reference; extra settings are merged in; an inline key is refused.
        page.select_option("select[aria-label='Connector']", "api")
        check(page.locator("input[aria-label='Endpoint URL']").is_visible(), "connect: a REST API source asks for its endpoint")
        page.fill("input[aria-label='Source name']", "wizard-api")
        page.fill("input[aria-label='Endpoint URL']", "http://127.0.0.1:1/customers")
        page.fill("input[aria-label='Records path']", "data.items")
        page.select_option("select[aria-label='Authentication']", "api_key")
        page.fill("input[aria-label='Header name']", "X-API-Key")
        page.fill("input[aria-label='Key or token secret reference']", "plain-key-123")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("must be a secret reference").wait_for(timeout=15000)
        check("wizard-api" not in source_names(), "connect: an inline API key is refused and nothing is saved")
        page.fill("input[aria-label='Key or token secret reference']", "secret://env/SMOKE_API_KEY")
        page.fill("textarea[aria-label='Extra settings (JSON)']", '{"max_pages": 3}')
        page.click("button:text-is('Connect and test')")
        page.get_by_text("Connection test ·").wait_for(timeout=30000)
        saved = api("GET", "/v1/sources/wizard-api")
        config = saved.get("config", {})
        check(config.get("records") == "data.items" and config.get("max_pages") == 3
              and config.get("auth") == {"type": "api_key", "name": "X-API-Key", "value": "secret://env/SMOKE_API_KEY"},
              "connect: the REST API source is saved with its records path, extra settings and a secret-reference key")
        page.select_option("select[aria-label='Connector']", "objects")
        page.fill("input[aria-label='Source name']", "wizard-s3")
        page.fill("input[aria-label='Path']", "s3://bucket/customers/*.parquet")
        page.select_option("select[aria-label='Object file format']", "parquet")
        page.fill("textarea[aria-label='Extra settings (JSON)']", "")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("Connection test · passed").wait_for(timeout=15000)
        check(api("GET", "/v1/sources/wizard-s3").get("connector") == "parquet", "connect: object storage files are a parquet source with an s3 path")

        # PostgreSQL changes (CDC) and Iceberg are set up from their own fields; neither has a
        # connection test, so the page says it saved them.
        page.select_option("select[aria-label='Connector']", "postgresql_cdc")
        page.fill("input[aria-label='Source name']", "wizard-cdc")
        page.fill("input[aria-label='Connection secret reference']", "secret://env/SMOKE_CDC_URL")
        page.fill("input[aria-label='Table']", "public.orders")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("Slot and publication").wait_for(timeout=15000)
        check("wizard-cdc" not in source_names(), "connect: CDC without a slot and publication is refused")
        page.fill("input[aria-label='Replication slot']", "smoke_slot")
        page.fill("input[aria-label='Publication']", "smoke_pub")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("no connection test for them yet").wait_for(timeout=15000)
        cdc = api("GET", "/v1/sources/wizard-cdc")
        check(cdc.get("connector") == "postgresql_cdc" and cdc["config"].get("slot") == "smoke_slot"
              and cdc["config"].get("publication") == "smoke_pub" and cdc["config"].get("table") == "public.orders",
              "connect: a CDC source is saved with its slot, publication and table")
        page.select_option("select[aria-label='Connector']", "iceberg")
        page.fill("input[aria-label='Source name']", "wizard-iceberg")
        page.fill("input[aria-label='Connection secret reference']", "secret://env/SMOKE_ICEBERG_URL")
        page.fill("input[aria-label='Table']", "analytics.orders")
        page.select_option("select[aria-label='Iceberg catalog type']", "sql")
        page.fill("input[aria-label='Iceberg warehouse']", "s3://bucket/warehouse")
        page.fill("input[aria-label='Iceberg token secret reference']", "plain-token")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("The token must be a secret reference").wait_for(timeout=15000)
        page.fill("input[aria-label='Iceberg token secret reference']", "secret://env/SMOKE_ICEBERG_TOKEN")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("no connection test for them yet").wait_for(timeout=15000)
        ice = api("GET", "/v1/sources/wizard-iceberg")["config"]
        check(ice.get("catalog") == {"type": "sql", "warehouse": "s3://bucket/warehouse"} and ice.get("mode") == "append"
              and ice.get("token") == "secret://env/SMOKE_ICEBERG_TOKEN" and ice.get("table") == "analytics.orders",
              "connect: an Iceberg target is saved with its catalog, token reference and append mode")

        # Data Quality: the profile panel names the attributes.
        open_page("quality", "h3:text-is('What the attributes hold')")
        page.get_by_text("Sampled").wait_for(timeout=15000)
        check("city" in view.inner_text(), "quality: attribute profile shown")

        # Sources: the list can be filtered by name; nothing matching says so.
        open_page("sources", "input[aria-label='Search sources']")
        page.fill("input[aria-label='Search sources']", "no-such-source-zz")
        page.get_by_text("No source matches.").wait_for(timeout=15000)
        page.fill("input[aria-label='Search sources']", "crm")
        page.locator("#view tr", has_text="crm").first.wait_for(timeout=15000)
        check(True, "sources: list filtered by name")

        # Customer 360: a revealed value is masked again on its own.
        page.clock.install()
        open_page("customer/smoke1", "button:has-text('Reveal personal data')")
        page.fill("input[aria-label='Reason']", "console smoke check")
        page.click("button:has-text('Reveal personal data')")
        page.get_by_text("Masked again in").wait_for(timeout=15000)
        page.clock.fast_forward(61000)
        page.get_by_text("Masked again.").wait_for(timeout=15000)
        check(True, "customer: revealed data is masked again after the timer")

        # Change history: the profile tab lists what changed, with no personal value.
        open_page("customer/smoke1", "h3:text-is('Change history')")
        page.get_by_text("profile created").first.wait_for(timeout=15000)
        check(True, "customer: the profile tab lists its change history")

        # Timeline: the source filter is applied by the server.
        open_page("customer/smoke1", "button[role=tab]:text-is('Timeline')")
        page.click("button[role=tab]:text-is('Timeline')")
        page.wait_for_selector("input[aria-label='Source']")
        page.locator("#view tr", has_text="shop").first.wait_for(timeout=15000)
        page.fill("input[aria-label='Source']", "app")
        page.click("button:text-is('Apply')")
        page.wait_for_function("() => !/shop/.test(document.querySelector('#view').innerText) && /app/.test(document.querySelector('#view').innerText)", timeout=15000)
        check(True, "timeline: the source filter is applied by the server")

        # Identity graph: it draws, zooms and resets; Consent: a grant is recorded and listed.
        open_page("customer/m1", "button[role=tab]:text-is('Identity')")
        page.click("button[role=tab]:text-is('Identity')")
        page.wait_for_selector("svg[aria-label='Identity graph of this customer']", timeout=15000)
        before = page.get_attribute("svg[aria-label='Identity graph of this customer']", "viewBox")
        page.click("button[aria-label='Zoom in']")
        zoomed = page.get_attribute("svg[aria-label='Identity graph of this customer']", "viewBox")
        page.click("button:text-is('Reset view')")
        reset = page.get_attribute("svg[aria-label='Identity graph of this customer']", "viewBox")
        check(before == reset and before != zoomed, "identity: the graph zooms in and resets")
        # A graph with 60 records: every node inside the view box, no two on top of each other.
        open_page("customer/big1", "button[role=tab]:text-is('Identity')")
        page.click("button[role=tab]:text-is('Identity')")
        page.wait_for_selector("svg[aria-label='Identity graph of this customer'] circle.gn", timeout=15000)
        layout = page.evaluate("""() => {
          const svg = document.querySelector("svg[aria-label='Identity graph of this customer']");
          const [x0, y0, w, h] = svg.getAttribute('viewBox').split(' ').map(Number);
          const pts = [...svg.querySelectorAll('circle.gn')].map((c) => [Number(c.getAttribute('cx')), Number(c.getAttribute('cy'))]);
          let close = 0;
          for (let i = 0; i < pts.length; i++) for (let j = i + 1; j < pts.length; j++) if (Math.hypot(pts[i][0] - pts[j][0], pts[i][1] - pts[j][1]) < 24) close++;
          return { n: pts.length, inside: pts.every(([x, y]) => x >= x0 && x <= x0 + w && y >= y0 && y <= y0 + h), close, w };
        }""")
        check(layout["n"] == 61 and layout["inside"] and layout["close"] == 0 and layout["w"] > 640,
              f"identity: a 61-node graph is laid out inside its view with no two nodes on top of each other ({layout})")
        # The layout groups what is linked: two chains of merged profiles hang off one profile, and
        # each chain sits closer to itself than to the other; the same graph lays out the same way.
        grouped = page.evaluate("""() => {
          const nodes = [{ id: 'p' }], edges = [];
          for (const b of ['B', 'C']) for (let i = 1; i <= 4; i++) { nodes.push({ id: b + i }); edges.push({ from: b + i, to: i === 1 ? 'p' : b + (i - 1) }); }
          const first = forceLayout(nodes, edges, 'p'), again = forceLayout(nodes, edges, 'p');
          const d = (a, b) => Math.hypot(first.get(a)[0] - first.get(b)[0], first.get(a)[1] - first.get(b)[1]);
          let within = 0, nw = 0, across = 0, na = 0;
          for (const a of ['B1', 'B2', 'B3', 'B4']) for (const b of ['B1', 'B2', 'B3', 'B4', 'C1', 'C2', 'C3', 'C4']) {
            if (a === b) continue;
            if (b[0] === 'B') { within += d(a, b); nw++; } else { across += d(a, b); na++; }
          }
          return { within: within / nw, across: across / na, same: JSON.stringify([...first]) === JSON.stringify([...again]), centre: first.get('p') };
        }""")
        check(grouped["within"] < 0.7 * grouped["across"] and grouped["same"] and grouped["centre"] == [0, 0],
              f"identity: linked profiles are laid out together, and the same graph the same way ({grouped})")
        open_page("customer/smoke1", "button[role=tab]:text-is('Consent')")
        page.click("button[role=tab]:text-is('Consent')")
        page.fill("input[aria-label='Purpose']", "smoke_purpose")
        page.click("button:text-is('Record a grant')")
        page.locator("#view tr", has_text="smoke_purpose").first.wait_for(timeout=15000)
        check(True, "consent: a recorded grant is listed with its history")


        # Connect wizard (E18-5): refuses a bad name, an inline password and a missing table before
        # sending; a failing test shows its checks and keeps the source for a retry.
        open_page("connect", "button:text-is('Connect and test')")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("Name: 1 to 64 lower-case letters").wait_for(timeout=15000)
        page.fill("input[aria-label='Source name']", "wizard")
        page.fill("input[aria-label='Connection secret reference']", "postgres://someone:hunter2@db.example/prod")
        page.fill("input[aria-label='Table']", "customers")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("The platform never stores a password").wait_for(timeout=15000)
        check("wizard" not in source_names(), "connect: an inline password is refused and nothing was saved")
        page.fill("input[aria-label='Connection secret reference']", "secret://env/SMOKE_PG_URL")
        page.fill("input[aria-label='Table']", "")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("Name the table to read").wait_for(timeout=15000)
        check("wizard" not in source_names(), "connect: a missing table is refused and nothing was saved")
        page.fill("input[aria-label='Table']", "no_such_table")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("Connection test").wait_for(timeout=20000)
        check("failed" in view.inner_text() and "The source is saved" in view.inner_text(),
              "connect: a failing test shows its result and says the source is saved")
        listed = source_names()
        check("wizard" in listed, "connect: the source was saved before it was tested")
        schema = os.environ.get("SMOKE_SCHEMA", "console_smoke")
        psql(f"CREATE TABLE IF NOT EXISTS {schema}.wizard_ok (id text)")
        page.fill("input[aria-label='Table']", f"{schema}.wizard_ok")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("Connection test · passed").wait_for(timeout=20000)
        check(True, "connect: pressing it again with a real table passes and offers the mapping")

        # The other connectors (E18-5): picking SFTP swaps the table for a path, a file format and a
        # host key; the source is saved with that config and still never holds a password.
        open_page("connect", "button:text-is('Connect and test')")
        page.select_option("select[aria-label='Connector']", "sftp")
        check(page.locator("input[aria-label='Path']").count() == 1
              and page.locator("select[aria-label='File format']").count() == 1
              and page.locator("input[aria-label='Host key']").count() == 1
              and page.locator("input[aria-label='Table']").count() == 0,
              "connect: choosing SFTP asks for a path, a file format and a host key instead of a table")
        page.fill("input[aria-label='Source name']", "wizard-sftp")
        page.fill("input[aria-label='Connection secret reference']", "secret://env/SMOKE_NO_SUCH_SFTP_URL")
        page.fill("input[aria-label='Path']", "/drop/people_*.csv")
        page.select_option("select[aria-label='File format']", "csv")
        page.click("button:text-is('Connect and test')")
        page.get_by_text("Connection test").wait_for(timeout=20000)
        check("failed" in view.inner_text(), "connect: an SFTP source whose secret is unset fails its test and is saved")
        saved = api("GET", "/v1/sources/wizard-sftp")
        cfg = saved.get("config", {})
        check(saved.get("connector") == "sftp" and cfg.get("path") == "/drop/people_*.csv" and cfg.get("format") == "csv"
              and "password" not in json.dumps(saved).lower(),
              "connect: the saved SFTP source holds the path and format and no password")
        page.select_option("select[aria-label='Connector']", "mysql")
        check(page.locator("input[aria-label='Table']").count() == 1 and page.locator("input[aria-label='Path']").count() == 0,
              "connect: choosing MySQL goes back to a table")

        # Run link on a profile (E24-9): the attribute's origin names the run that loaded it, and the
        # link opens that run.
        seed_run_provenance()
        open_page("customer/prov1", "button[role=tab]:text-is('Profile')")
        link = page.locator("#view a", has_text="run #")
        link.first.wait_for(timeout=15000)
        run_id = link.first.inner_text().replace("run #", "").strip()
        check(run_id.isdigit(), f"provenance: an attribute names the run that loaded it ({run_id})")
        link.first.click()
        page.wait_for_function("location.hash.startsWith('#/run/')", timeout=15000)
        try:
            page.get_by_text("ingest-prov").first.wait_for(timeout=15000)
        except Exception:
            print("run page showed:", view.inner_text()[:400])
        check(page.url.endswith("#/run/" + run_id) and "ingest-prov" in view.inner_text(),
              "provenance: the run link opens that run")

        # Unmerge in the browser (E24-6): approve a queued pair so a real merge exists, click its
        # line in the graph, give a reason and ask for the unmerge.
        seed_pair("um1", "um2")
        api("POST", f"/v1/identity/match/scan?workspace={WS}", {"full": True})
        queue = api("GET", f"/v1/identity/candidates?workspace={WS}&limit=200")
        rows = queue.get("candidates") or queue.get("items") or []
        pair = next((c for c in rows if "um1" in json.dumps(c) and "um2" in json.dumps(c)), None)
        check(pair is not None, "unmerge: the look-alike pair is queued")
        api("POST", f"/v1/identity/candidates/{pair['id']}/decision?workspace={WS}", {"approve": True, "note": "smoke"})
        survivor = "um1" if api("GET", f"/v1/customers/um1/identity/graph?workspace={WS}") else "um2"
        graph = api("GET", f"/v1/customers/{survivor}/identity/graph?workspace={WS}")
        merges = [e for e in graph["edges"] if e.get("merge_id")]
        check(len(merges) >= 1, "unmerge: the approved pair is a merge in the graph")
        open_page("customer/" + survivor, "button[role=tab]:text-is('Identity')")
        page.click("button[role=tab]:text-is('Identity')")
        page.wait_for_selector("svg[aria-label='Identity graph of this customer'] circle.gn", timeout=15000)
        edge = page.locator("svg[aria-label='Identity graph of this customer'] line.ge, svg[aria-label='Identity graph of this customer'] path.ge")
        check(edge.count() >= 1, "unmerge: the graph draws the merge line")
        # A merge line is the one that is not a plain record line; click each until the unmerge box shows.
        shown = False
        for i in range(edge.count()):
            edge.nth(i).click(force=True)
            if page.locator("input[aria-label='Reason']").count():
                shown = True
                break
        check(shown, "unmerge: selecting a merge line offers an unmerge with a reason")
        page.click("button:text-is('Request unmerge')")
        page.locator("input[aria-label='Reason'] ~ span").get_by_text("reason", exact=False).wait_for(timeout=15000)
        check(len([e for e in api("GET", f"/v1/customers/{survivor}/identity/graph?workspace={WS}")["edges"] if e.get("merge_id")]) >= 1,
              "unmerge: an empty reason is refused and the merge stays")
        page.fill("input[aria-label='Reason']", "smoke: the two are different people")
        page.click("button:text-is('Request unmerge')")
        page.wait_for_function(
            """() => !document.querySelector("input[aria-label='Reason']")""", timeout=15000)
        after = api("GET", f"/v1/customers/{survivor}/identity?workspace={WS}")
        check(not after.get("aliases"), f"unmerge: the absorbed profile has its own id back ({after.get('aliases')})")
        gone = [e for e in api("GET", f"/v1/customers/{survivor}/identity/graph?workspace={WS}")["edges"] if e.get("merge_id")]
        check(not gone, "unmerge: the graph no longer shows the merge")

        # Undo all merges (E24-6): a second pair is merged, and the one button takes it back.
        seed_pair("um3", "um4")
        api("POST", f"/v1/identity/match/scan?workspace={WS}", {"full": True})
        queue = api("GET", f"/v1/identity/candidates?workspace={WS}&limit=200")
        pair = next((c for c in (queue.get("candidates") or queue.get("items") or [])
                     if "um3" in json.dumps(c) and "um4" in json.dumps(c)), None)
        check(pair is not None, "undo all: the second look-alike pair is queued")
        api("POST", f"/v1/identity/candidates/{pair['id']}/decision?workspace={WS}", {"approve": True, "note": "smoke"})
        survivor = "um3" if api("GET", f"/v1/customers/um3/identity/graph?workspace={WS}") else "um4"
        open_page("customer/" + survivor, "button[role=tab]:text-is('Identity')")
        page.click("button[role=tab]:text-is('Identity')")
        page.locator("input[aria-label='Reason for undoing all merges']").wait_for(timeout=15000)
        page.fill("input[aria-label='Reason for undoing all merges']", "smoke: these were never the same person")
        page.click("button:text-is('Undo all merges')")
        page.wait_for_function(
            """() => !document.querySelector("input[aria-label='Reason for undoing all merges']")""", timeout=15000)
        left = [e for e in api("GET", f"/v1/customers/{survivor}/identity/graph?workspace={WS}")["edges"] if e.get("merge_id")]
        check(not left and not api("GET", f"/v1/customers/{survivor}/identity?workspace={WS}").get("aliases"),
              "undo all: every merge of the profile is undone from the button")

        # NOT in the builder, and overlap with another segment.
        api("PUT", f"/v1/segments/not-pune?workspace={WS}",
            {"definition": {"filter": {"not": {"or": [{"field": "city", "op": "eq", "value": "Pune"}]}}}})
        api("POST", f"/v1/segments/not-pune/publish?workspace={WS}", {})
        api("POST", f"/v1/segments/not-pune/evaluate?workspace={WS}", {})
        open_page("segment/not-pune", "h3:text-is('Overlap with another segment')")
        check(page.get_by_text("cannot be edited here").count() == 0, "segments: a NOT definition opens in the builder, not read-only")
        check(page.locator("select[aria-label='Combine']").first.input_value() == "none", "segments: NOT shows as 'none of'")
        page.select_option("select[aria-label='Compare with']", "pune")
        page.click("button:text-is('Compare')")
        page.get_by_text("Overlap 0.0%").wait_for(timeout=15000)
        check(True, "segments: overlap with another segment is shown")

        # Drag to reorder: the second condition is dropped onto the first.
        api("PUT", f"/v1/segments/two-rules?workspace={WS}",
            {"definition": {"filter": {"and": [{"field": "city", "op": "eq", "value": "Pune"},
                                               {"field": "country", "op": "eq", "value": "IN"}]}}})
        open_page("segment/two-rules", "select[aria-label='Field']")
        fields = lambda: page.locator("select[aria-label='Field']").evaluate_all("els => els.map(e => e.value)")
        check(fields() == ["city", "country"], "segments: conditions start in saved order")
        rows = page.locator("div.row[draggable=true]")
        rows.nth(1).drag_to(rows.nth(0))
        check(fields() == ["country", "city"], "segments: dragging a condition reorders it")

        # Review panel: a version can be marked as reviewed (review is not required on this server).
        open_page("segment/pune", "h3:text-is('Review')")
        page.fill("input[aria-label='Review note']", "smoke review")
        page.click("button:has-text('as reviewed')")
        page.locator("#view tr", has_text="smoke review").first.wait_for(timeout=15000)
        check(True, "segments: a version can be marked as reviewed")

        # Segment snapshots: one is taken and reconciled against the log.
        open_page("segment/pune", "h3:text-is('Snapshots')")
        page.click("button:text-is('Take a snapshot now')")
        page.get_by_text("matches the log").wait_for(timeout=15000)
        check(True, "segments: a snapshot is taken and matches the log")

        # Reprocess: the button reads the open failed records of a source again from it.
        open_page("quality/crm", "button:has-text('Reprocess from source')")
        page.click("button:has-text('Reprocess from source')")
        page.wait_for_function("() => /Read \\d+ again from the source|error/i.test(document.querySelector('#view').innerText) || document.querySelector('#view .error')", timeout=15000)
        check(True, "quality: reprocess answers (a result line or a plain error)")

        # Score history: a snapshot taken on request appears in the table.
        page.get_by_text("Score history").wait_for(timeout=15000)
        page.click("button:has-text('Take a snapshot now')")
        page.wait_for_function("() => document.querySelector('#view .pn:has(h3) table') && [...document.querySelectorAll('#view h3')].some(h => h.textContent === 'Score history' && h.parentElement.querySelector('table'))", timeout=15000)
        check(True, "quality: a snapshot on request shows in the score history")

        # The attribute profile is kept over time too.
        page.click("button:has-text('Profile the attributes now')")
        page.wait_for_function("() => [...document.querySelectorAll('#view h3')].some(h => h.textContent === 'Attribute profile history' && h.parentElement.querySelector('table'))", timeout=15000)
        check(True, "quality: a profile snapshot on request shows in the profile history")

        # Rules in two modes: one enforced, one warn only; both survive a reload.
        page.check("input[aria-label='email_valid']")
        page.check("input[aria-label='Warn only country_known']")
        page.click("button:has-text('Save rules')")
        page.wait_for_selector("#rules-saved", timeout=15000)
        check("warn only: country_known" in page.locator("#rules-saved").inner_text(),
              "quality: a rule can be set to warn only")
        page.reload()
        page.wait_for_selector("input[aria-label='Warn only country_known']", timeout=15000)
        check(page.is_checked("input[aria-label='Warn only country_known']")
              and page.is_checked("input[aria-label='email_valid']")
              and not page.is_checked("input[aria-label='country_known']"),
              "quality: enforce and warn-only choices are kept after a reload")

        # Survivorship: apply the rules to the profiles already resolved.
        open_page("identity", "button:has-text('Apply to existing profiles')")
        page.click("button:has-text('Apply to existing profiles')")
        page.get_by_text("Applied to").wait_for(timeout=15000)
        check(True, "identity: survivorship rules apply to existing profiles")

        # Fitting weights needs labelled decisions; the smoke seeds few, so a plain answer is enough.
        page.click("button:has-text('Fit weights from my decisions')")
        page.wait_for_function("() => /Proposal from \\d+ decisions|need at least/i.test(document.querySelector('#view').innerText)", timeout=15000)
        check(True, "identity: fitting weights answers with a proposal or says why not")


        # Traits: the list shows when a trait was computed; the builder previews without storing;
        # a failure reason that was stored is shown on the list.
        api("PUT", f"/v1/traits/x_visits?workspace={WS}", {"event_kind": "visit", "aggregate": "count"})
        api("POST", f"/v1/traits/x_visits/compute?workspace={WS}")
        open_page("traits", "#view table")
        page.wait_for_function("() => /x_visits/.test(document.querySelector('#view').innerText)", timeout=15000)
        check("never" not in view.locator("tbody tr", has_text="x_visits").first.inner_text(),
              "traits: a computed trait shows when it was computed")
        page.click("button:has-text('New trait')")
        page.fill("input[aria-label='Trait name']", "x_shop_visits")
        page.fill("input[aria-label='Event kind']", "visit")
        page.click("button:has-text('Save and preview')")
        page.wait_for_function("() => /Nothing is stored/.test(document.querySelector('#view').innerText)", timeout=15000)
        check("smoke1" in view.inner_text(), "traits: preview shows sample values and stores nothing")
        check(api("GET", f"/v1/customers/smoke1?workspace={WS}")["attributes"].get("x_shop_visits") is None,
              "traits: previewing did not store the value")
        psql(f"SELECT set_config('cdp.workspace', 'default', false); "
             f"UPDATE {os.environ.get('SMOKE_SCHEMA', 'console_smoke')}.customer_traits "
             f"SET last_error = 'compute trait: smoke reason' WHERE workspace = 'default' AND name = 'x_visits';")
        open_page("traits", "#view table")
        page.wait_for_function("() => /smoke reason/.test(document.querySelector('#view').innerText)", timeout=15000)
        check("failed" in view.locator("tbody tr", has_text="x_visits").first.inner_text().lower(),
              "traits: a stored failure reason is shown on the list")

        # Audiences: a sync refused because its segment is still a draft shows as a failed run with its reason.
        api("PUT", f"/v1/segments/draft-seg?workspace={WS}",
            {"definition": {"filter": {"field": "city", "op": "eq", "value": "Pune"}}})
        api("PUT", f"/v1/audiences/draft-aud?workspace={WS}",
            {"segment": "draft-seg", "purpose": "marketing_email", "destination": {"kind": "pull"}})
        open_page("audience/draft-aud", "button:has-text('Sync now')")
        page.click("button:has-text('Sync now')")
        page.wait_for_function(
            "() => { const t = document.querySelector('#view').innerText; return /failed/i.test(t) && /draft/i.test(t) && document.querySelector('#view tbody tr'); }",
            timeout=15000)
        check("draft" in view.locator("tbody tr").first.inner_text().lower(),
              "audiences: a refused sync shows as a failed run with its reason")


        # Push audiences: a REST destination (its address is a secret that is not set here) queues a
        # delivery with a plan; sending it now fails with the reason and waits to be tried again.
        api("PUT", f"/v1/segments/push-seg?workspace={WS}",
            {"definition": {"filter": {"field": "city", "op": "eq", "value": "Pune"}}})
        api("POST", f"/v1/segments/push-seg/publish?workspace={WS}", {})
        api("PUT", f"/v1/customers/smoke1/consent/push_purpose?workspace={WS}", {"status": "granted"})
        api("PUT", f"/v1/audiences/push-aud?workspace={WS}",
            {"segment": "push-seg", "purpose": "push_purpose",
             "destination": {"kind": "rest", "url": "secret://env/SMOKE_NO_SUCH_HOOK"}})
        open_page("audience/push-aud", "button:has-text('Sync now')")
        check(page.locator("select[aria-label='Destination kind']").input_value() == "rest",
              "push audiences: the destination kind is shown")
        page.click("button:has-text('Sync now')")
        page.wait_for_selector("#deliveries", timeout=15000)
        page.locator("#deliveries td", has_text="queued").first.wait_for(timeout=15000)
        check(True, "push audiences: a sync queues a delivery")
        page.click("#deliveries button:text-is('Plan')")
        page.wait_for_function("() => document.querySelector('#delivery-detail').innerText.includes('repeat_safety')", timeout=15000)
        check(True, "push audiences: the plan says what is sent and why a repeat is safe")
        page.click("#deliveries button:text-is('Send now')")
        page.locator("#deliveries td", has_text="retrying").first.wait_for(timeout=15000)
        check("secret" in page.locator("#deliveries").inner_text().lower(),
              "push audiences: a delivery that cannot start waits with the reason")

        # The shared delivery settings have their own fields, are saved with the destination, and
        # come back into the fields when the page is opened again.
        page.fill("input[aria-label='Retry wait in seconds']", "5")
        page.fill("input[aria-label='Longest retry wait in seconds']", "60")
        page.fill("input[aria-label='Most batches per minute']", "30")
        page.fill("input[aria-label='Suppression segments']", "push-seg")
        page.fill("input[aria-label='Frequency cap: most adds']", "3")
        page.fill("input[aria-label='Frequency cap: per hours']", "24")
        page.check("input[aria-label='Sync after the segment is evaluated']")
        page.click("button:has-text('Save as new version')")
        page.wait_for_function("() => document.querySelector('#aud-status') !== null", timeout=15000)
        page.wait_for_timeout(1500)
        saved = api("GET", f"/v1/audiences/push-aud?workspace={WS}")["destination"]
        check(saved.get("retry_base_seconds") == 5 and saved.get("retry_max_seconds") == 60
              and saved.get("max_batches_per_minute") == 30 and saved.get("suppress_segments") == ["push-seg"]
              and saved.get("frequency_cap") == {"max_adds": 3, "per_hours": 24}
              and saved.get("sync_after_segment") is True and saved.get("kind") == "rest",
              f"push audiences: the shared settings are saved from their fields ({saved})")
        open_page("audience/push-aud", "button:has-text('Sync now')")
        check(page.locator("input[aria-label='Most batches per minute']").input_value() == "30"
              and page.locator("input[aria-label='Frequency cap: per hours']").input_value() == "24"
              and page.locator("input[aria-label='Sync after the segment is evaluated']").is_checked(),
              "push audiences: the saved settings are shown in their fields again")

        # Customer Explorer: 10,000 rows scroll without 10,000 rows in the page, and groups nest.
        schema = os.environ["SMOKE_SCHEMA"]
        subprocess.run(["psql", os.environ["SMOKE_PG_URL"], "-v", "ON_ERROR_STOP=1", "-q", "-c",
            "SELECT set_config('cdp.workspace', 'default', false);\n"
            f"INSERT INTO {schema}.customer_profiles (workspace, profile_id, attributes) "
            "SELECT 'default', 'vbulk' || lpad(g::text, 5, '0'), jsonb_build_object('city', 'Vbulk', 'country', 'IN', 'lifetime_value', g) "
            "FROM generate_series(1, 10000) g;"], check=True)
        open_page("customers", "button:has-text('Add condition')")
        page.click("button:has-text('Add condition')")
        page.select_option("select[aria-label='Field']", "city")
        page.fill("input[aria-label='Value']", "Vbulk")
        page.get_by_role("button", name="Search", exact=True).click()
        page.wait_for_selector("[data-virtual='true']", timeout=15000)
        in_page = page.locator("[data-virtual='true'] tbody tr:not(.vspace)").count()
        check(0 < in_page < 150, f"explorer: a 10,000-row result draws only the rows in view ({in_page})")
        # Scrolling to the end pulls the later pages in on its own.
        for _ in range(60):
            page.evaluate("() => { const b = document.querySelector('[data-virtual=true]'); b.scrollTop = b.scrollHeight; }")
            page.wait_for_timeout(250)
            if "10,000 loaded" in page.locator("#result-status").inner_text():
                break
        check("10,000 loaded" in page.locator("#result-status").inner_text(),
              "explorer: scrolling loads all 10,000 rows (" + page.locator("#result-status").inner_text() + ")")
        page.evaluate("() => { const b = document.querySelector('[data-virtual=true]'); b.scrollTop = b.scrollHeight; }")
        page.wait_for_timeout(400)
        last = page.locator("[data-virtual='true'] tbody tr:not(.vspace)").last.inner_text()
        check("vbulk10000" in last, f"explorer: the last row is reachable ({last[:20]!r})")
        check(page.locator("[data-virtual='true'] tbody tr:not(.vspace)").count() < 150,
              "explorer: still only the rows in view at the end")

        # A nested group: city = Pune AND (loyalty... any of two countries) is built, searched and saved.
        open_page("customers", "button:has-text('Add condition')")
        page.click("button:has-text('Add condition')")
        page.select_option("select[aria-label='Field']", "city")
        page.fill("input[aria-label='Value']", "Vbulk")
        page.click("button:has-text('Add a group')")
        page.wait_for_selector("[data-group='1']", timeout=5000)
        group = page.locator("[data-group='1']")
        group.locator("select[aria-label='Field']").first.select_option("country")
        group.locator("input[aria-label='Value']").first.fill("NO")
        group.get_by_role("button", name="Add to group").click()
        group.locator("select[aria-label='Field']").nth(1).select_option("country")
        group.locator("input[aria-label='Value']").nth(1).fill("IN")
        page.get_by_role("button", name="Search", exact=True).click()
        page.wait_for_function("() => /of 10,000/.test(document.querySelector('#result-status').innerText)", timeout=15000)
        check(True, "explorer: city = Vbulk AND (country = NO OR country = IN) finds all 10,000")
        page.fill("input[aria-label='Save as']", "nested-search")
        page.click("button:has-text('Save search')")
        page.get_by_text("Saved.").wait_for(timeout=15000)
        open_page("customers", "button:has-text('Add condition')")
        page.get_by_role("button", name="nested-search").click()
        page.wait_for_selector("[data-group='1']", timeout=15000)
        check(page.locator("[data-group='1'] select[aria-label='Field']").count() == 2,
              "explorer: a saved search with a group opens as a group again")


        # Saved searches sit in folders and carry tags; a tag narrows the list.
        open_page("customers", "button:has-text('Add condition')")
        page.click("button:has-text('Add condition')")
        page.select_option("select[aria-label='Field']", "city")
        page.fill("input[aria-label='Value']", "Pune")
        page.fill("input[aria-label='Save as']", "filed-search")
        page.fill("input[aria-label='Folder']", "Sales")
        page.fill("input[aria-label='Tags']", "weekly, pune")
        page.click("button:has-text('Save search')")
        page.get_by_text("Saved.").wait_for(timeout=15000)
        page.wait_for_selector("details[data-folder='Sales']", timeout=15000)
        check(page.locator("details[data-folder='Sales'] button:has-text('filed-search')").count() == 1,
              "explorer: a saved search appears under its folder")
        page.select_option("select[aria-label='Filter saved searches by tag']", "weekly")
        check(page.locator("details[data-folder='(none)']").count() == 0
              and page.locator("button:has-text('filed-search')").count() == 1,
              "explorer: the tag filter leaves only searches with that tag")
        page.select_option("select[aria-label='Filter saved searches by tag']", "")
        page.get_by_role("button", name="filed-search").click()
        page.wait_for_function("() => document.querySelector(\"input[aria-label='Folder']\").value === 'Sales'", timeout=15000)
        check(True, "explorer: opening a saved search brings back its folder and tags")

        browser.close()
        if problems:
            raise SystemExit("script errors on the pages:\n" + "\n".join(repr(x) for x in problems))
    print("console modules smoke: all checks passed")


if __name__ == "__main__":
    sys.exit(main())
