#!/usr/bin/env python3
"""Browser test of the pipeline builder (E36-7), in a real Chrome.

    CDP_CONSOLE_URL=http://127.0.0.1:8080 scripts/console-builder-smoke.py

Needs `pip install playwright` and Chrome (CHROME=/path to override). Point it at a server in the open
loopback mode (no CDP_API_TOKEN) on a scratch control schema. It creates the customer `buildco`,
registers two sources for it, builds a pipeline in the page, validates and registers it, and checks
that the stored document names the sources by `ref` and holds no secret.
"""
import json
import os
import sys
import urllib.request

from playwright.sync_api import sync_playwright

ROOT = os.environ.get("CDP_CONSOLE_URL", "http://127.0.0.1:8080").rstrip("/")
BASE = ROOT + "/console"
CHROME = os.environ.get("CHROME", "/usr/bin/google-chrome")


def api(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else (b"" if method == "POST" else None)
    req = urllib.request.Request(ROOT + path, data=data, method=method)
    with urllib.request.urlopen(req) as r:
        return json.loads(r.read() or b"null")


def check(ok, message):
    print(("ok   " if ok else "FAIL ") + message)
    if not ok:
        sys.exit(1)


def main():
    api("POST", "/v1/accounts", {"id": "buildco", "name": "Build Co"})
    for name in ("crm", "lake"):
        api("PUT", f"/v1/sources/{name}?workspace=buildco",
            {"connector": "postgresql", "config": {"url": f"secret://vault/cdp/buildco/{name}#url"}})
    with sync_playwright() as p:
        browser = p.chromium.launch(executable_path=CHROME, args=["--no-sandbox", "--proxy-bypass-list=*"])
        page = browser.new_page(viewport={"width": 1300, "height": 900})
        errors = []
        page.on("pageerror", lambda e: errors.append(str(e)))
        page.goto(BASE + "#/accounts")
        page.wait_for_selector("tbody tr:has-text('buildco')")
        page.click("tbody tr:has-text('buildco') button:has-text('Work in this customer')")
        page.wait_for_selector("h3:has-text('Secrets of buildco')")
        page.goto(BASE + "#/builder")
        page.wait_for_selector("h1:has-text('Build a pipeline')")
        page.wait_for_selector("select[aria-label='Source'] option", state="attached")

        # An incomplete form is refused in the page.
        page.click("#builder-validate")
        page.wait_for_selector("#builder-msg .error")
        check(True, "an incomplete form is refused before any request")

        page.fill("input[aria-label='Pipeline name']", "orders-copy")
        page.select_option("select[aria-label='Source']", "crm")
        page.select_option("select[aria-label='Target']", "lake")
        page.fill("input[aria-label='Source table']", "public.orders")
        page.fill("input[aria-label='Target table']", "public.orders_copy")
        page.select_option("select[aria-label='Write mode']", "upsert")
        page.click("#builder-validate")
        page.wait_for_selector("#builder-msg .error:has-text('key columns')")
        page.fill("input[aria-label='Key columns']", "id")
        text = page.inner_text("#builder-yaml")
        check("ref: crm" in text and "ref: lake" in text and "keys: [id]" in text, "the generated document names both sources by ref")
        page.click("#builder-validate")
        page.wait_for_selector("#builder-msg .ok:has-text('Valid')")
        check(True, "the platform validates it in the customer's workspace")

        # A column mapping and a row filter become transformations; a repeated target is refused.
        page.fill("textarea[aria-label='Column mapping']", "id\nemail -> contact\nregion -> contact")
        page.click("#builder-validate")
        page.wait_for_selector("#builder-msg .error:has-text('same target')")
        check(True, "two columns to one target name are refused before any request")
        page.fill("textarea[aria-label='Column mapping']", "id\nemail -> contact")
        page.fill("input[aria-label='Row filter']", "amount > 0")
        text = page.inner_text("#builder-yaml")
        check("type: filter" in text and "'contact': 'email'" in text and "'id': 'id'" in text, "the mapping and filter appear as transformations")
        page.click("#builder-validate")
        page.wait_for_selector("#builder-msg .ok:has-text('Valid')")
        verdict = page.inner_text("#builder-msg")
        check(verdict.startswith("Valid"), f"the platform accepts the mapped document ({verdict})")
        # A column can be converted: the cast follows the mapping; an unknown type is refused.
        page.fill("textarea[aria-label='Column mapping']", "id : integer\nemail -> contact : string")
        text = page.inner_text("#builder-yaml")
        check("type: cast, field: 'id', to: integer" in text and "type: cast, field: 'contact', to: string" in text, "a column type becomes a cast on the target name")
        page.click("#builder-validate")
        page.wait_for_selector("#builder-msg .ok:has-text('Valid')")
        check(True, "the platform accepts the converted columns")
        page.fill("textarea[aria-label='Column mapping']", "id : money")
        page.click("#builder-validate")
        page.wait_for_selector("#builder-msg .error:has-text('not one of')")
        check(True, "an unknown column type is refused before any request")
        page.fill("input[aria-label='Row filter']", "")
        page.fill("textarea[aria-label='Column mapping']", "")
        page.click("#builder-register")
        page.wait_for_url("**#/pipelines/buildco*orders-copy")
        listed = api("GET", "/v1/pipelines?workspace=buildco")
        check(any(x["name"] == "orders-copy" for x in listed), "the pipeline is registered for the customer")
        check(not any(x["name"] == "orders-copy" for x in api("GET", "/v1/pipelines")), "and not for the default customer")
        stored = api("GET", "/v1/pipelines/orders-copy/versions/1?workspace=buildco")["yaml"]
        check("ref: crm" in stored and "secret://" not in stored, "the stored document holds refs, no secret")
        check(not errors, f"no script error ({errors})")
        browser.close()
    print("console builder smoke: all checks passed")


main()
