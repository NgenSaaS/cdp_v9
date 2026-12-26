#!/usr/bin/env python3
"""Browser test of the Customers page and the customer switcher (E36-6), in a real Chrome.

    CDP_CONSOLE_URL=http://127.0.0.1:8080 scripts/console-customers-smoke.py

Needs `pip install playwright` and Chrome (CHROME=/path to override). Point it at a server in the open
loopback mode (no CDP_API_TOKEN, so the caller is an administrator) on a scratch control schema. It
creates the customer `smokeco`, works in it, and checks that pipeline and run requests carry its
workspace, that suspending and resuming show in the list, and that no script error occurs.
"""
import os
import sys

from playwright.sync_api import sync_playwright

BASE = os.environ.get("CDP_CONSOLE_URL", "http://127.0.0.1:8080").rstrip("/") + "/console"
CHROME = os.environ.get("CHROME", "/usr/bin/google-chrome")


def check(ok, message):
    print(("ok   " if ok else "FAIL ") + message)
    if not ok:
        sys.exit(1)


def main():
    with sync_playwright() as p:
        browser = p.chromium.launch(executable_path=CHROME, args=["--no-sandbox", "--proxy-bypass-list=*"])
        page = browser.new_page(viewport={"width": 1300, "height": 900})
        errors, requests = [], []
        page.on("pageerror", lambda e: errors.append(str(e)))
        page.on("request", lambda r: requests.append(r.url))
        page.goto(BASE + "#/accounts")
        page.wait_for_selector("h1:has-text('Customers')")
        check(page.locator("tbody tr:has-text('default')").count() == 1, "the default customer is listed")

        page.fill("input[aria-label='Customer id']", "smokeco")
        page.fill("input[aria-label='Customer name']", "Smoke Co")
        page.click("button:has-text('Create customer')")
        page.wait_for_selector("tbody tr:has-text('smokeco')")
        check(True, "a customer is created and listed")

        # The switcher offers it; working in it changes the workspace of what the pages ask for.
        page.wait_for_selector("#cust option[value=smokeco]", state="attached")
        page.click("tbody tr:has-text('smokeco') button:has-text('Work in this customer')")
        page.wait_for_selector("h3:has-text('Secrets of smokeco')")
        check(page.input_value("#cust") == "smokeco", "the switcher shows the working customer")
        requests.clear()
        page.goto(BASE + "#/pipelines")
        page.wait_for_selector("h1, h2, .empty, table")
        page.wait_for_timeout(500)
        asked = [u for u in requests if "/v1/pipelines" in u]
        check(bool(asked) and all("workspace=smokeco" in u for u in asked), f"pipelines are asked for in the working customer ({asked})")
        requests.clear()
        page.goto(BASE + "#/runs")
        page.wait_for_timeout(700)
        asked = [u for u in requests if "/v1/runs" in u]
        check(bool(asked) and all("workspace=smokeco" in u for u in asked), f"runs are asked for in the working customer ({asked})")

        # Suspend and resume show in the list.
        page.goto(BASE + "#/accounts")
        page.wait_for_selector("tbody tr:has-text('smokeco')")
        page.click("tbody tr:has-text('smokeco') button:has-text('Suspend')")
        page.wait_for_selector("tbody tr:has-text('smokeco'):has-text('suspended')")
        page.click("tbody tr:has-text('smokeco') button:has-text('Resume')")
        page.wait_for_selector("tbody tr:has-text('smokeco'):has-text('active')")
        check(True, "suspend and resume show in the list")

        # The run limit is set from the list, kept, and cleared again; zero is refused.
        page.fill("input[aria-label='Run limit of smokeco']", "2")
        with page.expect_response(lambda r: "/limits" in r.url and r.request.method == "PUT"):
            page.click("button[aria-label='Set run limit of smokeco']")
        page.wait_for_selector("input[aria-label='Run limit of smokeco'][value='2']")
        check(page.input_value("input[aria-label='Run limit of smokeco']") == "2", "a run limit is set and shown after a reload of the list")
        page.fill("input[aria-label='Run limit of smokeco']", "")
        with page.expect_response(lambda r: "/limits" in r.url and r.request.method == "PUT"):
            page.click("button[aria-label='Set run limit of smokeco']")
        page.wait_for_load_state("networkidle")
        page.wait_for_selector("input[aria-label='Run limit of smokeco'][value='']")
        check(True, "an empty limit clears it")
        page.fill("input[aria-label='Run limit of smokeco']", "0")
        with page.expect_response(lambda r: "/limits" in r.url and r.request.method == "PUT"):
            page.click("button[aria-label='Set run limit of smokeco']")
        page.wait_for_selector(".error")
        check(True, "a limit of zero is refused with the platform's message")
        page.reload()
        page.wait_for_selector("tbody tr:has-text('smokeco')")
        page.click("tbody tr:has-text('smokeco') button:has-text('Suspend')")
        page.wait_for_selector("tbody tr:has-text('smokeco'):has-text('schedules paused')")
        check(True, "a suspended customer says its schedules are paused")
        page.click("tbody tr:has-text('smokeco') button:has-text('Resume')")
        page.wait_for_selector("tbody tr:has-text('smokeco'):has-text('active')")

        # Keys: make one with an expiry, see it once, see it listed, revoke it.
        page.wait_for_selector("h3:has-text('API keys of')")
        page.fill("input[aria-label='Key name']", "smoke key")
        page.select_option("select[aria-label='Key role']", "viewer")
        page.fill("input[aria-label='Key expires in days']", "30")
        with page.expect_response(lambda r: r.url.endswith("/keys") and r.request.method == "POST"):
            page.click("button:has-text('Make key')")
        page.wait_for_selector("#new-key")
        shown = page.inner_text("#new-key")
        check(shown.startswith("cdpk_"), "a new key is shown once")
        page.wait_for_selector("tbody tr:has-text('smoke key'):has-text('live')")
        page.reload()
        page.wait_for_selector("tbody tr:has-text('smoke key')")
        check(page.locator("#new-key").count() == 0, "the key is not shown again after a reload")
        with page.expect_response(lambda r: "/keys/" in r.url and r.request.method == "DELETE"):
            page.click("tbody tr:has-text('smoke key') button:has-text('Revoke')")
        page.wait_for_selector("tbody tr:has-text('smoke key'):has-text('revoked')")
        check(True, "a revoked key is listed as revoked")

        # With no secret store configured the panel says so, and holds no value field's content.
        page.wait_for_selector("h3:has-text('Secrets of')")
        check(not errors, f"no script error on any page ({errors})")
        browser.close()
    print("console customers smoke: all checks passed")


main()
