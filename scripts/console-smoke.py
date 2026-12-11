#!/usr/bin/env python3
"""Browser smoke test of the console (E13-1..3), in a real Chrome.

    CDP_CONSOLE_URL=http://127.0.0.1:8080 CDP_API_TOKEN=... scripts/console-smoke.py

Needs `pip install playwright` and Chrome (CHROME=/path to override). Point it
at a server that has at least one pipeline with a finished run. It signs in
(also with a wrong token first), opens a run and its evidence, the pipeline's
plan, triggers and cancels a run, and opens a dataset's lineage. It queues
one run: use a scratch control schema.
"""
import os
from playwright.sync_api import sync_playwright

URL = os.environ.get("CDP_CONSOLE_URL", "http://127.0.0.1:8080").rstrip("/") + "/console"
TOKEN = os.environ.get("CDP_API_TOKEN", "")
CHROME = os.environ.get("CHROME", "/usr/bin/google-chrome")
shots = os.environ.get("CDP_CONSOLE_SHOTS")

def shot(page, name):
    if shots:
        os.makedirs(shots, exist_ok=True)
        page.screenshot(path=os.path.join(shots, name + ".png"), full_page=True)

def main():
    with sync_playwright() as p:
        browser = p.chromium.launch(executable_path=CHROME, args=["--no-sandbox", "--proxy-bypass-list=*"])
        page = browser.new_page(viewport={"width": 1200, "height": 900})
        problems = []
        page.on("pageerror", lambda e: problems.append(str(e)))
        page.goto(URL)
        if TOKEN:
            page.wait_for_selector("input[type=password]")
            page.fill("input[type=password]", "wrong")
            page.click('button:has-text("Sign in")')
            page.wait_for_selector(".error")
            page.fill("input[type=password]", TOKEN)
            page.click('button:has-text("Sign in")')
        page.wait_for_selector("table")
        shot(page, "runs")
        page.click("tbody tr >> nth=0")
        page.wait_for_selector("h1:has-text('Run #')")
        shot(page, "run")
        page.goto(URL + "#/pipelines")
        page.wait_for_selector("table")
        page.click("tbody tr >> nth=0")
        page.wait_for_selector("svg")
        shot(page, "pipeline")
        page.click("text=Run now")
        page.wait_for_selector("h1:has-text('Run #')")
        page.wait_for_timeout(300)
        if page.locator("button:has-text('Cancel')").count():
            page.once("dialog", lambda d: d.accept())
            page.click("button:has-text('Cancel')")
            page.wait_for_selector(".badge.cancelled")
        page.goto(URL + "#/datasets")
        page.wait_for_selector("tbody tr")
        page.click("tbody tr >> nth=0")
        page.wait_for_selector("svg")
        shot(page, "dataset")
        browser.close()
        assert not problems, problems
        print("console smoke test passed")

main()
