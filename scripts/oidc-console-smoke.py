#!/usr/bin/env python3
"""Browser test of the console's OIDC sign-in, in a real Chrome.

    scripts/oidc-console-smoke.py [path/to/pipeline-cli]

Starts a local identity provider (discovery, keys, /authorize with a consent
page-less redirect, /token that checks PKCE and the client secret), starts
`pipeline-cli serve` against it, and drives the console: the sign-in button,
the redirect and back, the token exchange, the signed-in page, a tampered
`state` (refused), and sign out. Needs `pip install playwright cryptography pyjwt`
and Chrome (CHROME=/path to override). It needs a PostgreSQL control database
(CDP_IT_PG_URL; it uses the schema cdp_oidc_smoke, nothing else).
"""
import base64, urllib.request, hashlib, json, os, secrets, subprocess, sys, threading, time, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import jwt
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives import serialization
from playwright.sync_api import sync_playwright

BIN = sys.argv[1] if len(sys.argv) > 1 else "target/debug/pipeline-cli"
CHROME = os.environ.get("CHROME", "/usr/bin/google-chrome")
shots = os.environ.get("CDP_CONSOLE_SHOTS")
CLIENT, SECRET = "cdp-console", "test-secret"
b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()

key = Ed25519PrivateKey.generate()
pub = key.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
JWK = {"kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": "k1", "x": b64(pub)}
codes = {}  # code -> (challenge, redirect_uri)

def free_port():
    import socket
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

IDP_PORT, API_PORT = free_port(), free_port()
ISSUER = f"http://127.0.0.1:{IDP_PORT}"

class Idp(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def send_json(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data))); self.end_headers(); self.wfile.write(data)
    def do_GET(self):
        url = urllib.parse.urlparse(self.path); q = urllib.parse.parse_qs(url.query)
        if url.path == "/.well-known/openid-configuration":
            return self.send_json(200, {"issuer": ISSUER, "jwks_uri": ISSUER + "/jwks",
                                        "authorization_endpoint": ISSUER + "/authorize", "token_endpoint": ISSUER + "/token"})
        if url.path == "/jwks":
            return self.send_json(200, {"keys": [JWK]})
        if url.path == "/authorize":
            assert q["response_type"] == ["code"] and q["client_id"] == [CLIENT] and q["code_challenge_method"] == ["S256"], q
            code = secrets.token_urlsafe(16)
            codes[code] = (q["code_challenge"][0], q["redirect_uri"][0])
            state = "tampered" if os.environ.get("TAMPER") == "1" else q["state"][0]
            back = q["redirect_uri"][0] + "?" + urllib.parse.urlencode({"code": code, "state": state})
            self.send_response(302); self.send_header("Location", back); self.end_headers(); return
        self.send_json(404, {})
    def do_POST(self):
        form = urllib.parse.parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
        f = lambda n: form.get(n, [""])[0]
        grant = codes.pop(f("code"), None)
        proof = b64(hashlib.sha256(f("code_verifier").encode()).digest())
        if not (grant and grant[0] == proof and grant[1] == f("redirect_uri") and f("client_id") == CLIENT and f("client_secret") == SECRET):
            return self.send_json(400, {"error": "invalid_grant"})
        token = jwt.encode({"iss": ISSUER, "aud": "cdp", "sub": "ada@example.org", "exp": int(time.time()) + 300, "roles": ["operator"], "customers": ["*"]},
                           key, algorithm="EdDSA", headers={"kid": "k1"})
        self.send_json(200, {"access_token": token, "expires_in": 300})

threading.Thread(target=ThreadingHTTPServer(("127.0.0.1", IDP_PORT), Idp).serve_forever, daemon=True).start()

env = dict(os.environ, CDP_OIDC_CLIENT_SECRET=SECRET, CDP_CONTROL_URL=os.environ.get("CDP_IT_PG_URL", "postgres://platform:platform@localhost:5432/platform_test"),
           CDP_CONTROL_SCHEMA="cdp_oidc_smoke", CDP_OIDC_CUSTOMERS_CLAIM="customers")
server = subprocess.Popen([BIN, "serve", "--listen", f"127.0.0.1:{API_PORT}", "--oidc-issuer", ISSUER, "--oidc-audience", "cdp",
                           "--oidc-client-id", CLIENT], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
base = f"http://127.0.0.1:{API_PORT}/console"
for _ in range(100):
    try:
        urllib.request.urlopen(f"http://127.0.0.1:{API_PORT}/healthz"); break
    except Exception:
        time.sleep(0.1)
else:
    server.kill(); sys.exit("server did not start: " + server.stderr.read().decode())

def shot(page, name):
    if shots:
        os.makedirs(shots, exist_ok=True); page.screenshot(path=os.path.join(shots, name + ".png"), full_page=True)

ok = False
try:
    with sync_playwright() as p:
        browser = p.chromium.launch(executable_path=CHROME, args=["--no-sandbox", "--proxy-bypass-list=*"])
        page = browser.new_page(viewport={"width": 1100, "height": 700})
        problems = []
        page.on("pageerror", lambda e: problems.append(str(e)))
        page.goto(base)
        page.wait_for_selector('button:has-text("Sign in with your organisation account")')
        shot(page, "oidc-login")
        page.click('button:has-text("Sign in with your organisation account")')
        page.wait_for_selector("#who:has-text('ada@example.org (operator)')", timeout=10000)
        assert page.url.rstrip("/").endswith("/console") or "/console#" in page.url, page.url
        assert "code=" not in page.url, "the code must be removed from the address bar: " + page.url
        shot(page, "oidc-signed-in")
        # An operator sees the client pages but not the controls that need more: no builder, no
        # keys to make, no agent enrolment, no approvals, and no platform pages.
        page.goto(base + "#/overview")
        page.wait_for_selector("h1:text-is('Overview')")
        menu = page.locator("#nav a").all_inner_texts()
        assert "Pipeline builder" not in menu and "Runs" in menu, menu
        assert page.locator("#viewas").is_hidden(), "an operator has no platform admin view"
        page.goto(base + "#/access")
        page.wait_for_selector("h1:text-is('Team and API keys')")
        assert page.locator("button:has-text('Create key')").count() == 0, "an operator must not see Create key"
        page.goto(base + "#/runtime")
        page.wait_for_selector("h1:text-is('Where it runs')")
        assert page.locator("button:has-text('Create enrolment key')").count() == 0, "an operator must not enrol agents"
        page.goto(base + "#/governance")
        page.wait_for_selector("h1:text-is('Approvals and requests')")
        assert page.locator("button:has-text('Approve')").count() == 0, "an operator must not see Approve"
        page.goto(base + "#/clients")
        page.wait_for_selector("text=This page is for platform administrators.")
        page.click("text=sign out")
        page.wait_for_selector('button:has-text("Sign in with your organisation account")')
        # A state that does not match is refused and no token is kept.
        os.environ["TAMPER"] = "1"
        page.click('button:has-text("Sign in with your organisation account")')
        page.wait_for_selector(".msg.err:has-text('did not match')", timeout=10000)
        shot(page, "oidc-refused")
        assert page.evaluate("sessionStorage.getItem('cdp-token')") is None
        assert not problems, problems
        # A token whose customers claim names one customer works in that customer only, whatever
        # the request asks for, and cannot reach the platform's own account routes.
        def api(path, claim, role="engineer"):
            tok = jwt.encode({"iss": ISSUER, "aud": "cdp", "sub": "bob@example.org", "exp": int(time.time()) + 300,
                              "roles": [role], "customers": claim}, key, algorithm="EdDSA", headers={"kid": "k1"})
            req = urllib.request.Request(f"http://127.0.0.1:{API_PORT}{path}", headers={"Authorization": "Bearer " + tok})
            try:
                return urllib.request.urlopen(req).status
            except urllib.error.HTTPError as e:
                return e.code
        assert api("/v1/pipelines?workspace=acme", ["acme"]) == 200
        assert api("/v1/pipelines?workspace=globex", ["acme"]) == 403, "another customer is refused"
        assert api("/v1/pipelines?workspace=acme", ["globex"]) == 403, "a claim for another customer does not grant acme"
        assert api("/v1/accounts", ["acme"], "admin") == 403, "a customer token never reaches the account routes"
        assert api("/v1/pipelines?workspace=globex", ["acme", "globex"]) == 200
        assert api("/v1/pipelines?workspace=globex", []) == 403, "an empty claim grants nothing"
        ok = True
        browser.close()
finally:
    server.kill()
print("oidc console sign-in, operator view and customer claim ok" if ok else "FAILED")
sys.exit(0 if ok else 1)
