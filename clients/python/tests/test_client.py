import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

from cdp_client import CdpError, Client


class Server:
    """A local server that answers from a script of (status, headers) and records requests."""

    def __init__(self, script):
        self.script = list(script)
        self.requests = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                outer.requests.append((self.path, self.headers.get("Authorization"), json.loads(body)))
                status, headers = outer.script.pop(0) if outer.script else (200, {})
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(b'{"ok":true}' if status < 300 else b'{"error":"no"}')

            def log_message(self, *a):
                pass

        self.httpd = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_port}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self):
        self.httpd.shutdown()


class ClientTest(unittest.TestCase):
    def test_events_are_batched_with_ids_and_times_and_the_key_is_sent(self):
        s = Server([])
        self.addCleanup(s.close)
        with Client(s.url, "k1", workspace="acme", batch_size=2) as c:
            for i in range(5):
                c.track(f"p{i}", "visit", {"n": i})
            self.assertEqual(len(s.requests), 2, "two full batches went out at once")
        self.assertEqual(len(s.requests), 3, "the rest went on exit")
        path, auth, body = s.requests[0]
        self.assertEqual(path, "/v1/events?workspace=acme")
        self.assertEqual(auth, "Bearer k1")
        self.assertEqual(len(body["events"]), 2)
        e = body["events"][0]
        self.assertTrue(e["id"] and e["ts"], "an id and a time are added")
        self.assertEqual((e["profile_id"], e["type"], e["properties"]), ("p0", "visit", {"n": 0}))

    def test_a_retry_resends_the_same_ids(self):
        s = Server([(503, {}), (429, {"Retry-After": "2"}), (200, {})])
        self.addCleanup(s.close)
        waits = []
        c = Client(s.url, "k", sleep=waits.append)
        c.track("p", "visit", id="e1", ts="2026-01-01T00:00:00+00:00")
        c.flush()
        self.assertEqual(len(s.requests), 3)
        self.assertTrue(all(r[2] == s.requests[0][2] for r in s.requests))
        self.assertEqual(waits, [0.5, 2.0], "growing wait, then the server's Retry-After")

    def test_a_refusal_is_not_retried_and_keeps_the_events(self):
        s = Server([(422, {})])
        self.addCleanup(s.close)
        c = Client(s.url, "k", sleep=lambda _: None)
        c.track("p", "visit")
        with self.assertRaises(CdpError) as caught:
            c.flush()
        self.assertEqual(caught.exception.status, 422)
        self.assertEqual(len(s.requests), 1)
        c.flush()  # the event is still queued and goes again
        self.assertEqual(len(s.requests), 2)

    def test_it_gives_up_after_the_retries_and_hides_the_token(self):
        s = Server([(500, {})] * 10)
        self.addCleanup(s.close)
        c = Client(s.url, "secret-token", max_retries=2, sleep=lambda _: None)
        c.track("p", "visit")
        with self.assertRaises(CdpError):
            c.flush()
        self.assertEqual(len(s.requests), 3)
        self.assertNotIn("secret-token", repr(c))

    def test_customers_are_sent_to_the_batch_route(self):
        s = Server([])
        self.addCleanup(s.close)
        c = Client(s.url, "k")
        c.identify("u1", {"email": "a@example.com"})
        c.flush()
        path, _, body = s.requests[0]
        self.assertEqual(path, "/v1/customers/batch")
        self.assertEqual(body, {"profiles": [{"id": "u1", "attributes": {"email": "a@example.com"}}]})

    def test_batch_size_is_checked(self):
        with self.assertRaises(ValueError):
            Client("http://x", "k", batch_size=0)
        with self.assertRaises(ValueError):
            Client("http://x", "k", batch_size=1001)


if __name__ == "__main__":
    unittest.main()
