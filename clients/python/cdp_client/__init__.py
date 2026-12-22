"""Client for the platform's ingestion API (E32-3). Standard library only.

    from cdp_client import Client
    client = Client("https://cdp.example.com", write_key, workspace="acme")
    client.track("user-1", "order_completed", {"total": 42})
    client.identify("user-1", {"email": "a@example.com"})
    client.flush()          # or use `with Client(...) as client:`

Each event is given an id and a time when it has none, so a retried batch is recognised by the
platform and counted once. 429 and 5xx answers and connection failures are retried with a
growing wait (the server's Retry-After when it sends one); other 4xx answers are not.
"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from typing import Any, Callable

__all__ = ["Client", "CdpError"]

MAX_BATCH = 1000


class CdpError(Exception):
    """A request the platform refused, or that kept failing."""

    def __init__(self, message: str, status: int | None = None, body: Any = None):
        super().__init__(message)
        self.status = status
        self.body = body


class Client:
    def __init__(
        self,
        base_url: str,
        token: str,
        workspace: str | None = None,
        batch_size: int = 500,
        max_retries: int = 4,
        timeout: float = 30.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if not 1 <= batch_size <= MAX_BATCH:
            raise ValueError(f"batch_size must be 1 to {MAX_BATCH}")
        self.base_url = base_url.rstrip("/")
        self._token = token
        self.workspace = workspace
        self.batch_size = batch_size
        self.max_retries = max_retries
        self.timeout = timeout
        self._sleep = sleep
        self._events: list[dict[str, Any]] = []
        self._profiles: list[dict[str, Any]] = []

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, *exc: object) -> None:
        if exc[0] is None:
            self.flush()

    def __repr__(self) -> str:  # never show the token
        return f"Client({self.base_url!r}, workspace={self.workspace!r})"

    def track(
        self,
        profile_id: str,
        event_type: str,
        properties: dict[str, Any] | None = None,
        *,
        id: str | None = None,
        ts: datetime | str | None = None,
        source: str | None = None,
    ) -> None:
        """Queues one event; a full batch is sent at once."""
        if isinstance(ts, datetime):
            ts = (ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)).isoformat()
        event: dict[str, Any] = {
            "profile_id": profile_id,
            "type": event_type,
            "properties": properties or {},
            "id": id or str(uuid.uuid4()),
            "ts": ts or datetime.now(timezone.utc).isoformat(),
        }
        if source:
            event["source"] = source
        self._events.append(event)
        if len(self._events) >= self.batch_size:
            self._send_events()

    def identify(self, profile_id: str, attributes: dict[str, Any]) -> None:
        """Queues a customer's attributes; a full batch is sent at once."""
        self._profiles.append({"id": profile_id, "attributes": attributes})
        if len(self._profiles) >= self.batch_size:
            self._send_profiles()

    def flush(self) -> None:
        """Sends everything queued."""
        self._send_events()
        self._send_profiles()

    def _send_events(self) -> None:
        while self._events:
            batch, self._events = self._events[: self.batch_size], self._events[self.batch_size :]
            try:
                self._post("/v1/events", {"events": batch})
            except Exception:
                self._events = batch + self._events  # keep them for another try
                raise

    def _send_profiles(self) -> None:
        while self._profiles:
            batch, self._profiles = self._profiles[: self.batch_size], self._profiles[self.batch_size :]
            try:
                self._post("/v1/customers/batch", {"profiles": batch})
            except Exception:
                self._profiles = batch + self._profiles
                raise

    def _post(self, path: str, document: dict[str, Any]) -> Any:
        query = {"workspace": self.workspace} if self.workspace else {}
        url = self.base_url + path + ("?" + urllib.parse.urlencode(query) if query else "")
        data = json.dumps(document).encode()
        last: CdpError | None = None
        for attempt in range(self.max_retries + 1):
            request = urllib.request.Request(
                url,
                data=data,
                method="POST",
                headers={"Authorization": f"Bearer {self._token}", "Content-Type": "application/json"},
            )
            wait = min(30.0, 0.5 * (2**attempt))
            try:
                with urllib.request.urlopen(request, timeout=self.timeout) as response:
                    text = response.read().decode()
                    return json.loads(text) if text else None
            except urllib.error.HTTPError as e:
                body = e.read().decode(errors="replace")
                try:
                    parsed = json.loads(body)
                except ValueError:
                    parsed = body
                last = CdpError(f"{path}: HTTP {e.code}", e.code, parsed)
                if e.code != 429 and e.code < 500:
                    raise last from None
                retry_after = e.headers.get("Retry-After")
                if retry_after and retry_after.isdigit():
                    wait = min(60.0, float(retry_after))
            except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
                last = CdpError(f"{path}: {e}")
            if attempt < self.max_retries:
                self._sleep(wait)
        assert last is not None
        raise last
