# Client libraries

Small clients for the platform's ingestion API, one per language, none with dependencies.
Each queues events and customers, sends them in batches (500 by default, at most 1000), and
behaves the same way:

- **Idempotent retries.** Each event gets an `id` and a `ts` when it has none, so a batch that
  is sent again is recognised by the platform and counted once.
- **Retries.** A 429 or 5xx answer, a timeout or a dropped connection is retried up to four
  times with a growing wait (the server's `Retry-After` when it sends one). Any other 4xx answer
  is raised at once, because sending it again cannot help.
- **Nothing is lost on failure.** A batch that could not be sent stays queued; call `flush`
  again after fixing the cause.
- **The key stays secret.** It is never shown by `repr`, `toString` or `JSON.stringify` of the
  client.

Use a write key (created in the console or with `POST /v1/write-keys`) for event collection; it
may only write to its own workspace and the event types it allows.

| Language | Folder | Needs | Test |
|---|---|---|---|
| Python | `python/` | 3.9+ | `python3 -m unittest discover -s tests -t .` |
| JavaScript | `javascript/` | Node 18+ | `node --test test/*.test.js` |
| Java | `java/` | JDK 17+ | see `.github/workflows/ci.yml` |

```python
from cdp_client import Client
with Client("https://cdp.example.com", write_key, workspace="acme") as c:
    c.track("user-1", "order_completed", {"total": 42})
    c.identify("user-1", {"email": "a@example.com"})
```

```javascript
import { Client } from '@cdp/client';
const c = new Client('https://cdp.example.com', writeKey, { workspace: 'acme' });
await c.track('user-1', 'order_completed', { total: 42 });
await c.flush();
```

```java
Client c = new Client("https://cdp.example.com", writeKey).workspace("acme");
c.track("user-1", "order_completed", Map.of("total", 42));
c.flush();
```

## What is tested, and what is not

Each client is tested against a local fake server that checks the path, the key, the batching,
the retry behaviour and that a retry resends the same ids. Each was also run once by hand against a
platform started on loopback (sending the same event ids twice stored them once). They have not
been run against a deployed platform with a real write key from another machine, and none is
published to PyPI, npm or Maven Central.
