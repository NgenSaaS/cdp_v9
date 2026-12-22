// Client for the platform's ingestion API (E32-4). No dependencies; needs Node 18 or later (fetch).
//
//   import { Client } from '@cdp/client';
//   const client = new Client('https://cdp.example.com', writeKey, { workspace: 'acme' });
//   client.track('user-1', 'order_completed', { total: 42 });
//   client.identify('user-1', { email: 'a@example.com' });
//   await client.flush();
//
// Each event gets an id and a time when it has none, so a retried batch is recognised by the
// platform and counted once. 429 and 5xx answers and network failures are retried with a growing
// wait (the server's Retry-After when it sends one); other 4xx answers are not.

import { randomUUID } from 'node:crypto';

const MAX_BATCH = 1000;

export class CdpError extends Error {
  constructor(message, status = null, body = null) {
    super(message);
    this.name = 'CdpError';
    this.status = status;
    this.body = body;
  }
}

export class Client {
  #token;
  #events = [];
  #profiles = [];

  constructor(baseUrl, token, { workspace = null, batchSize = 500, maxRetries = 4, timeoutMs = 30000, sleep = (ms) => new Promise((r) => setTimeout(r, ms)) } = {}) {
    if (!Number.isInteger(batchSize) || batchSize < 1 || batchSize > MAX_BATCH) {
      throw new RangeError(`batchSize must be 1 to ${MAX_BATCH}`);
    }
    this.baseUrl = baseUrl.replace(/\/+$/, '');
    this.#token = token;
    this.workspace = workspace;
    this.batchSize = batchSize;
    this.maxRetries = maxRetries;
    this.timeoutMs = timeoutMs;
    this.sleep = sleep;
  }

  // Never show the token when the client is logged.
  toJSON() { return { baseUrl: this.baseUrl, workspace: this.workspace }; }
  [Symbol.for('nodejs.util.inspect.custom')]() { return `Client(${this.baseUrl}, workspace=${this.workspace})`; }

  // Queues one event; a full batch is sent at once (await the result to see a failure).
  async track(profileId, type, properties = {}, { id = null, ts = null, source = null } = {}) {
    const event = {
      profile_id: profileId,
      type,
      properties,
      id: id ?? randomUUID(),
      ts: ts instanceof Date ? ts.toISOString() : (ts ?? new Date().toISOString()),
    };
    if (source) event.source = source;
    this.#events.push(event);
    if (this.#events.length >= this.batchSize) await this.#sendEvents();
  }

  // Queues a customer's attributes; a full batch is sent at once.
  async identify(profileId, attributes) {
    this.#profiles.push({ id: profileId, attributes });
    if (this.#profiles.length >= this.batchSize) await this.#sendProfiles();
  }

  // Sends everything queued.
  async flush() {
    await this.#sendEvents();
    await this.#sendProfiles();
  }

  async #sendEvents() {
    while (this.#events.length) {
      const batch = this.#events.splice(0, this.batchSize);
      try { await this.#post('/v1/events', { events: batch }); } catch (e) { this.#events.unshift(...batch); throw e; }
    }
  }

  async #sendProfiles() {
    while (this.#profiles.length) {
      const batch = this.#profiles.splice(0, this.batchSize);
      try { await this.#post('/v1/customers/batch', { profiles: batch }); } catch (e) { this.#profiles.unshift(...batch); throw e; }
    }
  }

  async #post(path, document) {
    const query = this.workspace ? `?workspace=${encodeURIComponent(this.workspace)}` : '';
    const body = JSON.stringify(document);
    let last = null;
    for (let attempt = 0; attempt <= this.maxRetries; attempt += 1) {
      let waitMs = Math.min(30000, 500 * 2 ** attempt);
      try {
        const response = await fetch(this.baseUrl + path + query, {
          method: 'POST',
          headers: { Authorization: `Bearer ${this.#token}`, 'Content-Type': 'application/json' },
          body,
          signal: AbortSignal.timeout(this.timeoutMs),
        });
        const text = await response.text();
        let parsed = text;
        try { parsed = text ? JSON.parse(text) : null; } catch { /* keep the text */ }
        if (response.ok) return parsed;
        last = new CdpError(`${path}: HTTP ${response.status}`, response.status, parsed);
        if (response.status !== 429 && response.status < 500) throw last;
        const retryAfter = response.headers.get('retry-after');
        if (retryAfter && /^\d+$/.test(retryAfter)) waitMs = Math.min(60000, Number(retryAfter) * 1000);
      } catch (e) {
        if (e instanceof CdpError && e.status !== null && e.status !== 429 && e.status < 500) throw e;
        last = e instanceof CdpError ? e : new CdpError(`${path}: ${e.message}`);
      }
      if (attempt < this.maxRetries) await this.sleep(waitMs);
    }
    throw last;
  }
}
