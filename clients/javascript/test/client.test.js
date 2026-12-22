import assert from 'node:assert/strict';
import http from 'node:http';
import { test } from 'node:test';
import { CdpError, Client } from '../index.js';

async function serve(script = []) {
  const requests = [];
  const server = http.createServer((req, res) => {
    let data = '';
    req.on('data', (c) => { data += c; });
    req.on('end', () => {
      requests.push({ path: req.url, auth: req.headers.authorization, body: JSON.parse(data) });
      const [status, headers] = script.length ? script.shift() : [200, {}];
      res.writeHead(status, headers);
      res.end(status < 300 ? '{"ok":true}' : '{"error":"no"}');
    });
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  return { url: `http://127.0.0.1:${server.address().port}`, requests, close: () => server.close() };
}

test('events are batched with ids and times and the key is sent', async () => {
  const s = await serve();
  const c = new Client(s.url, 'k1', { workspace: 'acme', batchSize: 2 });
  for (let i = 0; i < 5; i += 1) await c.track(`p${i}`, 'visit', { n: i });
  assert.equal(s.requests.length, 2);
  await c.flush();
  assert.equal(s.requests.length, 3);
  const first = s.requests[0];
  assert.equal(first.path, '/v1/events?workspace=acme');
  assert.equal(first.auth, 'Bearer k1');
  assert.equal(first.body.events.length, 2);
  assert.ok(first.body.events[0].id && first.body.events[0].ts);
  assert.deepEqual([first.body.events[0].profile_id, first.body.events[0].type], ['p0', 'visit']);
  s.close();
});

test('a retry resends the same ids and honours Retry-After', async () => {
  const s = await serve([[503, {}], [429, { 'Retry-After': '2' }], [200, {}]]);
  const waits = [];
  const c = new Client(s.url, 'k', { sleep: async (ms) => { waits.push(ms); } });
  await c.track('p', 'visit', {}, { id: 'e1', ts: '2026-01-01T00:00:00+00:00' });
  await c.flush();
  assert.equal(s.requests.length, 3);
  assert.deepEqual(s.requests[1].body, s.requests[0].body);
  assert.deepEqual(waits, [500, 2000]);
  s.close();
});

test('a refusal is not retried and keeps the events', async () => {
  const s = await serve([[422, {}]]);
  const c = new Client(s.url, 'k', { sleep: async () => {} });
  await c.track('p', 'visit');
  await assert.rejects(() => c.flush(), (e) => e instanceof CdpError && e.status === 422);
  assert.equal(s.requests.length, 1);
  await c.flush();
  assert.equal(s.requests.length, 2);
  s.close();
});

test('it gives up after the retries and never shows the token', async () => {
  const s = await serve(Array(10).fill([500, {}]));
  const c = new Client(s.url, 'secret-token', { maxRetries: 2, sleep: async () => {} });
  await c.track('p', 'visit');
  await assert.rejects(() => c.flush(), CdpError);
  assert.equal(s.requests.length, 3);
  assert.ok(!JSON.stringify(c).includes('secret-token'));
  s.close();
});

test('customers go to the batch route and the batch size is checked', async () => {
  const s = await serve();
  const c = new Client(s.url, 'k');
  await c.identify('u1', { email: 'a@example.com' });
  await c.flush();
  assert.equal(s.requests[0].path, '/v1/customers/batch');
  assert.deepEqual(s.requests[0].body, { profiles: [{ id: 'u1', attributes: { email: 'a@example.com' } }] });
  assert.throws(() => new Client(s.url, 'k', { batchSize: 0 }), RangeError);
  assert.throws(() => new Client(s.url, 'k', { batchSize: 1001 }), RangeError);
  s.close();
});
