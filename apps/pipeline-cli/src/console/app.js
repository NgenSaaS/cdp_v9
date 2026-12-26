'use strict';
// The console talks to the same /v1 API as every other client. Nothing from
// the API is ever put into the page as HTML: only text nodes.
const view = document.getElementById('view');
let token = null;
try { token = sessionStorage.getItem('cdp-token'); } catch (e) { token = null; }
let role = null;
let timer = null;

// Theme: a saved choice wins, otherwise follow the operating system.
(function theme() {
  const root = document.documentElement;
  const btn = document.getElementById('theme');
  let saved = null;
  try { saved = localStorage.getItem('cdp-theme'); } catch (e) { saved = null; }
  const system = () => (window.matchMedia && matchMedia('(prefers-color-scheme: light)').matches ? 'light' : 'dark');
  const apply = (t) => {
    root.dataset.theme = t;
    if (btn) btn.textContent = t === 'dark' ? 'Light mode' : 'Dark mode';
  };
  apply(saved === 'light' || saved === 'dark' ? saved : system());
  if (btn) btn.addEventListener('click', () => {
    const next = root.dataset.theme === 'dark' ? 'light' : 'dark';
    apply(next);
    try { localStorage.setItem('cdp-theme', next); } catch (e) { /* private mode: keep for this page only */ }
  });
})();

// Force-directed layout for the identity graph. Linked nodes pull together, every pair of nodes
// pushes apart, and the pinned node (the current profile) stays at the origin. It starts from a
// circle in the order given and runs a fixed number of steps, so the same graph always lays out
// the same way, and a last pass keeps every pair at least MIN apart. Returns a Map of id to [x, y].
function forceLayout(nodes, edges, pinnedId) {
  const n = nodes.length, K = 90, MIN = 46, STEPS = 250;
  const out = new Map();
  if (!n) return out;
  const index = new Map(nodes.map((nd, i) => [nd.id, i]));
  const pin = pinnedId != null && index.has(pinnedId) ? index.get(pinnedId) : -1;
  const x = new Float64Array(n), y = new Float64Array(n);
  const radius = K * Math.max(1.5, Math.sqrt(n) / 1.5);
  nodes.forEach((nd, i) => {
    const angle = (2 * Math.PI * i) / n, r = radius * (1 + 0.12 * (i % 3));
    x[i] = i === pin ? 0 : r * Math.cos(angle);
    y[i] = i === pin ? 0 : r * Math.sin(angle);
  });
  const links = [];
  for (const e of edges) if (index.has(e.from) && index.has(e.to)) links.push([index.get(e.from), index.get(e.to)]);
  const dx = new Float64Array(n), dy = new Float64Array(n);
  for (let step = 0; step < STEPS; step++) {
    dx.fill(0); dy.fill(0);
    for (let i = 0; i < n; i++) for (let j = i + 1; j < n; j++) {
      let ex = x[i] - x[j], ey = y[i] - y[j], d = Math.hypot(ex, ey);
      if (d < 0.01) { ex = 0.01 * (1 + (i % 5)); ey = 0.01 * (1 + (j % 7)); d = Math.hypot(ex, ey); }
      const f = (K * K) / d;
      dx[i] += (ex / d) * f; dy[i] += (ey / d) * f; dx[j] -= (ex / d) * f; dy[j] -= (ey / d) * f;
    }
    for (const [a, b] of links) {
      const ex = x[a] - x[b], ey = y[a] - y[b], d = Math.max(Math.hypot(ex, ey), 0.01);
      const f = (d * d) / K;
      dx[a] -= (ex / d) * f; dy[a] -= (ey / d) * f; dx[b] += (ex / d) * f; dy[b] += (ey / d) * f;
    }
    const heat = K * (1 - step / STEPS) + 0.5;
    for (let i = 0; i < n; i++) {
      if (i === pin) continue;
      dx[i] -= x[i] * 0.5; dy[i] -= y[i] * 0.5; // a weak pull to the middle keeps separate parts together
      const d = Math.hypot(dx[i], dy[i]);
      if (d > 0) { const m = Math.min(d, heat) / d; x[i] += dx[i] * m; y[i] += dy[i] * m; }
    }
  }
  for (let pass = 0; pass < 60; pass++) {
    let moved = false;
    for (let i = 0; i < n; i++) for (let j = i + 1; j < n; j++) {
      let ex = x[i] - x[j], ey = y[i] - y[j], d = Math.hypot(ex, ey);
      if (d >= MIN) continue;
      if (d < 0.01) { ex = Math.cos(i + 1); ey = Math.sin(j + 1); d = 1; }
      const push = (MIN - d) / 2 + 0.01, ux = ex / d, uy = ey / d;
      if (i !== pin && j !== pin) { x[i] += ux * push; y[i] += uy * push; x[j] -= ux * push; y[j] -= uy * push; }
      else if (i === pin) { x[j] -= ux * push * 2; y[j] -= uy * push * 2; }
      else { x[i] += ux * push * 2; y[i] += uy * push * 2; }
      moved = true;
    }
    if (!moved) break;
  }
  nodes.forEach((nd, i) => out.set(nd.id, [x[i], y[i]]));
  return out;
}

function h(tag, attrs, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (k === 'class') el.className = v;
    else if (k.startsWith('on')) el.addEventListener(k.slice(2), v);
    else if (v !== false && v != null) el.setAttribute(k, v === true ? '' : v);
  }
  for (const c of children.flat()) {
    if (c == null || c === false) continue;
    el.append(c.nodeType ? c : document.createTextNode(String(c)));
  }
  return el;
}
const badge = (state) => h('span', { class: 'badge ' + state }, state);
const when = (t) => (t ? t.replace('T', ' ').replace(/\.\d+/, '').replace('+00:00', ' UTC') : '');
const n = (v) => (v == null ? '' : Number(v).toLocaleString());

class ApiError extends Error {
  constructor(status, diagnostics) {
    super(diagnostics.map((d) => (d.code ? d.code + ': ' : '') + d.message).join('\n'));
    this.status = status;
  }
}

async function call(method, path, body, raw) {
  const headers = {};
  if (token) headers.Authorization = 'Bearer ' + token;
  const response = await fetch(path, { method, headers, body });
  if (!response.ok) {
    let diagnostics = [{ message: response.status + ' ' + response.statusText }];
    try { const j = await response.json(); if (j.diagnostics) diagnostics = j.diagnostics; } catch (e) { /* not JSON */ }
    // PLAT-API-404 means no such route (a missing record has its own code), so the console is
    // newer than the platform it is talking to.
    if (diagnostics.some((d) => d.code === 'PLAT-API-404') && path.startsWith('/v1/')) {
      diagnostics = [{ message: 'This platform version does not have this feature (' + method + ' ' + path.split('?')[0] + '). Upgrade the platform to the version this console was built with.' }];
    }
    throw new ApiError(response.status, diagnostics);
  }
  return raw ? response : response.json();
}
const get = (p) => call('GET', p);
const post = (p, body) => call('POST', p, body == null ? '' : body);

function forget() {
  token = null;
  try { sessionStorage.removeItem('cdp-token'); } catch (e) { /* ignore */ }
}
function signOut() { forget(); route(); }

// --- browser sign-in (authorization code with PKCE) -------------------------

const b64url = (bytes) => btoa(String.fromCharCode(...bytes)).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
const randomText = (bytes) => b64url(crypto.getRandomValues(new Uint8Array(bytes)));

async function oidcInfo() {
  try {
    const r = await fetch('/console/oidc');
    if (!r.ok) return null;
    const info = await r.json();
    return info.enabled ? info : null;
  } catch (e) { return null; }
}

async function beginSignIn(info) {
  const verifier = randomText(48);
  const state = randomText(24);
  try { sessionStorage.setItem('cdp-oidc', JSON.stringify({ verifier, state })); } catch (e) { throw new Error('this browser will not keep the sign-in state'); }
  const challenge = b64url(new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(verifier))));
  const query = new URLSearchParams({
    response_type: 'code', client_id: info.client_id, redirect_uri: location.origin + '/console',
    scope: info.scope, state, code_challenge: challenge, code_challenge_method: 'S256',
  });
  const base = info.authorization_endpoint;
  location.assign(base + (base.includes('?') ? '&' : '?') + query.toString());
}

// On the way back from the provider: checks the state, trades the code for a
// token through the server, and keeps the token like a pasted one. Returns an
// error message, or null.
async function finishSignIn() {
  const query = new URLSearchParams(location.search);
  if (!query.has('code') && !query.has('error')) return null;
  history.replaceState(null, '', location.pathname + location.hash);
  let saved = null;
  try { saved = JSON.parse(sessionStorage.getItem('cdp-oidc')); sessionStorage.removeItem('cdp-oidc'); } catch (e) { saved = null; }
  if (query.has('error')) return 'The identity provider refused the sign-in: ' + query.get('error') + (query.get('error_description') ? ' (' + query.get('error_description') + ')' : '');
  if (!saved || saved.state !== query.get('state')) return 'The sign-in did not match this browser tab. Start again.';
  try {
    const response = await fetch('/console/oidc/token', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ code: query.get('code'), code_verifier: saved.verifier, redirect_uri: location.origin + '/console' }) });
    const body = await response.json();
    if (!response.ok) return (body.diagnostics || [{ message: 'sign-in failed' }]).map((d) => d.message).join('\n');
    token = body.access_token;
    try { sessionStorage.setItem('cdp-token', token); } catch (e) { /* ignore */ }
    return null;
  } catch (e) { return 'Sign-in failed: ' + e.message; }
}

async function login(message) {
  const info = await oidcInfo();
  const input = h('input', { type: 'password', placeholder: 'API token or OIDC access token', autocomplete: 'off' });
  const go = () => {
    token = input.value.trim();
    try { sessionStorage.setItem('cdp-token', token); } catch (e) { /* ignore */ }
    start();
  };
  input.addEventListener('keydown', (e) => { if (e.key === 'Enter') go(); });
  view.replaceChildren(h('div', { class: 'login' },
    h('h1', {}, 'Sign in'),
    message ? h('div', { class: 'error' }, message) : null,
    info ? h('div', { class: 'row' }, h('button', { class: 'primary', onclick: () => beginSignIn(info).catch((e) => login(e.message)) }, 'Sign in with your organisation account')) : null,
    h('p', { class: 'mute' }, info ? 'Or paste a bearer token. It is kept for this tab only.' : 'Paste a bearer token. It is kept for this tab only.'),
    input, h('div', { class: 'row' }, h('button', { class: info ? '' : 'primary', onclick: go }, 'Sign in with token'))));
  input.focus();
}

const can = (least) => ['viewer', 'operator', 'engineer', 'admin'].indexOf(role) >= ['viewer', 'operator', 'engineer', 'admin'].indexOf(least);

function table(headers, rows, onclick) {
  const t = h('table', { class: 'rt' }, h('thead', {}, h('tr', {}, headers.map((x) => h('th', {}, x)))),
    h('tbody', {}, rows.map((r) => {
      const tr = h('tr', onclick ? { class: 'click' } : {}, r.cells.map((c, i) => h('td', { 'data-l': headers[i] }, c)));
      if (onclick) {
        tr.tabIndex = 0;
        tr.addEventListener('click', () => onclick(r));
        tr.addEventListener('keydown', (e) => { if (e.key === 'Enter') onclick(r); });
      }
      return tr;
    })));
  return h('div', { class: 'pn' }, h('div', { class: 'twrap' }, t));
}

function showError(error) {
  view.replaceChildren(h('div', { class: 'error' }, error.message),
    h('div', { class: 'row' }, h('button', { onclick: route }, 'Retry')));
}

function loading() {
  view.replaceChildren(h('div', { class: 'sk', style: 'width:30%;height:26px' }), h('div', { class: 'sk', style: 'width:100%;height:96px' }), h('div', { class: 'sk', style: 'width:100%;height:160px' }));
}

// --- runs -----------------------------------------------------------------

const STATE_GROUPS = { all: null, active: ['queued', 'running', 'retrying'], failed: ['failed', 'dead'], succeeded: ['succeeded'] };

async function runsView(filter) {
  const q = filter ? '?pipeline=' + encodeURIComponent(filter) + '&limit=100' : '?limit=100';
  const runs = await get(ws('/v1/runs' + q));
  const box = h('input', { type: 'text', placeholder: 'Filter by pipeline (Enter)', value: filter || '', 'aria-label': 'Filter by pipeline' });
  box.addEventListener('keydown', (e) => { if (e.key === 'Enter') location.hash = '#/runs' + (box.value ? '/?p=' + encodeURIComponent(box.value) : ''); });
  const list = h('div', {});
  let group = 'all';
  const draw = () => {
    const keep = STATE_GROUPS[group];
    const rows = runs.filter((r) => !keep || keep.includes(r.state));
    list.replaceChildren(rows.length
      ? table(['Run', 'Pipeline', 'State', 'Rows read', 'Rows written', 'Started', 'Reason'],
        rows.map((r) => ({ id: r.id, cells: ['#' + r.id, r.pipeline + ' v' + r.version, badge(r.state), n(r.rows_read), n(r.rows_written), when(r.started_at || r.created_at), r.reason] })),
        (r) => { location.hash = '#/run/' + r.id; })
      : h('div', { class: 'empty' }, runs.length ? 'No runs in this state.' : 'No runs yet. Register a pipeline and start one with the CLI or the API.'));
  };
  const seg = h('div', { class: 'seg', role: 'group', 'aria-label': 'Filter by state' }, Object.keys(STATE_GROUPS).map((k) => {
    const b = h('button', { type: 'button', 'aria-pressed': k === 'all' ? 'true' : 'false', onclick: () => {
      group = k; for (const x of seg.children) x.setAttribute('aria-pressed', x === b ? 'true' : 'false'); draw();
    } }, k[0].toUpperCase() + k.slice(1));
    return b;
  }));
  view.replaceChildren(h('h1', {}, 'Runs'), h('p', { class: 'lead' }, 'Every pipeline execution, newest first. The list refreshes while anything is running.'),
    h('div', { class: 'row' }, box, seg), list);
  draw();
  // Keep the list current while anything is queued or running.
  if (runs.some((r) => ['queued', 'running', 'retrying'].includes(r.state))) timer = setTimeout(route, 3000);
}

async function evidenceFrame(id, name) {
  const response = await call('GET', '/v1/runs/' + id + '/artifacts/' + name, null, true);
  const blob = new Blob([await response.text()], { type: 'text/html' });
  // No scripts, no same-origin: the page is a document, not part of the console.
  return h('iframe', { sandbox: '', src: URL.createObjectURL(blob), title: 'Evidence' });
}

async function runLog(id) {
  // The run's log lines, oldest first; read in pages until the end.
  const lines = [];
  let after = 0;
  for (let i = 0; i < 10; i++) {
    const page = await get(ws('/v1/runs/' + id + '/logs?after=' + after + '&limit=1000'));
    lines.push(...page.lines);
    if (page.lines.length < 1000) break;
    after = page.next;
  }
  return lines;
}

async function runView(id) {
  const run = await get(ws('/v1/runs/' + id));
  const names = (run.artifacts || []).map((a) => a.name);
  let evidence = null;
  if (names.includes('evidence.json')) {
    try { evidence = await (await call('GET', '/v1/runs/' + id + '/artifacts/evidence.json', null, true)).json(); } catch (e) { evidence = null; }
  }
  const active = ['queued', 'retrying'].includes(run.state);
  const cancel = h('button', { onclick: async () => {
    if (!confirm('Cancel run #' + id + '?')) return;
    try { await post(ws('/v1/runs/' + id + '/cancel')); route(); } catch (e) { showError(e); }
  } }, 'Cancel');
  const parts = [
    h('h1', {}, 'Run #' + run.id + ' ', badge(run.state)),
    h('div', { class: 'row' }, h('a', { href: '#/pipelines/' + encodeURIComponent(run.pipeline) }, run.pipeline + ' v' + run.version),
      can('operator') && active ? cancel : null),
    run.error ? h('div', { class: 'error' }, run.error) : null,
    h('dl', {},
      h('dt', {}, 'Reason'), h('dd', {}, run.reason),
      h('dt', {}, 'Attempts'), h('dd', {}, run.attempts + ' of ' + run.max_attempts),
      h('dt', {}, 'Scheduled for'), h('dd', {}, when(run.scheduled_for)),
      h('dt', {}, 'Started'), h('dd', {}, when(run.started_at)),
      h('dt', {}, 'Finished'), h('dd', {}, when(run.finished_at)),
      h('dt', {}, 'Rows read / written'), h('dd', {}, n(run.rows_read) + ' / ' + n(run.rows_written)),
      h('dt', {}, 'Run id'), h('dd', {}, run.run_id || ''),
      run.backfill ? [h('dt', {}, 'Backfill'), h('dd', {}, run.backfill.from + ' to ' + (run.backfill.to || 'the end'))] : null,
      run.parameters ? [h('dt', {}, 'Parameters'), h('dd', {}, Object.entries(run.parameters).map(([k, v]) => k + '=' + v).join(', '))] : null),
  ];
  parts.push(h('h2', {}, 'Log'));
  let logLines = [];
  try { logLines = await runLog(id); } catch (e) { logLines = []; }
  parts.push(logLines.length
    ? h('pre', { class: 'log' }, logLines.map((l) => (l.at || '').slice(11, 19) + ' ' + (l.level || '').toUpperCase().padEnd(5) + ' ' + l.message).join('\n'))
    : h('p', { class: 'mute' }, 'No log lines yet. Runs started by a worker keep their log; a run from before logs were kept has none.'));
  if (evidence) {
    const failedRules = (evidence.quality || []).filter((r) => r.failed > 0);
    parts.push(h('h2', {}, 'Diagnosis'));
    parts.push(evidence.diagnostics && evidence.diagnostics.length
      ? table(['Severity', 'Code', 'Message'], evidence.diagnostics.map((d) => ({ cells: [d.severity || '', d.code || '', d.message || ''] })))
      : h('p', { class: 'mute' }, 'The run reported no diagnostics.'));
    if (failedRules.length) {
      parts.push(table(['Quality rule', 'Checked', 'Failed', 'Action'], failedRules.map((r) => ({ cells: [r.name, n(r.checked), n(r.failed), r.on_fail || ''] }))));
    }
    parts.push(h('h2', {}, 'Timings (ms)'));
    parts.push(table(['Stage', 'ms'], Object.entries(evidence.timings_ms || {}).map(([k, v]) => ({ cells: [k, n(v)] }))));
  }
  if (names.includes('evidence.html')) {
    parts.push(h('h2', {}, 'Evidence'));
    parts.push(await evidenceFrame(id, 'evidence.html'));
  } else if (!active && run.state !== 'running') {
    parts.push(h('p', { class: 'mute' }, 'This run left no evidence bundle.'));
  }
  if (evidence) {
    parts.push(h('h2', {}, 'evidence.json'));
    parts.push(h('pre', {}, JSON.stringify(evidence, null, 2)));
  }
  view.replaceChildren(...parts.filter(Boolean));
  if (['queued', 'running', 'retrying'].includes(run.state)) timer = setTimeout(route, 3000);
}

// --- pipelines ------------------------------------------------------------

async function pipelinesView() {
  const list = await get(ws('/v1/pipelines'));
  view.replaceChildren(h('h1', {}, 'Pipelines'),
    list.length ? table(['Pipeline', 'Version', 'Schedule', 'Next run', 'Registered'],
      list.map((p) => ({ name: p.name, cells: [p.name, 'v' + p.version, p.schedule ? p.schedule.cron + (p.schedule.enabled ? '' : ' (paused)') : 'none', p.schedule && p.schedule.enabled ? when(p.schedule.next_fire_at) : '', when(p.registered_at)] })),
      (r) => { location.hash = '#/pipelines/' + encodeURIComponent(r.name); }) : h('p', { class: 'mute' }, 'No pipelines registered.'));
}

function planGraph(ir) {
  // A left-to-right chain of the plan's operators, wrapped when long.
  const nodes = ir.nodes || [];
  const w = 150, hgt = 44, gap = 28, perRow = 6;
  const rows = Math.ceil(nodes.length / perRow) || 1;
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  svg.setAttribute('viewBox', '0 0 ' + (perRow * (w + gap)) + ' ' + (rows * (hgt + gap)));
  svg.setAttribute('width', '100%');
  const pos = {};
  nodes.forEach((node, i) => { pos[node.node_id] = { x: (i % perRow) * (w + gap) + 4, y: Math.floor(i / perRow) * (hgt + gap) + 4 }; });
  const el = (name, attrs, text) => {
    const e = document.createElementNS('http://www.w3.org/2000/svg', name);
    for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
    if (text != null) e.textContent = text;
    return e;
  };
  nodes.forEach((node) => (node.inputs || []).forEach((from) => {
    const a = pos[from], b = pos[node.node_id];
    if (a && b) svg.append(el('line', { x1: a.x + w, y1: a.y + hgt / 2, x2: b.x, y2: b.y + hgt / 2, class: 'edge' }));
  }));
  nodes.forEach((node) => {
    const p = pos[node.node_id];
    svg.append(el('rect', { x: p.x, y: p.y, width: w, height: hgt, class: 'node' }));
    svg.append(el('text', { x: p.x + 8, y: p.y + 18, 'font-weight': 600 }, node.operator));
    svg.append(el('text', { x: p.x + 8, y: p.y + 34, class: 'sub' }, (node.provenance || []).join(' ').slice(0, 24)));
  });
  return svg;
}

// A pipeline between the datasets it reads and writes (E13-2).
function pipelineLineage(name, graph) {
  const byId = Object.fromEntries(graph.datasets.map((d) => [d.id, d]));
  const reads = [...new Set(graph.edges.map((e) => e.input))].map((i) => byId[i]).filter(Boolean);
  const writes = [...new Set(graph.edges.map((e) => e.output))].map((i) => byId[i]).filter(Boolean);
  const w = 260, hgt = 34, rows = Math.max(reads.length, writes.length, 1);
  const H = rows * (hgt + 14) + 10, W = 3 * w + 120;
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
  svg.setAttribute('width', '100%');
  const el = (tag, attrs, text) => {
    const e = document.createElementNS('http://www.w3.org/2000/svg', tag);
    for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
    if (text != null) e.textContent = text;
    return e;
  };
  const box = (x, y, label, strong, href) => {
    const g = el('g', {});
    g.append(el('rect', { x, y, width: w, height: hgt, class: strong ? 'node strong' : 'node' }));
    g.append(el('text', { x: x + 8, y: y + 21 }, label.length > 34 ? '…' + label.slice(-33) : label));
    if (href) { g.style.cursor = 'pointer'; g.addEventListener('click', () => { location.hash = href; }); }
    return g;
  };
  const cy = H / 2 - hgt / 2;
  reads.forEach((d, i) => {
    const y = i * (hgt + 14) + 5;
    svg.append(el('line', { x1: w, y1: y + hgt / 2, x2: w + 60, y2: cy + hgt / 2, class: 'edge' }));
    svg.append(box(0, y, d.name, false, '#/datasets/' + d.id));
  });
  svg.append(box(w + 60, cy, name, true, null));
  writes.forEach((d, i) => {
    const y = i * (hgt + 14) + 5;
    svg.append(el('line', { x1: 2 * w + 60, y1: cy + hgt / 2, x2: 2 * w + 120, y2: y + hgt / 2, class: 'edge' }));
    svg.append(box(2 * w + 120, y, d.name, false, '#/datasets/' + d.id));
  });
  return svg;
}

async function pipelineView(name) {
  const p = await get(ws('/v1/pipelines/' + encodeURIComponent(name)));
  const doc = await get(ws('/v1/pipelines/' + encodeURIComponent(name) + '/versions/' + p.version));
  const runs = await get(ws('/v1/runs?pipeline=' + encodeURIComponent(name) + '&limit=10'));
  let plan = null, planError = null;
  try { plan = await post('/v1/plan', doc.yaml); } catch (e) { planError = e; }
  const params = h('input', { type: 'text', placeholder: 'name=value, name=value (optional)' });
  const act = (label, fn) => h('button', { onclick: async (e) => {
    e.target.disabled = true;
    try { await fn(); route(); } catch (err) { showError(err); }
  } }, label);
  const parts = [
    h('h1', {}, p.name + ' v' + p.version),
    h('dl', {},
      h('dt', {}, 'Registered'), h('dd', {}, when(p.registered_at)),
      h('dt', {}, 'Hash'), h('dd', {}, p.hash),
      h('dt', {}, 'Schedule'), h('dd', {}, p.schedule ? p.schedule.cron + ' ' + p.schedule.timezone + (p.schedule.enabled ? '' : ' (paused)') : 'none')),
  ];
  const rangeFrom = h('input', { type: 'text', placeholder: 'from (inclusive)' });
  const rangeTo = h('input', { type: 'text', placeholder: 'to (exclusive, optional)' });
  if (can('operator')) {
    parts.push(h('h2', {}, 'Actions'));
    parts.push(h('div', { class: 'row' }, params));
    parts.push(h('div', { class: 'row' },
      h('button', { class: 'primary', onclick: async (e) => {
        e.target.disabled = true;
        try {
          const pairs = params.value.split(',').map((s) => s.trim()).filter(Boolean);
          const parameters = {};
          for (const pair of pairs) { const i = pair.indexOf('='); if (i < 1) throw new Error('write parameters as name=value'); parameters[pair.slice(0, i).trim()] = pair.slice(i + 1).trim(); }
          const job = await post(ws('/v1/pipelines/' + encodeURIComponent(name) + '/runs'), JSON.stringify({ parameters }));
          location.hash = '#/run/' + job.id;
        } catch (err) { showError(err); }
      } }, 'Run now'),
      p.schedule ? (p.schedule.enabled
        ? act('Pause schedule', () => post(ws('/v1/pipelines/' + encodeURIComponent(name) + '/pause')))
        : act('Resume schedule', () => post(ws('/v1/pipelines/' + encodeURIComponent(name) + '/resume')))) : null));
  }
  {
    const mine = ((await get('/v1/backfills').catch(() => ({ requests: [] }))).requests || []).filter((r) => r.pipeline === name);
    parts.push(h('h3', {}, 'Backfill'));
    parts.push(h('p', { class: 'mute' }, 'Reloads a range of the incremental cursor without moving the live position. An administrator approves a request before the run is queued. The source must be incremental and a database sink needs keys.'));
    if (can('operator')) {
      const why = h('input', { type: 'text', placeholder: 'reason (at least 8 characters)', maxlength: '300', 'aria-label': 'Reason' });
      parts.push(h('div', { class: 'row' }, rangeFrom, rangeTo, why,
        h('button', { onclick: async (e) => {
          e.target.disabled = true;
          try {
            if (!rangeFrom.value.trim()) throw new Error('give the start of the range');
            await post('/v1/backfills', JSON.stringify({ pipeline: name, from: rangeFrom.value.trim(), to: rangeTo.value.trim() || undefined, reason: why.value.trim() }));
            route();
          } catch (err) { showError(err); e.target.disabled = false; }
        } }, 'Request backfill')));
    }
    if (mine.length) {
      parts.push(table(['Request', 'Range', 'Reason', 'Asked by', 'State', 'Run', ''], mine.map((r) => ({ cells: [
        '#' + r.id, r.from + ' to ' + (r.to || 'the end'), r.reason, r.requested_by,
        badge(r.state) , r.job_id ? h('a', { href: '#/run/' + r.job_id }, '#' + r.job_id) : (r.error || ''),
        r.state === 'pending' && can('admin') ? h('span', {},
          h('button', { class: 'primary', onclick: async (e) => { e.target.disabled = true; try { await post('/v1/backfills/' + r.id + '/decision', JSON.stringify({ approve: true })); route(); } catch (err) { showError(err); e.target.disabled = false; } } }, 'Approve'),
          h('button', { onclick: async (e) => { e.target.disabled = true; try { await post('/v1/backfills/' + r.id + '/decision', JSON.stringify({ approve: false })); route(); } catch (err) { showError(err); e.target.disabled = false; } } }, 'Reject')) : '',
      ] }))));
    }
  }
  parts.push(h('h2', {}, 'Plan'));
  if (plan) {
    parts.push(h('p', { class: 'mute' }, 'Executor ' + (plan.plan && plan.plan.executor) + ' · plan sha256:' + (plan.plan_hash || '')));
    parts.push(planGraph(plan.ir));
    parts.push(h('pre', {}, ((plan.plan && plan.plan.explain) || []).join('\n')));
  } else {
    parts.push(h('div', { class: 'error' }, planError ? planError.message : 'no plan'));
  }
  parts.push(h('h2', {}, 'Recent runs'));
  parts.push(runs.length ? table(['Run', 'State', 'Rows written', 'Started'], runs.map((r) => ({ id: r.id, cells: ['#' + r.id, badge(r.state), n(r.rows_written), when(r.started_at || r.created_at)] })), (r) => { location.hash = '#/run/' + r.id; }) : h('p', { class: 'mute' }, 'Not run yet.'));
  parts.push(h('h2', {}, 'Lineage'));
  try {
    const graph = await get(ws('/v1/pipelines/' + encodeURIComponent(name) + '/lineage'));
    parts.push(graph.edges.length ? pipelineLineage(name, graph) : h('p', { class: 'mute' }, 'No lineage recorded yet: it appears after a worker runs this pipeline.'));
  } catch (e) { parts.push(h('div', { class: 'error' }, e.message)); }
  parts.push(h('h2', {}, 'Versions'));
  const versionPanel = h('div', { 'data-role': 'version-panel' });
  const showVersion = async (v, previous) => {
    const detail = [h('h3', {}, 'v' + v.version)];
    try {
      const old = await get(ws('/v1/pipelines/' + encodeURIComponent(name) + '/versions/' + v.version));
      let explain = null;
      try { explain = await post('/v1/plan', old.yaml); } catch (e) { explain = { error: e.message }; }
      detail.push(h('h4', {}, 'Explain'));
      detail.push(explain.error ? h('div', { class: 'error' }, explain.error)
        : h('pre', {}, 'executor ' + (explain.plan && explain.plan.executor) + '\n' + ((explain.plan && explain.plan.explain) || []).join('\n')));
      if (previous) {
        const d = await get(ws('/v1/pipelines/' + encodeURIComponent(name) + '/diff?from=' + previous.version + '&to=' + v.version));
        detail.push(h('h4', {}, 'Changes since v' + previous.version + ' (+' + d.added + ' −' + d.removed + ')'));
        detail.push(d.added + d.removed === 0 ? h('p', { class: 'mute' }, 'The document is the same.')
          : h('pre', { class: 'diff' }, ...d.changes.filter((c, i, all) => c.op !== ' ' || all.slice(Math.max(0, i - 2), i + 3).some((x) => x.op !== ' '))
            .map((c) => h('div', { class: c.op === '+' ? 'add' : c.op === '-' ? 'del' : '' }, (c.op === ' ' ? '  ' : c.op + ' ') + c.line))));
      } else detail.push(h('p', { class: 'mute' }, 'The first version.'));
    } catch (e) { detail.push(h('div', { class: 'error' }, e.message)); }
    versionPanel.replaceChildren(...detail);
  };
  const vs = p.versions || [];
  parts.push(table(['Version', 'Registered', 'Hash'], vs.map((v, i) => ({ cells: ['v' + v.version, when(v.registered_at), v.hash.slice(0, 16)], version: v, previous: vs[i + 1] })),
    (r) => showVersion(r.version, r.previous)));
  parts.push(versionPanel);
  parts.push(h('h2', {}, 'Document'));
  parts.push(h('pre', {}, doc.yaml));
  view.replaceChildren(...parts.filter(Boolean));
}

// --- datasets and lineage ---------------------------------------------------

async function datasetsView() {
  const list = await get(ws('/v1/datasets'));
  view.replaceChildren(h('h1', {}, 'Datasets'),
    list.length ? table(['Dataset', 'Connector', 'Owner', 'Tags', 'Last seen'],
      list.map((d) => ({ id: d.id, cells: [d.name, d.connector, d.owner || '', (d.tags || []).join(', '), when(d.last_seen)] })),
      (r) => { location.hash = '#/datasets/' + r.id; }) : h('p', { class: 'mute' }, 'The catalog fills as workers run pipelines.'));
}

function lineageGraph(centre, graph) {
  // Inputs in the left column, the dataset in the middle, outputs on the right.
  const byId = Object.fromEntries(graph.datasets.map((d) => [d.id, d]));
  const up = graph.edges.filter((e) => e.output === centre).map((e) => byId[e.input]).filter(Boolean);
  const down = graph.edges.filter((e) => e.input === centre).map((e) => byId[e.output]).filter(Boolean);
  const w = 260, hgt = 34, rows = Math.max(up.length, down.length, 1);
  const H = rows * (hgt + 14) + 10, W = 3 * w + 120;
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
  svg.setAttribute('width', '100%');
  const el = (name, attrs, text) => {
    const e = document.createElementNS('http://www.w3.org/2000/svg', name);
    for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
    if (text != null) e.textContent = text;
    return e;
  };
  const box = (x, y, d, strong) => {
    const label = d.name.length > 34 ? '…' + d.name.slice(-33) : d.name;
    const g = el('g', {});
    g.append(el('rect', { x, y, width: w, height: hgt, class: strong ? 'node strong' : 'node' }));
    g.append(el('text', { x: x + 8, y: y + 21 }, label));
    if (!strong) { g.style.cursor = 'pointer'; g.addEventListener('click', () => { location.hash = '#/datasets/' + d.id; }); }
    return g;
  };
  const cy = H / 2 - hgt / 2;
  up.forEach((d, i) => {
    const y = i * (hgt + 14) + 5;
    svg.append(el('line', { x1: w, y1: y + hgt / 2, x2: w + 60, y2: cy + hgt / 2, class: 'edge' }));
    svg.append(box(0, y, d, false));
  });
  svg.append(box(w + 60, cy, byId[centre], true));
  down.forEach((d, i) => {
    const y = i * (hgt + 14) + 5;
    svg.append(el('line', { x1: 2 * w + 60, y1: cy + hgt / 2, x2: 2 * w + 120, y2: y + hgt / 2, class: 'edge' }));
    svg.append(box(2 * w + 120, y, d, false));
  });
  return svg;
}

async function datasetView(id) {
  const d = await get(ws('/v1/datasets/' + id));
  const graph = await get(ws('/v1/datasets/' + id + '/lineage'));
  const edges = graph.edges.map((e) => e.pipeline).filter((v, i, a) => a.indexOf(v) === i);
  view.replaceChildren(
    h('h1', {}, d.name),
    h('dl', {},
      h('dt', {}, 'Namespace'), h('dd', {}, d.namespace),
      h('dt', {}, 'Connector'), h('dd', {}, d.connector),
      h('dt', {}, 'Owner'), h('dd', {}, d.owner || ''),
      h('dt', {}, 'Description'), h('dd', {}, d.description || ''),
      h('dt', {}, 'Tags'), h('dd', {}, (d.tags || []).join(', ')),
      h('dt', {}, 'Written by'), h('dd', {}, edges.length ? edges.map((p) => h('a', { href: '#/pipelines/' + encodeURIComponent(p) }, p + ' ')) : '')),
    h('h2', {}, 'Lineage'),
    graph.edges.length ? lineageGraph(d.id, graph) : h('p', { class: 'mute' }, 'No lineage recorded for this dataset.'),
    d.schema ? [h('h2', {}, 'Schema'), table(['Column', 'Type', 'Classification'], d.schema.map((c) => ({ cells: [c.name, c.type, ((d.classification || {})[c.name] || []).join(', ')] })))] : null);
}

// --- routing ----------------------------------------------------------------

// --- shell: sidebar, breadcrumbs, jump palette ------------------------------

const app = document.getElementById('app');
const svgNs = 'http://www.w3.org/2000/svg';
const svgEl = (name, attrs, text) => {
  const e = document.createElementNS(svgNs, name);
  for (const [k, v] of Object.entries(attrs || {})) e.setAttribute(k, v);
  if (text != null) e.textContent = text;
  return e;
};
const ICONS = {
  home: 'M3 11l9-8 9 8M5 10v10h14V10',
  runs: 'M5 4l14 8-14 8z',
  pipes: 'M4 6h6v4H4zM14 14h6v4h-6zM10 8h4v8h0M7 10v0',
  data: 'M4 6c0-2 16-2 16 0v12c0 2-16 2-16 0zM4 12c0 2 16 2 16 0',
  segments: 'M4 6h16M4 12h10M4 18h6',
  audiences: 'M3 12l18-8-6 16-3-7-9-1z',
  explore: 'M11 4a7 7 0 100 14 7 7 0 000-14zM16 16l5 5',
  overview: 'M4 4h7v7H4zM13 4h7v4h-7zM13 10h7v10h-7zM4 13h7v7H4z',
  sources: 'M12 3v8M8 7l4 4 4-4M5 14h14v6H5zM8 17h.01',
  ingest: 'M4 18h4V9H4zM10 18h4V5h-4zM16 18h4v-7h-4z',
  quality: 'M12 3l8 3v6c0 4.5-3.4 8-8 9-4.6-1-8-4.5-8-9V6zM8.5 12l2.5 2.5 4.5-5',
};
const icon = (d) => { const s = svgEl('svg', { viewBox: '0 0 24 24', 'aria-hidden': 'true' }); s.append(svgEl('path', { d })); return s; };
// [label, href, icon, least role]. A module a role cannot use is not shown.
// How long revealed personal data stays on screen (E24-8).
const REVEAL_SECONDS = 60;
const NAV = [
  ['HOME', [['Overview', '#/overview', 'overview', 'viewer'], ['Command Center', '#/', 'home', 'viewer']]],
  ['PLATFORM', [['Clients', '#/accounts', 'sources', 'admin']]],
  ['CONNECT', [['Connections', '#/sources', 'sources', 'viewer'], ['Event intake', '#/ingestion', 'ingest', 'viewer'], ['Data contracts', '#/contracts', 'quality', 'viewer']]],
  ['BUILD', [['Pipelines', '#/pipelines', 'pipes', 'viewer'], ['Build a pipeline', '#/builder', 'pipes', 'engineer'], ['Datasets', '#/datasets', 'data', 'viewer']]],
  ['OPERATE', [['Runs', '#/runs', 'runs', 'viewer'], ['Where it runs', '#/agents', 'runs', 'viewer'], ['Data quality', '#/quality', 'quality', 'viewer']]],
  ['GOVERN', [['Approvals', '#/approvals', 'quality', 'admin'], ['Exports', '#/exports', 'data', 'viewer'], ['Data requests', '#/requests', 'quality', 'admin'], ['Erasures', '#/erasures', 'quality', 'admin'], ['Privacy and retention', '#/privacy', 'quality', 'admin']]],
  // The customer-profile add-on: off until someone switches it on (the switch is at the foot of the menu).
  ['CUSTOMER 360 ADD-ON', [['Customer Explorer', '#/customers', 'explore', 'viewer'], ['Identity Resolution', '#/identity', 'quality', 'viewer'], ['Customer Attributes', '#/model', 'data', 'viewer'], ['Traits', '#/traits', 'data', 'viewer'], ['Groups', '#/groups', 'data', 'viewer'], ['Vector Sync', '#/vector', 'data', 'viewer']]],
];
const addOn = () => { try { return localStorage.getItem('cdp-c360') === '1'; } catch (e) { return false; } };
const navGroups = () => NAV.filter(([g]) => addOn() || !g.endsWith('ADD-ON'));
const visible = (items) => items.filter((i) => !role || can(i[3]));
function buildNav() {
  const nav = document.getElementById('nav');
  const toggle = h('button', { class: 'ni', type: 'button', title: 'Show or hide the customer-profile pages', 'aria-pressed': String(addOn()) },
    h('span', { class: 'lbl' }, (addOn() ? 'Hide' : 'Show') + ' Customer 360 pages'));
  toggle.addEventListener('click', () => {
    try { localStorage.setItem('cdp-c360', addOn() ? '0' : '1'); } catch (e) { /* kept for this page only */ }
    buildNav();
  });
  nav.replaceChildren(...navGroups().flatMap(([group, items]) => {
    const shown = visible(items);
    return shown.length ? [
      h('div', { class: 'ng' }, group),
      ...shown.map(([label, href, ic]) => h('a', { class: 'ni', href, title: label }, icon(ICONS[ic]), h('span', { class: 'lbl' }, label))),
    ] : [];
  }), toggle);
}
function markNav(section) {
  for (const a of document.querySelectorAll('#nav a')) a.classList.toggle('on', a.getAttribute('href') === section);
}
function crumbs(...items) {
  const box = document.getElementById('crumbs');
  box.replaceChildren(...items.flatMap(([label, href], i) => {
    const last = i === items.length - 1;
    const node = last ? h('b', { 'aria-current': 'page' }, label) : h('a', { href }, label);
    return i ? [h('span', {}, '/'), node] : [node];
  }));
}
function setCollapsed(on) {
  app.classList.toggle('collapsed', on);
  try { localStorage.setItem('cdp-collapsed', on ? '1' : '0'); } catch (e) { /* keep for this page */ }
}
try { if (localStorage.getItem('cdp-collapsed') === '1') app.classList.add('collapsed'); } catch (e) { /* ignore */ }
document.getElementById('collapse').addEventListener('click', () => setCollapsed(!app.classList.contains('collapsed')));
document.getElementById('burger').addEventListener('click', () => app.classList.toggle('navopen'));
document.getElementById('nav').addEventListener('click', () => app.classList.remove('navopen'));

let known = { at: 0, ws: '', pipelines: [], segments: [], audiences: [] };
// The palette only lists what the server returns for this role and workspace, so a user never gets
// a result they cannot open. A failed list (403, offline) leaves that group out.
async function jumpTargets(query) {
  const base = navGroups().flatMap(([, items]) => visible(items).map(([label, href]) => ({ label, href, hint: 'Page' })));
  const here = ws('/x');
  if (Date.now() - known.at > 30000 || known.ws !== here) {
    const names = async (path, key) => { try { return ((await get(path))[key] || []).map((x) => x.name); } catch (e) { return []; } };
    const [pipelines, segments, audiences] = await Promise.all([
      get(ws('/v1/pipelines')).then((l) => l.map((p) => p.name), () => []),
      names(ws('/v1/segments'), 'segments'),
      names(ws('/v1/audiences'), 'audiences'),
    ]);
    known = { at: Date.now(), ws: here, pipelines, segments, audiences };
  }
  const all = base
    .concat(known.pipelines.map((p) => ({ label: p, href: '#/pipelines/' + encodeURIComponent(p), hint: 'Pipeline' })));
  // Segments and audiences are out of the menu and search for now; the pages still open by address.
  const run = /^#?(\d+)$/.exec(query.trim());
  if (run) all.unshift({ label: 'Run #' + run[1], href: '#/run/' + run[1], hint: 'Run' });
  const q = query.trim().toLowerCase();
  const found = all.filter((t) => !q || t.label.toLowerCase().includes(q)).slice(0, 12);
  // A customer id is looked up exactly (masked read, no reveal); a 404 or 403 simply adds nothing.
  if (q.length >= 3 && !/\s/.test(q) && can('viewer')) {
    let exact = null;
    try {
      const c = await get(ws('/v1/customers/' + encodeURIComponent(query.trim())));
      if (c && c.id) exact = c.id;
    } catch (e) { /* not found, or not allowed */ }
    if (exact) found.unshift({ label: exact, href: '#/customer/' + encodeURIComponent(exact), hint: 'Customer' });
    // Otherwise search by the start of an id. Results are the masked profiles the API returns, so the
    // palette shows an id and never a personal value. Personal data (email, name) is not searchable here.
    else {
      try {
        const page = await post(ws('/v1/customers/search'), JSON.stringify({ filter: { id_starts_with: query.trim() }, limit: 5 }));
        page.profiles.slice().reverse().forEach((c) => found.unshift({ label: c.id, href: '#/customer/' + encodeURIComponent(c.id), hint: 'Customer' }));
      } catch (e) { /* not allowed */ }
    }
  }
  return found;
}
const ov = document.getElementById('ov');
const cmdq = document.getElementById('cmdq');
const cmdl = document.getElementById('cmdl');
let hits = [], hot = 0;
function paintHits() {
  cmdl.replaceChildren(...(hits.length ? hits.map((t, i) => {
    const li = h('li', { role: 'option', 'aria-selected': i === hot ? 'true' : 'false' }, h('span', {}, t.label), h('span', { class: 'mute' }, t.hint));
    li.addEventListener('click', () => go(t));
    return li;
  }) : [h('li', { class: 'mute' }, 'Nothing matches.')]));
}
function go(t) { closeJump(); location.hash = t.href; }
let hitSeq = 0;
async function refreshHits() { const my = ++hitSeq; const r = await jumpTargets(cmdq.value); if (my !== hitSeq) return; hits = r; hot = 0; paintHits(); }
function openJump() { ov.classList.add('open'); cmdq.value = ''; refreshHits(); cmdq.focus(); }
function closeJump() { ov.classList.remove('open'); }
cmdq.addEventListener('input', refreshHits);
cmdq.addEventListener('keydown', (e) => {
  if (e.key === 'ArrowDown') { hot = Math.min(hits.length - 1, hot + 1); paintHits(); e.preventDefault(); }
  else if (e.key === 'ArrowUp') { hot = Math.max(0, hot - 1); paintHits(); e.preventDefault(); }
  else if (e.key === 'Enter' && hits[hot]) go(hits[hot]);
});
ov.addEventListener('mousedown', (e) => { if (e.target === ov) closeJump(); });
document.getElementById('srch').addEventListener('click', openJump);
document.addEventListener('keydown', (e) => {
  const typing = /^(INPUT|TEXTAREA|SELECT)$/.test((e.target.tagName || ''));
  if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') { e.preventDefault(); openJump(); }
  else if (e.key === 'Escape') closeJump();
  else if (!typing && e.key === '/') { e.preventDefault(); openJump(); }
  else if (!typing && e.key === '[') setCollapsed(!app.classList.contains('collapsed'));
});

// --- command center -----------------------------------------------------------

const FAILED = ['failed', 'dead'], ACTIVE = ['queued', 'running', 'retrying'];
const median = (xs) => { if (!xs.length) return null; const s = [...xs].sort((a, b) => a - b); return s[Math.floor(s.length / 2)]; };
const seconds = (s) => (s == null ? '–' : s < 1 ? '< 1 s' : s < 90 ? Math.round(s) + ' s' : Math.round(s / 60) + ' min');
const kpi = (label, value, detail, href) => h(href ? 'a' : 'div', href ? { class: 'kpi', href } : { class: 'kpi' },
  h('div', { class: 'l' }, label), h('div', { class: 'v' }, value), h('div', { class: 'd' }, detail || ''));

function hbars(rows) {
  const top = Math.max(1, ...rows.map((r) => r.v));
  return h('div', {}, rows.length ? rows.map((r) => h('div', { class: 'hb' }, h('span', { class: 'mute' }, r.l),
    h('span', { class: 't' }, h('i', { style: 'width:' + (r.v / top * 100) + '%' })), h('span', { class: 'mono', style: 'text-align:right' }, n(r.v)))) : h('p', { class: 'mute' }, 'No data yet.'));
}

function rowsChart(runs) {
  // Bars: rows written by each finished run, oldest to newest. A bar is red when the run failed.
  const done = runs.filter((r) => r.finished_at).slice(0, 40).reverse();
  if (!done.length) return h('p', { class: 'mute' }, 'No finished runs yet.');
  const W = 720, H = 170, pad = 28, top = Math.max(1, ...done.map((r) => r.rows_written || 0));
  const svg = svgEl('svg', { viewBox: '0 0 ' + W + ' ' + H, width: '100%', role: 'img', 'aria-label': 'Rows written by recent finished runs' });
  svg.append(svgEl('line', { class: 'ax', x1: pad, y1: H - 20, x2: W, y2: H - 20 }));
  svg.append(svgEl('text', { class: 'ax', x: 0, y: 12 }, n(top)));
  const bw = (W - pad) / done.length;
  done.forEach((r, i) => {
    const hh = Math.max(2, ((r.rows_written || 0) / top) * (H - 40));
    const bar = svgEl('rect', { class: 'bar' + (FAILED.includes(r.state) ? ' fail' : ''), x: pad + i * bw + 1, y: H - 20 - hh, width: Math.max(2, bw - 3), height: hh });
    bar.append(svgEl('title', {}, '#' + r.id + ' ' + r.pipeline + ': ' + n(r.rows_written || 0) + ' rows, ' + r.state));
    svg.append(bar);
  });
  svg.append(svgEl('text', { class: 'ax', x: pad, y: H - 5 }, 'older'), svgEl('text', { class: 'ax', x: W - 30, y: H - 5 }, 'newer'));
  return svg;
}

async function commandCenter() {
  const settle = (p) => p.then((v) => v, () => null);
  const [runs, pipelines, datasets] = await Promise.all([settle(get(ws('/v1/runs?limit=200'))), settle(get(ws('/v1/pipelines'))), settle(get(ws('/v1/datasets')))]);
  if (!runs) throw new Error('The run list could not be loaded.');
  const count = (s) => runs.filter((r) => s.includes(r.state)).length;
  const failed = count(FAILED), active = count(ACTIVE), ok = count(['succeeded']);
  const troubled = runs.filter((r) => FAILED.includes(r.state) || (r.error && ACTIVE.includes(r.state)));
  const finished = ok + failed;
  const written = runs.reduce((a, r) => a + (r.rows_written || 0), 0);
  const durations = runs.filter((r) => r.started_at && r.finished_at && r.state === 'succeeded').map((r) => (Date.parse(r.finished_at) - Date.parse(r.started_at)) / 1000).filter((x) => x >= 0);
  const health = document.getElementById('health');
  health.className = 'chip' + (troubled.length ? ' warn' : '');
  health.textContent = troubled.length ? troubled.length + ' run' + (troubled.length > 1 ? 's' : '') + ' with errors' : 'No errors in recent runs';
  const byPipeline = {};
  runs.forEach((r) => { byPipeline[r.pipeline] = (byPipeline[r.pipeline] || 0) + 1; });
  const attention = troubled.slice(0, 5);
  const scheduled = (pipelines || []).filter((p) => p.schedule && p.schedule.enabled && p.schedule.next_fire_at).sort((a, b) => a.schedule.next_fire_at.localeCompare(b.schedule.next_fire_at)).slice(0, 5);
  view.replaceChildren(
    h('h1', {}, 'Command Center'),
    h('p', { class: 'lead' }, 'Counts come from the latest ' + runs.length + ' runs' + (runs.length === 200 ? ' (the most the page loads)' : '') + '.'),
    h('div', { class: 'grid g4' },
      kpi('Runs loaded', n(runs.length), 'Open the full list', '#/runs'),
      kpi('Success rate', finished ? Math.round(ok / finished * 100) + '%' : '–', ok + ' of ' + finished + ' finished'),
      kpi('Failed', n(failed), troubled.length > failed ? (troubled.length - failed) + ' more retrying after errors' : failed ? 'Needs attention' : 'None', '#/runs'),
      kpi('Active', n(active), 'Queued, running or retrying'),
      kpi('Rows written', n(written), 'Across loaded runs'),
      kpi('Typical duration', seconds(median(durations)), 'Median of successful runs'),
      kpi('Pipelines', pipelines ? n(pipelines.length) : '–', pipelines ? 'Registered' : 'Not permitted or unavailable', '#/pipelines'),
      kpi('Datasets', datasets ? n(datasets.length) : '–', datasets ? 'In the catalog' : 'Not permitted or unavailable', '#/datasets')),
    h('div', { class: 'grid g2', style: 'margin-top:12px' },
      h('div', { class: 'pn' }, h('h3', {}, 'Rows written by recent runs'), h('div', { class: 'pb' }, rowsChart(runs))),
      h('div', { class: 'pn' }, h('h3', {}, 'Runs by pipeline'), h('div', { class: 'pb' },
        hbars(Object.entries(byPipeline).sort((a, b) => b[1] - a[1]).slice(0, 6).map(([l, v]) => ({ l, v })))))),
    h('div', { class: 'grid g2' },
      h('div', { class: 'pn' }, h('h3', {}, 'Needs attention'), attention.length
        ? table(['Run', 'Pipeline', 'State', 'When'], attention.map((r) => ({ id: r.id, cells: ['#' + r.id, r.pipeline, badge(r.state), when(r.finished_at || r.created_at)] })), (r) => { location.hash = '#/run/' + r.id; })
        : h('div', { class: 'pb mute' }, 'No failed or erroring runs. ✓')),
      h('div', { class: 'pn' }, h('h3', {}, 'Next scheduled'), scheduled.length
        ? table(['Pipeline', 'Cron', 'Next run'], scheduled.map((p) => ({ name: p.name, cells: [p.name, p.schedule.cron, when(p.schedule.next_fire_at)] })), (r) => { location.hash = '#/pipelines/' + encodeURIComponent(r.name); })
        : h('div', { class: 'pb mute' }, 'Nothing is scheduled.'))),
    h('h2', {}, 'Latest runs'),
    runs.length ? table(['Run', 'Pipeline', 'State', 'Rows written', 'Started'], runs.slice(0, 8).map((r) => ({ id: r.id, cells: ['#' + r.id, r.pipeline + ' v' + r.version, badge(r.state), n(r.rows_written), when(r.started_at || r.created_at)] })), (r) => { location.hash = '#/run/' + r.id; })
      : h('div', { class: 'empty' }, 'No runs yet. Register a pipeline and start one with the CLI or the API.'));
  if (active) timer = setTimeout(route, 5000);
}

// --- overview and data sources --------------------------------------------

// The customer the console works in (E36-6): chosen in the header, kept for this tab.
let WORKSPACE = 'default';
try { const saved = sessionStorage.getItem('cdp-ws'); if (saved && /^[a-z0-9][a-z0-9_-]{0,63}$/.test(saved)) WORKSPACE = saved; } catch (e) { /* default */ }
function setWorkspace(w) {
  WORKSPACE = w;
  try { sessionStorage.setItem('cdp-ws', w); } catch (e) { /* this page only */ }
  known.at = 0;
  const pick = document.getElementById('cust');
  if (pick) pick.value = w;
  route();
}
const ws = (path) => path + (path.includes('?') ? '&' : '?') + 'workspace=' + encodeURIComponent(WORKSPACE);

const FEED_BADGE = { error: 'failed', warning: 'queued', info: 'succeeded' };

async function activityPanel() {
  const data = await get(ws('/v1/activity?limit=15'));
  const feed = data.items;
  const mark = h('button', { class: 'btn', type: 'button', id: 'feed-seen' }, 'Mark all seen');
  mark.addEventListener('click', async () => { await call('POST', ws('/v1/activity/seen')); route(); });
  return h('div', { class: 'pn', style: 'margin-top:12px' },
    h('h3', {}, 'Recent activity', data.unread ? h('span', { class: 'badge failed', id: 'feed-unread', style: 'margin-left:8px' }, data.unread + ' new') : null),
    h('div', { class: 'pb' }, data.unread ? mark : null, feed.length ? feed.map((i) => h('div', { class: 'row' + (i.unread ? ' unread' : '') },
      h('span', { class: 'badge ' + (FEED_BADGE[i.level] || 'queued') }, i.level),
      h('b', {}, i.text), i.reason ? h('span', { class: 'mute' }, i.reason) : null,
      h('span', { class: 'mute' }, when(i.at)))) : h('p', { class: 'mute' }, 'Nothing has happened yet.')));
}

// The Customer Explorer (E23-4): build a filter, sort, choose columns, page
// through masked results, and keep the search under a name.
const EXPLORER_OPS = {
  text: [['eq', 'is'], ['ne', 'is not'], ['contains', 'contains'], ['starts_with', 'starts with'], ['in', 'is one of'], ['is_null', 'is empty']],
  email: [['eq', 'is'], ['ne', 'is not'], ['contains', 'contains'], ['starts_with', 'starts with'], ['in', 'is one of'], ['is_null', 'is empty']],
  country: [['eq', 'is'], ['ne', 'is not'], ['in', 'is one of'], ['is_null', 'is empty']],
  number: [['eq', '='], ['ne', '≠'], ['gt', '>'], ['gte', '≥'], ['lt', '<'], ['lte', '≤'], ['is_null', 'is empty']],
  date: [['eq', 'on'], ['gt', 'after'], ['lt', 'before'], ['is_null', 'is empty']],
  bool: [['eq', 'is'], ['is_null', 'is empty']],
};

function explorerValue(kind, op, raw) {
  if (op === 'is_null') return raw !== 'false';
  if (op === 'in') return raw.split(',').map((x) => explorerValue(kind, 'eq', x.trim()));
  if (kind === 'number') return Number(raw);
  if (kind === 'bool') return raw === 'true';
  return raw;
}

async function customersView() {
  const model = (await get(ws('/v1/customer-model'))).attributes;
  const kinds = {};
  model.forEach((a) => { kinds[a.name] = a; });
  const engineer = can('engineer');
  const state = { mode: 'and', conditions: [], sort: { field: 'profile_id', direction: 'asc' }, columns: ['city', 'country', 'lifetime_value', 'loyalty_tier'], cursor: null, rows: [], total: null };
  const condBox = h('div', {});
  const out = h('div', {});
  const status = h('p', { class: 'mute', id: 'result-status' });
  const savedBox = h('div', {});

  // A condition is {field, op, value}; a group is {group: true, mode, items} and can hold both (E23-4).
  const buildFilter = (mode, items) => {
    const parts = items.map((c) => (c.group ? buildFilter(c.mode, c.items)
      : (c.field && (c.op === 'is_null' || c.value !== '') ? { field: c.field, op: c.op, value: explorerValue(kinds[c.field].type, c.op, c.value) } : null))).filter((x) => x);
    return parts.length === 0 ? null : parts.length === 1 ? parts[0] : { [mode]: parts };
  };
  const filterOf = () => buildFilter(state.mode, state.conditions);
  // The other way: a saved filter back into builder items.
  const parseFilter = (f) => {
    if (!f) return [];
    const list = f.and || f.or;
    if (!list) return kinds[f.field] ? [{ field: f.field, op: f.op, value: Array.isArray(f.value) ? f.value.join(', ') : String(f.value) }] : [];
    return list.map((c) => (c.and || c.or ? { group: true, mode: c.or ? 'or' : 'and', items: parseFilter(c) } : parseFilter(c)[0])).filter((x) => x);
  };
  const definition = () => {
    const d = { filter: filterOf(), sort: state.sort.field === 'profile_id' && state.sort.direction === 'asc' ? null : state.sort };
    const folder = folderBox.value.trim();
    const tags = tagsBox.value.split(',').map((t) => t.trim()).filter((t) => t);
    if (folder) d.folder = folder;
    if (tags.length) d.tags = tags;
    return d;
  };

  const conditionRow = (c, list, i) => {
    const kind = kinds[c.field].type;
    const field = h('select', { 'aria-label': 'Field' }, model.map((a) => h('option', { value: a.name, selected: a.name === c.field }, a.name + (a.classification === 'pii' ? ' (personal)' : ''))));
    field.addEventListener('change', () => { c.field = field.value; c.op = EXPLORER_OPS[kinds[c.field].type][0][0]; c.value = ''; paintConditions(); });
    const piiOnly = kinds[c.field].classification === 'pii';
    const ops = EXPLORER_OPS[kind].filter(([o]) => !piiOnly || o === 'is_null');
    if (!ops.some(([o]) => o === c.op)) c.op = ops[0][0];
    const op = h('select', { 'aria-label': 'Operator' }, ops.map(([o, label]) => h('option', { value: o, selected: o === c.op }, label)));
    op.addEventListener('change', () => { c.op = op.value; if (c.op === 'is_null') c.value = 'true'; paintConditions(); });
    const value = c.op === 'is_null'
      ? h('select', { 'aria-label': 'Value' }, [['true', 'yes'], ['false', 'no']].map(([v, l]) => h('option', { value: v, selected: v === (c.value || 'true') }, l)))
      : kind === 'bool'
        ? h('select', { 'aria-label': 'Value' }, [['true', 'true'], ['false', 'false']].map(([v, l]) => h('option', { value: v, selected: v === (c.value || 'true') }, l)))
        : h('input', { type: kind === 'number' ? 'number' : 'text', value: c.value, placeholder: c.op === 'in' ? 'a, b, c' : 'value', 'aria-label': 'Value' });
    if (c.op === 'is_null' && !c.value) c.value = 'true';
    if (kind === 'bool' && c.op !== 'is_null' && !c.value) c.value = 'true';
    value.addEventListener('input', () => { c.value = value.value; });
    value.addEventListener('change', () => { c.value = value.value; });
    return h('div', { class: 'row' }, field, op, value, h('button', { onclick: () => { list.splice(i, 1); paintConditions(); } }, 'Remove'));
  };
  // A group nests up to three levels deep: all of / any of its conditions and groups.
  const groupBox = (g, list, i, depth) => {
    const mode = h('select', { 'aria-label': 'Group match' }, [['and', 'All of these'], ['or', 'Any of these']].map(([v, l]) => h('option', { value: v, selected: v === g.mode }, l)));
    mode.addEventListener('change', () => { g.mode = mode.value; });
    return h('div', { class: 'pn', 'data-group': depth }, h('div', { class: 'pb' },
      h('div', { class: 'row' }, h('b', {}, 'Group'), mode,
        h('button', { onclick: () => { g.items.push({ field: 'country', op: 'eq', value: '' }); paintConditions(); } }, 'Add to group'),
        depth < 3 ? h('button', { onclick: () => { g.items.push({ group: true, mode: 'or', items: [] }); paintConditions(); } }, 'Add a group inside') : null,
        h('button', { onclick: () => { list.splice(i, 1); paintConditions(); } }, 'Remove group')),
      ...g.items.map((c, k) => (c.group ? groupBox(c, g.items, k, depth + 1) : conditionRow(c, g.items, k)))));
  };
  const paintConditions = () => {
    condBox.replaceChildren(...state.conditions.map((c, i) => (c.group ? groupBox(c, state.conditions, i, 1) : conditionRow(c, state.conditions, i))));
  };

  // Only the rows in view are in the page (E23-4): a fixed row height, a scroll box, and a spacer
  // above and below stand in for the rest. A short list is drawn whole. The next page loads
  // by itself when the end is near; "Load more" stays for keyboard use.
  const ROW = 34;
  const BOX = 440;
  let scroller = null;
  const drawWindow = () => {
    if (!scroller || !scroller.isConnected) return;
    const cols = state.columns;
    const total = state.rows.length;
    const top = scroller.scrollTop;
    const first = Math.max(0, Math.floor(top / ROW) - 8);
    const last = Math.min(total, Math.ceil((top + BOX) / ROW) + 8);
    const body = scroller.querySelector('tbody');
    const rows = state.rows.slice(first, last).map((p) => {
      const cells = [p.id].concat(cols.map((c) => (p.attributes[c] === undefined ? '' : String(p.attributes[c]))));
      const tr = h('tr', { class: 'click', style: 'height:' + ROW + 'px' }, cells.map((c, i) => h('td', { 'data-l': i === 0 ? 'ID' : cols[i - 1] }, c)));
      tr.tabIndex = 0;
      tr.addEventListener('click', () => { location.hash = '#/customer/' + encodeURIComponent(p.id); });
      tr.addEventListener('keydown', (e) => { if (e.key === 'Enter') location.hash = '#/customer/' + encodeURIComponent(p.id); });
      return tr;
    });
    const spacer = (px) => (px > 0 ? [h('tr', { class: 'vspace', 'aria-hidden': 'true', style: 'height:' + px + 'px' })] : []);
    body.replaceChildren(...spacer(first * ROW), ...rows, ...spacer((total - last) * ROW));
    if (state.cursor && !state.loading && last >= total - 20) fetchPage(false);
  };
  const paintResults = () => {
    const cols = state.columns;
    if (!state.rows.length) {
      scroller = null;
      out.replaceChildren(h('div', { class: 'empty' }, 'No customers match.'));
    } else if (!state.cursor && state.rows.length <= 100) {
      scroller = null;
      out.replaceChildren(table(['ID'].concat(cols), state.rows.map((p) => ({ name: p.id, cells: [p.id].concat(cols.map((c) => (p.attributes[c] === undefined ? '' : String(p.attributes[c])))) })), (r) => { location.hash = '#/customer/' + encodeURIComponent(r.name); }));
    } else {
      const keep = scroller ? scroller.scrollTop : 0;
      if (scroller && scroller.isConnected && scroller.dataset.cols === cols.join(',')) { drawWindow(); statusLine(); return; }
      scroller = h('div', { class: 'twrap', style: 'max-height:' + BOX + 'px;overflow-y:auto', 'data-virtual': 'true', 'data-cols': cols.join(',') },
        h('table', { class: 'rt' }, h('thead', {}, h('tr', {}, ['ID'].concat(cols).map((x) => h('th', {}, x)))), h('tbody', {})));
      scroller.addEventListener('scroll', drawWindow);
      out.replaceChildren(h('div', { class: 'pn' }, scroller));
      scroller.scrollTop = keep;
      drawWindow();
    }
    statusLine();
  };
  const statusLine = () => {
    status.textContent = n(state.rows.length) + ' loaded' + (state.total === null ? '' : ' of ' + n(state.total))
      + (state.slow && state.slow.length ? ' · slow: ' + state.slow.join(', ') + (can('admin') ? ' not indexed (index it on the Customer Attributes page (#/model))' : ' not indexed (ask an administrator to index it)') : '');
    more.style.display = state.cursor ? '' : 'none';
  };

  const fetchPage = async (reset) => {
    if (reset) { state.cursor = null; state.rows = []; scroller = null; }
    if (state.loading) return;
    state.loading = true;
    try {
      const body = { filter: filterOf(), sort: state.sort, limit: reset ? 50 : 200, count: reset };
      if (!reset) body.cursor = state.cursor;
      const page = await post(ws('/v1/customers/search'), JSON.stringify(body));
      state.rows = state.rows.concat(page.profiles);
      state.cursor = page.next;
      if (reset) state.total = page.total;
      state.slow = page.unindexed || [];
      paintResults();
    } catch (e) { out.replaceChildren(h('div', { class: 'error' }, e.message)); status.textContent = ''; more.style.display = 'none'; }
    state.loading = false;
  };

  const more = h('button', { onclick: () => fetchPage(false) }, 'Load more');
  const sortable = ['profile_id'].concat(model.filter((a) => a.classification !== 'pii').map((a) => a.name));
  const sortField = h('select', { 'aria-label': 'Sort by' }, sortable.map((f) => h('option', { value: f, selected: f === state.sort.field }, f === 'profile_id' ? 'id' : f)));
  const sortDir = h('select', { 'aria-label': 'Direction' }, [['asc', 'ascending'], ['desc', 'descending']].map(([v, l]) => h('option', { value: v }, l)));
  sortField.addEventListener('change', () => { state.sort.field = sortField.value; });
  sortDir.addEventListener('change', () => { state.sort.direction = sortDir.value; });
  const colBox = h('div', { class: 'row' }, model.filter((a) => a.classification !== 'pii').map((a) => {
    const box = h('input', { type: 'checkbox', checked: state.columns.includes(a.name), 'aria-label': 'Show ' + a.name });
    box.addEventListener('change', () => { state.columns = box.checked ? state.columns.concat(a.name) : state.columns.filter((x) => x !== a.name); paintResults(); });
    return h('label', { class: 'mute' }, box, ' ' + a.name);
  }));
  const modePick = h('select', { 'aria-label': 'Match' }, [['and', 'Match all conditions'], ['or', 'Match any condition']].map(([v, l]) => h('option', { value: v }, l)));
  modePick.addEventListener('change', () => { state.mode = modePick.value; });
  const addCondition = h('button', { onclick: () => { state.conditions.push({ field: 'country', op: 'eq', value: '' }); paintConditions(); } }, 'Add condition');
  const addGroup = h('button', { onclick: () => { state.conditions.push({ group: true, mode: 'or', items: [{ field: 'country', op: 'eq', value: '' }] }); paintConditions(); } }, 'Add a group');
  const run = h('button', { class: 'primary', onclick: () => fetchPage(true) }, 'Search');

  const nameBox = h('input', { type: 'text', maxlength: '64', placeholder: 'search-name', 'aria-label': 'Save as' });
  const shareBox = h('input', { type: 'checkbox', 'aria-label': 'Share with the workspace' });
  const saveMsg = h('span', { class: 'mute' });
  const folderBox = h('input', { type: 'text', maxlength: '40', placeholder: 'folder (optional)', 'aria-label': 'Folder' });
  const tagsBox = h('input', { type: 'text', placeholder: 'tags, comma separated (optional)', 'aria-label': 'Tags' });
  const tagPick = h('select', { 'aria-label': 'Filter saved searches by tag' });
  let savedList = [];
  const openSaved = (sv) => {
    const d = sv.definition;
    state.mode = d.filter && d.filter.or ? 'or' : 'and';
    modePick.value = state.mode;
    state.conditions = parseFilter(d.filter);
    state.sort = d.sort || { field: 'profile_id', direction: 'asc' };
    sortField.value = state.sort.field; sortDir.value = state.sort.direction;
    folderBox.value = sv.folder || ''; tagsBox.value = (sv.tags || []).join(', ');
    nameBox.value = sv.name;
    paintConditions(); fetchPage(true);
  };
  // Saved searches grouped by folder (a tree of one level), narrowed by tag (E23-3).
  const drawSaved = () => {
    const tag = tagPick.value;
    const shown = savedList.filter((x) => !tag || (x.tags || []).includes(tag));
    const folders = [...new Set(shown.map((x) => x.folder || ''))].sort((x, y) => (x === '' ? 1 : y === '' ? -1 : x.localeCompare(y)));
    savedBox.replaceChildren(shown.length ? h('div', {}, folders.map((f) => h('details', { open: 'open', 'data-folder': f || '(none)' },
      h('summary', {}, f || 'No folder', ' (' + shown.filter((x) => (x.folder || '') === f).length + ')'),
      h('div', { class: 'row' }, shown.filter((x) => (x.folder || '') === f).map((sv) => h('button', { onclick: () => openSaved(sv), title: (sv.tags || []).join(', ') },
        sv.name + (sv.shared ? ' · shared' : '') + ((sv.tags || []).length ? ' · ' + sv.tags.join(' ') : ''))))))) : h('p', { class: 'mute' }, savedList.length ? 'No saved search has that tag.' : 'No saved searches yet.'));
  };
  tagPick.addEventListener('change', drawSaved);
  const paintSaved = async () => {
    savedList = (await get(ws('/v1/searches'))).searches;
    const tags = [...new Set(savedList.flatMap((x) => x.tags || []))].sort();
    const cur = tagPick.value;
    tagPick.replaceChildren(h('option', { value: '' }, 'All tags'), ...tags.map((t) => h('option', { value: t, selected: t === cur }, t)));
    drawSaved();
  };
  const save = h('button', { onclick: async () => {
    saveMsg.textContent = '';
    const name = nameBox.value.trim();
    if (!/^[a-z0-9_-]{1,64}$/.test(name)) { saveMsg.textContent = 'Name: lower-case letters, digits, - or _.'; return; }
    try {
      await call('PUT', ws('/v1/searches/' + encodeURIComponent(name)), JSON.stringify({ definition: definition(), shared: shareBox.checked }));
      saveMsg.textContent = 'Saved.'; await paintSaved();
    } catch (e) { saveMsg.textContent = e.message; }
  } }, 'Save search');

  const segName = h('input', { type: 'text', maxlength: '64', placeholder: 'segment-name', 'aria-label': 'Segment name' });
  const audName = h('input', { type: 'text', maxlength: '64', placeholder: 'audience-name (optional)', 'aria-label': 'Audience name' });
  const audPurpose = h('input', { type: 'text', maxlength: '64', placeholder: 'consent purpose, e.g. marketing_email', 'aria-label': 'Consent purpose' });
  const addBox = h('input', { type: 'checkbox', 'aria-label': 'Add to the segment' });
  const bulkMsg = h('span', { class: 'mute' });
  const bulk = h('button', { onclick: async () => {
    bulkMsg.textContent = '';
    const f = definition().filter;
    const name = segName.value.trim();
    if (!f) { bulkMsg.textContent = 'Add at least one condition first: the selection is the filter.'; return; }
    if (!/^[a-z0-9_-]{1,64}$/.test(name)) { bulkMsg.textContent = 'Segment name: lower-case letters, digits, - or _.'; return; }
    const body = { filter: f, segment: name };
    if (addBox.checked) body.mode = 'add';
    if (audName.value.trim()) body.audience = { name: audName.value.trim(), purpose: audPurpose.value.trim() };
    try {
      const r = await call('POST', ws('/v1/customers/bulk'), JSON.stringify(body));
      bulkMsg.textContent = r.matched + ' customers matched; segment ' + name + (r.audience ? ' and audience ' + r.audience.name : '') + ' saved.';
    } catch (e) { bulkMsg.textContent = e.message; }
  } }, 'Save selection');

  view.replaceChildren(h('h1', {}, 'Customer Explorer'),
    h('p', { class: 'lead' }, 'Find customers by what you know about them. Personal data stays masked, and personal fields can only be tested for being empty.'),
    h('div', { class: 'pn' }, h('h3', {}, 'Filter'), h('div', { class: 'pb' }, condBox, h('div', { class: 'row' }, addCondition, addGroup, modePick))),
    h('div', { class: 'pn' }, h('h3', {}, 'Sort and columns'), h('div', { class: 'pb' }, h('div', { class: 'row' }, sortField, sortDir, run), colBox)),
    h('div', { class: 'pn' }, h('h3', {}, 'Saved searches'), h('div', { class: 'pb' }, h('div', { class: 'row' }, tagPick), savedBox,
      engineer ? h('div', { class: 'row' }, nameBox, folderBox, tagsBox, h('label', { class: 'mute' }, shareBox, ' share'), save, saveMsg) : h('p', { class: 'mute' }, 'Saving a search needs the engineer role.'))),
    engineer ? h('div', { class: 'pn' }, h('h3', {}, 'Use this selection'), h('div', { class: 'pb' }, h('p', { class: 'mute' }, 'Saves the filter, not the rows: the segment keeps following it, however many customers match.'), h('div', { class: 'row' }, segName, h('label', { class: 'mute' }, addBox, ' add to it (widen an existing segment)'), audName, audPurpose, bulk, bulkMsg))) : null,
    status, out, more);
  await paintSaved();
  await fetchPage(true);
}

// --- customer 360 ---------------------------------------------------------

async function customer360(id) {
  const base = '/v1/customers/' + encodeURIComponent(id);
  const agg = await get(ws(base + '/aggregate'));
  const body = h('div', {});
  const tabs = {};
  const bar = h('div', { class: 'row', role: 'tablist' });
  const show = async (name) => {
    for (const [k, b] of Object.entries(tabs)) b.setAttribute('aria-selected', k === name ? 'true' : 'false');
    body.replaceChildren(h('div', { class: 'sk', style: 'width:100%;height:96px' }));
    try { body.replaceChildren(await TABS[name]()); } catch (e) { body.replaceChildren(h('div', { class: 'error' }, e.message)); }
  };
  const origin = (p) => (p.origin === 'source'
    ? h('span', {}, 'from ' + p.source + ' (' + p.record_id + ')', p.job_id ? [' · ', h('a', { href: '#/run/' + p.job_id }, 'run #' + p.job_id)] : '')
    : 'set directly');

  const profileTab = async () => {
    const reveal = { values: null, timer: null };
    const grid = h('div', {});
    const paint = () => grid.replaceChildren(table(['Attribute', 'Value', 'Class', 'Where it came from'], agg.attributes.map((a) => ({ cells: [
      a.name,
      reveal.values && a.classification === 'pii' ? String(reveal.values[a.name] ?? '') : (a.value == null ? '' : String(a.value)),
      a.classification === 'pii' ? 'personal' : 'open',
      a.provenance ? origin(a.provenance) : '',
    ] }))));
    paint();
    const msg = h('span', { class: 'mute' });
    const reason = h('input', { type: 'text', placeholder: 'reason (at least 8 characters)', 'aria-label': 'Reason' });
    const go = h('button', { onclick: async () => {
      msg.textContent = '';
      try {
        const full = await get(ws(base + '?reveal=' + encodeURIComponent(reason.value.trim())));
        reveal.values = full.attributes || full; paint(); reason.value = '';
        // Masked again on its own after a minute, and when the tab is left (E24-8).
        clearTimeout(reveal.timer);
        const hide = () => { reveal.values = null; if (grid.isConnected) paint(); msg.textContent = 'Masked again.'; };
        reveal.timer = setTimeout(hide, REVEAL_SECONDS * 1000);
        msg.textContent = 'Shown and logged. Masked again in ' + REVEAL_SECONDS + ' seconds.';
        window.addEventListener('hashchange', () => { clearTimeout(reveal.timer); reveal.values = null; }, { once: true });
      } catch (e) { msg.textContent = e.message; }
    } }, 'Reveal personal data');
    const confirmId = h('input', { type: 'text', placeholder: 'type the customer id to confirm', 'aria-label': 'Confirm the customer id' });
    const eraseWhy = h('input', { type: 'text', placeholder: 'reason (at least 8 characters)', maxlength: '300', 'aria-label': 'Reason for erasure' });
    const eraseMsg = h('span', { class: 'mute' });
    const erase = h('button', { onclick: async (e) => {
      e.target.disabled = true;
      try {
        const r = await post(ws('/v1/customers/' + encodeURIComponent(agg.id) + '/erase'), JSON.stringify({ confirm: confirmId.value.trim(), reason: eraseWhy.value.trim() }));
        eraseMsg.textContent = 'Erased (record ' + r.erasure_id + '). Not covered: ' + r.not_covered.join('; ');
      } catch (err) { eraseMsg.textContent = err.message; e.target.disabled = false; }
    } }, 'Erase this customer');
    const afterDays = h('input', { type: 'number', min: '1', max: '365', value: '30', 'aria-label': 'Days to wait before erasing', style: 'width:5em' });
    const schedule = h('button', { onclick: async (e) => {
      e.target.disabled = true;
      try {
        const r = await post(ws('/v1/customers/' + encodeURIComponent(agg.id) + '/erase/schedule'), JSON.stringify({ confirm: confirmId.value.trim(), reason: eraseWhy.value.trim(), after_days: Number(afterDays.value) }));
        eraseMsg.textContent = 'Scheduled for ' + when(r.due_at) + ' (request ' + r.request_id + '). Cancel it on the Erasures page.';
      } catch (err) { eraseMsg.textContent = err.message; }
      e.target.disabled = false;
    } }, 'Erase after the days on the left');
    // What changed and when: open values with old and new, personal ones only as changed (E24-1).
    const history = h('div', {});
    try {
      const { changes } = await get(ws(base + '/changes?limit=20'));
      const show = (c) => Object.entries(c).map(([k, v]) => k + (v === true ? '' : v.changed ? ' changed' : ': ' + (v.from == null ? '' : v.from) + ' → ' + (v.to == null ? '' : v.to))).join('; ');
      history.replaceChildren(changes.length
        ? table(['When', 'Version', 'What changed'], changes.map((x) => ({ cells: [when(x.at), x.version, x.changes.created ? 'profile created' : show(x.changes)] })))
        : h('div', { class: 'empty' }, 'No changes recorded yet.'));
    } catch (e) { history.replaceChildren(h('div', { class: 'error' }, e.message)); }
    return h('div', {}, grid, h('div', { class: 'pn' }, h('h3', {}, 'Change history'), h('div', { class: 'pb' }, history)), can('admin')
      ? h('div', {}, h('div', { class: 'pn' }, h('h3', {}, 'Reveal personal data'), h('div', { class: 'pb' }, h('p', { class: 'mute' }, 'Every reveal is written to the audit log with your reason.'), h('div', { class: 'row' }, reason, go, msg))),
        h('div', { class: 'pn' }, h('h3', {}, 'Erase this customer'), h('div', { class: 'pb' }, h('p', { class: 'mute' }, 'Removes the profile, its records, events, consent and memberships, and everyone merged into it. This cannot be undone.'), h('div', { class: 'row' }, confirmId, eraseWhy, erase), h('div', { class: 'row' }, afterDays, schedule), eraseMsg)))
      : h('p', { class: 'mute' }, 'Personal data stays masked. Revealing or erasing it needs the admin role.'));
  };

  const timelineTab = async () => {
    const box = h('div', {});
    const inspector = h('pre', { class: 'pn', 'aria-live': 'polite' });
    inspector.style.display = 'none';
    let events = [];
    let cursor = null;
    const kind = h('input', { type: 'text', placeholder: 'event type, e.g. order_placed', 'aria-label': 'Event type' });
    const source = h('input', { type: 'text', placeholder: 'source, e.g. shop', 'aria-label': 'Source' });
    const from = h('input', { type: 'date', 'aria-label': 'From date' });
    const to = h('input', { type: 'date', 'aria-label': 'To date' });
    const more = h('button', {}, 'Load more');
    const note = h('span', { class: 'mute' });
    const day = (d, plus) => new Date(Date.parse(d + 'T00:00:00Z') + plus * 86400000).toISOString();
    const draw = () => {
      const rows = events.map((e) => ({ cells: [when(e.ts), e.type, e.source || '', JSON.stringify(e.properties)], event: e }));
      box.replaceChildren(rows.length
        ? table(['When', 'Event', 'Source', 'Properties'], rows, (r) => {
          inspector.textContent = JSON.stringify(r.event, null, 2);
          inspector.style.display = '';
        })
        : h('div', { class: 'empty' }, 'No events match.'));
      more.style.display = cursor ? '' : 'none';
    };
    const load = async (fresh) => {
      note.textContent = '';
      if (fresh) { events = []; cursor = null; inspector.style.display = 'none'; }
      const q = ['limit=25'];
      const type = kind.value.trim();
      if (type) q.push('type=' + encodeURIComponent(type));
      const from_source = source.value.trim();
      if (from_source) q.push('source=' + encodeURIComponent(from_source));
      if (from.value) q.push('after=' + encodeURIComponent(day(from.value, 0)));
      if (cursor) { q.push('before=' + encodeURIComponent(cursor.ts), 'before_id=' + encodeURIComponent(cursor.id)); }
      else if (to.value) q.push('before=' + encodeURIComponent(day(to.value, 1)));
      try {
        const page = await get(ws(base + '/events?' + q.join('&')));
        events = events.concat(page.events);
        cursor = page.next_before ? { ts: page.next_before, id: page.next_before_id } : null;
        draw();
      } catch (e) { note.textContent = e.message; }
    };
    more.addEventListener('click', () => load(false));
    const apply = h('button', { onclick: () => load(true) }, 'Apply');
    await load(true);
    return h('div', {}, h('div', { class: 'row' }, kind, from, to, apply, source, note), box, more, inspector);
  };

  const identityTab = async () => {
    let g;
    try { g = await get(ws(base + '/identity/graph')); } catch (e) {
      if (e.status === 404 || e.status === 422) return h('div', { class: 'empty' }, 'No identity records yet: this customer was written directly, not matched from a source.');
      throw e;
    }
    const label = Object.fromEntries(g.nodes.map((nd) => [nd.id, nd.type === 'record' ? nd.source + ' · ' + nd.record_id : (nd.label || nd.id)]));
    const detail = h('div', { class: 'pn' }, h('p', { class: 'mute' }, 'Select a line or a circle to see why it is there.'));
    const explain = (e) => {
      const parts = [h('h3', {}, (label[e.from] || e.from) + ' → ' + (label[e.to] || e.to)),
        h('p', {}, e.explanation || ''),
        h('p', { class: 'mute' }, 'Rule ' + e.rule + ' · confidence ' + e.confidence + (e.at ? ' · ' + when(e.at) : ''))];
      if (e.merge_id && can('engineer')) {
        const why = h('input', { type: 'text', placeholder: 'why this merge was wrong (at least 8 characters)', maxlength: '300', 'aria-label': 'Reason' });
        const msg = h('span', { class: 'mute' });
        parts.push(h('div', { class: 'row' }, why, h('button', { onclick: async (ev) => {
          ev.target.disabled = true;
          try {
            await post(ws('/v1/identity/merges/' + e.merge_id + '/unmerge'), JSON.stringify({ reason: why.value.trim() }));
            show('Identity');
          } catch (err) { msg.textContent = err.message; ev.target.disabled = false; }
        } }, 'Request unmerge'), msg));
      } else if (e.merge_id) {
        parts.push(h('p', { class: 'mute' }, 'Undoing a merge needs the engineer role.'));
      }
      detail.replaceChildren(...parts);
    };
    // Linked nodes pull together and every node pushes the others away (forceLayout), so a
    // chain of merges sits in a group instead of being scattered round a ring. The view box is
    // the layout's bounding box plus room for the labels.
    const profileNode = g.nodes.find((nd) => nd.type === 'profile');
    const laid = forceLayout(g.nodes, g.edges, profileNode ? profileNode.id : null);
    let x0 = Infinity, x1 = -Infinity, y0 = Infinity, y1 = -Infinity;
    for (const [px, py] of laid.values()) { x0 = Math.min(x0, px); x1 = Math.max(x1, px); y0 = Math.min(y0, py); y1 = Math.max(y1, py); }
    if (!laid.size) { x0 = x1 = y0 = y1 = 0; }
    const W = Math.max(640, x1 - x0 + 2 * 110), H = Math.max(360, y1 - y0 + 2 * 70);
    const cx = W / 2 - (x0 + x1) / 2, cy = H / 2 - (y0 + y1) / 2;
    const rings = { length: g.nodes.length > 17 ? 2 : 1 };
    const svg = svgEl('svg', { viewBox: '0 0 ' + W + ' ' + H, width: '100%', style: 'max-height:' + (rings.length > 1 ? 560 : 360) + 'px', role: 'img', 'aria-label': 'Identity graph of this customer' });
    const at = {};
    for (const nd of g.nodes) { const [px, py] = laid.get(nd.id); at[nd.id] = [cx + px, cy + py]; }
    for (const e of g.edges) {
      const [x1, y1] = at[e.from] || [cx, cy], [x2, y2] = at[e.to] || [cx, cy];
      const line = svgEl('line', { x1, y1, x2, y2, class: 'ge' + (e.merge_id ? ' merged' : ''), 'stroke-width': 1 + 2 * (Number(e.confidence) || 0), tabindex: '0', role: 'button', 'aria-label': 'Why: ' + (label[e.from] || e.from) });
      line.addEventListener('click', () => explain(e));
      line.addEventListener('keydown', (ev) => { if (ev.key === 'Enter') explain(e); });
      svg.append(line);
    }
    for (const nd of g.nodes) {
      const [x, y] = at[nd.id];
      const c = svgEl('circle', { cx: x, cy: y, r: nd.type === 'profile' ? 18 : 12, class: 'gn ' + nd.type });
      c.addEventListener('click', () => {
        const e = g.edges.find((k) => k.from === nd.id);
        if (e) explain(e); else detail.replaceChildren(h('h3', {}, label[nd.id] || nd.id), h('p', { class: 'mute' }, 'The current profile; everything else was linked into it.'));
      });
      svg.append(c, svgEl('text', { x, y: y + (nd.type === 'profile' ? 32 : 26), 'text-anchor': 'middle', class: 'gl' }, (label[nd.id] || nd.id).slice(0, 28)));
    }
    // Zoom with the buttons or the wheel; drag to pan. The view box is the only thing that moves.
    let vb = [0, 0, W, H];
    const setView = () => svg.setAttribute('viewBox', vb.join(' '));
    const zoom = (f) => {
      const w = Math.min(W * 4, Math.max(W / 8, vb[2] * f)), hh = (w * H) / W;
      vb = [vb[0] + (vb[2] - w) / 2, vb[1] + (vb[3] - hh) / 2, w, hh];
      setView();
    };
    svg.addEventListener('wheel', (ev) => { ev.preventDefault(); zoom(ev.deltaY < 0 ? 0.8 : 1.25); }, { passive: false });
    let drag = null;
    svg.addEventListener('pointerdown', (ev) => { drag = { x: ev.clientX, y: ev.clientY, vb: vb.slice() }; });
    svg.addEventListener('pointermove', (ev) => {
      if (!drag) return;
      const k = drag.vb[2] / (svg.clientWidth || W);
      vb = [drag.vb[0] - (ev.clientX - drag.x) * k, drag.vb[1] - (ev.clientY - drag.y) * k, drag.vb[2], drag.vb[3]];
      setView();
    });
    for (const end of ['pointerup', 'pointerleave', 'pointercancel']) svg.addEventListener(end, () => { drag = null; });
    const zoomBar = h('div', { class: 'row' },
      h('button', { onclick: () => zoom(0.8), 'aria-label': 'Zoom in' }, '+'),
      h('button', { onclick: () => zoom(1.25), 'aria-label': 'Zoom out' }, '−'),
      h('button', { onclick: () => { vb = [0, 0, W, H]; setView(); } }, 'Reset view'),
      h('span', { class: 'mute' }, 'Scroll to zoom, drag to move.'));
    // Undo every merge that formed this profile in one go (E21-7); the engineer role is needed.
    let undoAll = null;
    if (g.edges.some((e) => e.merge_id) && can('engineer')) {
      const why = h('input', { type: 'text', placeholder: 'why these merges were wrong (at least 8 characters)', maxlength: '300', 'aria-label': 'Reason for undoing all merges' });
      const msg = h('span', { class: 'mute' });
      undoAll = h('div', { class: 'row' }, why, h('button', { onclick: async (ev) => {
        ev.target.disabled = true;
        try {
          const r = await post(ws(base + '/unmerge-history'), JSON.stringify({ reason: why.value.trim() }));
          msg.textContent = r.undone.length + ' merge(s) undone';
          show('Identity');
        } catch (err) { msg.textContent = err.message; ev.target.disabled = false; }
      } }, 'Undo all merges'), msg);
    }
    return h('div', {}, zoomBar, svg, detail, undoAll,
      table(['From', 'To', 'Rule', 'Confidence', 'Why'], g.edges.map((e) => ({ edge: e, cells: [label[e.from] || e.from, label[e.to] || e.to, e.rule, String(e.confidence), e.explanation || ''] })), (r) => explain(r.edge)),
      g.refused_merges.length ? h('div', { class: 'pn' }, h('h3', {}, 'Merges refused'), table(['When', 'Reason', 'Other profile'], g.refused_merges.map((r) => ({ cells: [when(r.at), r.reason, r.other || ''] })))) : null);
  };

  const consentTab = async () => {
    const c = await get(ws(base + '/consent'));
    const msg = h('span', { class: 'mute' });
    const set = async (purpose, status) => {
      try { await call('PUT', ws(base + '/consent/' + encodeURIComponent(purpose)), JSON.stringify({ status, reason: 'changed in the console' })); show('Consent'); } catch (e) { msg.textContent = e.message; }
    };
    const engineer = can('engineer');
    const name = h('input', { type: 'text', placeholder: 'purpose, e.g. marketing_email', 'aria-label': 'Purpose' });
    return h('div', {},
      c.purposes.length ? table(['Purpose', 'Status', 'Since', ''], c.purposes.map((p) => ({ cells: [p.purpose, h('span', { class: 'badge ' + (p.status === 'granted' ? 'healthy' : 'failing') }, p.status), when(p.changed_at), engineer ? h('button', { onclick: () => set(p.purpose, p.status === 'granted' ? 'withdrawn' : 'granted') }, p.status === 'granted' ? 'Withdraw' : 'Grant') : ''] }))) : h('div', { class: 'empty' }, 'Never asked for anything.'),
      engineer ? h('div', { class: 'row' }, name, h('button', { onclick: () => set(name.value.trim(), 'granted') }, 'Record a grant'), msg) : null,
      h('div', { class: 'pn' }, h('h3', {}, 'History'), table(['When', 'Purpose', 'Status', 'By', 'Why'], c.history.map((x) => ({ cells: [when(x.at), x.purpose, x.status, x.actor, x.reason || ''] })))));
  };
  const groupsTab = async () => {
    const gs = await get(ws(base + '/groups'));
    return gs.length ? table(['Kind', 'Grouped by', 'Group', 'People in it'], gs.map((g) => ({ cells: [g.kind, g.attribute, h('a', { href: '#/groups/' + g.kind + '?key=' + encodeURIComponent(g.key) }, g.key), n(g.size)] })))
      : h('div', { class: 'empty' }, 'Not in any account or household. Set one up under Groups, or this person has no value for it.');
  };
  const devicesTab = async () => {
    const d = await get(ws(base + '/devices'));
    return h('div', { id: 'devices-tab' },
      h('p', { class: 'mute' }, 'Read from the ' + d.property + ' property of events in the last ' + d.days + ' days. A device appears as a short fingerprint, never its id. Nothing is merged from this: it is a signal to weigh.'),
      d.devices.length ? table(['Device', 'Events', 'First seen', 'Last seen', 'People on it'], d.devices.map((x) => ({ cells: [x.device, n(x.events), when(x.first_seen), when(x.last_seen), x.shared_widely ? n(x.people) + ' (shared, links nobody)' : n(x.people)] })))
        : h('div', { class: 'empty' }, 'No events from this person carry a ' + d.property + '.'),
      d.linked.length ? h('div', { class: 'pn' }, h('h3', {}, 'People seen on the same devices'),
        table(['Customer', 'Devices in common', 'Last seen'], d.linked.map((l) => ({ cells: [h('a', { href: '#/customer/' + encodeURIComponent(l.profile_id) }, l.profile_id), n(l.shared_devices), when(l.last_seen)] })))) : '');
  };
  const TABS = { Profile: profileTab, Timeline: timelineTab, Identity: identityTab, Consent: consentTab, Groups: groupsTab, Devices: devicesTab };
  for (const name of Object.keys(TABS)) {
    const b = h('button', { role: 'tab', 'aria-selected': 'false', onclick: () => show(name) }, name);
    tabs[name] = b; bar.append(b);
  }
  view.replaceChildren(h('h1', {}, 'Customer ' + agg.id),
    h('p', { class: 'lead' }, 'Version ' + agg.version + ', updated ' + when(agg.updated_at) + '. Personal data is masked.'),
    bar, body);
  await show('Profile');
}

// --- segments -------------------------------------------------------------

async function segmentsView() {
  const found = (await get(ws('/v1/segments'))).segments;
  const engineer = can('engineer');
  const name = h('input', { type: 'text', maxlength: '64', placeholder: 'segment-name', 'aria-label': 'New segment name' });
  const msg = h('span', { class: 'mute' });
  const create = h('button', { class: 'primary', onclick: () => {
    const v = name.value.trim();
    if (!/^[a-z0-9_-]{1,64}$/.test(v)) { msg.textContent = 'Name: lower-case letters, digits, - or _.'; return; }
    location.hash = '#/segment/' + encodeURIComponent(v);
  } }, 'New segment');
  const states = { draft: 'draft', live: 'live', live_with_changes: 'live, edits pending' };
  view.replaceChildren(h('h1', {}, 'Segments'),
    h('p', { class: 'lead' }, 'A segment is a saved filter whose members are kept up to date. Editing makes a new version; the live one changes only when you publish.'),
    engineer ? h('div', { class: 'row' }, name, create, msg) : h('p', { class: 'mute' }, 'Creating a segment needs the engineer role.'),
    found.length
      ? table(['Segment', 'State', 'Version', 'Members', 'Evaluated'], found.map((x) => ({ name: x.name, cells: [x.name, states[x.state] || x.state, 'v' + x.version, x.member_count == null ? '' : n(x.member_count), when(x.evaluated_at)] })), (r) => { location.hash = '#/segment/' + encodeURIComponent(r.name); })
      : h('div', { class: 'empty' }, 'No segments yet.'));
}

// A filter as a tree the builder edits, and back. NOT is a group: 'none of' is NOT (a OR b), 'not all of' is NOT (a AND b).
function treeFromFilter(f) {
  if (f == null) return { kind: 'group', mode: 'and', items: [] };
  if (f.and || f.or) {
    const items = (f.and || f.or).map(treeFromFilter);
    return items.includes(null) ? null : { kind: 'group', mode: f.and ? 'and' : 'or', items };
  }
  if (f.not) {
    const inner = f.not;
    if (inner.or || inner.and) {
      const items = (inner.or || inner.and).map(treeFromFilter);
      return items.includes(null) ? null : { kind: 'group', mode: inner.or ? 'none' : 'notall', items };
    }
    const one = treeFromFilter(inner);
    return one === null ? null : { kind: 'group', mode: 'none', items: [one] };
  }
  if (f.consent) return { kind: 'consent', purpose: f.consent.purpose, status: f.consent.status };
  if (f.event) return { kind: 'event', type: f.event.type, days: String(f.event.within_days), op: (f.event.count || { op: 'gte' }).op, count: String(f.event.count ? f.event.count.value : 1) };
  return { kind: 'attr', field: f.field, op: f.op, value: Array.isArray(f.value) ? f.value.join(', ') : String(f.value) };
}

function filterFromTree(node, kinds) {
  if (node.kind === 'group') {
    const parts = node.items.map((i) => filterFromTree(i, kinds)).filter((x) => x);
    if (node.mode === 'none' || node.mode === 'notall') {
      if (parts.length === 0) return null;
      return { not: parts.length === 1 ? parts[0] : { [node.mode === 'none' ? 'or' : 'and']: parts } };
    }
    return parts.length === 0 ? null : parts.length === 1 ? parts[0] : { [node.mode]: parts };
  }
  if (node.kind === 'consent') return node.purpose ? { consent: { purpose: node.purpose, status: node.status } } : null;
  if (node.kind === 'event') return node.type && node.days ? { event: { type: node.type, within_days: Number(node.days), count: { op: node.op, value: Number(node.count || 0) } } } : null;
  if (!node.field || !kinds[node.field] || (node.op !== 'is_null' && node.value === '')) return null;
  return { field: node.field, op: node.op, value: explorerValue(kinds[node.field].type, node.op, node.value) };
}

async function segmentView(name) {
  const model = (await get(ws('/v1/customer-model'))).attributes;
  const kinds = {};
  model.forEach((a) => { kinds[a.name] = a; });
  const engineer = can('engineer');
  let seg = null;
  try { seg = await get(ws('/v1/segments/' + encodeURIComponent(name))); } catch (e) { if (e.status !== 404) throw e; }
  let root = seg ? treeFromFilter(seg.definition.filter) : { kind: 'group', mode: 'and', items: [] };
  const readOnly = root === null || !engineer;
  if (root === null) root = { kind: 'group', mode: 'and', items: [] };
  if (root.kind !== 'group') root = { kind: 'group', mode: 'and', items: [root] };
  let dirty = !seg;
  let timer2 = null;
  const editor = h('div', {});
  const estimateBox = h('p', { id: 'estimate', class: 'lead' }, 'Estimating…');
  const sqlBox = h('pre', { class: 'code', id: 'sql' });
  const paramsBox = h('div', { class: 'mute' });
  const previewBox = h('div', {});
  const msg = h('p', { class: 'mute', id: 'seg-status' });
  const refresh = () => {
    clearTimeout(timer2);
    timer2 = setTimeout(async () => {
      const filter = filterFromTree(root, kinds);
      try {
        const e = await post(ws('/v1/customers/estimate'), JSON.stringify({ filter }));
        estimateBox.textContent = e.exact ? 'Matches ' + n(e.estimate) + ' customers (counted).' : 'About ' + n(e.estimate) + ' customers (95% sure it is between ' + n(e.low) + ' and ' + n(e.high) + ').';
        const q = await post('/v1/customers/sql', JSON.stringify({ filter }));
        sqlBox.textContent = q.sql.replace('{s}.', '');
        paramsBox.textContent = q.params.length ? 'Values: ' + q.params.map((p, i) => '$' + (i + 2) + ' = ' + JSON.stringify(p.value)).join('   ') : '';
      } catch (err) { estimateBox.textContent = err.message; sqlBox.textContent = ''; paramsBox.textContent = ''; }
    }, 250);
  };
  const edit = () => { dirty = true; paint(); refresh(); };
  // Drag a condition onto another one in the same group to put it there; the arrow buttons do the same.
  let dragged = null;
  const draggable = (el, list, i) => {
    if (readOnly) return el;
    el.draggable = true;
    el.addEventListener('dragstart', (ev) => { dragged = { list, i }; ev.stopPropagation(); if (ev.dataTransfer) ev.dataTransfer.effectAllowed = 'move'; });
    el.addEventListener('dragover', (ev) => { if (dragged && dragged.list === list) ev.preventDefault(); });
    el.addEventListener('drop', (ev) => {
      if (!dragged || dragged.list !== list) return;
      ev.preventDefault(); ev.stopPropagation();
      const [item] = list.splice(dragged.i, 1);
      list.splice(i, 0, item);
      dragged = null; edit();
    });
    return el;
  };
  const mv = (list, i, d) => { const j = i + d; if (j < 0 || j >= list.length) return; [list[i], list[j]] = [list[j], list[i]]; edit(); };
  const sel = (label, options, value, on) => {
    const el = h('select', { 'aria-label': label, disabled: readOnly }, options.map(([v, l]) => h('option', { value: v, selected: v === value }, l)));
    el.addEventListener('change', () => on(el.value));
    return el;
  };
  const inp = (label, value, on, type, ph) => {
    const el = h('input', { type: type || 'text', value, 'aria-label': label, placeholder: ph || '', disabled: readOnly });
    el.addEventListener('input', () => { on(el.value); dirty = true; refresh(); });
    return el;
  };
  const opsFor = (field) => { const k = kinds[field]; return EXPLORER_OPS[k.type].filter(([o]) => k.classification !== 'pii' || o === 'is_null'); };
  const COUNT_OPS = [['gte', 'at least'], ['gt', 'more than'], ['eq', 'exactly'], ['lte', 'at most'], ['lt', 'fewer than'], ['ne', 'not']];

  const leafRow = (node, list, i) => {
    let body;
    if (node.kind === 'attr') {
      const ops = opsFor(node.field);
      if (!ops.some(([o]) => o === node.op)) node.op = ops[0][0];
      const isNull = node.op === 'is_null';
      body = [
        sel('Field', model.map((a) => [a.name, a.name + (a.classification === 'pii' ? ' (personal)' : '')]), node.field, (v) => { node.field = v; node.op = opsFor(v)[0][0]; node.value = ''; edit(); }),
        sel('Operator', ops, node.op, (v) => { node.op = v; if (v === 'is_null') node.value = 'true'; edit(); }),
        isNull ? sel('Value', [['true', 'yes'], ['false', 'no']], node.value || 'true', (v) => { node.value = v; edit(); }) : inp('Value', node.value, (v) => { node.value = v; }, kinds[node.field].type === 'number' ? 'number' : 'text', 'value'),
      ];
    } else if (node.kind === 'consent') {
      body = [h('span', { class: 'mute' }, 'Consent'), inp('Purpose', node.purpose, (v) => { node.purpose = v; }, 'text', 'marketing_email'), sel('Status', [['granted', 'granted'], ['withdrawn', 'withdrawn']], node.status, (v) => { node.status = v; edit(); })];
    } else {
      body = [h('span', { class: 'mute' }, 'Did'), inp('Event type', node.type, (v) => { node.type = v; }, 'text', 'order'),
        sel('Count test', COUNT_OPS, node.op, (v) => { node.op = v; edit(); }), inp('Times', node.count, (v) => { node.count = v; }, 'number'),
        h('span', { class: 'mute' }, 'in the last'), inp('Days', node.days, (v) => { node.days = v; }, 'number'), h('span', { class: 'mute' }, 'days')];
    }
    return draggable(h('div', { class: 'row' }, body, readOnly ? null : [
      h('button', { 'aria-label': 'Move up', onclick: () => mv(list, i, -1) }, '↑'), h('button', { 'aria-label': 'Move down', onclick: () => mv(list, i, 1) }, '↓'),
      h('button', { onclick: () => { list.splice(i, 1); edit(); } }, 'Remove')]), list, i);
  };

  const groupEl = (node, depth, list, idx) => {
    const kids = node.items.map((it, i) => (it.kind === 'group' ? groupEl(it, depth + 1, node.items, i) : leafRow(it, node.items, i)));
    const add = (item) => () => { node.items.push(item); edit(); };
    const box = h('div', { class: 'pn', style: 'margin-left:' + (depth * 16) + 'px' },
      h('div', { class: 'row' }, h('span', { class: 'mute' }, 'Match'), sel('Combine', [['and', 'all of'], ['or', 'any of'], ['none', 'none of'], ['notall', 'not all of']], node.mode, (v) => { node.mode = v; edit(); }), h('span', { class: 'mute' }, 'these:'),
        list && !readOnly ? [h('button', { onclick: () => mv(list, idx, -1) }, '↑'), h('button', { onclick: () => mv(list, idx, 1) }, '↓'), h('button', { onclick: () => { list.splice(idx, 1); edit(); } }, 'Remove group')] : null),
      h('div', { class: 'pb' }, kids.length ? kids : h('p', { class: 'mute' }, 'No conditions: everyone matches.'),
        readOnly ? null : h('div', { class: 'row' },
          h('button', { onclick: add({ kind: 'attr', field: 'country', op: 'eq', value: '' }) }, 'Add attribute'),
          h('button', { onclick: add({ kind: 'consent', purpose: '', status: 'granted' }) }, 'Add consent'),
          h('button', { onclick: add({ kind: 'event', type: '', op: 'gte', count: '1', days: '30' }) }, 'Add behaviour'),
          depth < 3 ? h('button', { onclick: add({ kind: 'group', mode: 'or', items: [] }) }, 'Add group') : null)));
    return list ? draggable(box, list, idx) : box;
  };
  const paint = () => editor.replaceChildren(groupEl(root, 0, null, 0));

  const definitionBody = () => JSON.stringify({ definition: { filter: filterFromTree(root, kinds) }, description: seg ? seg.description : null });
  const act = async (label, fn) => {
    msg.textContent = '';
    let note;
    try { note = await fn(); } catch (e) { msg.textContent = label + ': ' + e.message; return; }
    await segmentView(name);
    const p = document.getElementById('seg-status');
    if (p && typeof note === 'string') p.textContent = note;
  };
  const states = { draft: 'draft', live: 'live', live_with_changes: 'live, edits pending' };
  const buttons = engineer ? h('div', { class: 'row' },
    readOnly ? null : h('button', { class: 'primary', onclick: () => act('Save', () => call('PUT', ws('/v1/segments/' + encodeURIComponent(name)), definitionBody())) }, 'Save as new version'),
    seg ? h('button', { onclick: () => act('Publish', () => post(ws('/v1/segments/' + encodeURIComponent(name) + '/publish'), JSON.stringify({}))) }, 'Publish latest') : null,
    seg && seg.published_version ? h('button', { onclick: () => act('Evaluate', async () => { const r = await post(ws('/v1/segments/' + encodeURIComponent(name) + '/evaluate'), ''); return r.entered + ' entered, ' + r.exited + ' left, ' + r.members + ' members now.'; }) }, 'Evaluate now') : null) : null;

  const preview = h('button', { onclick: async () => {
    try {
      const page = await post(ws('/v1/customers/search'), JSON.stringify({ filter: filterFromTree(root, kinds), limit: 10 }));
      previewBox.replaceChildren(page.profiles.length ? table(['ID', 'City', 'Country', 'Tier'], page.profiles.map((x) => ({ cells: [x.id, x.attributes.city || '', x.attributes.country || '', x.attributes.loyalty_tier || ''] }))) : h('div', { class: 'empty' }, 'Nobody matches yet.'));
    } catch (e) { previewBox.replaceChildren(h('div', { class: 'error' }, e.message)); }
  } }, 'Preview 10 customers');

  const versions = seg ? table(['Version', 'By', 'Note', 'When', ''], seg.versions.map((v) => ({ cells: [
    'v' + v.version + (v.version === seg.published_version ? ' (live)' : ''), v.created_by, v.note || '', when(v.created_at),
    engineer && v.version !== seg.published_version ? h('button', { onclick: () => act('Roll back', () => post(ws('/v1/segments/' + encodeURIComponent(name) + '/rollback'), JSON.stringify({ version: v.version }))) }, 'Roll back to this') : '' ] }))) : null;

  view.replaceChildren(h('h1', {}, name),
    h('p', { class: 'lead' }, seg ? states[seg.state] + ' · version ' + seg.version + (seg.member_count == null ? '' : ' · ' + n(seg.member_count) + ' members') : 'New segment, not saved yet.'),
    readOnly && engineer ? h('p', { class: 'mute' }, 'This definition cannot be edited here. It is shown read-only.') : null,
    !engineer ? h('p', { class: 'mute' }, 'Editing a segment needs the engineer role.') : null,
    editor, estimateBox, buttons, msg, h('div', { class: 'pn' }, h('h3', {}, 'Preview'), h('div', { class: 'pb' }, preview, previewBox)),
    h('div', { class: 'pn' }, h('h3', {}, 'The query this runs (read-only)'), h('div', { class: 'pb' }, sqlBox, paramsBox)),
    versions ? h('div', { class: 'pn' }, h('h3', {}, 'Versions'), versions) : null);
  if (seg && seg.published_version) view.append(await schedulePanel('segment', name));
  if (seg) view.append(await reviewPanel(name, engineer));
  if (seg) view.append(await overlapPanel(name));
  if (seg) view.append(await snapshotsPanel(name, engineer));
  paint(); refresh();
}

// A second person looks at the newest version before it can go live (E25-7).
async function reviewPanel(name, engineer) {
  const base = '/v1/segments/' + encodeURIComponent(name) + '/reviews';
  const r = await get(ws(base));
  const msg = h('span', { class: 'mute' });
  const note = h('input', { type: 'text', maxlength: '512', placeholder: 'note (optional)', 'aria-label': 'Review note' });
  const approve = h('button', { onclick: async () => {
    msg.textContent = '';
    try { await post(ws('/v1/segments/' + encodeURIComponent(name) + '/review'), JSON.stringify({ note: note.value.trim() || undefined })); await segmentView(name); } catch (e) { msg.textContent = e.message; }
  } }, 'Mark version v' + r.version + ' as reviewed');
  return h('div', { class: 'pn' }, h('h3', {}, 'Review'),
    h('div', { class: 'pb' },
      h('p', {}, h('span', { class: 'badge ' + (r.reviewed ? 'healthy' : (r.required ? 'failing' : 'warn')) }, r.reviewed ? 'reviewed' : (r.required ? 'needs a review before it can be published' : 'no review yet (not required here)')),
        ' Version v' + r.version + ' was written by ' + r.author + '.'),
      engineer ? h('div', { class: 'row' }, note, approve, msg) : null,
      r.reviews.length ? table(['Version', 'Reviewer', 'Note', 'When'], r.reviews.map((x) => ({ cells: ['v' + x.version, x.reviewer, x.note || '', when(x.at)] }))) : null));
}

// How many members this segment shares with another one (E25-5).
async function overlapPanel(name) {
  const others = (await get(ws('/v1/segments'))).segments.map((s) => s.name).filter((s) => s !== name);
  const out = h('div', { class: 'pb' }, h('p', { class: 'mute' }, others.length ? 'Pick a segment to compare the members with.' : 'There is no other segment to compare with.'));
  const pick = h('select', { 'aria-label': 'Compare with' }, others.map((s) => h('option', { value: s }, s)));
  const go = h('button', { onclick: async () => {
    try {
      const r = await get(ws('/v1/segments/' + encodeURIComponent(name) + '/overlap?with=' + encodeURIComponent(pick.value)));
      out.replaceChildren(table(['', 'Customers'], [
        { cells: [name + ' only', n(r.only_a)] }, { cells: ['both', n(r.both)] }, { cells: [r.with + ' only', n(r.only_b)] }, { cells: ['either', n(r.either)] }]),
      h('p', { class: 'mute' }, 'Overlap ' + (r.jaccard * 100).toFixed(1) + '% of the customers in either (members as of each last evaluation).'));
    } catch (e) { out.replaceChildren(h('div', { class: 'error' }, e.message)); }
  } }, 'Compare');
  return h('div', { class: 'pn' }, h('h3', {}, 'Overlap with another segment'), others.length ? h('div', { class: 'row' }, pick, go) : null, out);
}

// Snapshots of a segment's membership, checked against its entry and exit log (E25-8).
async function snapshotsPanel(name, engineer) {
  const body = h('div', { class: 'pb' });
  const msg = h('span', { class: 'mute' });
  const base = '/v1/segments/' + encodeURIComponent(name) + '/snapshots';
  const paint = async () => {
    const r = await get(ws(base + '?limit=10'));
    const rec = r.reconciliation;
    const verdict = !rec ? h('p', { class: 'mute' }, 'No snapshot yet.')
      : h('p', {}, h('span', { class: 'badge ' + (rec.consistent ? 'healthy' : (rec.explained_by_erasure ? 'warn' : 'failing')) }, rec.consistent ? 'matches the log' : (rec.explained_by_erasure ? 'explained by erasure' : 'drift ' + rec.drift)),
        ' Snapshot ' + n(rec.snapshot_count) + ' + ' + n(rec.entered_since) + ' entered − ' + n(rec.exited_since) + ' left = ' + n(rec.expected) + ' expected, ' + n(rec.actual) + ' members now.' + (rec.erased_since ? ' ' + n(rec.erased_since) + ' erased since.' : ''));
    body.replaceChildren(verdict, r.snapshots.length ? table(['Taken', 'By', 'Version', 'Members', 'Digest'], r.snapshots.map((x) => ({ cells: [when(x.taken_at), x.taken_by, 'v' + x.version, n(x.member_count), x.digest.slice(0, 12)] }))) : h('div', { class: 'empty' }, 'Take a snapshot to have something to reconcile against.'));
  };
  const take = h('button', { onclick: async () => {
    msg.textContent = '';
    try { await post(ws(base), ''); await paint(); } catch (e) { msg.textContent = e.message; }
  } }, 'Take a snapshot now');
  await paint();
  return h('div', { class: 'pn' }, h('h3', {}, 'Snapshots'), engineer ? h('div', { class: 'row' }, take, msg) : null, body);
}

// --- audiences ------------------------------------------------------------

async function audiencesView() {
  const found = (await get(ws('/v1/audiences'))).audiences;
  const engineer = can('engineer');
  const name = h('input', { type: 'text', maxlength: '64', placeholder: 'audience-name', 'aria-label': 'New audience name' });
  const msg = h('span', { class: 'mute' });
  const create = h('button', { class: 'primary', onclick: () => {
    const v = name.value.trim();
    if (!/^[a-z0-9_-]{1,64}$/.test(v)) { msg.textContent = 'Name: lower-case letters, digits, - or _.'; return; }
    location.hash = '#/audience/' + encodeURIComponent(v);
  } }, 'New audience');
  view.replaceChildren(h('h1', {}, 'Audiences'),
    h('p', { class: 'lead' }, 'An audience sends a segment to a destination, only for customers who have agreed to the purpose. Each sync sends the differences.'),
    engineer ? h('div', { class: 'row' }, name, create, msg) : h('p', { class: 'mute' }, 'Creating an audience needs the engineer role.'),
    found.length
      ? table(['Audience', 'Segment', 'Purpose', 'Holds', 'Last sync'], found.map((a) => ({ name: a.name, cells: [a.name, a.segment, a.purpose, n(a.held), a.last_sync ? h('span', {}, badge(a.last_sync === 'succeeded' ? 'succeeded' : 'failed'), ' ' + when(a.last_sync_at)) : 'never'] })), (r) => { location.hash = '#/audience/' + encodeURIComponent(r.name); })
      : h('div', { class: 'empty' }, 'No audiences yet.'));
}

// --- computed traits (E27-6) -------------------------------------------------
// A trait is a value on each profile worked out from its events. Saving defines the attribute,
// so a search, a segment or an audience can use it by name once it has been computed.

const AGGREGATES = [['count', 'Count of events'], ['sum', 'Sum of a number'], ['min', 'Smallest'], ['max', 'Largest'], ['distinct_count', 'Distinct values'], ['first', 'First value'], ['last', 'Latest value']];

async function traitsView() {
  const found = (await get(ws('/v1/traits'))).traits;
  const writer = can('engineer');
  const editor = h('div', {});
  const result = h('div', {});
  const word = (t) => (AGGREGATES.find((a) => a[0] === t) || [t, t])[1];
  const show = (m, bad) => result.replaceChildren(h('div', { class: bad ? 'error' : 'mute', role: 'status' }, m));
  const sampleTable = (out) => (out.sample.length
    ? table(['Profile', 'Value'], out.sample.map((r) => ({ cells: [r.profile_id, String(r.value)] })))
    : h('div', { class: 'empty' }, 'No profile has a value for this definition.'));

  function form(t) {
    const d = t ? t.definition : {};
    const name = h('input', { type: 'text', maxlength: '64', placeholder: 'x_spend_30d', value: t ? t.name : '', disabled: !!t, 'aria-label': 'Trait name' });
    const kind = h('input', { type: 'text', maxlength: '64', placeholder: 'purchase', value: d.event_kind || '', 'aria-label': 'Event kind' });
    const agg = h('select', { 'aria-label': 'Aggregate' }, AGGREGATES.map(([v, l]) => h('option', { value: v, selected: v === (d.aggregate || 'count') }, l)));
    const field = h('input', { type: 'text', maxlength: '64', placeholder: 'amount', value: d.field || '', 'aria-label': 'Event field' });
    const win = h('input', { type: 'number', min: '1', max: '3650', placeholder: 'all time', value: d.window_days || '', 'aria-label': 'Window in days' });
    const typ = h('select', { 'aria-label': 'Value type' }, [['text', 'Text'], ['number', 'Number']].map(([v, l]) => h('option', { value: v, selected: v === (d.type || 'text') }, l)));
    const live = h('input', { type: 'checkbox', checked: !!d.live, 'aria-label': 'Update as events arrive' });
    const desc = h('input', { type: 'text', maxlength: '200', placeholder: 'What it means', value: d.description || '', 'aria-label': 'Description' });
    const definition = () => {
      const o = { event_kind: kind.value.trim(), aggregate: agg.value };
      if (agg.value !== 'count') o.field = field.value.trim();
      if (win.value) o.window_days = Number(win.value);
      if (agg.value === 'first' || agg.value === 'last') o.type = typ.value;
      if (live.checked) o.live = true;
      if (desc.value.trim()) o.description = desc.value.trim();
      return o;
    };
    const guard = async (f) => { try { await f(); } catch (e) { show(e.message, true); } };
    const save = async () => {
      const n = (t ? t.name : name.value.trim());
      await call('PUT', ws('/v1/traits/' + encodeURIComponent(n)), JSON.stringify(definition()));
      return n;
    };
    const buttons = writer ? h('div', { class: 'row' },
      h('button', { class: 'primary', onclick: () => guard(async () => { const n = await save(); show('Saved ' + n + '. Values are stored when it is computed.'); await traitsView(); }) }, 'Save'),
      h('button', { onclick: () => guard(async () => { const n = await save(); const out = await post(ws('/v1/traits/' + encodeURIComponent(n) + '/preview?limit=10')); result.replaceChildren(h('p', { class: 'mute' }, 'A sample for ' + n + '. Nothing is stored.'), sampleTable(out)); }) }, 'Save and preview'),
      t ? h('button', { onclick: () => guard(async () => { const out = await post(ws('/v1/traits/' + encodeURIComponent(t.name) + '/compute')); show('Computed ' + t.name + '.'); await traitsView(); return out; }) }, 'Compute now') : null,
      t ? h('button', { onclick: () => guard(async () => { if (!confirm('Delete the definition of ' + t.name + '? Stored values stay on the profiles.')) return; await call('DELETE', ws('/v1/traits/' + encodeURIComponent(t.name))); await traitsView(); }) }, 'Delete') : null)
      : h('p', { class: 'mute' }, 'Changing a trait needs the engineer role.');
    editor.replaceChildren(h('div', { class: 'pn' }, h('h3', {}, t ? 'Trait ' + t.name : 'New trait'), h('div', { class: 'pb' },
      h('div', { class: 'row' }, name, kind, agg, field, win, typ), h('div', { class: 'row' }, desc, h('label', {}, live, ' Update as events arrive')), buttons)));
    result.replaceChildren();
  }

  view.replaceChildren(
    h('h1', {}, 'Traits'),
    h('p', { class: 'lead' }, 'A trait is a value worked out for each customer from their events, such as spend in the last 30 days. Once computed it can be used in the Explorer, segments and audiences by its name.'),
    found.length
      ? table(['Trait', 'Works out', 'Window', 'Last computed', 'Profiles', 'Status'], found.map((t) => ({ name: t.name, cells: [
        t.name,
        word(t.definition.aggregate) + (t.definition.field ? ' of ' + t.definition.field : '') + ' for ' + t.definition.event_kind,
        t.definition.window_days ? t.definition.window_days + ' days' : 'all time',
        (t.last_computed_at ? when(t.last_computed_at) : 'never') + (t.definition.live ? ' (live)' : ''),
        n(t.last_profiles),
        t.last_error ? h('span', {}, badge('failed'), ' ' + t.last_error) : (t.last_computed_at ? badge('succeeded') : 'not computed yet'),
      ] })), (r) => form(found.find((x) => x.name === r.name)))
      : h('div', { class: 'empty' }, 'No traits yet.'),
    writer ? h('div', { class: 'row' }, h('button', { onclick: () => form(null) }, 'New trait')) : null,
    editor, result);
}

// --- vector sync (E29-17) ---------------------------------------------------
// The vector writer's own view, relayed by the platform. A blocked record is shown by its id and
// the reason it was blocked, never its content.

const epoch = (t) => (t ? when(new Date(t * 1000).toISOString()) : 'never');

async function vectorView() {
  const v = await get('/v1/vector-writer');
  if (!v.configured) {
    view.replaceChildren(h('h1', {}, 'Vector sync'),
      h('div', { class: 'empty' }, 'No vector writer is connected. Set CDP_VECTOR_WRITER_URL and CDP_VECTOR_WRITER_TOKEN_FILE on the platform, and status_token in the writer\'s configuration.'));
    return;
  }
  if (!v.reachable) {
    view.replaceChildren(h('h1', {}, 'Vector sync'), h('div', { class: 'error' }, 'The vector writer cannot be read: ' + v.reason + '.'),
      h('div', { class: 'row' }, h('button', { onclick: route }, 'Retry')));
    return;
  }
  if (v.starting) {
    view.replaceChildren(h('h1', {}, 'Vector sync'), h('div', { class: 'empty' }, 'The writer has started and has not finished a first run yet.'),
      h('div', { class: 'row' }, h('button', { onclick: route }, 'Refresh')));
    return;
  }
  const blocked = Object.entries(v.blocked || {});
  const totalBlocked = blocked.reduce((a, [, c]) => a + c, 0);
  const g = v.guardrails || {};
  const sp = v.spend;
  const cap = (used, limit) => (limit == null ? n(used) + ' (no cap)' : n(used) + ' of ' + n(limit));
  const kp = [
    ['Source', v.source === 'kafka' ? 'Kafka topic' : 'Platform feed', 'Into ' + v.target],
    ['Copied', n(v.passed), n(v.unchanged) + ' unchanged'],
    ['Blocked', n(totalBlocked), 'since the writer started'],
    ['Last good run', epoch(v.sync_last_ok), n(v.sync_failures) + ' failed runs'],
  ];
  const guardRows = [
    ['Text built from', (g.text_fields || []).join(', ')],
    ['Stored beside the vector', (g.metadata_fields || []).join(', ') || 'nothing'],
    ['Personal data', g.pii + (g.pii_kinds ? ' (' + g.pii_kinds + ' kinds)' : ' (all kinds)')],
    ['Blocked phrases', n(g.deny_terms) + ' phrases, ' + n(g.deny_if_rules) + ' field rules'],
    ['Length', n(g.min_chars) + ' to ' + n(g.max_chars) + ' characters (too long: ' + g.on_too_long + ')'],
    ['Duplicates', g.block_duplicates ? 'blocked' : 'allowed'],
    ['Mode', g.dry_run ? 'dry run: nothing is written' : 'live'],
  ];
  const kv = (rows) => table(['Setting', 'Value'], rows.map((r) => ({ cells: r })));
  view.replaceChildren(
    h('h1', {}, 'Vector sync'),
    h('p', { class: 'lead' }, 'The vector writer copies customer profiles into a vector database. Blocked records are listed by id and reason only; their content is never shown here.'),
    h('div', { class: 'grid g4' }, kp.map(([l, val, d]) => h('div', { class: 'kpi' }, h('div', { class: 'l' }, l), h('div', { class: 'v' }, val), h('div', { class: 'd' }, d)))),
    h('h3', {}, 'Guardrails'), kv(guardRows),
    h('h3', {}, 'Blocked by reason'),
    blocked.length ? table(['Reason', 'Records'], blocked.map(([r, c]) => ({ cells: [r, n(c)] }))) : h('div', { class: 'empty' }, 'Nothing has been blocked.'),
    h('h3', {}, 'Recent blocked records'),
    (v.recent_blocks || []).length
      ? table(['Customer', 'Reason', 'Detail'], v.recent_blocks.map((b) => ({ cells: [b.id, b.reason, b.detail] })))
      : h('div', { class: 'empty' }, 'No blocked records.'),
    h('h3', {}, 'Embedding spend today'),
    sp ? kv([['Requests', cap(sp.day_requests, sp.daily_requests_cap)], ['Estimated tokens', cap(sp.day_tokens, sp.daily_tokens_cap)],
      ['Per minute limit', sp.requests_per_minute_cap == null ? 'no cap' : n(sp.requests_per_minute_cap)],
      ['Circuit breaker', sp.breaker_open_until && sp.breaker_open_until * 1000 > Date.now() ? 'open until ' + epoch(sp.breaker_open_until) : 'closed']])
      : h('div', { class: 'empty' }, 'No spend limits are set.'),
    h('h3', {}, 'Recent runs'),
    (v.runs || []).length
      ? table(['Started', 'Kind', 'Outcome', 'Written', 'Removed', 'Blocked', 'Checksum'], v.runs.map((r) => ({ cells: [epoch(r.started_at), r.kind, badge(r.outcome === 'ok' ? 'succeeded' : 'failed'), n(r.counts.written), n(r.counts.removed), n(r.counts.blocked), (r.checksum || '').slice(0, 12)] })))
      : h('div', { class: 'empty' }, 'No run evidence yet (set sync.evidence_dir in the writer).'),
    h('div', { class: 'row' }, h('button', { onclick: route }, 'Refresh')));
}

async function audienceView(name) {
  const segments = (await get(ws('/v1/segments'))).segments;
  const engineer = can('engineer');
  const admin = can('admin');
  let aud = null;
  try { aud = await get(ws('/v1/audiences/' + encodeURIComponent(name))); } catch (e) { if (e.status !== 404) throw e; }
  const msg = h('p', { class: 'mute', id: 'aud-status' });
  const segSel = h('select', { 'aria-label': 'Segment', disabled: !engineer }, segments.map((x) => h('option', { value: x.name, selected: aud && aud.segment === x.name }, x.name + (x.published_version ? '' : ' (draft)'))));
  const purpose = h('input', { type: 'text', value: aud ? aud.purpose : '', placeholder: 'marketing_email', 'aria-label': 'Consent purpose', disabled: !engineer });
  // The destination: how the audience's changes leave the platform. Pull is read through the API;
  // the others are sent by a delivery. Connection settings are secret:// references only.
  const dest = aud ? aud.destination : { kind: 'pull' };
  const kindSel = h('select', { 'aria-label': 'Destination kind', disabled: !engineer },
    ['pull', 'file', 'sftp', 'postgresql', 'mysql', 'sqlserver', 'snowflake', 'databricks', 'bigquery', 'kafka', 'rest'].map((k) => h('option', { value: k, selected: dest.kind === k }, k)));
  const rest = Object.assign({}, dest); delete rest.kind;
  // The settings every push kind shares have their own fields; the box holds the rest.
  const shared = {};
  ['retry_base_seconds', 'retry_max_seconds', 'max_batches_per_minute', 'suppress_segments', 'frequency_cap', 'sync_after_segment'].forEach((k) => { if (k in rest) { shared[k] = rest[k]; delete rest[k]; } });
  const num = (label, key, ph) => h('input', { type: 'number', min: '1', step: '1', style: 'width:7em', placeholder: ph, 'aria-label': label, disabled: !engineer, value: shared[key] == null ? '' : String(shared[key]) });
  const sharedF = {
    retryBase: num('Retry wait in seconds', 'retry_base_seconds', 'e.g. 30'),
    retryMax: num('Longest retry wait in seconds', 'retry_max_seconds', 'e.g. 3600'),
    perMinute: num('Most batches per minute', 'max_batches_per_minute', 'no limit'),
    suppress: h('input', { type: 'text', placeholder: 'segment names, comma separated (up to 5)', 'aria-label': 'Suppression segments', disabled: !engineer, value: (shared.suppress_segments || []).join(', ') }),
    capAdds: num('Frequency cap: most adds', 'x', 'adds'),
    capHours: num('Frequency cap: per hours', 'x', 'hours'),
    follow: h('input', { type: 'checkbox', 'aria-label': 'Sync after the segment is evaluated', disabled: !engineer, checked: shared.sync_after_segment === true }),
  };
  if (shared.frequency_cap) { sharedF.capAdds.value = String(shared.frequency_cap.max_adds); sharedF.capHours.value = String(shared.frequency_cap.per_hours); }
  // A starting point for each kind. Every address and credential is a secret:// reference; the
  // optional settings (retry_base_seconds, retry_max_seconds, max_batches_per_minute,
  // suppress_segments, frequency_cap, sync_after_segment) work on every kind.
  const examples = {
    file: { directory: 'exports/ads', format: 'ndjson' },
    sftp: { url: 'secret://env/SFTP_URL', directory: 'incoming', format: 'csv', host_key: 'SHA256:...' },
    postgresql: { url: 'secret://env/PG_URL', table: 'public.members', audience_column: 'audience' },
    mysql: { url: 'secret://env/MYSQL_URL', table: 'crm.members', audience_column: 'audience' },
    sqlserver: { url: 'secret://env/MSSQL_URL', table: 'dbo.members', audience_column: 'audience' },
    snowflake: { url: 'secret://env/SNOWFLAKE_URL', token: 'secret://env/SNOWFLAKE_TOKEN', table: 'DB.PUBLIC.MEMBERS', warehouse: 'COMPUTE_WH' },
    databricks: { url: 'secret://env/DATABRICKS_URL', token: 'secret://env/DATABRICKS_TOKEN', table: 'main.crm.members', warehouse_id: 'abc123' },
    bigquery: { url: 'secret://env/BIGQUERY_URL', token: 'secret://env/BIGQUERY_TOKEN', table: 'my-project.crm.members', location: 'EU' },
    kafka: { url: 'secret://env/KAFKA_URL', topic: 'audience-changes' },
    rest: { url: 'secret://env/HOOK_URL', headers: { Authorization: 'secret://env/HOOK_TOKEN' }, signing_secret: 'secret://env/HOOK_SIGNING_KEY', item_template: { user: { external_id: '{{id}}' }, action: '{{change}}' } },
  };
  const exampleFor = (k) => examples[k] ? JSON.stringify(examples[k], null, 2) : '';
  const destBox = h('textarea', { rows: 8, cols: 52, 'aria-label': 'Destination settings', disabled: !engineer,
    placeholder: exampleFor(dest.kind) || '{"url": "secret://env/HOOK_URL"}' }, dest.kind === 'pull' ? '' : JSON.stringify(rest, null, 2));
  kindSel.addEventListener('change', () => {
    destBox.placeholder = exampleFor(kindSel.value) || '';
  });
  const fillExample = h('button', { class: 'btn', type: 'button', disabled: !engineer, onclick: () => {
    destBox.value = exampleFor(kindSel.value);
  } }, 'Fill in an example');
  const destination = () => {
    const d = Object.assign({ kind: kindSel.value }, kindSel.value === 'pull' || !destBox.value.trim() ? {} : JSON.parse(destBox.value));
    if (kindSel.value === 'pull') return d;
    const put = (key, el) => { const t = el.value.trim(); if (t !== '') d[key] = Number(t); };
    put('retry_base_seconds', sharedF.retryBase); put('retry_max_seconds', sharedF.retryMax); put('max_batches_per_minute', sharedF.perMinute);
    const names = sharedF.suppress.value.split(',').map((x) => x.trim()).filter(Boolean);
    if (names.length) d.suppress_segments = names;
    if (sharedF.capAdds.value.trim() || sharedF.capHours.value.trim()) d.frequency_cap = { max_adds: Number(sharedF.capAdds.value), per_hours: Number(sharedF.capHours.value) };
    if (sharedF.follow.checked) d.sync_after_segment = true;
    return d;
  };
  const act = async (label, fn) => {
    msg.textContent = '';
    let note;
    try { note = await fn(); } catch (e) {
      // A refused sync is kept as a failed run with its reason: redraw so the history shows it.
      msg.textContent = label + ': ' + e.message;
      if (label === 'Sync') {
        await audienceView(name);
        const p = document.getElementById('aud-status');
        if (p) p.textContent = label + ': ' + e.message;
      }
      return;
    }
    await audienceView(name);
    const p = document.getElementById('aud-status');
    if (p && typeof note === 'string') p.textContent = note;
  };
  const save = h('button', { class: 'primary', onclick: () => act('Save', () => call('PUT', ws('/v1/audiences/' + encodeURIComponent(name)),
    JSON.stringify({ segment: segSel.value, purpose: purpose.value.trim(), destination: destination() }))) }, aud ? 'Save as new version' : 'Create audience');
  const sync = aud ? h('button', { onclick: () => act('Sync', async () => {
    const r = await post(ws('/v1/audiences/' + encodeURIComponent(name) + '/sync'), JSON.stringify({}));
    return r.added + ' to add, ' + r.removed + ' to remove, ' + r.excluded_no_consent + ' left out for no consent; the destination should now hold ' + r.held + '.';
  }) }, 'Sync now') : null;
  const syncRows = aud ? aud.syncs.map((x) => ({ cells: [
    '#' + x.id, badge(x.status === 'succeeded' ? 'succeeded' : 'failed'), when(x.started_at),
    x.status === 'succeeded' ? '+' + n(x.added) + ' / −' + n(x.removed) : '',
    x.status === 'succeeded' ? n(x.excluded_no_consent) : '',
    x.status === 'succeeded' ? n(x.held) : '',
    x.status !== 'succeeded' ? (x.error || 'failed') : (x.received == null ? 'not reported' : (x.reconciled ? 'matches (' + n(x.received) + ')' : 'MISMATCH: destination holds ' + n(x.received))),
  ] })) : [];
  view.replaceChildren(h('h1', {}, name),
    h('p', { class: 'lead' }, aud ? 'Version ' + aud.version + ' · holds ' + n(aud.held) + ' · destination: ' + (aud.destination.kind === 'pull' ? 'read the changes through the API (pull)' : 'pushed to ' + aud.destination.kind) : 'New audience, not saved yet.'),
    !engineer ? h('p', { class: 'mute' }, 'Editing an audience needs the engineer role.') : null,
    h('div', { class: 'pn' }, h('h3', {}, 'Definition'), h('div', { class: 'pb' }, h('div', { class: 'row' }, h('label', { class: 'mute' }, 'Segment '), segSel, h('label', { class: 'mute' }, ' Purpose '), purpose), h('div', { class: 'row' }, h('label', { class: 'mute' }, 'Destination '), kindSel, destBox, engineer ? fillExample : null),
      h('div', { class: 'row' }, h('label', { class: 'mute' }, 'Retry wait '), sharedF.retryBase, h('label', { class: 'mute' }, ' up to '), sharedF.retryMax, h('label', { class: 'mute' }, ' s; most batches per minute '), sharedF.perMinute),
      h('div', { class: 'row' }, h('label', { class: 'mute' }, 'Leave out members of '), sharedF.suppress),
      h('div', { class: 'row' }, h('label', { class: 'mute' }, 'Frequency cap: at most '), sharedF.capAdds, h('label', { class: 'mute' }, ' adds per '), sharedF.capHours, h('label', { class: 'mute' }, ' hours')),
      h('div', { class: 'row' }, sharedF.follow, h('label', { class: 'mute' }, ' Sync after the segment is evaluated (follow the segment)')),
      h('p', { class: 'mute' }, 'These settings apply to every push destination kind; the box above holds the settings of the chosen kind.'), engineer ? h('div', { class: 'row' }, save) : null)),
    aud ? h('div', { class: 'row' }, admin ? sync : h('span', { class: 'mute' }, 'Syncing needs the admin role.')) : null,
    msg,
    aud ? h('div', { class: 'pn' }, h('h3', {}, 'Sync history'), syncRows.length ? table(['Sync', 'Result', 'Started', 'Changes', 'No consent', 'Holds', 'Reason or reconciliation'], syncRows) : h('div', { class: 'empty' }, 'Never synced.')) : null,
    aud ? h('div', { class: 'pn' }, h('h3', {}, 'Versions'), table(['Version', 'Segment', 'Purpose', 'By', 'When'], aud.versions.map((v) => ({ cells: ['v' + v.version, v.segment, v.purpose, v.created_by, when(v.created_at)] })))) : null);
  if (aud && aud.destination.kind !== 'pull') view.append(await deliveriesPanel(name, admin));
  if (aud) view.append(await schedulePanel('audience', name));
}

// Deliveries of a push audience (E26-3): what each sync sent where, with its plan, lineage and evidence.
// Evidence is counts, a checksum and the attempts; it never holds a customer id.
async function deliveriesPanel(name, admin) {
  const base = '/v1/audiences/' + encodeURIComponent(name);
  const r = await get(ws(base + '/deliveries?limit=20'));
  const shown = h('pre', { id: 'delivery-detail' });
  const show = (label, path) => h('button', { class: 'btn', type: 'button', onclick: async () => {
    try { shown.textContent = JSON.stringify(await get(ws(path)), null, 2); } catch (e) { shown.textContent = e.message; }
  } }, label);
  const sendNow = (d) => h('button', { class: 'btn', type: 'button', onclick: async () => {
    try { await post(ws(base + '/syncs/' + d.sync_id + '/delivery/run'), ''); await audienceView(name); } catch (e) { shown.textContent = e.message; }
  } }, d.status === 'failed' ? 'Try again' : 'Send now');
  const rows = r.deliveries.map((d) => ({ cells: [
    d.sync_id == null ? 'erasure' : '#' + d.sync_id,
    h('span', { class: 'badge ' + (d.status === 'delivered' ? 'succeeded' : d.status === 'failed' ? 'failed' : 'queued') }, d.status),
    n(d.attempts) + '/' + n(d.max_attempts),
    d.status === 'delivered' ? '+' + n(d.adds_sent) + ' / −' + n(d.removes_sent) + (d.withheld_no_consent ? ' (' + n(d.withheld_no_consent) + ' withheld)' : '') + (d.evidence && d.evidence.withheld_by_destination_rules ? ' (' + n(d.evidence.withheld_by_destination_rules) + ' held by rules)' : '') : '',
    d.last_error || (d.evidence && d.evidence.target) || '',
    h('span', { class: 'row' }, d.sync_id == null ? null : show('Plan', base + '/syncs/' + d.sync_id + '/plan'), d.sync_id == null ? null : show('Lineage', base + '/syncs/' + d.sync_id + '/lineage'), d.sync_id == null ? null : show('Evidence', base + '/syncs/' + d.sync_id + '/delivery'), d.sync_id == null ? null : show('Members', base + '/syncs/' + d.sync_id + '/members?limit=200'), admin && d.sync_id != null && d.status !== 'delivered' && d.status !== 'sending' ? sendNow(d) : null),
  ] }));
  return h('div', { class: 'pn', id: 'deliveries' }, h('h3', {}, 'Deliveries'), h('div', { class: 'pb' }, rows.length ? table(['Sync', 'Status', 'Attempts', 'Sent', 'Target or last error', ''], rows) : h('div', { class: 'empty' }, 'Nothing queued yet: sync the audience.'), shown));
}

async function overviewView() {
  const o = await get(ws('/v1/overview'));
  const p = o.platform, s = o.sources;
  const done = o.checklist.filter((c) => c.done).length;
  view.replaceChildren(
    h('h1', {}, 'Overview'),
    o.isolation_enforced ? null : h('div', { class: 'error' }, 'The control database role bypasses row-level security (a superuser or BYPASSRLS role). Workspaces are separated by the application only. Connect the platform as an ordinary role.'),
    h('p', { class: 'lead' }, 'Workspace ' + o.workspace + '. Customer and source counts are for this workspace; pipelines and runs are for the whole platform.'),
    h('div', { class: 'grid g4' },
      kpi('Customer profiles', n(o.customers.profiles), o.customers.profiles ? 'In this workspace' : 'None loaded yet'),
      kpi('Data sources', n(s.total), s.total ? s.healthy + ' healthy · ' + s.failing + ' failing · ' + s.untested + ' untested' : 'None connected', '#/sources'),
      kpi('Runs, last 24 h', n(p.runs_24h.succeeded + p.runs_24h.failed), p.runs_24h.succeeded + ' succeeded · ' + p.runs_24h.failed + ' failed', '#/runs'),
      kpi('Rows written, last 24 h', n(p.runs_24h.rows_written), p.runs_active + ' run' + (p.runs_active === 1 ? '' : 's') + ' active'),
      can('admin') ? kpi('Privacy requests', n(o.privacy.requests_open), o.privacy.requests_overdue ? o.privacy.requests_overdue + ' overdue' : 'None overdue', '#/requests') : null),
    h('div', { class: 'pn', style: 'margin-top:12px' },
      h('h3', {}, 'Set up this workspace (' + done + ' of ' + o.checklist.length + ')'),
      h('div', { class: 'pb' }, o.checklist.map((c) => h('div', { class: 'row' },
        h('span', { class: 'badge ' + (c.done ? 'succeeded' : 'queued') }, c.done ? 'done' : 'to do'),
        h('a', { href: c.href }, c.title))))),
    await activityPanel());
}

function checkRows(test) {
  return test.checks.map((c) => h('div', { class: 'row' },
    h('span', { class: 'badge ' + (c.ok ? 'succeeded' : 'failed') }, c.ok ? 'pass' : 'fail'),
    h('b', {}, c.name),
    h('span', { class: 'mute' }, c.ok ? c.note : (c.code + ': ' + c.message + (c.remediation ? ' — ' + c.remediation : '')))));
}

const HEALTH_BADGE = { healthy: 'succeeded', failing: 'failed', stale: 'queued', paused: 'queued', never_synced: 'queued' };
const healthBadge = (x) => h('span', { class: 'badge ' + (HEALTH_BADGE[x.state] || 'queued') }, x.state.replace('_', ' '));

// What the wizard can connect: the config key that names the data, and how to label it.
const CONNECT_KINDS = [
  { id: 'postgresql', label: 'PostgreSQL', key: 'table', target: 'Table', placeholder: 'public.customers', hint: 'schema-qualified if it is not in the default schema' },
  { id: 'mysql', label: 'MySQL', key: 'table', target: 'Table', placeholder: 'customers', hint: 'in the database the secret names' },
  { id: 'sqlserver', label: 'SQL Server', key: 'table', target: 'Table', placeholder: 'dbo.customers', hint: 'schema.table' },
  { id: 'sftp', label: 'SFTP files', key: 'path', target: 'Path', placeholder: '/drop/customers_*.csv', hint: 'a file or a pattern on the server', file: true },
  // The REST API wizard has no form for its settings yet, so it is saved without a test: register
  // one through the API (PUT /v1/sources/{name}), which can be tested.
  { id: 'kafka', label: 'Kafka topic', key: 'topic', target: 'Topic', placeholder: 'customer-events', hint: 'the topic to read' },
  { id: 'nats', label: 'NATS JetStream', key: 'stream', target: 'Stream', placeholder: 'CUSTOMERS', hint: 'the stream to read' },
  { id: 'api', label: 'REST API (JSON)', key: null, target: null, hint: '', api: true, noSecret: true },
  { id: 'odbc', label: 'ODBC database', key: 'table', target: 'Table', placeholder: 'dbo.customers', hint: 'the table the ODBC connection reads', untested: true },
  { id: 'delta', label: 'Delta table', key: 'path', target: 'Path', placeholder: '/data/delta/customers or s3://bucket/delta/customers', hint: 'the table folder', noSecret: true },
  { id: 'objects', label: 'Object storage files (S3)', key: 'path', target: 'Path', placeholder: 's3://bucket/customers/*.csv', hint: 'the bucket path; the format below says how to read it', noSecret: true, format: true },
  { id: 'postgresql_cdc', label: 'PostgreSQL changes (CDC)', key: 'table', target: 'Table', placeholder: 'public.orders', hint: 'one table per pipeline; inserts, updates and deletes arrive as rows with _op', cdc: true, untested: true },
  { id: 'iceberg', label: 'Apache Iceberg (target only)', key: 'table', target: 'Table', placeholder: 'analytics.orders', hint: 'namespace.table; append only; use it as a pipeline target', iceberg: true, untested: true },
  { id: 'csv', label: 'CSV files', key: 'path', target: 'Path', placeholder: '/data/customers.csv or s3://bucket/customers/*.csv', hint: 'a path the worker can read, or an object-store URL', noSecret: true },
  { id: 'json', label: 'JSON files', key: 'path', target: 'Path', placeholder: '/data/customers.json or s3://bucket/customers/*.json', hint: 'a path the worker can read, or an object-store URL', noSecret: true },
  { id: 'parquet', label: 'Parquet files', key: 'path', target: 'Path', placeholder: '/data/customers.parquet or s3://bucket/customers/', hint: 'a path the worker can read, or an object-store URL', noSecret: true },
];

// The connection wizard (E18-5): details, then the connection (secret
// references only), then a test. The source is saved before it is tested and
// can be edited and tested again; nothing here ever takes a password.
async function connectView() {
  if (!can('engineer')) { view.replaceChildren(h('h1', {}, 'Connect a data source'), h('p', { class: 'mute' }, 'Connecting a source needs the engineer role.')); return; }
  const f = {
    name: h('input', { type: 'text', maxlength: '64', placeholder: 'crm', 'aria-label': 'Source name' }),
    description: h('input', { type: 'text', maxlength: '512', placeholder: 'What this data is', 'aria-label': 'Description' }),
    owner: h('input', { type: 'text', maxlength: '512', placeholder: 'Who to ask', 'aria-label': 'Owner' }),
    url: h('input', { type: 'text', placeholder: 'secret://env/CRM_DATABASE_URL', 'aria-label': 'Connection secret reference' }),
    table: h('input', { type: 'text', placeholder: 'customers', 'aria-label': 'Table' }),
    format: h('select', { 'aria-label': 'File format' }, ['csv', 'json', 'parquet', 'excel', 'fixed_width'].map((x) => h('option', { value: x }, x))),
    hostKey: h('input', { type: 'text', placeholder: 'ssh-ed25519 AAAA… (the server public key)', 'aria-label': 'Host key' }),
    apiUrl: h('input', { type: 'text', placeholder: 'https://api.example.com/v1/customers', 'aria-label': 'Endpoint URL' }),
    records: h('input', { type: 'text', placeholder: 'data.items (empty when the answer is the list)', 'aria-label': 'Records path' }),
    auth: h('select', { 'aria-label': 'Authentication' }, [['none', 'None'], ['api_key', 'API key in a header'], ['bearer', 'Bearer token']].map(([v, l]) => h('option', { value: v }, l))),
    authName: h('input', { type: 'text', placeholder: 'X-API-Key', 'aria-label': 'Header name' }),
    authSecret: h('input', { type: 'text', placeholder: 'secret://env/PARTNER_API_KEY', 'aria-label': 'Key or token secret reference' }),
    objFormat: h('select', { 'aria-label': 'Object file format' }, ['csv', 'json', 'parquet'].map((x) => h('option', { value: x }, x))),
    slot: h('input', { type: 'text', placeholder: 'cdp_orders_slot', 'aria-label': 'Replication slot' }),
    publication: h('input', { type: 'text', placeholder: 'cdp_orders_pub', 'aria-label': 'Publication' }),
    catalogType: h('select', { 'aria-label': 'Iceberg catalog type' }, ['rest', 'sql'].map((x) => h('option', { value: x }, x))),
    warehouse: h('input', { type: 'text', placeholder: 's3://bucket/warehouse (optional)', 'aria-label': 'Iceberg warehouse' }),
    icebergToken: h('input', { type: 'text', placeholder: 'secret://env/ICEBERG_TOKEN (optional)', 'aria-label': 'Iceberg token secret reference' }),
    extra: h('textarea', { rows: '4', placeholder: '{ "query": "select ..." }', 'aria-label': 'Extra settings (JSON)', style: 'width:100%;font-family:monospace' }),
  };
  const connector = h('select', { 'aria-label': 'Connector' }, CONNECT_KINDS.map((k) => h('option', { value: k.id }, k.label)));
  const kind = () => CONNECT_KINDS.find((k) => k.id === connector.value);
  const tableRow = h('div', { class: 'row' });
  const formatRow = h('div', { class: 'row' });
  const hostRow = h('div', { class: 'row' });
  const apiRows = h('div', {});
  const objRow = h('div', { class: 'row' });
  const cdcRows = h('div', {});
  const icebergRows = h('div', {});
  const secretRow = h('div', { class: 'row' }, h('b', {}, 'Secret'), f.url, h('span', { class: 'mute' }, 'a reference to where the connection URL is kept'));
  const adapt = () => {
    const k = kind();
    secretRow.style.display = k.noSecret ? 'none' : '';
    if (k.target) { f.table.setAttribute('aria-label', k.target); f.table.placeholder = k.placeholder; }
    tableRow.replaceChildren(...(k.target ? [h('b', {}, k.target), f.table, h('span', { class: 'mute' }, k.hint)] : []));
    formatRow.replaceChildren(...(k.file ? [h('b', {}, 'File format'), f.format, h('span', { class: 'mute' }, 'how the files are read')] : []));
    hostRow.replaceChildren(...(k.file ? [h('b', {}, 'Host key'), f.hostKey, h('span', { class: 'mute' }, 'the server public key to trust; not a secret')] : []));
    objRow.replaceChildren(...(k.format ? [h('b', {}, 'File format'), f.objFormat, h('span', { class: 'mute' }, 'how the objects are read')] : []));
    cdcRows.replaceChildren(...(k.cdc ? [
      h('div', { class: 'row' }, h('b', {}, 'Slot'), f.slot, h('span', { class: 'mute' }, 'the logical replication slot this pipeline owns; one slot per pipeline')),
      h('div', { class: 'row' }, h('b', {}, 'Publication'), f.publication, h('span', { class: 'mute' }, 'created for the table when it is missing; the role must own the table')),
      h('p', { class: 'mute' }, 'Needs wal_level=logical and a role with REPLICATION. An unread slot holds back WAL on the source.')] : []));
    icebergRows.replaceChildren(...(k.iceberg ? [
      h('div', { class: 'row' }, h('b', {}, 'Catalog'), f.catalogType, h('span', { class: 'mute' }, 'rest catalog or sql catalog')),
      h('div', { class: 'row' }, h('b', {}, 'Warehouse'), f.warehouse, h('span', { class: 'mute' }, 'where the catalog keeps data files, when it needs telling')),
      h('div', { class: 'row' }, h('b', {}, 'Token'), f.icebergToken, h('span', { class: 'mute' }, 'a reference to the catalog bearer token, if it needs one')),
      h('p', { class: 'mute' }, 'The connection above is the catalog address. The Iceberg writer is built only into images made with the iceberg feature.')] : []));
    const authRows = () => (f.auth.value === 'none' ? [] : [
      ...(f.auth.value === 'api_key' ? [h('div', { class: 'row' }, h('b', {}, 'Header'), f.authName, h('span', { class: 'mute' }, 'the header that carries the key'))] : []),
      h('div', { class: 'row' }, h('b', {}, 'Secret'), f.authSecret, h('span', { class: 'mute' }, 'a reference to where the key or token is kept')),
    ]);
    const paintApi = () => apiRows.replaceChildren(...(k.api ? [
      h('div', { class: 'row' }, h('b', {}, 'Endpoint'), f.apiUrl, h('span', { class: 'mute' }, 'the URL the platform calls; a plain URL, or a secret reference when it holds a key')),
      h('div', { class: 'row' }, h('b', {}, 'Records'), f.records, h('span', { class: 'mute' }, 'where the list sits in the answer')),
      h('div', { class: 'row' }, h('b', {}, 'Authentication'), f.auth), ...authRows()] : []));
    paintApi();
    f.auth.onchange = paintApi;
  };
  connector.addEventListener('change', adapt);
  adapt();
  const message = h('div', {});
  const result = h('div', {});
  const save = h('button', { class: 'primary', onclick: async () => {
    message.replaceChildren(); result.replaceChildren();
    const name = f.name.value.trim();
    if (!/^[a-z0-9_-]{1,64}$/.test(name)) { message.replaceChildren(h('div', { class: 'error' }, 'Name: 1 to 64 lower-case letters, digits, - or _.')); return; }
    const k = kind();
    if (k.api && !f.apiUrl.value.trim()) { message.replaceChildren(h('div', { class: 'error' }, 'Give the endpoint URL.')); return; }
    if (k.api && f.auth.value !== 'none' && !f.authSecret.value.trim().startsWith('secret://')) { message.replaceChildren(h('div', { class: 'error' }, 'The key or token must be a secret reference such as secret://env/PARTNER_API_KEY. The platform never stores it.')); return; }
    if (k.api && f.auth.value === 'api_key' && !f.authName.value.trim()) { message.replaceChildren(h('div', { class: 'error' }, 'Name the header that carries the key.')); return; }
    if (!k.noSecret && !f.url.value.trim().startsWith('secret://')) { message.replaceChildren(h('div', { class: 'error' }, 'The connection must be a secret reference such as secret://env/CRM_DATABASE_URL. The platform never stores a password.')); return; }
    if (k.cdc && (!/^[a-z0-9_]{1,63}$/.test(f.slot.value.trim()) || !/^[a-z0-9_]{1,63}$/.test(f.publication.value.trim()))) { message.replaceChildren(h('div', { class: 'error' }, 'Slot and publication: 1 to 63 lower-case letters, digits or _.')); return; }
    if (k.iceberg && f.icebergToken.value.trim() && !f.icebergToken.value.trim().startsWith('secret://')) { message.replaceChildren(h('div', { class: 'error' }, 'The token must be a secret reference such as secret://env/ICEBERG_TOKEN.')); return; }
    if (k.target && !f.table.value.trim()) { message.replaceChildren(h('div', { class: 'error' }, 'Name the ' + k.target.toLowerCase() + ' to read.')); return; }
    if (k.target && f.table.value.trim().startsWith('secret://')) { message.replaceChildren(h('div', { class: 'error' }, 'The ' + k.target.toLowerCase() + ' is a plain name, not a secret reference.')); return; }
    save.disabled = true;
    try {
      const config = {};
      if (!k.noSecret) config.url = f.url.value.trim();
      if (k.key) config[k.key] = f.table.value.trim();
      if (k.cdc) { config.slot = f.slot.value.trim(); config.publication = f.publication.value.trim(); }
      if (k.iceberg) {
        const catalog = { type: f.catalogType.value };
        if (f.warehouse.value.trim()) catalog.warehouse = f.warehouse.value.trim();
        config.catalog = catalog;
        if (f.icebergToken.value.trim()) config.token = f.icebergToken.value.trim();
        config.mode = 'append';
      }
      if (k.api) {
        config.url = f.apiUrl.value.trim();
        if (f.records.value.trim()) config.records = f.records.value.trim();
        if (f.auth.value === 'api_key') config.auth = { type: 'api_key', name: f.authName.value.trim(), value: f.authSecret.value.trim() };
        if (f.auth.value === 'bearer') config.auth = { type: 'bearer', token: f.authSecret.value.trim() };
      }
      let extra = {};
      if (f.extra.value.trim()) {
        try { extra = JSON.parse(f.extra.value); } catch (e) { throw new Error('Extra settings: not valid JSON (' + e.message + ')'); }
        if (extra === null || typeof extra !== 'object' || Array.isArray(extra)) throw new Error('Extra settings: give a JSON object such as { "query": "select ..." }');
      }
      const connectorId = k.format ? f.objFormat.value : k.id;
      if (k.file || k.id === 'csv' || k.id === 'json' || k.id === 'parquet') { if (k.file) config.format = f.format.value; if (k.file && f.hostKey.value.trim()) config.host_key = f.hostKey.value.trim(); }
      for (const [name, value] of Object.entries(extra)) { if (!(name in config)) config[name] = value; }
      const body = { connector: connectorId, config, description: f.description.value.trim() || null, owner: f.owner.value.trim() || null };
      await call('PUT', ws('/v1/sources/' + encodeURIComponent(name)), JSON.stringify(body));
      if (k.untested) {
        result.replaceChildren(h('div', { class: 'pn' }, h('h3', {}, 'Saved'), h('div', { class: 'pb' },
          h('p', {}, k.label + ' sources are saved, but the platform has no connection test for them yet. Check this one by running its pipeline with --dry-run.'),
          h('p', {}, h('a', { href: '#/sources/' + encodeURIComponent(name) }, 'Open ' + name)))));
        save.disabled = false; return;
      }
      const test = await post(ws('/v1/sources/' + encodeURIComponent(name) + '/test'));
      result.replaceChildren(h('div', { class: 'pn' }, h('h3', {}, 'Connection test · ' + (test.ok ? 'passed' : 'failed')), h('div', { class: 'pb' }, checkRows(test),
        test.ok ? h('p', {}, h('a', { href: '#/sources/' + encodeURIComponent(name) }, 'Open ' + name + ' to map its columns'))
          : h('p', { class: 'mute' }, 'The source is saved. Fix the reference or the table above and press Connect again to retry.'))));
    } catch (e) { message.replaceChildren(h('div', { class: 'error' }, e.message)); }
    save.disabled = false;
  } }, 'Connect and test');
  const row = (label, el, hint) => h('div', { class: 'row' }, h('b', {}, label), el, hint ? h('span', { class: 'mute' }, hint) : null);
  view.replaceChildren(h('h1', {}, 'Connect a data source'),
    h('p', { class: 'lead' }, 'Three steps: describe it, say where it lives, test it. PostgreSQL, MySQL, SQL Server, SFTP, Kafka, NATS and CSV, JSON or Parquet files can be tested here; REST API, Delta and S3 object files are set up here too. ODBC is saved without a test. Other connectors are registered through the API (PUT /v1/sources/{name}).'),
    h('div', { class: 'pn' }, h('h3', {}, '1 · Details'), h('div', { class: 'pb' }, row('Name', f.name, 'lower-case, no spaces'), row('Description', f.description), row('Owner', f.owner))),
    h('div', { class: 'pn' }, h('h3', {}, '2 · Connection'), h('div', { class: 'pb' }, row('Connector', connector), secretRow, apiRows, tableRow, cdcRows, icebergRows, objRow, formatRow, hostRow, row('Extra settings', f.extra, 'optional JSON for settings this form has no field for; secrets must be references'))),
    h('div', { class: 'pn' }, h('h3', {}, '3 · Test'), h('div', { class: 'pb' }, h('div', { class: 'row' }, save), message)),
    result);
}

// The pipeline builder (E36-7): a pipeline made from the customer's registered sources, no YAML typed.
// It writes `ref:` for the source and the target, so the connection stays in the registry.
async function builderView() {
  const list = await get(ws('/v1/sources'));
  const f = {
    name: h('input', { 'aria-label': 'Pipeline name', placeholder: 'orders-copy' }),
    source: h('select', { 'aria-label': 'Source' }, list.map((s) => h('option', { value: s.name }, s.name + ' (' + s.connector + ')'))),
    from: h('input', { 'aria-label': 'Source table', placeholder: 'public.orders' }),
    target: h('select', { 'aria-label': 'Target' }, list.map((s) => h('option', { value: s.name }, s.name + ' (' + s.connector + ')'))),
    to: h('input', { 'aria-label': 'Target table', placeholder: 'public.orders_copy' }),
    mode: h('select', { 'aria-label': 'Write mode' }, ['append', 'upsert', 'replace'].map((m) => h('option', { value: m }, m))),
    keys: h('input', { 'aria-label': 'Key columns', placeholder: 'id, tenant_id' }),
    cron: h('input', { 'aria-label': 'Schedule', placeholder: 'leave empty to run once, or */15 * * * *' }),
    columns: h('textarea', { rows: '4', 'aria-label': 'Column mapping', style: 'width:100%;font-family:monospace', placeholder: 'one per line: source_column -> target_column\nadd : integer to convert (string, integer, float, boolean, date)\nleave empty to copy every column as it is' }),
    filter: h('input', { 'aria-label': 'Row filter', placeholder: "optional, e.g. amount > 0" }),
  };
  if (list.length > 1) f.target.selectedIndex = 1;
  const yamlBox = h('pre', { id: 'builder-yaml', class: 'code' });
  const message = h('div', { id: 'builder-msg' });
  const quote = (v) => "'" + v.replace(/'/g, "''") + "'";
  // 'a -> b' renames a to b; a line with only 'a' keeps the name; ': integer' at the end converts the
  // column (string, integer, float, boolean or date). Returns [from, to, type] triples; a type the
  // engine does not know comes back as the text 'bad:<type>' so it can be reported.
  const CAST_TYPES = ['string', 'integer', 'float', 'boolean', 'date'];
  const columnPairs = () => f.columns.value.split('\n').map((l) => l.trim()).filter(Boolean).map((l) => {
    let type = null;
    const at = l.lastIndexOf(':');
    if (at > 0) { type = l.slice(at + 1).trim(); l = l.slice(0, at).trim(); if (!CAST_TYPES.includes(type)) type = 'bad:' + type; }
    const [from, to] = l.split('->').map((x) => x.trim());
    return [from, to || from, type];
  });
  const compose = () => {
    const name = f.name.value.trim();
    const keys = f.keys.value.split(',').map((k) => k.trim()).filter(Boolean);
    const cron = f.cron.value.trim();
    const lines = ['apiVersion: platform/v2', 'kind: Pipeline', 'metadata: { name: ' + name + ' }', 'spec:',
      '  lifecycle: ' + (cron ? 'scheduled' : 'one_time')];
    if (cron) lines.push('  schedule: { cron: ' + quote(cron) + ' }');
    const pairs = columnPairs();
    const filter = f.filter.value.trim();
    if (pairs.length || filter) {
      lines.push('  transformations:');
      if (filter) lines.push('    - { type: filter, expression: ' + quote(filter) + ' }');
      if (pairs.length) lines.push('    - { type: project, mapping: { ' + pairs.map(([from, to]) => quote(to) + ': ' + quote(from)).join(', ') + ' } }');
      pairs.filter((p) => p[2]).forEach(([, to, type]) => lines.push('    - { type: cast, field: ' + quote(to) + ', to: ' + type + ' }'));
    }
    lines.push('  source:', '    ref: ' + f.source.value, '    config: { table: ' + quote(f.from.value.trim()) + ' }',
      '  sink:', '    ref: ' + f.target.value,
      '    config: { table: ' + quote(f.to.value.trim()) + ', mode: ' + f.mode.value + (f.mode.value === 'upsert' ? ', keys: [' + keys.join(', ') + ']' : '') + ' }');
    return lines.join('\n') + '\n';
  };
  const problem = () => {
    if (!/^[a-z0-9][a-z0-9_-]{0,63}$/.test(f.name.value.trim())) return 'Name: lower-case letters, digits, - or _.';
    if (!f.from.value.trim() || !f.to.value.trim()) return 'Name the source table and the target table.';
    if (f.mode.value === 'upsert' && !f.keys.value.trim()) return 'Upsert needs the key columns.';
    const pairs = columnPairs();
    if (pairs.some(([from, to]) => !from || !to)) return 'Column mapping: write each line as source_column -> target_column, with : integer (or string, float, boolean, date) to convert it.';
    const badType = pairs.find((p) => p[2] && p[2].startsWith('bad:'));
    if (badType) return 'Column mapping: the type ' + badType[2].slice(4) + ' is not one of string, integer, float, boolean, date.';
    const targetKind = (list.find((x) => x.name === f.target.value) || {}).connector;
    if (targetKind === 'iceberg' && f.mode.value !== 'append') return 'An Iceberg target takes append only.';
    if (new Set(pairs.map((p) => p[1])).size !== pairs.length) return 'Column mapping: two columns go to the same target name.';
    return null;
  };
  const refresh = () => { yamlBox.textContent = compose(); };
  Object.values(f).forEach((el) => { el.addEventListener('input', refresh); el.addEventListener('change', refresh); });
  const say = (cls, text) => message.replaceChildren(h('div', { class: cls }, text));
  const validate = h('button', { id: 'builder-validate', onclick: async () => {
    const bad = problem(); if (bad) { say('error', bad); return; }
    try {
      const r = await post(ws('/v1/validate'), compose());
      say('ok', 'Valid · ' + r.lifecycle + (r.warnings.length ? ' · ' + r.warnings.map((w) => w.message).join('; ') : ''));
    } catch (e) { say('error', e.message); }
  } }, 'Validate');
  const register = h('button', { id: 'builder-register', class: 'primary', onclick: async () => {
    const bad = problem(); if (bad) { say('error', bad); return; }
    try {
      await post(ws('/v1/pipelines'), compose());
      location.hash = '#/pipelines/' + encodeURIComponent(WORKSPACE === 'default' ? f.name.value.trim() : WORKSPACE + '/' + f.name.value.trim());
    } catch (e) { say('error', e.message); }
  } }, 'Register pipeline');
  const row = (label, el, hint) => h('div', { class: 'row' }, h('b', {}, label), el, hint ? h('span', { class: 'mute' }, hint) : null);
  refresh();
  view.replaceChildren(h('h1', {}, 'Build a pipeline'),
    h('p', { class: 'lead' }, 'Working in customer ' + WORKSPACE + '. Pick the registered source and target and name the tables; the connection stays in the source registry.'),
    list.length ? h('div', {},
      h('div', { class: 'pn' }, h('h3', {}, '1 · Name'), h('div', { class: 'pb' }, row('Pipeline', f.name), row('Schedule', f.cron, 'cron; empty runs once'))),
      h('div', { class: 'pn' }, h('h3', {}, '2 · From'), h('div', { class: 'pb' }, row('Source', f.source), row('Table', f.from), row('Only rows where', f.filter, 'optional'))),
      h('div', { class: 'pn' }, h('h3', {}, '3 · To'), h('div', { class: 'pb' }, row('Target', f.target), row('Table', f.to), row('Mode', f.mode), row('Keys', f.keys, 'for upsert'), row('Columns', f.columns, 'optional; without it every column is copied. Listing columns copies only those'))),
      h('div', { class: 'pn' }, h('h3', {}, 'The pipeline'), h('div', { class: 'pb' }, yamlBox, h('div', { class: 'row' }, validate, register), message)))
      : h('div', { class: 'empty' }, 'This customer has no data sources yet. ', h('a', { href: '#/connect' }, 'Connect one first.')));
}

async function sourcesView() {
  const [list, health] = await Promise.all([get(ws('/v1/sources')), get(ws('/v1/sources/health'))]);
  const byName = {};
  health.sources.forEach((x) => { byName[x.name] = x; });
  view.replaceChildren(h('h1', {}, 'Connections'),
    h('p', { class: 'lead' }, 'Where customer data comes from. A source holds secret references, never credentials. '),
    can('engineer') ? h('p', {}, h('a', { href: '#/connect' }, 'Connect a data source')) : null,
    list.length ? sourceTable(list, byName) : h('div', { class: 'empty' }, 'No data sources yet.'));
}

// The source list with a name search and connector and health filters (E18-4). The list is
// small and already loaded, so filtering is in the page.
function sourceTable(list, byName) {
  const text = h('input', { type: 'search', placeholder: 'Search by name or owner', 'aria-label': 'Search sources' });
  const connectors = [...new Set(list.map((x) => x.connector))].sort();
  const states = [...new Set(list.map((x) => (byName[x.name] ? byName[x.name].state : 'unknown')))].sort();
  const connector = h('select', { 'aria-label': 'Connector' }, h('option', { value: '' }, 'All connectors'), connectors.map((c) => h('option', { value: c }, c)));
  const state = h('select', { 'aria-label': 'Health' }, h('option', { value: '' }, 'Any health'), states.map((s) => h('option', { value: s }, s.replace('_', ' '))));
  const box = h('div', {});
  const draw = () => {
    const q = text.value.trim().toLowerCase();
    const rows = list.filter((x) => (!q || x.name.toLowerCase().includes(q) || (x.owner || '').toLowerCase().includes(q))
      && (!connector.value || x.connector === connector.value)
      && (!state.value || (byName[x.name] ? byName[x.name].state : 'unknown') === state.value));
    box.replaceChildren(rows.length ? table(['Source', 'Connector', 'Health', 'Last data', 'Owner'],
      rows.map((x) => ({ name: x.name, cells: [x.name, x.connector, byName[x.name] ? healthBadge(byName[x.name]) : '', byName[x.name] && byName[x.name].last_sync_at ? when(byName[x.name].last_sync_at) : 'never', x.owner || ''] })),
      (r) => { location.hash = '#/sources/' + encodeURIComponent(r.name); })
      : h('div', { class: 'empty' }, 'No source matches.'));
  };
  [text, connector, state].forEach((el) => el.addEventListener(el === text ? 'input' : 'change', draw));
  draw();
  return h('div', {}, h('div', { class: 'row' }, text, connector, state), box);
}

// Health, pause and disconnect (E18-6, E18-7). Disconnecting first lists what
// depends on the source; nothing is removed until that list is confirmed.
async function lifecyclePanel(name, engineer) {
  const base = '/v1/sources/' + encodeURIComponent(name);
  const box = h('div', {});
  const paint = async () => {
    const health = (await get(ws('/v1/sources/health'))).sources.find((x) => x.name === name);
    if (!health) { box.replaceChildren(); return; }
    const rows = [h('div', { class: 'row' }, healthBadge(health),
      h('span', { class: 'mute' }, health.last_sync_at ? 'last data ' + when(health.last_sync_at) : 'no data yet'),
      health.open_failed_records ? h('span', { class: 'mute' }, health.open_failed_records + ' failed records open') : null)];
    if (health.failure) rows.push(h('div', { class: 'error' }, health.failure.source + ': ' + health.failure.message));
    if (health.sla_breached) rows.push(h('div', { class: 'error' }, 'Late: no data for ' + (health.freshness_sla_hours + (health.overdue_hours || 0)) + ' hours, and the freshness SLA is ' + health.freshness_sla_hours + '.'));
    if (engineer) {
      const sla = h('input', { type: 'number', min: '1', max: '720', value: String(health.freshness_sla_hours), 'aria-label': 'Freshness SLA in hours' });
      const slaMsg = h('span', { class: 'mute' });
      const saveSla = h('button', { onclick: async () => {
        slaMsg.textContent = '';
        try { await call('PUT', ws(base + '/freshness'), JSON.stringify({ hours: Number(sla.value) })); await paint(); }
        catch (e) { slaMsg.textContent = e.message; }
      } }, 'Set freshness SLA (hours)');
      rows.push(h('div', { class: 'row' }, sla, saveSla, h('span', { class: 'mute' }, 'Late when no data arrives for this long. Default 24.'), slaMsg));
      const flip = h('button', { onclick: async () => {
        flip.disabled = true;
        try { await post(ws(base + (health.paused ? '/resume' : '/pause'))); await paint(); }
        catch (e) { box.replaceChildren(h('div', { class: 'error' }, e.message)); }
      } }, health.paused ? 'Resume' : 'Pause');
      const impactBox = h('div', {});
      const drop = h('button', { onclick: async () => {
        const impact = await get(ws(base + '/impact'));
        const confirm = h('button', { class: 'primary', onclick: async () => {
          confirm.disabled = true;
          try { await call('DELETE', ws(base)); location.hash = '#/sources'; }
          catch (e) { impactBox.replaceChildren(h('div', { class: 'error' }, e.message)); }
        } }, 'Disconnect ' + name);
        impactBox.replaceChildren(h('div', { class: 'pn' }, h('h3', {}, 'Disconnecting stops'),
          h('div', { class: 'pb' },
            impact.pipelines.length ? impact.pipelines.map((d) => h('div', { class: 'row' }, h('b', {}, d.pipeline), h('span', { class: 'mute' }, d.reason + (d.schedule ? ' · schedule ' + (d.schedule.enabled ? 'on' : 'off') : '') + ' · ' + d.queued_or_running_jobs + ' jobs waiting')))
              : h('p', { class: 'mute' }, 'No pipelines depend on this source.'),
            h('p', { class: 'mute' }, impact.note), confirm)));
      } }, 'Disconnect…');
      rows.push(h('div', { class: 'row' }, flip, drop), impactBox);
    }
    box.replaceChildren(h('div', { class: 'pn' }, h('h3', {}, 'Health'), h('div', { class: 'pb' }, rows)));
  };
  await paint();
  return box;
}

// The mapping editor (E20-4): which source column feeds each customer
// attribute. Suggestions are only suggestions; nothing is saved until Save.
// Transform templates for the mapping editor (E20-2); the server checks what is typed.
const TRANSFORMS = {
  'trim spaces': 'trim(COL)',
  'lower case': 'lower(trim(COL))',
  'upper case': 'upper(trim(COL))',
  'default if empty': "coalesce(nullif(trim(COL), ''), 'default')",
  'join columns': "concat_ws(' ', COL, other_column)",
  'replace text': "replace(COL, 'from', 'to')",
  'first characters': 'left(COL, 3)',
  'last characters': 'right(COL, 3)',
};

async function mappingPanel(name, connector, engineer) {
  const base = '/v1/sources/' + encodeURIComponent(name) + '/mapping';
  const model = (await get(ws('/v1/customer-model'))).attributes;
  let saved = null;
  try { saved = await get(ws(base)); } catch (e) { if (e.status !== 404) throw e; }
  const state = { id: saved ? saved.id_column : '', links: Object.assign({}, saved ? saved.mapping : {}), hints: {} };
  const columns = new Set(Object.values(state.links).filter((v) => /^[A-Za-z_][A-Za-z0-9_]*$/.test(v)).concat(state.id ? [state.id] : []));
  const listId = 'cols-' + name.replace(/[^a-z0-9_-]/gi, '');
  const datalist = h('datalist', { id: listId });
  const chips = h('div', { class: 'row', 'aria-label': 'Columns of the source: drag one onto an attribute' });
  const refreshList = () => {
    datalist.replaceChildren(...[...columns].sort().map((c) => h('option', { value: c })));
    chips.replaceChildren(...[...columns].sort().map((c) => h('span', { class: 'badge', draggable: 'true', title: 'Drag onto an attribute to link it',
      ondragstart: (e) => e.dataTransfer.setData('text/plain', c) }, c)));
  };
  const status = h('div', {});
  const preview = h('div', {});
  const idInput = h('input', { type: 'text', list: listId, value: state.id, placeholder: 'profile id column', 'aria-label': 'Profile id column', onchange: (e) => { state.id = e.target.value.trim(); } });
  const inputs = {};
  const rows = model.map((a) => {
    const apply = (v) => { v = v.trim(); if (v) state.links[a.name] = v; else delete state.links[a.name]; delete state.hints[a.name]; hint(a.name); };
    const input = h('input', { type: 'text', list: listId, value: state.links[a.name] || '', placeholder: '(not mapped)', 'aria-label': 'Source column or transform for ' + a.name, disabled: !engineer,
      onchange: (e) => apply(e.target.value),
      // A column chip can be dropped on the box to link it (E20-4).
      ondragover: (e) => { if (engineer) e.preventDefault(); },
      ondrop: (e) => { e.preventDefault(); const c = e.dataTransfer.getData('text/plain'); if (engineer && /^[A-Za-z_][A-Za-z0-9_]*$/.test(c)) { input.value = c; apply(c); } } });
    inputs[a.name] = input;
    // Wrap what is in the box in a transform; the person edits the rest.
    const wrap = h('select', { 'aria-label': 'Transform for ' + a.name, disabled: !engineer, onchange: (e) => {
      const t = TRANSFORMS[e.target.value]; e.target.value = '';
      if (!t) return;
      const col = input.value.trim() || 'column';
      input.value = t.replace('COL', col); apply(input.value);
    } }, h('option', { value: '' }, 'transform…'), ...Object.keys(TRANSFORMS).map((k) => h('option', { value: k }, k)));
    const note = h('span', { class: 'mute' });
    note.dataset.for = a.name;
    return { cells: [a.name, a.classification === 'pii' ? 'personal' : 'open', a.type, h('span', { class: 'row' }, input, wrap), note] };
  });
  const hint = (attribute) => {
    const el = view.querySelector('[data-for="' + attribute + '"]');
    const s = state.hints[attribute];
    if (el) el.textContent = s ? 'suggested · ' + Math.round(s.confidence * 100) + '% · ' + s.reasons.join('; ') : '';
  };
  const body = () => ({ id_column: state.id, mapping: state.links });
  const failure = (e) => status.replaceChildren(h('div', { class: 'error' }, e.message));
  const versionsLine = async () => {
    const list = await get(ws(base + '/versions'));
    return list.length ? 'Versions: ' + list.map((v) => 'v' + v.version + (v.used_at ? ' (used)' : '')).join(', ') : 'No version saved yet.';
  };
  const versions = h('p', { class: 'mute' }, saved ? await versionsLine() : 'No version saved yet.');
  const suggestBtn = h('button', { onclick: async () => {
    suggestBtn.disabled = true;
    try {
      const out = await post(ws(base + '/suggest'));
      for (const l of out.links) columns.add(l.column);
      for (const c of out.unmapped_columns) columns.add(c);
      if (out.id_column) columns.add(out.id_column);
      refreshList();
      if (!state.id && out.id_column) { state.id = out.id_column; idInput.value = state.id; }
      let filled = 0;
      for (const l of out.links) {
        if (state.links[l.attribute]) continue;
        state.links[l.attribute] = l.column; state.hints[l.attribute] = l;
        inputs[l.attribute].value = l.column; hint(l.attribute); filled += 1;
      }
      status.replaceChildren(h('p', { class: 'mute' }, filled + ' suggestions filled in. They are suggestions: check each one, then Save. Columns you already linked were left alone.'));
      // How earlier suggestions fared here: counted from the mappings people saved, not independent data.
      try {
        const acc = await get(ws('/v1/mapping/suggestions/accuracy'));
        const o = acc.overall;
        if (o.suggested > 0) status.append(h('p', { class: 'mute' }, 'So far in this workspace ' + o.kept + ' of ' + o.suggested + ' suggested links were saved as suggested (' + Math.round(o.precision * 100) + '%). This counts what people saved here; it is not a test on independent data.'));
      } catch (e) { /* the readout is optional */ }
    } catch (e) { failure(e); }
    suggestBtn.disabled = false;
  } }, 'Suggest mapping');
  const previewBtn = h('button', { onclick: async () => {
    previewBtn.disabled = true;
    try {
      const out = await post(ws(base + '/preview'), JSON.stringify(body()));
      preview.replaceChildren(h('h3', {}, 'Preview · first ' + out.rows.length + ' rows, personal values masked'),
        table(['Profile id', 'Result', 'Attributes', 'Reasons'], out.rows.map((r) => ({ cells: [r.profile_id || '', h('span', { class: 'badge ' + (r.ok ? 'succeeded' : 'failed') }, r.ok ? 'accepted' : 'refused'), h('code', {}, JSON.stringify(r.attributes)), r.reasons.join('; ')] }))));
      status.replaceChildren();
    } catch (e) { failure(e); }
    previewBtn.disabled = false;
  } }, 'Preview');
  const saveBtn = h('button', { class: 'primary', onclick: async () => {
    saveBtn.disabled = true;
    try {
      const r = await call('PUT', ws(base), JSON.stringify(body()));
      status.replaceChildren(h('p', {}, 'Saved as version ' + r.version + (r.used_at ? ' (already used by a plan).' : '.')));
      versions.textContent = await versionsLine();
    } catch (e) { failure(e); }
    saveBtn.disabled = false;
  } }, 'Save mapping');
  refreshList();
  const tbl = table(['Attribute', 'Class', 'Type', 'Source column', 'Suggestion'], rows);
  return h('div', {}, h('h2', {}, 'Mapping'), h('p', { class: 'mute' }, 'Link each customer attribute to a column of the source table: type a column, drag a column chip onto it, or pick a transform (for example trim(email) or concat_ws(\' \', first_name, last_name)). Preview shows what the pipeline will produce. Saving creates a new version only when something changed.'),
    datalist, chips,
    h('div', { class: 'row' }, h('label', {}, 'Profile id column '), idInput),
    tbl,
    engineer ? h('div', { class: 'row' }, connector === 'postgresql' ? suggestBtn : null, connector === 'postgresql' ? previewBtn : null, saveBtn) : h('p', { class: 'mute' }, 'Editing a mapping needs the engineer role.'),
    status, preview, versions, await historyPanel(name, base, engineer, () => route()));
}

// Every saved version of a mapping, what each changed, and a rollback that shows its effect first (E20-6).
async function historyPanel(name, base, engineer, refresh) {
  const list = await get(ws(base + '/versions'));
  const out = h('div', {});
  const change = (d) => {
    const parts = d.added.map((x) => '+ ' + x.attribute + ' ← ' + x.column)
      .concat(d.removed.map((x) => '− ' + x.attribute + ' (was ' + x.column + ')'))
      .concat(d.changed.map((x) => '~ ' + x.attribute + ': ' + x.from + ' → ' + x.to));
    if (d.id_column) parts.unshift('id column: ' + d.id_column.from + ' → ' + d.id_column.to);
    return parts.length ? parts : ['no change'];
  };
  const showDiff = async (v, prev) => {
    try {
      const d = await get(ws(base + '/diff?from=' + prev + '&to=' + v));
      out.replaceChildren(h('h3', {}, 'v' + prev + ' → v' + v), h('ul', {}, change(d).map((x) => h('li', {}, x))));
    } catch (e) { out.replaceChildren(h('div', { class: 'error' }, e.message)); }
  };
  const showImpact = async (v) => {
    try {
      const i = await get(ws(base + '/impact?version=' + v));
      const go = h('button', { class: 'primary', onclick: async () => {
        go.disabled = true;
        try { await post(ws(base + '/rollback'), JSON.stringify({ version: v })); refresh(); } catch (e) { out.replaceChildren(h('div', { class: 'error' }, e.message)); }
      } }, 'Roll back: save as v' + i.creates_version);
      out.replaceChildren(h('h3', {}, 'Going back to v' + v + ' (latest is v' + i.latest_version + ')'),
        h('ul', {}, change(i.change).map((x) => h('li', {}, x))),
        h('p', { class: 'mute' }, i.affected_pipelines.map((p) => 'Read by ' + p.pipeline + (p.registered ? '' : ' (not registered)') + ', last success ' + (p.last_success ? when(p.last_success) : 'never')).join('; ')),
        engineer ? go : null);
    } catch (e) { out.replaceChildren(h('div', { class: 'error' }, e.message)); }
  };
  return h('div', { class: 'pn' }, h('h3', {}, 'Mapping history'), h('div', { class: 'pb' },
    list.length ? table(['Version', 'Saved', 'Used by a plan', 'Columns', ''], list.map((x, i) => {
      const prev = list[i + 1];
      return { cells: [
        'v' + x.version + (i === 0 ? ' (latest)' : ''), when(x.created_at), x.used_at ? when(x.used_at) : 'no', Object.keys(x.mapping).length,
        h('span', { class: 'row' },
          prev ? h('button', { onclick: () => showDiff(x.version, prev.version) }, 'Changes') : null,
          i > 0 ? h('button', { onclick: () => showImpact(x.version) }, 'Roll back…') : null),
      ] };
    })) : h('div', { class: 'empty' }, 'No version saved yet.'), out));
}

async function sourceView(name) {
  const src = await get(ws('/v1/sources/' + encodeURIComponent(name)));
  const out = h('div', {});
  const paint = (test) => out.replaceChildren(h('div', { class: 'pn' }, h('h3', {}, 'Connection test · ' + (test.ok ? 'passed' : 'failed') + ' · ' + when(test.at)), h('div', { class: 'pb' }, checkRows(test))));
  if (src.last_test) paint(src.last_test);
  const schemaBox = h('div', {});
  const testBtn = h('button', { class: 'primary', onclick: async () => {
    testBtn.disabled = true;
    try { paint(await post(ws('/v1/sources/' + encodeURIComponent(name) + '/test'))); }
    catch (e) { out.replaceChildren(h('div', { class: 'error' }, e.message)); }
    testBtn.disabled = false;
  } }, 'Test connection');
  const schemaBtn = h('button', { onclick: async () => {
    schemaBtn.disabled = true;
    try {
      const found = await get(ws('/v1/sources/' + encodeURIComponent(name) + '/schema'));
      schemaBox.replaceChildren(found.tables.length ? table(['Table', 'Type', 'Columns'],
        found.tables.map((t) => ({ cells: [t.schema + '.' + t.table, t.type, t.columns.map((c) => c.name + ' ' + c.type + (c.nullable ? '' : ' not null')).join(', ')] })))
        : h('p', { class: 'mute' }, 'The account sees no tables.'), found.truncated ? h('p', { class: 'mute' }, 'Showing the first 500 tables.') : null);
    } catch (e) { schemaBox.replaceChildren(h('div', { class: 'error' }, e.message)); }
    schemaBtn.disabled = false;
  } }, 'Read schema');
  const engineer = can('engineer');
  view.replaceChildren(h('h1', {}, src.name), h('p', { class: 'lead' }, src.connector + (src.description ? ' · ' + src.description : '') + (src.owner ? ' · owner ' + src.owner : '')),
    h('div', { class: 'pn' }, h('h3', {}, 'Configuration (secret references only)'), h('div', { class: 'pb' }, h('pre', {}, JSON.stringify(src.config, null, 2)))),
    engineer ? h('div', { class: 'row' }, testBtn, src.connector === 'postgresql' ? schemaBtn : null) : h('p', { class: 'mute' }, 'Testing a connection needs the engineer role.'),
    await lifecyclePanel(name, engineer), out, schemaBox, await mappingPanel(name, src.connector, engineer));
}

// The ingestion monitor (E19-5): what the event collection API took in, per
// minute, from the same endpoint a script would read.
const WINDOWS = [['15', 'Last 15 minutes'], ['60', 'Last hour'], ['360', 'Last 6 hours'], ['1440', 'Last 24 hours']];

function ingestChart(series) {
  const W = 720, H = 180, pad = 40, top = Math.max(1, ...series.map((m) => m.accepted));
  const svg = svgEl('svg', { viewBox: '0 0 ' + W + ' ' + H, width: '100%', role: 'img', 'aria-label': 'Events accepted per minute' });
  svg.append(svgEl('line', { class: 'ax', x1: pad, y1: H - 20, x2: W, y2: H - 20 }));
  svg.append(svgEl('text', { class: 'ax', x: 0, y: 12 }, n(top) + '/min'));
  const bw = (W - pad) / series.length;
  series.forEach((m, i) => {
    const refused = m.invalid_batches + m.rate_limited;
    const hh = Math.max(m.accepted ? 2 : 0, (m.accepted / top) * (H - 40));
    const bar = svgEl('rect', { class: 'bar' + (refused ? ' fail' : ''), x: pad + i * bw + 0.5, y: H - 20 - hh, width: Math.max(1, bw - 1), height: hh });
    bar.append(svgEl('title', {}, when(m.minute).slice(11, 16) + ': ' + n(m.accepted) + ' accepted, ' + n(m.duplicates) + ' duplicates' + (refused ? ', ' + refused + ' batches refused' : '')));
    svg.append(bar);
    if (!m.accepted && refused) svg.append(svgEl('rect', { class: 'bar fail', x: pad + i * bw + 0.5, y: H - 24, width: Math.max(1, bw - 1), height: 4 }));
  });
  svg.append(svgEl('text', { class: 'ax', x: pad, y: H - 5 }, when(series[0].minute).slice(11, 16)), svgEl('text', { class: 'ax', x: W - 36, y: H - 5 }, when(series[series.length - 1].minute).slice(11, 16)));
  return svg;
}

async function ingestionView(minutes) {
  const m = WINDOWS.some(([v]) => v === minutes) ? minutes : '60';
  const mon = await get(ws('/v1/ingestion/monitor?minutes=' + m));
  const picker = h('select', { 'aria-label': 'Window' }, WINDOWS.map(([v, label]) => h('option', { value: v, selected: v === m }, label)));
  picker.addEventListener('change', () => { location.hash = '#/ingestion/' + picker.value; });
  const t = mon.totals;
  const lag = mon.lag_seconds == null ? 'no events yet' : mon.lag_seconds < 90 ? mon.lag_seconds + ' s' : Math.round(mon.lag_seconds / 60) + ' min';
  const card = (label, value, note) => h('div', { class: 'kpi' }, h('div', { class: 'l' }, label), h('div', { class: 'v' }, value), h('div', { class: 'd' }, note));
  view.replaceChildren(h('h1', {}, 'Event intake'),
    h('p', { class: 'lead' }, 'Events taken in by the collection API. Collection is synchronous, so a batch is stored or refused and nothing waits: there is no backlog. Event streams (Kafka and NATS) are read continuously and show their own lag below.'),
    h('div', { class: 'row' }, picker),
    h('div', { class: 'grid g3' },
      card('Accepted', n(t.accepted), n(t.duplicates) + ' duplicates dropped'),
      card('Throughput', mon.avg_events_per_sec + '/s', 'peak minute ' + mon.peak_minute_events_per_sec + '/s'),
      card('Refused', n(t.invalid_batches + t.rate_limited), n(t.invalid_batches) + ' invalid · ' + n(t.rate_limited) + ' rate limited'),
      card('Lag', lag, mon.last_event_at ? 'last event ' + when(mon.last_event_at) : 'nothing received'),
      card('Batches', n(t.batches), 'in the window')),
    h('div', { class: 'pn' }, h('h3', {}, 'Events accepted per minute'), h('div', { class: 'pb' }, ingestChart(mon.per_minute))),
    mon.senders.length ? table(['Sender', 'Channel', 'Accepted', 'Duplicates', 'Invalid', 'Rate limited', 'Last seen'],
      mon.senders.map((x) => ({ cells: [x.actor, x.channel, n(x.accepted), n(x.duplicates), n(x.invalid_batches), n(x.rate_limited), when(x.last_at)] })))
      : h('div', { class: 'empty' }, 'Nothing was received in this window.'));
  await writeKeysPanel();
  await streamsPanel();
  if (!keyShown) timer = setTimeout(route, 10000);
}

// Event streams (E19-4): a Kafka topic or NATS subject read continuously into the event store. The
// lag is how many messages the broker holds beyond the stream's checkpoint. Connection settings are
// secret references; a message that cannot be mapped is rejected with a reason and its position.
async function streamsPanel() {
  const data = await get(ws('/v1/event-streams'));
  const engineer = can('engineer');
  const out = h('div', { id: 'stream-out' });
  const act = (label, run) => {
    const b = h('button', { class: 'btn', type: 'button' }, label);
    b.addEventListener('click', async () => {
      try { await run(); route(); } catch (e) { out.replaceChildren(h('div', { class: 'note err' }, String(e.message || e))); }
    });
    return b;
  };
  const base = (x) => '/v1/event-streams/' + encodeURIComponent(x.name);
  const body = [out];
  if (engineer) {
    const name = h('input', { type: 'text', placeholder: 'Name, e.g. web', 'aria-label': 'Stream name', maxlength: 64 });
    const kind = h('select', { 'aria-label': 'Stream kind' }, h('option', { value: 'kafka' }, 'Kafka'), h('option', { value: 'nats' }, 'NATS'));
    const config = h('textarea', { rows: 4, cols: 44, 'aria-label': 'Stream connection', placeholder: '{"url": "secret://env/KAFKA_URL", "topic": "events"}' });
    const mapping = h('textarea', { rows: 4, cols: 44, 'aria-label': 'Stream mapping', placeholder: '{"profile_id": "user_id", "type": "event", "properties": ["page"]}' });
    const save = h('button', { class: 'btn', type: 'button' }, 'Save stream');
    save.addEventListener('click', async () => {
      try {
        await call('PUT', ws('/v1/event-streams/' + encodeURIComponent(name.value.trim())), JSON.stringify({ kind: kind.value, config: JSON.parse(config.value || '{}'), mapping: JSON.parse(mapping.value || '{}') }));
        route();
      } catch (e) { out.replaceChildren(h('div', { class: 'note err' }, String(e.message || e))); }
    });
    body.push(h('div', { class: 'row' }, name, kind, config, mapping, save));
  }
  body.push(data.streams.length ? table(['Stream', 'Kind', 'State', 'Lag', 'Stored', 'Rejected', 'Checkpoint', 'Last poll', ''], data.streams.map((x) => ({
    cells: [x.name, x.kind, x.state + (x.last_error ? ': ' + x.last_error : ''), x.lag == null ? 'n/a' : n(x.lag), n(x.consumed), n(x.rejected), x.checkpoint == null ? 'start' : x.checkpoint, x.last_polled_at ? when(x.last_polled_at) : 'never',
      engineer ? h('span', { class: 'row' },
        act('Poll now', () => call('POST', ws(base(x) + '/poll'))),
        act(x.paused ? 'Resume' : 'Pause', () => call('POST', ws(base(x) + (x.paused ? '/resume' : '/pause')))),
        act('Replay', () => call('POST', ws(base(x) + '/replay'), '{}')),
        act('Delete', () => call('DELETE', ws(base(x))))) : ''],
  }))) : h('div', { class: 'empty' }, 'No event streams yet.'));
  view.append(h('div', { class: 'pn', id: 'event-streams' }, h('h3', {}, 'Event streams'), h('div', { class: 'pb' }, body)));
}

// Write keys (E19-3): credentials that can only send events into this workspace, optionally
// limited to some event types. A new key is shown once; the page stops refreshing while it is on screen.
let keyShown = false;
async function writeKeysPanel() {
  keyShown = false;
  const data = await get(ws('/v1/write-keys'));
  const engineer = can('engineer');
  const out = h('div', { id: 'key-out' });
  const body = [];
  if (engineer) {
    const name = h('input', { type: 'text', placeholder: 'Name, e.g. website', 'aria-label': 'Key name', maxlength: 64 });
    const kinds = h('input', { type: 'text', placeholder: 'Event types, comma separated (empty = any)', 'aria-label': 'Event types', size: 36 });
    const rate = h('input', { type: 'number', value: 1000, min: 1, max: 100000, 'aria-label': 'Events per second' });
    const make = h('button', { class: 'btn', type: 'button' }, 'Create key');
    make.addEventListener('click', async () => {
      try {
        const list = kinds.value.split(',').map((x) => x.trim()).filter(Boolean);
        const made = await call('POST', ws('/v1/write-keys'), JSON.stringify({ name: name.value.trim(), rate_per_sec: Number(rate.value), kinds: list }));
        keyShown = true;
        clearTimeout(timer);
        out.replaceChildren(h('div', { class: 'note' }, 'Copy this key now; it cannot be shown again: ', h('code', { id: 'new-key' }, made.key)));
      } catch (e) { out.replaceChildren(h('div', { class: 'note err' }, String(e.message || e))); }
    });
    body.push(h('div', { class: 'row' }, name, kinds, rate, make));
  }
  body.push(out);
  body.push(data.keys.length ? table(['Name', 'Id', 'Event types', 'Events/s', 'Created', ''], data.keys.map((k) => {
    const revoke = k.revoked_at || !engineer ? (k.revoked_at ? 'revoked' : '') : h('button', { class: 'btn', type: 'button' }, 'Revoke');
    if (typeof revoke !== 'string') revoke.addEventListener('click', async () => { await call('DELETE', ws('/v1/write-keys/' + encodeURIComponent(k.id))); route(); });
    return { cells: [k.name, k.id, k.kinds.length ? k.kinds.join(', ') : 'any', n(k.rate_per_sec), when(k.created_at), revoke] };
  })) : h('div', { class: 'empty' }, 'No write keys yet.'));
  view.append(h('div', { class: 'pn', id: 'write-keys' }, h('h3', {}, 'Write keys'), h('div', { class: 'pb' }, body)));
}

// Data quality (E22-5): the scores for a source, the rules switched on for it
// and the records that failed. Reasons and values come masked from the API.
const DIMENSIONS = [['validity', 'Validity'], ['completeness', 'Completeness'], ['uniqueness', 'Uniqueness'], ['consistency', 'Consistency'], ['freshness', 'Freshness']];
const pct = (x) => (x == null ? 'n/a' : (x * 100).toFixed(1) + '%');

async function qualityView(name) {
  const sources = await get(ws('/v1/sources'));
  const picker = h('select', { 'aria-label': 'Source' }, h('option', { value: '' }, 'Choose a source'),
    sources.map((x) => h('option', { value: x.name, selected: x.name === name }, x.name)));
  picker.addEventListener('change', () => { location.hash = '#/quality' + (picker.value ? '/' + encodeURIComponent(picker.value) : ''); });
  view.replaceChildren(h('h1', {}, 'Data Quality'),
    h('p', { class: 'lead' }, 'How good a source\'s customer data is, which checks run on it, and the records that failed them. Scores cover records landed with identity resolution on.'),
    h('div', { class: 'row' }, picker));
  await profilePanel();
  if (!name) { view.append(h('div', { class: 'empty' }, sources.length ? 'Choose a source.' : 'No data sources yet.')); return; }
  const base = '/v1/sources/' + encodeURIComponent(name);
  const engineer = can('engineer');
  const [q, catalogue, current] = await Promise.all([get(ws(base + '/quality')), get('/v1/quality/rule-templates'), get(ws(base + '/rules'))]);
  const cards = [['Overall', q.overall, q.records + ' records']].concat(DIMENSIONS.map(([k, label]) => [label, q.dimensions[k].score, detail(k, q.dimensions[k].detail)]));
  view.append(h('div', { class: 'grid g3' }, cards.map(([label, score, note]) =>
    h('div', { class: 'kpi' }, h('div', { class: 'l' }, label), h('div', { class: 'v' }, pct(score)), h('div', { class: 'd' }, note)))));

  // Rules: tick what should run; Apply replaces the set in one call.
  // A rule is off, enforced (a row that breaks it is rejected) or warn only (the row lands, a warning is kept).
  const on = new Set(current.rules);
  const warnOn = new Set(current.warn || []);
  const status = h('div', {});
  const boxes = catalogue.rules.map((r) => {
    const box = h('input', { type: 'checkbox', checked: on.has(r.name), disabled: !engineer, 'aria-label': r.name });
    box.addEventListener('change', () => { if (box.checked) { on.add(r.name); warnOn.delete(r.name); warnBox.checked = false; } else on.delete(r.name); });
    const warnBox = h('input', { type: 'checkbox', checked: warnOn.has(r.name), disabled: !engineer, 'aria-label': 'Warn only ' + r.name });
    warnBox.addEventListener('change', () => { if (warnBox.checked) { warnOn.add(r.name); on.delete(r.name); box.checked = false; } else warnOn.delete(r.name); });
    return { box, warnBox, r };
  });
  const apply = async (rules, bundles, warn) => {
    try {
      const saved = await call('PUT', ws(base + '/rules'), JSON.stringify({ rules, bundles, warn: warn || [] }));
      on.clear(); saved.rules.forEach((x) => on.add(x));
      warnOn.clear(); (saved.warn || []).forEach((x) => warnOn.add(x));
      boxes.forEach(({ box, warnBox, r }) => { box.checked = on.has(r.name); warnBox.checked = warnOn.has(r.name); });
      status.replaceChildren(h('p', { class: 'mute', id: 'rules-saved' }, 'Saved: ' + (saved.rules.length ? saved.rules.join(', ') : 'no rules') + ((saved.warn || []).length ? ' · warn only: ' + saved.warn.join(', ') : '')));
    } catch (e) { status.replaceChildren(h('div', { class: 'error' }, e.message)); }
  };
  view.append(h('div', { class: 'pn' }, h('h3', {}, 'Rules on this source'), h('div', { class: 'pb' },
    table(['Enforce', 'Warn only', 'Rule', 'Checks'], boxes.map(({ box, warnBox, r }) => ({ cells: [box, warnBox, r.name, r.description] }))),
    engineer ? h('div', { class: 'row' },
      h('button', { class: 'primary', onclick: () => apply([...on], [], [...warnOn]) }, 'Save rules'),
      catalogue.bundles.map((b) => h('button', { title: b.rules.join(', '), onclick: () => apply([], [b.name]) }, 'Switch on ' + b.name)))
      : h('p', { class: 'mute' }, 'Changing rules needs the engineer role.'),
    status)));

  // Failed records, with dismiss.
  const failedBox = h('div', {});
  const noteBox = h('input', { type: 'text', maxlength: '500', placeholder: 'Note kept when you dismiss a record', 'aria-label': 'Dismiss note' });
  const statusPick = h('select', { 'aria-label': 'Status' }, ['open', 'dismissed', 'resolved'].map((x) => h('option', { value: x }, x)));
  const drawFailed = async () => {
    try {
      const f = await get(ws('/v1/quality/failed?source=' + encodeURIComponent(name) + '&status=' + statusPick.value + '&limit=100'));
      const counts = ['open', 'dismissed', 'resolved'].map((k) => k + ' ' + (f.counts[k] || 0)).join(' · ');
      failedBox.replaceChildren(h('p', { class: 'mute' }, counts),
        f.records.length ? table(['Record', 'Rule', 'Failed value', 'When', ''], f.records.map((r) => ({ cells: [
          r.record_id || '(no id)',
          r.rules.map((x) => (x.attribute ? x.attribute + ': ' : '') + x.message).join('; '),
          Object.entries(r.failed_values).map(([k, v]) => k + ' = ' + v).join(', '),
          when(r.at) + (r.note ? ' · ' + r.note : ''),
          r.status === 'open' && engineer ? h('button', { onclick: () => dismiss(r.id) }, 'Dismiss') : '',
        ] }))) : h('div', { class: 'empty' }, 'Nothing here.'));
    } catch (e) { failedBox.replaceChildren(h('div', { class: 'error' }, e.message)); }
  };
  const dismiss = async (id) => {
    const note = noteBox.value.trim();
    if (!note) { failedBox.prepend(h('div', { class: 'error' }, 'Write a note first: it is kept on the record.')); return; }
    try { await post(ws('/v1/quality/failed/' + id + '/dismiss'), JSON.stringify({ note })); } catch (e) { failedBox.replaceChildren(h('div', { class: 'error' }, e.message)); return; }
    drawFailed();
  };
  const reprocess = async (e) => {
    e.target.disabled = true;
    try {
      const r = await post(ws('/v1/quality/failed/reprocess?source=' + encodeURIComponent(name)), '');
      await drawFailed();
      failedBox.prepend(h('p', { class: 'mute', role: 'status' }, 'Read ' + r.read + ' again from the source: ' + r.fixed + ' fixed, ' + r.still_failing + ' still failing, ' + r.not_found_in_source + ' no longer in the source.'));
    } catch (err) { failedBox.replaceChildren(h('div', { class: 'error' }, err.message)); }
    e.target.disabled = false;
  };
  statusPick.addEventListener('change', drawFailed);
  view.append(h('div', { class: 'pn' }, h('h3', {}, 'Failed records'), h('div', { class: 'pb' },
    h('p', { class: 'mute' }, 'Failed values are kept masked, so a fix is made at the source. Reprocess reads the open records again from there.'),
    h('div', { class: 'row' }, statusPick, engineer ? noteBox : null, engineer ? h('button', { class: 'primary', onclick: reprocess }, 'Reprocess from source') : null), failedBox)));
  await drawFailed();
  // Rows that landed but broke a warn-only rule: record id and rule, never a value.
  const warnBox = h('div', {});
  try {
    const w = (await get(ws('/v1/quality/warnings?source=' + encodeURIComponent(name) + '&limit=50'))).warnings;
    warnBox.replaceChildren(w.length ? table(['Record', 'Rule', 'When'], w.map((x) => ({ cells: [x.record, x.reasons.join('; '), when(x.at)] }))) : h('div', { class: 'empty' }, 'No warnings.'));
  } catch (e) { warnBox.replaceChildren(h('div', { class: 'error' }, e.message)); }
  view.append(h('div', { class: 'pn' }, h('h3', {}, 'Warnings'), h('div', { class: 'pb' },
    h('p', { class: 'mute' }, 'These rows landed. They broke a rule that is set to warn only.'), warnBox)));
  view.append(await scoreHistoryPanel(name, engineer));
  view.append(await resultsPanel(name));
}

// The quality score over time: a snapshot a day, and one on request (E22-2).
async function scoreHistoryPanel(source, engineer) {
  const box = h('div', {});
  const base = '/v1/sources/' + encodeURIComponent(source) + '/quality/';
  const draw = async () => {
    try {
      const r = await get(ws(base + 'history?limit=30'));
      const shots = r.snapshots;
      if (!shots.length) { box.replaceChildren(h('div', { class: 'empty' }, 'No snapshots yet. One is taken each day, or take one now.')); return; }
      const latest = shots[0].alerts || [];
      const points = shots.filter((x) => x.overall != null).reverse();
      const chart = svgEl('svg', { viewBox: '0 0 300 70', width: '100%', role: 'img', 'aria-label': 'Overall quality score over time' });
      if (points.length > 1) {
        const x = (i) => 6 + (i * 288) / (points.length - 1);
        const y = (v) => 64 - v * 58;
        chart.append(svgEl('line', { x1: 6, y1: y(1), x2: 294, y2: y(1), class: 'edge' }));
        chart.append(svgEl('polyline', { points: points.map((p, i) => x(i) + ',' + y(p.overall)).join(' '), fill: 'none', stroke: 'currentColor', 'stroke-width': 2 }));
      }
      box.replaceChildren(
        latest.length ? h('div', { class: 'error', id: 'score-alert' }, 'Quality fell since the snapshot before: ' + latest.map((a) => a.dimension + ' ' + pct(a.from) + ' to ' + pct(a.to)).join(', ') + '.') : null,
        points.length > 1 ? chart : h('p', { class: 'mute' }, 'A trend needs two snapshots.'),
        table(['Taken', 'Overall', 'Validity', 'Completeness', 'Uniqueness', 'Consistency', 'Freshness'], shots.slice(0, 10).map((x) => ({ cells: [
          when(x.taken_at), pct(x.overall), pct(x.validity), pct(x.completeness), pct(x.uniqueness), pct(x.consistency), pct(x.freshness)] }))));
    } catch (e) { box.replaceChildren(h('div', { class: 'error' }, e.message)); }
  };
  const take = async (e) => {
    e.target.disabled = true;
    try { await post(ws(base + 'snapshot'), ''); await draw(); } catch (err) { box.replaceChildren(h('div', { class: 'error' }, err.message)); }
    e.target.disabled = false;
  };
  await draw();
  return h('div', { class: 'pn' }, h('h3', {}, 'Score history'), h('div', { class: 'pb' },
    engineer ? h('div', { class: 'row' }, h('button', { onclick: take }, 'Take a snapshot now')) : null, box));
}

// Rule outcomes run by run, with a filter by rule and the trend of each rule (E22-1).
async function resultsPanel(source) {
  const pick = h('select', { 'aria-label': 'Rule' }, h('option', { value: '' }, 'All rules'));
  const box = h('div', {});
  const draw = async () => {
    try {
      const rule = pick.value ? '&rule=' + encodeURIComponent(pick.value) : '';
      const r = await get(ws('/v1/quality/results?source=' + encodeURIComponent(source) + '&limit=10' + rule));
      if (pick.options.length === 1) {
        [...new Set(r.rules.map((x) => x.rule))].sort().forEach((n) => pick.append(h('option', { value: n }, n)));
      }
      box.replaceChildren(
        r.rules.length ? table(['Rule', 'Latest pass rate', 'Previous', 'Trend'], r.rules.map((x) => ({ cells: [x.rule, pct(x.latest), x.previous == null ? '' : pct(x.previous), x.direction] }))) : null,
        r.runs.length ? table(['When', 'Run', 'Rows read', 'Written', 'Rules'], r.runs.map((x) => ({ cells: [
          when(x.finished_at),
          x.state === 'failed' ? h('span', { class: 'badge failed', title: x.error || '' }, 'failed') : h('span', { class: 'badge succeeded' }, 'succeeded'),
          x.read ?? '', x.written ?? '',
          x.state === 'failed' ? (x.error || '') : x.rules.map((q) => q.name + ' ' + (q.pass_rate == null ? 'n/a' : pct(q.pass_rate))).join(', '),
        ] }))) : h('div', { class: 'empty' }, 'No runs with quality results yet.'));
    } catch (e) { box.replaceChildren(h('div', { class: 'error' }, e.message)); }
  };
  pick.addEventListener('change', draw);
  await draw();
  return h('div', { class: 'pn' }, h('h3', {}, 'Rule results by run'), h('div', { class: 'pb' }, h('div', { class: 'row' }, pick), box));
}

// What the customer attributes hold, from a sample (E22-7). Personal attributes show counts only.
async function profilePanel() {
  const box = h('div', {});
  const draw = async () => {
    box.replaceChildren(h('div', { class: 'sk', style: 'width:100%;height:60px' }));
    try {
      const p = await get(ws('/v1/quality/profile?limit=20000'));
      box.replaceChildren(
        h('p', { class: 'mute' }, 'Sampled ' + p.profiles_in_sample + ' profiles' + (p.sampled ? ' (a ' + p.sample_percent + '% sample of the table)' : ' (all of them)') + '.'),
        p.profiles_in_sample ? table(['Attribute', 'Type', 'Filled', 'Distinct', 'Values'], p.attributes.map((a) => ({ cells: [
          a.name + (a.classification === 'pii' ? ' (personal)' : ''), a.type, p.profiles_in_sample ? pct(1 - a.null_rate) : '', a.distinct_in_sample,
          a.top_values ? a.top_values.slice(0, 4).map((v) => v.value + ' ×' + v.count).join(', ')
            : a.min != null ? a.min + ' to ' + a.max + (a.mean != null ? ', mean ' + Number(a.mean).toFixed(2) : '')
              : a.true_count != null ? a.true_count + ' true' : '',
        ] }))) : h('div', { class: 'empty' }, 'No profiles yet.'));
    } catch (e) { box.replaceChildren(h('div', { class: 'error' }, e.message)); }
  };
  // The shape over time: one snapshot a day, and one on request; drift is a fill rate that moved 5 points.
  const hist = h('div', {});
  const drawHistory = async () => {
    try {
      const r = (await get(ws('/v1/quality/profile/history?limit=10'))).snapshots;
      hist.replaceChildren(r.length ? table(['Taken', 'Profiles', 'Attributes whose fill rate moved'], r.map((x) => ({ cells: [when(x.taken_at), n(x.profiles) + (x.sampled ? ' (sample)' : ''),
        x.drift.length ? x.drift.map((d) => d.attribute + ' ' + pct(d.from) + ' to ' + pct(d.to)).join(', ') : 'none'] }))) : h('div', { class: 'empty', id: 'profile-none' }, 'No profile snapshots yet. One is kept each day, or take one now.'));
    } catch (e) { hist.replaceChildren(h('div', { class: 'error' }, e.message)); }
  };
  const takeProfile = async (e) => {
    e.target.disabled = true;
    try { await post(ws('/v1/quality/profile/snapshot?limit=20000'), ''); await drawHistory(); } catch (err) { hist.replaceChildren(h('div', { class: 'error' }, err.message)); }
    e.target.disabled = false;
  };
  view.append(h('div', { class: 'pn' }, h('h3', {}, 'What the attributes hold'), h('div', { class: 'pb' }, box)));
  view.append(h('div', { class: 'pn' }, h('h3', {}, 'Attribute profile history'), h('div', { class: 'pb' },
    can('engineer') ? h('div', { class: 'row' }, h('button', { onclick: takeProfile }, 'Profile the attributes now')) : null, hist)));
  await drawHistory();
  await draw();
}

// Refresh a segment, or sync an audience, on a schedule (admin; a scheduled audience sync sends data out).
async function schedulePanel(kind, name) {
  const all = (await get(ws('/v1/refresh-schedules'))).schedules;
  const cur = all.find((x) => x.kind === kind && x.name === name);
  const admin = can('admin');
  const msg = h('div', {});
  const presets = [['Every hour', '0 * * * *'], ['Every 6 hours', '0 */6 * * *'], ['Daily at 02:00', '0 2 * * *'], ['Weekdays at 06:00', '0 6 * * 1-5']];
  const cron = h('input', { type: 'text', value: cur ? cur.cron : '0 2 * * *', 'aria-label': 'Cron expression', disabled: !admin });
  const tz = h('input', { type: 'text', value: cur ? cur.timezone : 'UTC', 'aria-label': 'Time zone', disabled: !admin });
  const base = '/v1/refresh-schedules/' + kind + '/' + encodeURIComponent(name);
  const save = (enabled) => async () => {
    try { await call('PUT', ws(base), JSON.stringify({ cron: cron.value.trim(), timezone: tz.value.trim(), enabled })); route(); } catch (e) { msg.replaceChildren(h('div', { class: 'error' }, e.message)); }
  };
  const remove = async () => { try { await call('DELETE', ws(base)); route(); } catch (e) { msg.replaceChildren(h('div', { class: 'error' }, e.message)); } };
  const what = kind === 'segment' ? 'evaluated' : 'synced';
  return h('div', { class: 'pn' }, h('h3', {}, 'Schedule'), h('div', { class: 'pb' },
    cur ? h('p', { class: 'mute' }, (cur.enabled ? 'Next ' + what + ' ' + when(cur.next_fire_at) : 'Paused') + (cur.last_run_at ? ' · last run ' + when(cur.last_run_at) + ': ' + cur.last_status + (cur.last_error ? ' (' + cur.last_error + ')' : '') : ' · has not run yet'))
      : h('p', { class: 'mute' }, 'Not scheduled: it is only ' + what + ' when someone asks.'),
    admin ? h('div', {},
      h('div', { class: 'row' }, presets.map(([label, expr]) => h('button', { onclick: () => { cron.value = expr; } }, label))),
      h('div', { class: 'row' }, h('label', { class: 'mute' }, 'Cron '), cron, h('label', { class: 'mute' }, ' Time zone '), tz,
        h('button', { class: 'primary', onclick: save(true) }, cur ? 'Update' : 'Schedule'),
        cur && cur.enabled ? h('button', { onclick: save(false) }, 'Pause') : null,
        cur && !cur.enabled ? h('button', { onclick: save(true) }, 'Resume') : null,
        cur ? h('button', { onclick: remove }, 'Remove') : null))
      : h('p', { class: 'mute' }, 'Changing the schedule needs the admin role.'),
    msg));
}

// The customer model: the built-in attributes, the workspace's own, and which have an index (E20-7, E23-7).
async function modelView() {
  const [model, idx] = await Promise.all([get(ws('/v1/customer-model')), get('/v1/customers/indexes')]);
  const indexed = new Set(idx.indexed);
  const msg = h('div', {});
  const indexBtn = (a) => h('button', { title: 'Adds a stored column and indexes so filters and sorts on it stay fast on large tables. Locks the table briefly.', onclick: async () => {
    try { await post(ws('/v1/customers/indexes'), JSON.stringify({ attribute: a.name })); route(); } catch (e) { msg.replaceChildren(h('div', { class: 'error' }, e.message)); }
  } }, 'Index');
  const removeBtn = (a) => h('button', { title: 'Only possible when nothing uses it: no values, segments, saved searches, mappings or index. There is no rename.', onclick: async () => {
    try { await call('DELETE', ws('/v1/customers/model/attributes/' + encodeURIComponent(a.name))); route(); } catch (e) { msg.replaceChildren(h('div', { class: 'error' }, e.message)); }
  } }, 'Remove');
  view.replaceChildren(h('h1', {}, 'Customer Attributes'),
    h('p', { class: 'lead' }, 'The attributes a customer profile can hold. Your own attributes start with x_ (open) or xp_ (personal data, never shown unmasked or indexed).'));
  view.append(table(['Attribute', 'Type', 'Class', 'Origin', 'Indexed', ''], model.attributes.map((a) => ({ cells: [
    a.name, a.type, a.classification === 'pii' ? 'personal' : 'open', /^xp?_/.test(a.name) ? 'workspace' : 'built in',
    indexed.has(a.name) ? 'yes' : 'no',
    h('span', { class: 'row' },
      !indexed.has(a.name) && a.classification !== 'pii' && a.type !== 'date' && can('admin') ? indexBtn(a) : '',
      /^xp?_/.test(a.name) && can('engineer') ? removeBtn(a) : ''),
  ] }))));
  if (can('engineer')) {
    const name = h('input', { type: 'text', placeholder: 'x_favourite_team', 'aria-label': 'Attribute name', maxlength: '60' });
    const type = h('select', { 'aria-label': 'Type' }, ['text', 'number', 'bool', 'date'].map((x) => h('option', { value: x }, x)));
    const why = h('input', { type: 'text', placeholder: 'what it holds (optional)', 'aria-label': 'Description', maxlength: '200' });
    view.append(h('div', { class: 'pn' }, h('h3', {}, 'Add an attribute'), h('div', { class: 'pb' },
      h('div', { class: 'row' }, name, type, why, h('button', { class: 'primary', onclick: async () => {
        try {
          await call('PUT', ws('/v1/customers/model/attributes/' + encodeURIComponent(name.value.trim())), JSON.stringify({ type: type.value, description: why.value.trim() || undefined }));
          route();
        } catch (e) { msg.replaceChildren(h('div', { class: 'error' }, e.message)); }
      } }, 'Add')), msg)));
  }
}

// The identity overview and the rules that choose each attribute's value when records merge (E21-2, E21-4).
async function identityView() {
  const [stats, model, current] = await Promise.all([get(ws('/v1/identity/stats')), get(ws('/v1/customer-model')), get(ws('/v1/identity/survivorship'))]);
  const engineer = can('engineer');
  view.replaceChildren(h('h1', {}, 'Identity Resolution'),
    h('p', { class: 'lead' }, 'How source records are joined into customer profiles, and which source wins when records disagree.'),
    h('div', { class: 'grid g3' }, [
      ['Records', stats.records, 'source records landed'], ['Profiles', stats.profiles, stats.clusters_with_many_records + ' made of several records'],
      ['Merges', stats.merges, stats.blocked + ' blocked'], ['Oversized keys', stats.oversized_keys, 'identifiers shared too widely to join on'],
    ].map(([l, v, d]) => h('div', { class: 'kpi' }, h('div', { class: 'l' }, l), h('div', { class: 'v' }, n(v)), h('div', { class: 'd' }, d)))));
  const msg = h('div', {});
  const rows = model.attributes.map((a) => {
    const rule = current.rules[a.name];
    const strategy = h('select', { 'aria-label': 'Rule for ' + a.name, disabled: !engineer },
      h('option', { value: 'recent', selected: !rule || rule.strategy === 'recent' }, 'newest record'),
      h('option', { value: 'trusted', selected: !!rule && rule.strategy === 'trusted' }, 'trusted sources'),
      h('option', { value: 'complete', selected: !!rule && rule.strategy === 'complete' }, 'most complete record'));
    const sources = h('input', { type: 'text', value: rule ? rule.sources.join(', ') : '', placeholder: 'source names, best first', 'aria-label': 'Trusted sources for ' + a.name, disabled: !engineer });
    return { a, strategy, sources, cells: [a.name, a.classification === 'pii' ? 'personal' : 'open', strategy, sources] };
  });
  const save = h('button', { class: 'primary', onclick: async () => {
    const rules = {};
    for (const r of rows) {
      if (r.strategy.value === 'complete') rules[r.a.name] = { strategy: 'complete', sources: [] };
      if (r.strategy.value === 'trusted') rules[r.a.name] = { strategy: 'trusted', sources: r.sources.value.split(',').map((x) => x.trim()).filter(Boolean) };
    }
    try {
      const saved = await call('PUT', ws('/v1/identity/survivorship'), JSON.stringify({ rules }));
      msg.replaceChildren(h('p', { class: 'mute' }, 'Saved. ' + Object.keys(saved.rules).length + ' attribute(s) have their own rule; the rest take the newest record. Rules reach a profile when it is next resolved, or now with Apply to existing profiles.'));
    } catch (e) { msg.replaceChildren(h('div', { class: 'error' }, e.message)); }
  } }, 'Save rules');
  view.append(h('div', { class: 'pn' }, h('h3', {}, 'Which value survives a merge'), h('div', { class: 'pb' },
    table(['Attribute', 'Class', 'Rule', 'Trusted sources'], rows),
    engineer ? h('div', { class: 'row' }, save, h('button', { onclick: async (e) => {
      e.target.disabled = true;
      try {
        const r = await post(ws('/v1/identity/survivorship/apply'), '');
        msg.replaceChildren(h('p', { class: 'mute', role: 'status' }, 'Applied to ' + r.profiles + ' profiles with records: ' + r.changed + ' changed.'));
      } catch (err) { msg.replaceChildren(h('div', { class: 'error' }, err.message)); }
      e.target.disabled = false;
    } }, 'Apply to existing profiles')) : h('p', { class: 'mute' }, 'Changing rules needs the engineer role.'), msg)));
  view.append(...await matchPanels(engineer));
}

// Look-alike profiles waiting for a person, and the thresholds that decide which are queued (E21-5, E21-6, E21-8).
async function matchPanels(engineer) {
  const [config, quality, queue] = await Promise.all([get(ws('/v1/identity/match-config')), get(ws('/v1/identity/match/quality')), get(ws('/v1/identity/candidates?status=pending&limit=20'))]);
  const msg = h('div', {});
  const shown = (v) => Object.entries(v).map(([k, x]) => k.replace('_', ' ') + ': ' + x).join(' · ');
  const decide = async (id, approve) => {
    try { await post(ws('/v1/identity/candidates/' + id + '/decision'), JSON.stringify({ approve })); route(); } catch (e) { msg.replaceChildren(h('div', { class: 'error' }, e.message)); }
  };
  const full = h('input', { type: 'checkbox', 'aria-label': 'Compare every profile' });
  const scan = h('button', { onclick: async () => {
    try {
      const r = await post(ws('/v1/identity/match/scan'), JSON.stringify({ full: full.checked }));
      msg.replaceChildren(h('p', { class: 'mute' }, 'Compared ' + n(r.pairs_compared) + ' pairs: ' + r.queued + ' queued for review' + (r.merged ? ', ' + r.merged + ' merged without review' : '') + '.'));
      setTimeout(route, 1200);
    } catch (e) { msg.replaceChildren(h('div', { class: 'error' }, e.message)); }
  } }, 'Look for duplicates');
  const c = queue.counts;
  const review = h('div', { class: 'pn' }, h('h3', {}, 'Possible duplicates'), h('div', { class: 'pb' },
    h('p', { class: 'mute' }, n(c.pending) + ' waiting · ' + n(c.approved) + ' merged by a person · ' + n(c.rejected) + ' kept apart · ' + n(c.merged_auto) + ' merged without review'),
    queue.candidates.length ? table(['Score', 'Profile A', 'Profile B', 'Why', ''], queue.candidates.map((x) => ({ cells: [
      x.score.toFixed(2), h('code', {}, x.a + ' ' + shown(x.a_view)), h('code', {}, x.b + ' ' + shown(x.b_view)),
      x.evidence.fields.map((f) => f.field.replace('_', ' ') + ' ' + f.verdict).join(', ') + (x.evidence.note ? ' (' + x.evidence.note + ')' : ''),
      engineer ? h('span', { class: 'row' }, h('button', { class: 'primary', onclick: () => decide(x.id, true) }, 'Merge'), h('button', { onclick: () => decide(x.id, false) }, 'Keep apart')) : '',
    ] }))) : h('div', { class: 'empty' }, 'Nothing is waiting for review.'),
    engineer ? h('div', { class: 'row' }, scan, h('label', { class: 'mute' }, full, ' compare every profile, not only the ones changed since the last scan')) : h('p', { class: 'mute' }, 'Deciding needs the engineer role.'), msg));
  const weights = {};
  const weightRows = config.fields.map((f) => {
    const input = h('input', { type: 'number', min: '0', max: '10', step: '0.5', value: String(config.weights[f.field]), 'aria-label': 'Weight of ' + f.field, disabled: !engineer });
    weights[f.field] = input;
    return { cells: [f.field.replace('_', ' '), String(f.default_weight), input] };
  });
  const rev = h('input', { type: 'number', min: '0.5', max: '1', step: '0.01', value: String(config.review_threshold), 'aria-label': 'Review threshold', disabled: !engineer });
  const auto = h('input', { type: 'number', min: '0.5', max: '1', step: '0.01', value: config.auto_threshold == null ? '' : String(config.auto_threshold), placeholder: 'never', 'aria-label': 'Merge without review at', disabled: !engineer });
  const body = () => ({ review_threshold: Number(rev.value), auto_threshold: auto.value === '' ? null : Number(auto.value), weights: Object.fromEntries(Object.entries(weights).map(([k, i]) => [k, Number(i.value)])) });
  const out = h('div', {});
  const preview = h('button', { onclick: async () => {
    try {
      const r = await post(ws('/v1/identity/match/preview'), JSON.stringify(body()));
      out.replaceChildren(h('p', {}, 'On ' + n(r.pairs_scored) + ' look-alike pairs: ' + r.current.review + ' would be queued now and ' + r.proposed.review + ' with these settings (' + r.newly_queued + ' newly queued, ' + r.no_longer_queued + ' no longer queued, ' + r.newly_merged_without_review + ' merged without review). Nothing is saved until you save.'));
    } catch (e) { out.replaceChildren(h('div', { class: 'error' }, e.message)); }
  } }, 'Preview the effect');
  const save = h('button', { class: 'primary', onclick: async () => {
    try { await call('PUT', ws('/v1/identity/match-config'), JSON.stringify(body())); out.replaceChildren(h('p', { class: 'mute' }, 'Saved. The next scan uses these settings.')); } catch (e) { out.replaceChildren(h('div', { class: 'error' }, e.message)); }
  } }, 'Save');
  const pc = (x) => (x == null ? 'n/a' : Math.round(x * 100) + '%');
  const fitBox = h('div', {});
  const fit = (apply) => async (e) => {
    e.target.disabled = true;
    try {
      const r = await call('POST', ws('/v1/identity/match/fit?apply=' + apply), '');
      const best = (k) => r[k].best_threshold == null ? 'n/a' : 'best at ' + r[k].best_threshold.toFixed(2) + ': precision ' + pc(r[k].precision) + ', recall ' + pc(r[k].recall);
      fitBox.replaceChildren(
        h('p', { class: 'mute', role: 'status' }, (r.applied ? 'Applied. ' : 'Proposal from ' + r.labels_used + ' decisions (' + r.labels_skipped + ' skipped). ') + 'Current weights: ' + best('current') + '. Fitted: ' + best('fitted') + '. ' + r.measured_on + '.'),
        table(['Field', 'Current', 'Fitted'], Object.entries(r.weights).map(([f, w]) => ({ cells: [f, w.current, w.fitted] }))),
        !r.applied && engineer ? h('div', { class: 'row' }, h('button', { class: 'primary', onclick: fit(true) }, 'Apply the fitted weights')) : null);
    } catch (err) { fitBox.replaceChildren(h('div', { class: 'error' }, err.message)); }
    e.target.disabled = false;
  };
  const rules = h('div', { class: 'pn' }, h('h3', {}, 'Matching rules'), h('div', { class: 'pb' },
    h('p', { class: 'mute' }, 'Two profiles are compared field by field. A score at or above the review threshold puts the pair in the queue. Leave the second box empty to never merge without a person looking.'),
    h('div', { class: 'row' }, h('label', {}, 'Queue for review at ', rev), h('label', {}, ' Merge without review at ', auto)),
    table(['Field', 'Default weight', 'Weight'], weightRows),
    engineer ? h('div', { class: 'row' }, preview, save) : h('p', { class: 'mute' }, 'Changing rules needs the engineer role.'), out,
    h('h4', {}, 'How well it matches your own decisions'),
    quality.labels ? table(['Threshold', 'Precision', 'Recall'], quality.sweep.map((s) => ({ cells: [s.threshold.toFixed(2), pc(s.precision), pc(s.recall)] }))) : h('p', { class: 'mute' }, 'No decisions yet. Every merge or keep-apart you choose above becomes a labelled pair, and this table fills in.'),
    engineer ? h('div', { class: 'row' }, h('button', { onclick: fit(false) }, 'Fit weights from my decisions')) : null, fitBox));
  return [review, rules];
}

// What waits for an administrator, in one place. A badge on the menu shows the count; an
// optional webhook (CDP_APPROVAL_WEBHOOK) can also tell a chat channel.
async function approvalsBadge() {
  if (!role || !can('admin')) return;
  const link = document.querySelector('#nav a[href="#/approvals"]');
  if (!link) return;
  try {
    const { total } = await get(ws('/v1/approvals'));
    let b = link.querySelector('.count');
    if (!total) { if (b) b.remove(); return; }
    if (!b) { b = h('span', { class: 'badge queued count' }); link.append(b); }
    b.textContent = String(total);
  } catch (e) { /* the badge is a convenience */ }
}
async function approvalsView() {
  const out = await get(ws('/v1/approvals'));
  view.replaceChildren(h('h1', {}, 'Approvals'),
    h('p', { class: 'lead' }, 'Requests waiting for an administrator. Someone other than the requester decides each one.'));
  const msg = h('div', {});
  const decide = async (path, approve) => {
    try { await post(path, JSON.stringify({ approve })); route(); } catch (e) { msg.replaceChildren(h('div', { class: 'error' }, e.message)); }
  };
  view.append(msg);
  if (!out.total) { view.append(h('div', { class: 'empty' }, 'Nothing is waiting.')); return; }
  const buttons = (path) => h('span', { class: 'row' }, h('button', { class: 'primary', onclick: () => decide(path, true) }, 'Approve'), h('button', { onclick: () => decide(path, false) }, 'Reject'));
  if (out.exports.length) view.append(h('h3', {}, 'Exports with personal data'), table(['#', 'Requested by', 'Format', 'Reason', 'When', ''], out.exports.map((x) => ({ cells: [x.id, x.requested_by, x.format, x.reason, when(x.created_at), buttons(ws('/v1/exports/' + x.id + '/decision'))] }))));
  if (out.backfills.length) view.append(h('h3', {}, 'Backfills'), table(['#', 'Pipeline', 'From', 'To', 'Requested by', 'Reason', ''], out.backfills.map((x) => ({ cells: [x.id, x.pipeline, x.range_from, x.range_to || 'now', x.requested_by, x.reason, buttons('/v1/backfills/' + x.id + '/decision')] }))));
}

// Export requests, with approve and reject for people who may (E23-5).
async function exportsView() {
  const out = await get(ws('/v1/exports?limit=100'));
  view.replaceChildren(h('h1', {}, 'Exports'),
    h('p', { class: 'lead' }, 'Customer exports. One that includes personal data waits here until someone other than its requester approves it, and its file is removed when it expires.'));
  const msg = h('div', {});
  const decide = async (id, approve) => {
    try { await post(ws('/v1/exports/' + id + '/decision'), JSON.stringify({ approve })); route(); } catch (e) { msg.replaceChildren(h('div', { class: 'error' }, e.message)); }
  };
  const approver = can('admin');
  view.append(msg, out.exports.length ? table(['#', 'Requested by', 'Format', 'Personal data', 'Reason', 'Status', 'Rows', 'When', ''], out.exports.map((x) => ({ cells: [
    x.id, x.requested_by, x.format, x.include_pii ? 'yes' : 'no', x.reason,
    h('span', { class: 'badge ' + (x.status === 'awaiting_approval' ? 'queued' : x.status === 'failed' || x.status === 'rejected' ? 'failed' : 'succeeded') }, x.status.replace('_', ' ')),
    x.rows == null ? '' : x.rows, when(x.created_at) + (x.approved_by ? ' · decided by ' + x.approved_by : ''),
    x.status === 'awaiting_approval' && approver ? h('span', { class: 'row' }, h('button', { class: 'primary', onclick: () => decide(x.id, true) }, 'Approve'), h('button', { onclick: () => decide(x.id, false) }, 'Reject')) : '',
  ] }))) : h('div', { class: 'empty' }, 'No exports yet.'));
}

// Privacy: consent by purpose and channel, withdrawals, requests and retention (E30-5, E30-7).
async function privacyView() {
  const days = Number(new URLSearchParams((location.hash.split('?')[1] || '')).get('days')) || 30;
  const r = await get(ws('/v1/privacy-report?days=' + days));
  const msg = h('div', { id: 'privacy-msg' });
  const fail = (e) => msg.replaceChildren(h('div', { class: 'error' }, e.message));
  const admin = can('admin');
  const period = h('select', { 'aria-label': 'Period' }, [7, 30, 90, 365].map((d) => h('option', { value: String(d), selected: d === days ? '' : null }, 'Last ' + d + ' days')));
  period.addEventListener('change', () => { location.hash = '#/privacy?days=' + period.value; });
  const classRows = r.retention.classes.map((c) => {
    const input = h('input', { type: 'number', min: '1', max: '3650', 'aria-label': 'Days to keep ' + c.class, value: c.days == null ? '' : String(c.days), placeholder: 'forever', style: 'width:7em' });
    const save = h('button', { type: 'button', onclick: async () => {
      try { await call('PUT', ws('/v1/retention/' + c.class), JSON.stringify({ days: Number(input.value) })); route(); } catch (e) { fail(e); }
    } }, 'Save');
    const clear = h('button', { type: 'button', onclick: async () => {
      try { await post(ws('/v1/retention/' + c.class + '/clear'), ''); route(); } catch (e) { fail(e); }
    } }, 'Keep forever');
    return { cells: [h('b', {}, c.class), c.label, admin ? h('span', { class: 'row' }, input, save, c.days != null ? clear : '') : (c.days == null ? 'forever' : c.days + ' days'),
      c.last_run ? when(c.last_run.at) + ' · removed ' + c.last_run.removed : 'never run'] };
  });
  const runOut = h('div', { id: 'retention-out' });
  const run = (dry) => async (e) => {
    e.target.disabled = true;
    try {
      const o = await post(ws('/v1/retention/run'), JSON.stringify({ dry_run: dry }));
      runOut.replaceChildren(h('div', { class: 'note' }, (dry ? 'Would remove ' : 'Removed ') + o.removed + ' rows' + (o.classes.length ? ': ' + o.classes.map((c) => c.class + ' ' + c.removed).join(', ') : ' (no policy set).')));
      if (!dry) route();
    } catch (err) { fail(err); }
    e.target.disabled = false;
  };
  view.replaceChildren(h('h1', {}, 'Privacy'),
    h('p', { class: 'lead' }, 'Consent by purpose and channel, withdrawals, requests from customers, and how long each kind of data is kept. Counts only: no customer id, value or reason appears here.'),
    h('div', { class: 'row' }, period, h('a', { href: '#/requests' }, 'Requests (' + r.requests.overdue + ' overdue)')),
    msg,
    h('div', { class: 'pn', id: 'consent-report' }, h('h3', {}, 'Consent'), h('div', { class: 'pb' },
      r.consent.length ? table(['Purpose', 'Channel', 'Granted', 'Withdrawn'], r.consent.map((c) => ({ cells: [c.base, c.channel || 'any', n(c.granted), n(c.withdrawn)] }))) : h('div', { class: 'empty' }, 'No consent recorded yet.'))),
    h('div', { class: 'pn' }, h('h3', {}, 'Withdrawals, last ' + r.days + ' days'), h('div', { class: 'pb' },
      r.withdrawals.length ? table(['Purpose', 'Withdrawals'], r.withdrawals.map((w) => ({ cells: [w.purpose, n(w.withdrawals)] }))) : h('div', { class: 'empty' }, 'None.'))),
    h('div', { class: 'pn' }, h('h3', {}, 'Requests and erasures'), h('div', { class: 'pb' },
      r.requests.by_state.length ? table(['Kind', 'State', 'Count'], r.requests.by_state.map((x) => ({ cells: [x.kind, x.state, n(x.count)] }))) : h('div', { class: 'empty' }, 'No requests.'),
      h('p', { class: 'mute' }, n(r.erasures) + ' customer' + (r.erasures === 1 ? '' : 's') + ' erased in this period.'))),
    h('div', { class: 'pn', id: 'retention' }, h('h3', {}, 'Retention'), h('div', { class: 'pb' },
      h('p', { class: 'mute' }, 'How long each kind of data is kept. The scheduler removes older rows about once a day; the audit log, consent history and identity decisions are never removed.'),
      table(['Class', 'Covers', 'Keep for', 'Last run'], classRows),
      admin ? h('div', { class: 'row' }, h('button', { type: 'button', onclick: run(true) }, 'Count what would go'), h('button', { class: 'primary', type: 'button', onclick: run(false) }, 'Run now')) : '',
      runOut,
      r.retention.runs.length ? table(['When', 'Class', 'Cutoff', 'Removed', 'By'], r.retention.runs.slice(0, 10).map((x) => ({ cells: [when(x.at), x.class + (x.dry_run ? ' (count only)' : ''), when(x.cutoff), n(x.removed), x.actor] }))) : '')));
}

// Accounts and households (E33-2): which attribute groups people, the groups, and who is in one.
async function groupsView(kind) {
  const eng = can('engineer');
  const msg = h('div', { id: 'groups-msg' });
  const fail = (e) => msg.replaceChildren(h('div', { class: 'error' }, e.message));
  const kinds = await get(ws('/v1/groups'));
  const query = new URLSearchParams((location.hash.split('?')[1] || ''));
  const key = query.get('key');
  const setup = ['account', 'household'].map((k) => {
    const cur = kinds.find((x) => x.kind === k);
    const input = h('input', { type: 'text', 'aria-label': 'Attribute for ' + k, value: cur ? cur.attribute : '', placeholder: 'x_company', style: 'width:12em' });
    const save = h('button', { type: 'button', onclick: async () => {
      try { await call('PUT', ws('/v1/groups/' + k), JSON.stringify({ attribute: input.value.trim() })); route(); } catch (e) { fail(e); }
    } }, 'Save');
    const off = h('button', { type: 'button', onclick: async () => { try { await post(ws('/v1/groups/' + k + '/remove'), ''); route(); } catch (e) { fail(e); } } }, 'Stop grouping');
    return { cells: [h('a', { href: '#/groups/' + k }, k), cur ? n(cur.groups) + ' groups, ' + n(cur.people) + ' people' : 'not set',
      eng ? h('span', { class: 'row' }, input, save, cur ? off : '') : (cur ? cur.attribute : '')] };
  });
  const parts = [h('h1', {}, 'Groups'),
    h('p', { class: 'lead' }, 'People grouped above the person: an account (the contacts of one company) or a household. A group is read from an open attribute of the profiles, so a person who changes company moves group at once. Personal attributes cannot be used.'),
    msg,
    h('div', { class: 'pn', id: 'group-kinds' }, h('h3', {}, 'Kinds'), h('div', { class: 'pb' }, table(['Kind', 'Now', 'Grouped by'], setup)))];
  if (kind && kinds.some((x) => x.kind === kind)) {
    if (key) {
      const m = await get(ws('/v1/groups/' + kind + '/members?key=' + encodeURIComponent(key) + '&limit=200'));
      parts.push(h('div', { class: 'pn', id: 'group-members' }, h('h3', {}, kind + ': ' + key), h('div', { class: 'pb' },
        m.members.length ? table(['Customer'], m.members.map((id) => ({ cells: [h('a', { href: '#/customer/' + encodeURIComponent(id) }, id)] }))) : h('div', { class: 'empty' }, 'Nobody.'))));
    } else {
      const g = await get(ws('/v1/groups/' + kind + '/keys?limit=100'));
      parts.push(h('div', { class: 'pn', id: 'group-list' }, h('h3', {}, 'Largest ' + kind + ' groups'), h('div', { class: 'pb' },
        g.length ? table(['Group', 'People'], g.map((x) => ({ cells: [h('a', { href: '#/groups/' + kind + '?key=' + encodeURIComponent(x.key) }, x.key), n(x.size)] }))) : h('div', { class: 'empty' }, 'No group has a member yet.'))));
    }
  }
  view.replaceChildren(...parts);
}

// Data contracts (E31-4): the tracking plan, schema changes on datasets, and the volume floor of each source.
async function contractsView() {
  const [plan, changes, health] = await Promise.all([get(ws('/v1/tracking-plan')), get('/v1/schema-changes'), get(ws('/v1/sources/health'))]);
  const msg = h('div', { id: 'contracts-msg' });
  const fail = (e) => msg.replaceChildren(h('div', { class: 'error' }, e.message));
  const eng = can('engineer');
  const mode = h('select', { 'aria-label': 'Tracking plan mode', disabled: eng ? null : '' },
    ['off', 'warn', 'enforce'].map((m) => h('option', { value: m, selected: m === plan.mode ? '' : null }, m)));
  mode.addEventListener('change', async () => {
    try { await call('PUT', ws('/v1/tracking-plan/mode'), JSON.stringify({ mode: mode.value })); route(); } catch (e) { fail(e); }
  });
  const name = h('input', { 'aria-label': 'Event type', placeholder: 'order_completed' });
  const required = h('input', { 'aria-label': 'Required fields', placeholder: 'total, currency', style: 'width:16em' });
  const add = h('button', { type: 'button', onclick: async () => {
    try {
      const req = required.value.split(',').map((x) => x.trim()).filter(Boolean);
      await call('PUT', ws('/v1/tracking-plan/events/' + encodeURIComponent(name.value.trim())), JSON.stringify({ required: req }));
      route();
    } catch (e) { fail(e); }
  } }, 'Plan this event');
  const planned = plan.events.map((e) => ({ cells: [h('b', {}, e.event), e.required.length ? e.required.join(', ') : 'no required fields',
    eng ? h('button', { type: 'button', onclick: async () => { try { await post(ws('/v1/tracking-plan/events/' + encodeURIComponent(e.event) + '/remove'), ''); route(); } catch (x) { fail(x); } } }, 'Remove') : ''] }));
  const changeRows = changes.map((c) => ({ cells: [c.dataset, c.kind, c.column, (c.from || '') + (c.from && c.to ? ' → ' : '') + (c.to || ''), when(c.seen_at),
    eng ? h('button', { type: 'button', onclick: async () => { try { await post('/v1/schema-changes/' + c.id + '/dismiss', ''); route(); } catch (x) { fail(x); } } }, 'Reviewed') : ''] }));
  const volumeRows = health.sources.map((x) => {
    const v = x.volume || {};
    const input = h('input', { type: 'number', min: '0', max: '100', 'aria-label': 'Lowest share of the average for ' + x.name, value: v.floor_percent == null ? '' : String(v.floor_percent), style: 'width:5em' });
    const save = h('button', { type: 'button', onclick: async () => {
      try { await call('PUT', ws('/v1/sources/' + encodeURIComponent(x.name) + '/volume'), JSON.stringify({ min_percent: input.value === '' ? null : Number(input.value) })); route(); } catch (e) { fail(e); }
    } }, 'Save');
    return { cells: [h('b', {}, x.name), v.latest == null ? 'no runs yet' : n(v.latest) + ' rows (' + (v.percent == null ? '–' : v.percent + '%') + ' of ' + (v.average == null ? '–' : n(Math.round(v.average))) + ')',
      v.breached ? badge('below floor', 'warn') : 'ok', eng ? h('span', { class: 'row' }, input, '%', save) : (v.floor_percent == null ? '' : v.floor_percent + '%')] };
  });
  view.replaceChildren(h('h1', {}, 'Data Contracts'),
    h('p', { class: 'lead' }, 'What the data is expected to look like: the events and fields you plan, the columns that changed on a dataset, and how far a source may fall below its usual volume before it is flagged. Names and counts only; no values.'),
    msg,
    h('div', { class: 'pn', id: 'tracking-plan' }, h('h3', {}, 'Tracking plan'), h('div', { class: 'pb' },
      h('p', { class: 'mute' }, 'off checks nothing. warn stores every event and counts what breaks the plan. enforce refuses a batch that breaks it. An empty plan plans nothing.'),
      h('div', { class: 'row' }, h('label', {}, 'Mode ', mode)),
      planned.length ? table(['Event', 'Required fields', ''], planned) : h('div', { class: 'empty' }, 'No events planned.'),
      eng ? h('div', { class: 'row' }, name, required, add) : '',
      plan.violations.length ? table(['Event', 'Problem', 'Seen', 'Refused', 'Last'], plan.violations.map((v) => ({ cells: [v.event, v.problem, n(v.seen), n(v.refused), when(v.last_at)] }))) : '')),
    h('div', { class: 'pn', id: 'schema-changes' }, h('h3', {}, 'Schema changes'), h('div', { class: 'pb' },
      changeRows.length ? table(['Dataset', 'Change', 'Column', 'Type', 'Seen', ''], changeRows) : h('div', { class: 'empty' }, 'No open schema changes.'))),
    h('div', { class: 'pn', id: 'volume-floors' }, h('h3', {}, 'Volume floor by source'), h('div', { class: 'pb' },
      volumeRows.length ? table(['Source', 'Last run', 'State', 'Floor (% of recent average)'], volumeRows) : h('div', { class: 'empty' }, 'No sources.'))));
}

// Requests from the people the data is about: access and erasure, with approval, deadlines and evidence (E30-4).
async function requestsView() {
  const out = await get(ws('/v1/subject-requests?limit=100'));
  const msg = h('div', { id: 'request-msg' });
  const fail = (e) => msg.replaceChildren(h('div', { class: 'error' }, e.message));
  const act = (path, body) => async (e) => {
    e.target.disabled = true;
    try { await post(ws(path), body === undefined ? '' : JSON.stringify(body)); route(); } catch (err) { e.target.disabled = false; fail(err); }
  };
  const getFile = (x) => async (e) => {
    e.target.disabled = true;
    try {
      const done = await post(ws('/v1/subject-requests/' + x.id + '/access-file'), '');
      const text = JSON.stringify(done.file, null, 2);
      const link = h('a', { href: URL.createObjectURL(new Blob([text], { type: 'application/json' })), download: 'access-request-' + x.id + '.json' }, 'Download access-request-' + x.id + '.json');
      msg.replaceChildren(h('div', { class: 'note', id: 'access-file-out' }, 'The file is shown once. Checksum (SHA-256): ' + done.checksum + ' ', link));
    } catch (err) { e.target.disabled = false; fail(err); }
  };
  const due = (x) => x.days_left == null ? '' : x.overdue
    ? h('span', { class: 'badge failed' }, 'overdue by ' + (-x.days_left) + ' d')
    : h('span', { class: 'badge ' + (x.days_left <= 5 ? 'queued' : 'succeeded') }, x.days_left + ' d left');
  const state = (x) => h('span', { class: 'badge ' + (x.state === 'rejected' || x.state === 'failed' ? 'failed' : x.state === 'pending' || x.state === 'approved' ? 'queued' : 'succeeded') },
    x.state + (x.erasure_state ? ' · erasure ' + x.erasure_state : ''));
  const buttons = (x) => {
    if (!can('admin')) return '';
    const b = [];
    if (x.state === 'pending') b.push(h('button', { class: 'primary', type: 'button', onclick: act('/v1/subject-requests/' + x.id + '/decide', { approve: true }) }, 'Approve'),
      h('button', { type: 'button', onclick: act('/v1/subject-requests/' + x.id + '/decide', { approve: false }) }, 'Reject'));
    if (x.state === 'approved' && x.kind === 'access') b.push(h('button', { class: 'primary', type: 'button', onclick: getFile(x) }, 'Build access file'));
    if (x.state === 'pending' || x.state === 'approved') b.push(h('button', { type: 'button', onclick: act('/v1/subject-requests/' + x.id + '/cancel') }, 'Cancel'));
    return h('span', { class: 'row' }, ...b);
  };
  const kind = h('select', { 'aria-label': 'Kind' }, h('option', { value: 'access' }, 'Access (show what is held)'), h('option', { value: 'erasure' }, 'Erasure'));
  const customer = h('input', { type: 'text', 'aria-label': 'Customer id', placeholder: 'Customer id', size: 24 });
  const reason = h('input', { type: 'text', 'aria-label': 'Reason', placeholder: 'How the request arrived, at least 8 characters', size: 40 });
  const days = h('input', { type: 'number', 'aria-label': 'Days allowed', value: '30', min: '1', max: '90', style: 'width:5em' });
  const add = h('button', { class: 'primary', type: 'button' }, 'Take in request');
  add.addEventListener('click', async () => {
    try {
      await post(ws('/v1/subject-requests'), JSON.stringify({ kind: kind.value, customer: customer.value.trim(), reason: reason.value.trim(), due_days: Number(days.value) }));
      route();
    } catch (e) { fail(e); }
  });
  view.replaceChildren(h('h1', {}, 'Requests'),
    h('p', { class: 'lead' }, 'Access and erasure requests from the people the data is about. Each has a due date and is decided by an administrator (someone other than the requester where a second approver is required). The customer id is not shown here.'),
    h('div', { class: 'row' }, h('span', { class: 'badge ' + (out.overdue ? 'failed' : 'succeeded') }, out.overdue + ' overdue'), h('span', { class: 'badge queued' }, out.open + ' open')),
    msg,
    can('admin') ? h('div', { class: 'pn', id: 'new-request' }, h('h3', {}, 'New request'), h('div', { class: 'pb' }, h('div', { class: 'row' }, kind, customer, reason, days, add))) : h('span', {}),
    out.requests.length ? table(['#', 'Kind', 'State', 'Due', 'By', 'Reason', 'Customer (hash)', 'Evidence', ''], out.requests.map((x) => ({ cells: [
      x.id, x.kind, state(x), due(x), x.requested_by + (x.decided_by ? ' · decided by ' + x.decided_by : ''), x.reason, x.subject.slice(0, 12) + '\u2026',
      x.evidence_checksum ? x.evidence_checksum.slice(0, 12) + '\u2026' : '', buttons(x),
    ] }))) : h('div', { class: 'empty' }, 'No requests yet.'));
}

// The erasure record: when, who, why and what was removed. Never the customer's id (E16-9).
async function erasuresView() {
  const out = await get(ws('/v1/erasures?limit=100'));
  const queued = await get(ws('/v1/erasure-requests?limit=100'));
  const requestsPanel = h('div', { class: 'pn', id: 'erasure-requests' }, h('h3', {}, 'Scheduled erasures'), h('div', { class: 'pb' },
    h('p', { class: 'mute' }, 'Queued from a customer\u2019s page with a waiting period. When one falls due the scheduler erases the customer; until then it can be cancelled. The customer id is not shown here.'),
    queued.requests.length ? table(['#', 'Due', 'State', 'By', 'Reason', 'Customer (hash)', ''], queued.requests.map((x) => ({ cells: [
      x.id, when(x.due_at), x.state + (x.note ? ' (' + x.note + ')' : ''), x.requested_by, x.reason, x.subject.slice(0, 12) + '…',
      x.state === 'pending' ? h('button', { type: 'button', onclick: async (e) => {
        e.target.disabled = true;
        try { await post(ws('/v1/erasure-requests/' + x.id + '/cancel'), ''); route(); } catch (err) { showError(err); }
      } }, 'Cancel') : '',
    ] }))) : h('div', { class: 'empty' }, 'Nothing scheduled.')));
  view.replaceChildren(h('h1', {}, 'Erasures'),
    h('p', { class: 'lead' }, 'Customers erased on request. The record keeps a one-way hash of the customer, never the id, and counts of what was removed.'),
    out.erasures.length ? table(['#', 'When', 'By', 'Reason', 'Customer (hash)', 'Removed'], out.erasures.map((x) => ({ cells: [
      x.id, when(x.at), x.actor, x.reason, x.subject.slice(0, 12) + '…',
      Object.entries(x.erased).filter(([, n]) => n).map(([k, n]) => k + ' ' + n).join(', '),
    ] }))) : h('div', { class: 'empty' }, 'No erasures.'),
    requestsPanel,
    bulkErasePanel());
}

// Erase several customers at once (admin): one id per line, confirmed by writing the count.
function bulkErasePanel() {
  const ids = h('textarea', { rows: 4, 'aria-label': 'Customer ids, one per line', placeholder: 'One customer id per line (up to 200)' });
  const reason = h('input', { type: 'text', 'aria-label': 'Reason', placeholder: 'Reason, at least 8 characters', size: 40 });
  const confirm = h('input', { type: 'text', 'aria-label': 'Confirmation', placeholder: 'Type: erase N customers', size: 28 });
  const msg = h('div', { id: 'bulk-erase-out' });
  const go = h('button', { class: 'btn', type: 'button' }, 'Erase these customers');
  const list = () => ids.value.split('\n').map((x) => x.trim()).filter(Boolean);
  go.addEventListener('click', async () => {
    try {
      const done = await post(ws('/v1/customers/erase-bulk'), JSON.stringify({ ids: list(), reason: reason.value.trim(), confirm: confirm.value.trim() }));
      msg.replaceChildren(h('div', { class: 'note' }, done.erased + ' erased, ' + done.not_found.length + ' not found, ' + done.failed.length + ' failed.'));
    } catch (e) { msg.replaceChildren(h('div', { class: 'error' }, e.message)); }
  });
  if (!can('admin')) return h('span', {});
  return h('div', { class: 'pn', id: 'bulk-erase', style: 'margin-top:12px' }, h('h3', {}, 'Erase several customers'),
    h('div', { class: 'pb' }, h('p', { class: 'mute' }, 'This cannot be undone. Each customer is removed from every store, as for a single erasure.'), ids, h('div', { class: 'row' }, reason, confirm, go), msg));
}

function detail(key, d) {
  if (key === 'validity') return d.records + ' landed · ' + d.rejected_rows + ' rejected';
  if (key === 'completeness') return d.attributes.length + ' attributes seen';
  if (key === 'uniqueness') return d.distinct_keys + ' distinct of ' + d.keys + ' keys';
  if (key === 'consistency') return d.profiles_in_blocked_merges + ' of ' + d.profiles + ' profiles in blocked merges';
  return d.newest_record_age_hours == null ? 'no records' : 'newest record ' + d.newest_record_age_hours + ' h old';
}

// The customer switcher (E36-6): a platform admin sees every customer account; a person limited to
// some customers sees those. Hidden when there is only the default workspace to work in.
async function buildSwitcher(limited) {
  const box = document.getElementById('custbox');
  const pick = document.getElementById('cust');
  let ids = Array.isArray(limited) ? limited : null;
  if (!ids) {
    try { ids = (await get('/v1/accounts')).filter((a) => a.status === 'active').map((a) => a.id); } catch (e) { ids = []; }
  }
  if (!ids.includes(WORKSPACE) && ids.length) { WORKSPACE = ids.includes('default') ? 'default' : ids[0]; try { sessionStorage.setItem('cdp-ws', WORKSPACE); } catch (e) { /* this page only */ } }
  box.hidden = ids.length < 2 && !(ids.length === 1 && ids[0] !== 'default');
  pick.replaceChildren(...ids.map((id) => h('option', { value: id }, id)));
  pick.value = WORKSPACE;
  pick.onchange = () => setWorkspace(pick.value);
}

// The Customers page (E36-6): platform admins create, suspend, resume and archive customer accounts,
// and add the working customer's secrets. A secret's value goes to the secret store and is never read back.
async function accountsView() {
  const accounts = await get('/v1/accounts');
  const id = h('input', { type: 'text', placeholder: 'customer id, e.g. acme', 'aria-label': 'Customer id', autocomplete: 'off' });
  const name = h('input', { type: 'text', placeholder: 'Name, e.g. Acme Retail', 'aria-label': 'Customer name', autocomplete: 'off' });
  const create = h('button', { class: 'primary', type: 'button' }, 'Create customer');
  create.addEventListener('click', async () => {
    try { await post('/v1/accounts', JSON.stringify({ id: id.value.trim(), name: name.value.trim() })); await buildSwitcher(null); route(); } catch (e) { showError(e); }
  });
  const act = (acct, verb, label) => h('button', { type: 'button', onclick: async () => {
    try { await post('/v1/accounts/' + encodeURIComponent(acct.id) + '/' + verb); await buildSwitcher(null); route(); } catch (e) { showError(e); }
  } }, label);
  const limitBox = (a) => {
    const input = h('input', { type: 'number', min: '1', step: '1', style: 'width:5em', placeholder: 'no limit', value: a.max_concurrent_runs == null ? '' : String(a.max_concurrent_runs), 'aria-label': 'Run limit of ' + a.id });
    const set = h('button', { type: 'button', 'aria-label': 'Set run limit of ' + a.id, onclick: async () => {
      const text = input.value.trim();
      try { await call('PUT', '/v1/accounts/' + encodeURIComponent(a.id) + '/limits', JSON.stringify({ max_concurrent_runs: text === '' ? null : Number(text) })); route(); } catch (e) { showError(e); }
    } }, 'Set');
    return h('span', { class: 'row' }, input, set);
  };
  const rows = accounts.map((a) => ({
    id: a.id,
    cells: [a.id, a.name, h('span', { class: 'badge ' + (a.status === 'active' ? 'succeeded' : a.status === 'suspended' ? 'queued' : 'failed') }, a.status === 'suspended' ? 'suspended · schedules paused' : a.status), when(a.created_at), limitBox(a),
      h('span', { class: 'row' },
        a.status === 'active' ? h('button', { type: 'button', onclick: () => setWorkspace(a.id) }, a.id === WORKSPACE ? 'Working here' : 'Work in this customer') : null,
        a.status === 'active' && a.id !== 'default' ? act(a, 'suspend', 'Suspend') : null,
        a.status === 'suspended' ? act(a, 'resume', 'Resume') : null,
        a.status !== 'archived' && a.id !== 'default' ? act(a, 'archive', 'Archive') : null)],
  }));
  view.replaceChildren(
    h('h1', {}, 'Clients'),
    h('p', { class: 'mute' }, 'A customer is an organisation whose data is moved. Its workspace holds its secrets, sources and pipelines; nothing is shared between customers.'),
    table(['Customer', 'Name', 'Status', 'Created', 'Runs at once', ''], rows),
    h('p', { class: 'mute' }, 'Runs at once is the most runs of this customer the workers run together; empty means no limit. A suspended customer\'s schedules are paused and its queued runs wait.'),
    h('div', { class: 'pn', style: 'margin-top:12px' }, h('h3', {}, 'New customer'), h('div', { class: 'pb row' }, id, name, create)),
    await keysPanel(),
    await secretsPanel());
}

async function keysPanel() {
  const base = '/v1/accounts/' + encodeURIComponent(WORKSPACE) + '/keys';
  let list = null;
  let problem = null;
  try { list = (await get(base)).keys; } catch (e) { problem = String(e.message || e); }
  const kname = h('input', { type: 'text', placeholder: 'name, e.g. nightly load', 'aria-label': 'Key name', autocomplete: 'off' });
  const role = h('select', { 'aria-label': 'Key role' }, ['viewer', 'operator', 'engineer'].map((r) => h('option', { value: r }, r)));
  const days = h('input', { type: 'number', min: '1', max: '3650', step: '1', style: 'width:6em', placeholder: 'no expiry', 'aria-label': 'Key expires in days' });
  const make = h('button', { class: 'primary', type: 'button' }, 'Make key');
  make.addEventListener('click', async () => {
    try {
      const body = { name: kname.value.trim(), role: role.value };
      if (days.value.trim() !== '') body.expires_in_days = Number(days.value);
      const done = await call('POST', base, JSON.stringify(body));
      try { sessionStorage.setItem('cdp-keynote', done.key); } catch (e) { /* ignore */ }
      route();
    } catch (e) { showError(e); }
  });
  let shown = null;
  try { shown = sessionStorage.getItem('cdp-keynote'); sessionStorage.removeItem('cdp-keynote'); } catch (e) { shown = null; }
  const state = (k) => k.revoked_at ? 'revoked' : (k.expires_at && new Date(k.expires_at) < new Date()) ? 'expired' : 'live';
  const rows = (list || []).map((k) => ({ cells: [k.id, k.name, k.role, h('span', { class: 'badge ' + (state(k) === 'live' ? 'succeeded' : 'failed') }, state(k)), k.expires_at ? when(k.expires_at) : 'never', when(k.created_at),
    state(k) === 'live' ? h('button', { type: 'button', 'aria-label': 'Revoke key ' + k.id, onclick: async () => { try { await call('DELETE', base + '/' + encodeURIComponent(k.id)); route(); } catch (e) { showError(e); } } }, 'Revoke') : ''] }));
  return h('div', { class: 'pn', style: 'margin-top:12px' },
    h('h3', {}, 'API keys of ' + WORKSPACE),
    h('div', { class: 'pb' },
      shown ? h('div', { class: 'note' }, 'New key (shown once, copy it now): ', h('code', { id: 'new-key' }, shown)) : null,
      problem ? h('p', { class: 'mute' }, problem) : [
        list.length ? table(['Id', 'Name', 'Role', 'State', 'Expires', 'Created', ''], rows) : h('p', { class: 'mute' }, 'No keys yet.'),
        h('div', { class: 'row' }, kname, role, days, make),
        h('p', { class: 'mute' }, 'A key signs in to the console or the API as this customer only, with the role you pick. Paste it on the sign-in page. It stops working when it expires, is revoked, or the customer is suspended.')]));
}

async function secretsPanel() {
  let list = null;
  let problem = null;
  try { list = (await get(ws('/v1/secrets'))).secrets; } catch (e) { problem = e.status === 501 ? 'No secret store is configured for this deployment (see docs/operations/SECRETS.md).' : String(e.message || e); }
  const sname = h('input', { type: 'text', placeholder: 'name, e.g. warehouse', 'aria-label': 'Secret name', autocomplete: 'off' });
  const sfield = h('input', { type: 'text', placeholder: 'field, e.g. password', 'aria-label': 'Secret field', value: 'value', autocomplete: 'off' });
  const svalue = h('input', { type: 'password', placeholder: 'value (never shown again)', 'aria-label': 'Secret value', autocomplete: 'new-password' });
  const save = h('button', { class: 'primary', type: 'button' }, 'Save secret');
  save.addEventListener('click', async () => {
    try {
      const fields = {}; fields[sfield.value.trim() || 'value'] = svalue.value;
      const done = await call('PUT', ws('/v1/secrets/' + encodeURIComponent(sname.value.trim())), JSON.stringify({ fields }));
      svalue.value = '';
      alert_('Saved version ' + done.version + '. Use it in a source as ' + Object.values(done.references)[0]);
      route();
    } catch (e) { svalue.value = ''; showError(e); }
  });
  const alert_ = (text) => { sessionStorage.setItem('cdp-note', text); };
  const rows = (list || []).map((x) => ({ cells: [x.name, 'v' + x.version, when(x.updated_at), h('code', {}, x.reference),
    h('button', { type: 'button', onclick: async () => { try { await call('DELETE', ws('/v1/secrets/' + encodeURIComponent(x.name))); route(); } catch (e) { showError(e); } } }, 'Delete')] }));
  let note = null;
  try { note = sessionStorage.getItem('cdp-note'); sessionStorage.removeItem('cdp-note'); } catch (e) { note = null; }
  return h('div', { class: 'pn', style: 'margin-top:12px' },
    h('h3', {}, 'Secrets of ' + WORKSPACE),
    h('div', { class: 'pb' },
      note ? h('div', { class: 'note' }, note) : null,
      problem ? h('p', { class: 'mute' }, problem) : [
        list.length ? table(['Name', 'Version', 'Updated', 'Reference', ''], rows) : h('p', { class: 'mute' }, 'No secrets yet.'),
        h('div', { class: 'row' }, sname, sfield, svalue, save),
        h('p', { class: 'mute' }, 'Values go to the secret store and are not shown again. A source or pipeline of this customer refers to one by its reference.')]));
}

// Where a customer's pipelines run: the platform's own workers, or an agent in the customer's network (E36-24).
async function agentsView() {
  const admin = can('admin');
  const engineer = can('engineer');
  let list = [];
  let enrolments = [];
  let problem = null;
  try { list = (await get(ws('/v1/agents'))).agents; } catch (e) { problem = String(e.message || e); }
  try { enrolments = (await get(ws('/v1/agents/enrolments'))).enrolments; } catch (e) { enrolments = []; }
  let pipelines = [];
  try { pipelines = (await get(ws('/v1/pipelines'))).map((p) => p.name); } catch (e) { pipelines = []; }
  let shown = null;
  try { shown = JSON.parse(sessionStorage.getItem('cdp-agent-token') || 'null'); sessionStorage.removeItem('cdp-agent-token'); } catch (e) { shown = null; }
  const live = list.filter((a) => !a.revoked_at);
  const ago = (t) => (t ? when(t) : 'never');
  const keep = (what, title, hint) => { try { sessionStorage.setItem('cdp-agent-token', JSON.stringify({ what, title, hint })); } catch (e) { /* ignore */ } };
  const healthBadge = (a) => {
    const text = { online: 'online', degraded: 'online, last run failed', stale: 'quiet for minutes', offline: 'offline', never_connected: 'not connected yet', revoked: 'revoked' }[a.health] || a.health;
    const cls = a.health === 'online' ? 'succeeded' : a.health === 'revoked' ? 'cancelled' : a.health === 'offline' ? 'failed' : 'running';
    return h('span', { class: 'badge ' + cls }, text);
  };
  const rows = list.map((a) => ({ cells: [a.name, healthBadge(a),
    [a.version ? 'v' + a.version : '', a.host || ''].filter(Boolean).join(' on ') || '—',
    ago(a.last_seen_at), n(a.running),
    a.jobs_waiting ? n(a.jobs_waiting) + ' since ' + when(a.waiting_since) : '0',
    n(a.runs_ok) + ' / ' + n(a.runs_failed) + (a.last_error ? ' · ' + a.last_error.slice(0, 80) : ''),
    n(a.pipelines),
    h('span', {}, [
      admin && !a.revoked_at ? h('button', { type: 'button', 'aria-label': 'Rotate token of agent ' + a.name, onclick: async () => {
        try {
          const done = await call('POST', ws('/v1/agents/' + encodeURIComponent(a.name) + '/rotate'), JSON.stringify({ grace_minutes: 60 }));
          keep(done.token, 'New token for agent ' + a.name + ' (shown once; the old token works for an hour more)', 'Replace the token in the agent\'s token file. An agent that was started with --token-file picks the new file up by itself when the old token stops working.');
          route();
        } catch (e) { showError(e); }
      } }, 'Rotate token') : '',
      admin && !a.revoked_at ? h('button', { type: 'button', 'aria-label': 'Revoke agent ' + a.name, onclick: async () => { try { await call('DELETE', ws('/v1/agents/' + encodeURIComponent(a.name))); route(); } catch (e) { showError(e); } } }, 'Revoke') : ''])] }));
  const aname = h('input', { type: 'text', placeholder: 'name, e.g. acme-dc1', 'aria-label': 'Agent name', autocomplete: 'off' });
  const make = h('button', { class: 'primary', type: 'button' }, 'Add agent');
  make.addEventListener('click', async () => {
    try {
      const done = await call('POST', ws('/v1/agents'), JSON.stringify({ name: aname.value.trim() }));
      keep(done.token, 'New agent token (shown once, copy it now)', 'Save it in a file on the agent\'s machine, then start the agent with: pipeline-cli agent --server https://<this platform> --token-file <that file>');
      route();
    } catch (e) { showError(e); }
  });
  const ename = h('input', { type: 'text', placeholder: 'name, e.g. acme-dc2', 'aria-label': 'Enrolment name', autocomplete: 'off' });
  const enrol = h('button', { class: 'primary', type: 'button' }, 'Create enrolment');
  enrol.addEventListener('click', async () => {
    try {
      const done = await call('POST', ws('/v1/agents/enrolments'), JSON.stringify({ name: ename.value.trim(), expires_minutes: 60 }));
      keep(done.enrol_token, 'Enrolment token for agent ' + done.name + ' (shown once; works once; expires ' + when(done.expires_at) + ')', 'Save it in a file on the agent\'s machine, then start the agent with: pipeline-cli agent --server https://<this platform> --enrol-token-file <that file> --token-file <a new file>. The agent trades it for its own token and writes that to the new file.');
      route();
    } catch (e) { showError(e); }
  });
  const eRows = enrolments.map((e) => ({ cells: [e.name, h('span', { class: 'badge ' + (e.state === 'pending' ? 'running' : e.state === 'used' ? 'succeeded' : 'cancelled') }, e.state),
    when(e.created_at), when(e.expires_at),
    admin && e.state === 'pending' ? h('button', { type: 'button', 'aria-label': 'Withdraw enrolment ' + e.name, onclick: async () => { try { await call('DELETE', ws('/v1/agents/enrolments/' + encodeURIComponent(e.id))); route(); } catch (err) { showError(err); } } }, 'Withdraw') : ''] }));
  const pipe = h('select', { 'aria-label': 'Pipeline' }, pipelines.map((p) => h('option', { value: p }, p)));
  const where = h('select', { 'aria-label': 'Runs on' }, [h('option', { value: '' }, 'Zorvek cloud workers')].concat(live.map((a) => h('option', { value: a.name }, 'Agent ' + a.name))));
  const move = h('button', { class: 'primary', type: 'button' }, 'Set where it runs');
  move.addEventListener('click', async () => {
    try {
      await call('PUT', ws('/v1/pipelines/' + encodeURIComponent(pipe.value) + '/runs-on'), JSON.stringify({ agent: where.value || null }));
      route();
    } catch (e) { showError(e); }
  });
  view.replaceChildren(...[h('h1', {}, 'Where it runs'),
    h('p', { class: 'mute' }, 'A pipeline runs on the platform\'s own workers or on an agent inside your network. An agent asks the platform for work and reads its secrets on its own machine. It sends back the run\'s status, log lines, row counts, evidence files and lineage, never the rows. Nothing connects in to your network.'),
    problem ? h('p', { class: 'mute' }, problem) : null,
    shown ? h('div', { class: 'note' }, shown.title + ': ', h('code', { id: 'new-agent-token' }, shown.what), h('p', {}, shown.hint)) : null,
    h('div', { class: 'pn' }, h('h3', {}, 'Agents of ' + WORKSPACE), h('div', { class: 'pb' },
      list.length ? table(['Name', 'Health', 'Version and host', 'Last heard', 'Running now', 'Jobs waiting', 'Runs done / failed', 'Pipelines on it', ''], rows) : h('p', { class: 'mute' }, 'No agents yet: every pipeline runs on the platform\'s workers.'),
      admin ? h('div', { class: 'row' }, aname, make) : h('p', { class: 'mute' }, 'Adding, rotating or revoking an agent needs the admin role.'))),
    admin ? h('div', { class: 'pn', style: 'margin-top:12px' }, h('h3', {}, 'Enrol a new agent'), h('div', { class: 'pb' },
      h('p', { class: 'mute' }, 'An enrolment is a one-time token that expires. The agent trades it for its own token, so no long-lived token is ever copied by hand.'),
      eRows.length ? table(['Name', 'State', 'Created', 'Expires', ''], eRows) : null,
      h('div', { class: 'row' }, ename, enrol))) : null,
    engineer && pipelines.length ? h('div', { class: 'pn', style: 'margin-top:12px' }, h('h3', {}, 'Choose where a pipeline runs'), h('div', { class: 'pb' },
      h('div', { class: 'row' }, pipe, where, move),
      h('p', { class: 'mute' }, 'A run that is already going finishes where it is. A pipeline on an agent waits while that agent is offline; the table shows how many jobs are waiting for it.'))) : null].filter(Boolean));
}

async function route() {
  clearTimeout(timer);
  if (!token && !(await open())) return login();
  const hash = location.hash || '#/';
  const parts = hash.slice(2).split('?')[0].split('/').map(decodeURIComponent);
  const section = parts[0] === 'run' || parts[0] === 'runs' ? '#/runs' : parts[0] === 'pipelines' || parts[0] === 'builder' ? '#/pipelines' : parts[0] === 'datasets' ? '#/datasets' : parts[0] === 'sources' || parts[0] === 'connect' ? '#/sources' : parts[0] === 'quality' ? '#/quality' : parts[0] === 'identity' ? '#/identity' : parts[0] === 'model' ? '#/model' : parts[0] === 'exports' ? '#/exports' : parts[0] === 'vector' ? '#/vector' : parts[0] === 'traits' ? '#/traits' : parts[0] === 'approvals' ? '#/approvals' : parts[0] === 'contracts' ? '#/contracts' : parts[0] === 'groups' ? '#/groups' : parts[0] === 'privacy' ? '#/privacy' : parts[0] === 'requests' ? '#/requests' : parts[0] === 'erasures' ? '#/erasures' : parts[0] === 'ingestion' ? '#/ingestion' : parts[0] === 'agents' ? '#/agents' : parts[0] === 'accounts' ? '#/accounts' : parts[0] === 'overview' ? '#/overview' : parts[0] === 'customers' || parts[0] === 'customer' ? '#/customers' : parts[0] === 'segments' || parts[0] === 'segment' ? '#/segments' : parts[0] === 'audiences' || parts[0] === 'audience' ? '#/audiences' : '#/';
  markNav(section);
  approvalsBadge();
  loading();
  try {
    if (parts[0] === 'run' && parts[1]) { crumbs(['Workspace', '#/'], ['Runs', '#/runs'], ['Run #' + parts[1]]); await runView(parts[1]); }
    else if (parts[0] === 'pipelines' && parts[1]) { crumbs(['Data', '#/pipelines'], ['Pipelines', '#/pipelines'], [parts[1]]); await pipelineView(parts[1]); }
    else if (parts[0] === 'pipelines') { crumbs(['Data', '#/pipelines'], ['Pipelines']); await pipelinesView(); }
    else if (parts[0] === 'datasets' && parts[1]) { crumbs(['Data', '#/datasets'], ['Datasets', '#/datasets'], ['Dataset ' + parts[1]]); await datasetView(parts[1]); }
    else if (parts[0] === 'datasets') { crumbs(['Data', '#/datasets'], ['Datasets']); await datasetsView(); }
    else if (parts[0] === 'customer' && parts[1]) { crumbs(['Workspace', '#/'], ['Customer Explorer', '#/customers'], [parts[1]]); await customer360(parts[1]); }
    else if (parts[0] === 'segment' && parts[1]) { crumbs(['Workspace', '#/'], ['Segments', '#/segments'], [parts[1]]); await segmentView(parts[1]); }
    else if (parts[0] === 'audience' && parts[1]) { crumbs(['Workspace', '#/'], ['Audiences', '#/audiences'], [parts[1]]); await audienceView(parts[1]); }
    else if (parts[0] === 'traits') { crumbs(['Customer 360', '#/'], ['Traits']); await traitsView(); }
    else if (parts[0] === 'vector') { crumbs(['Customer 360', '#/'], ['Vector Sync']); await vectorView(); }
    else if (parts[0] === 'audiences') { crumbs(['Workspace', '#/'], ['Audiences']); await audiencesView(); }
    else if (parts[0] === 'segments') { crumbs(['Workspace', '#/'], ['Segments']); await segmentsView(); }
    else if (parts[0] === 'customers') { crumbs(['Workspace', '#/'], ['Customer Explorer']); await customersView(); }
    else if (parts[0] === 'accounts') { crumbs(['Platform', '#/'], ['Clients']); await accountsView(); }
    else if (parts[0] === 'overview') { crumbs(['Workspace', '#/'], ['Overview']); await overviewView(); }
    else if (parts[0] === 'builder') { crumbs(['Data', '#/pipelines'], ['Pipelines', '#/pipelines'], ['Build']); await builderView(); }
    else if (parts[0] === 'connect') { crumbs(['Connect', '#/'], ['Connections', '#/sources'], ['Connect']); await connectView(); }
    else if (parts[0] === 'sources' && parts[1]) { crumbs(['Connect', '#/'], ['Connections', '#/sources'], [parts[1]]); await sourceView(parts[1]); }
    else if (parts[0] === 'ingestion') { crumbs(['Connect', '#/'], ['Event intake']); await ingestionView(parts[1]); }
    else if (parts[0] === 'model') { crumbs(['Customer 360', '#/'], ['Customer Attributes']); await modelView(); }
    else if (parts[0] === 'identity') { crumbs(['Customer 360', '#/'], ['Identity Resolution']); await identityView(); }
    else if (parts[0] === 'approvals') { crumbs(['Govern', '#/'], ['Approvals']); await approvalsView(); }
    else if (parts[0] === 'exports') { crumbs(['Govern', '#/'], ['Exports']); await exportsView(); }
    else if (parts[0] === 'groups') { crumbs(['Customer 360', '#/'], ['Groups']); await groupsView(parts[1] || null); }
    else if (parts[0] === 'contracts') { crumbs(['Connect', '#/'], ['Data contracts']); await contractsView(); }
    else if (parts[0] === 'privacy') { crumbs(['Govern', '#/'], ['Privacy and retention']); await privacyView(); }
    else if (parts[0] === 'requests') { crumbs(['Govern', '#/'], ['Data requests']); await requestsView(); }
    else if (parts[0] === 'erasures') { crumbs(['Govern', '#/'], ['Erasures']); await erasuresView(); }
    else if (parts[0] === 'agents') { crumbs(['Operate', '#/'], ['Where it runs']); await agentsView(); }
    else if (parts[0] === 'quality') { crumbs(['Operate', '#/'], ['Data quality']); await qualityView(parts[1]); }
    else if (parts[0] === 'sources') { crumbs(['Connect', '#/'], ['Connections']); await sourcesView(); }
    else if (parts[0] === 'runs') { crumbs(['Workspace', '#/'], ['Runs']); await runsView(new URLSearchParams((parts[1] || '').replace(/^\?/, '')).get('p')); }
    else { crumbs(['Workspace', '#/'], ['Command Center']); await commandCenter(); }
  } catch (error) {
    if (error.status === 401) { forget(); login('The API refused the token. Sign in again.'); }
    else showError(error);
  }
}

// True when the API lets an unauthenticated caller in (a loopback server
// without a token), so there is nothing to sign in with.
async function open() {
  try { const r = await fetch('/v1/me'); return r.ok; } catch (e) { return false; }
}

async function start() {
  const problem = await finishSignIn();
  if (problem) return login(problem);
  try {
    const me = await get('/v1/me');
    role = me.role;
    buildNav();
    await buildSwitcher(me.customers);
    document.getElementById('who').replaceChildren(
      document.createTextNode(me.subject + ' (' + me.role + ') '),
      token ? h('a', { href: '#', onclick: (e) => { e.preventDefault(); signOut(); } }, 'sign out') : '');
    route();
  } catch (error) {
    if (error.status === 401 || error.status === 403) {
      const had = token;
      forget();
      login(had ? error.message : null);
    } else showError(error);
  }
}

buildNav();
window.addEventListener('hashchange', route);
start();
