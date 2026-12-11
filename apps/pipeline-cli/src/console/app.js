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
  return h('table', {}, h('thead', {}, h('tr', {}, headers.map((x) => h('th', {}, x)))),
    h('tbody', {}, rows.map((r) => {
      const tr = h('tr', onclick ? { class: 'click' } : {}, r.cells.map((c) => h('td', {}, c)));
      if (onclick) tr.addEventListener('click', () => onclick(r));
      return tr;
    })));
}

function showError(error) {
  view.replaceChildren(h('div', { class: 'error' }, error.message));
}

// --- runs -----------------------------------------------------------------

async function runsView(filter) {
  const q = filter ? '?pipeline=' + encodeURIComponent(filter) + '&limit=100' : '?limit=100';
  const runs = await get('/v1/runs' + q);
  const box = h('input', { type: 'text', placeholder: 'Filter by pipeline', value: filter || '' });
  box.addEventListener('keydown', (e) => { if (e.key === 'Enter') location.hash = '#/runs' + (box.value ? '/?p=' + encodeURIComponent(box.value) : ''); });
  view.replaceChildren(h('h1', {}, 'Runs'), h('div', { class: 'row' }, box),
    runs.length ? table(['Run', 'Pipeline', 'State', 'Rows read', 'Rows written', 'Started', 'Reason'],
      runs.map((r) => ({ id: r.id, cells: ['#' + r.id, r.pipeline + ' v' + r.version, badge(r.state), n(r.rows_read), n(r.rows_written), when(r.started_at || r.created_at), r.reason] })),
      (r) => { location.hash = '#/run/' + r.id; }) : h('p', { class: 'mute' }, 'No runs yet.'));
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
    const page = await get('/v1/runs/' + id + '/logs?after=' + after + '&limit=1000');
    lines.push(...page.lines);
    if (page.lines.length < 1000) break;
    after = page.next;
  }
  return lines;
}

async function runView(id) {
  const run = await get('/v1/runs/' + id);
  const names = (run.artifacts || []).map((a) => a.name);
  let evidence = null;
  if (names.includes('evidence.json')) {
    try { evidence = await (await call('GET', '/v1/runs/' + id + '/artifacts/evidence.json', null, true)).json(); } catch (e) { evidence = null; }
  }
  const active = ['queued', 'retrying'].includes(run.state);
  const cancel = h('button', { onclick: async () => {
    if (!confirm('Cancel run #' + id + '?')) return;
    try { await post('/v1/runs/' + id + '/cancel'); route(); } catch (e) { showError(e); }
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
  const list = await get('/v1/pipelines');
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

async function pipelineView(name) {
  const p = await get('/v1/pipelines/' + encodeURIComponent(name));
  const doc = await get('/v1/pipelines/' + encodeURIComponent(name) + '/versions/' + p.version);
  const runs = await get('/v1/runs?pipeline=' + encodeURIComponent(name) + '&limit=10');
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
          const job = await post('/v1/pipelines/' + encodeURIComponent(name) + '/runs', JSON.stringify({ parameters }));
          location.hash = '#/run/' + job.id;
        } catch (err) { showError(err); }
      } }, 'Run now'),
      p.schedule ? (p.schedule.enabled
        ? act('Pause schedule', () => post('/v1/pipelines/' + encodeURIComponent(name) + '/pause'))
        : act('Resume schedule', () => post('/v1/pipelines/' + encodeURIComponent(name) + '/resume'))) : null));
  }
  if (can('operator')) {
    parts.push(h('h3', {}, 'Backfill'));
    parts.push(h('p', { class: 'mute' }, 'Reloads a range of the incremental cursor without moving the live position. The source must be incremental and a database sink needs keys.'));
    parts.push(h('div', { class: 'row' }, rangeFrom, rangeTo,
      h('button', { onclick: async (e) => {
        e.target.disabled = true;
        try {
          if (!rangeFrom.value.trim()) throw new Error('give the start of the range');
          const backfill = { from: rangeFrom.value.trim() };
          if (rangeTo.value.trim()) backfill.to = rangeTo.value.trim();
          const job = await post('/v1/pipelines/' + encodeURIComponent(name) + '/runs', JSON.stringify({ backfill }));
          location.hash = '#/run/' + job.id;
        } catch (err) { showError(err); e.target.disabled = false; }
      } }, 'Backfill')));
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
  parts.push(h('h2', {}, 'Versions'));
  parts.push(table(['Version', 'Registered', 'Hash'], (p.versions || []).map((v) => ({ cells: ['v' + v.version, when(v.registered_at), v.hash.slice(0, 16)] }))));
  parts.push(h('h2', {}, 'Document'));
  parts.push(h('pre', {}, doc.yaml));
  view.replaceChildren(...parts.filter(Boolean));
}

// --- datasets and lineage ---------------------------------------------------

async function datasetsView() {
  const list = await get('/v1/datasets');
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
  const d = await get('/v1/datasets/' + id);
  const graph = await get('/v1/datasets/' + id + '/lineage');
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

async function route() {
  clearTimeout(timer);
  if (!token && !(await open())) return login();
  const hash = location.hash || '#/runs';
  const parts = hash.slice(2).split('/').map(decodeURIComponent);
  for (const a of document.querySelectorAll('#nav a')) a.classList.toggle('on', hash.startsWith(a.getAttribute('href')) || (a.getAttribute('href') === '#/runs' && parts[0] === 'run'));
  try {
    if (parts[0] === 'run' && parts[1]) await runView(parts[1]);
    else if (parts[0] === 'pipelines' && parts[1]) await pipelineView(parts[1]);
    else if (parts[0] === 'pipelines') await pipelinesView();
    else if (parts[0] === 'datasets' && parts[1]) await datasetView(parts[1]);
    else if (parts[0] === 'datasets') await datasetsView();
    else await runsView(new URLSearchParams((parts[1] || '').replace(/^\?/, '')).get('p'));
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

window.addEventListener('hashchange', route);
start();
