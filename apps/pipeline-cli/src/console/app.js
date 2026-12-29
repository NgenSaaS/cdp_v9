'use strict';
// Zorvek 1.0 console. It talks to the same /v1 API as every other client and builds the page from
// text nodes only: nothing from the API is ever put into the page as HTML.
const view = document.getElementById('view');
let token = null;
try { token = sessionStorage.getItem('cdp-token'); } catch (e) { token = null; }
let role = null;
let me = null;
let timer = null;
let clientNames = {};

// --- small helpers ---------------------------------------------------------------------------

// Pages are built from lists where a part may be missing (null or false). The DOM would print
// such a part as the text "null", so these three leave it out instead.
for (const name of ['replaceChildren', 'append', 'prepend']) {
  const native = Element.prototype[name];
  Element.prototype[name] = function (...nodes) { return native.apply(this, nodes.flat(Infinity).filter((x) => x != null && x !== false)); };
}

function h(tag, attrs, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (k === 'class') el.className = v;
    else if (k.startsWith('on') && typeof v === 'function') el.addEventListener(k.slice(2), v);
    else if (k === 'value' && (tag === 'input' || tag === 'textarea' || tag === 'select')) el.value = v == null ? '' : v;
    else if (v !== false && v != null) el.setAttribute(k, v === true ? '' : v);
  }
  for (const c of children.flat(Infinity)) {
    if (c == null || c === false) continue;
    el.append(c.nodeType ? c : document.createTextNode(String(c)));
  }
  return el;
}
const svgNs = 'http://www.w3.org/2000/svg';
const svgEl = (name, attrs, text) => {
  const e = document.createElementNS(svgNs, name);
  for (const [k, v] of Object.entries(attrs || {})) e.setAttribute(k, v);
  if (text != null) e.textContent = text;
  return e;
};
const icon = (d) => { const s = svgEl('svg', { width: 16, height: 16, viewBox: '0 0 16 16', 'aria-hidden': 'true' }); s.append(svgEl('path', { d, fill: 'none', stroke: 'currentColor', 'stroke-width': '1.5', 'stroke-linecap': 'round', 'stroke-linejoin': 'round' })); return s; };
const n = (v) => (v == null ? '' : Number(v).toLocaleString());
const compact = (v) => { v = Number(v || 0); return v >= 1e9 ? (v / 1e9).toFixed(1) + 'B' : v >= 1e6 ? (v / 1e6).toFixed(1) + 'M' : v >= 1e4 ? (v / 1e3).toFixed(1) + 'k' : n(v); };
const when = (t) => { if (!t) return ''; const d = new Date(t); return isNaN(d) ? t : d.toLocaleString(undefined, { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' }); };
const ago = (t) => {
  if (!t) return 'never';
  const s = Math.round((Date.now() - Date.parse(t)) / 1000);
  if (s < 0) return 'in ' + duration(-s);
  return s < 5 ? 'just now' : duration(s) + ' ago';
};
const duration = (s) => (s == null ? '' : s < 60 ? Math.round(s) + ' s' : s < 3600 ? Math.floor(s / 60) + 'm ' + String(Math.round(s % 60)).padStart(2, '0') + 's' : s < 86400 ? Math.floor(s / 3600) + ' h ' + Math.round((s % 3600) / 60) + ' min' : Math.round(s / 86400) + ' days');
const took = (r) => (r.started_at && r.finished_at ? duration((Date.parse(r.finished_at) - Date.parse(r.started_at)) / 1000) : r.started_at ? 'running' : '');
const pill = (kind, text) => h('span', { class: 'p ' + kind }, text);
const STATE = {
  succeeded: ['ok', 'Done'], failed: ['bad', 'Failed'], dead: ['bad', 'Failed'], running: ['info', 'Running'],
  queued: ['mut', 'Waiting'], retrying: ['warn', 'Retrying'], cancelled: ['mut', 'Cancelled'],
};
const runPill = (state) => pill(...(STATE[state] || ['mut', state]));
const ranOn = (v) => (!v ? '' : v.startsWith('agent:') ? 'Agent ' + v.slice(6) : v.startsWith('own:') ? 'Own machine · ' + v.slice(4) : 'Zorvek cloud · ' + v);
const quote = (v) => "'" + String(v).replace(/'/g, "''") + "'";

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
    if (diagnostics.some((d) => d.code === 'PLAT-API-404') && path.startsWith('/v1/') && response.status === 404 && !/\/v1\/(pipelines|runs|sources|accounts|datasets)\/[^?]/.test(path)) {
      diagnostics = [{ message: 'This platform version does not have this feature (' + method + ' ' + path.split('?')[0] + '). Upgrade the platform to the version this console was built with.' }];
    }
    if (response.status === 403) diagnostics = diagnostics.concat([{ message: 'Your role (' + role + ') may not do this.' }]);
    throw new ApiError(response.status, diagnostics);
  }
  return raw ? response : response.json();
}
const get = (p) => call('GET', p);
const post = (p, body) => call('POST', p, body == null ? '' : typeof body === 'string' ? body : JSON.stringify(body));
const put = (p, body) => call('PUT', p, typeof body === 'string' ? body : JSON.stringify(body));
const del = (p) => call('DELETE', p);
const settle = (p) => p.then((v) => v, () => null);

// The client the console works in: chosen in the header, kept for this tab.
let WORKSPACE = 'default';
try { const saved = sessionStorage.getItem('cdp-ws'); if (saved && /^[a-z0-9][a-z0-9_-]{0,63}$/.test(saved)) WORKSPACE = saved; } catch (e) { /* default */ }
const ws = (path) => path + (path.includes('?') ? '&' : '?') + 'workspace=' + encodeURIComponent(WORKSPACE);
const pipeKey = (name) => (WORKSPACE === 'default' ? name : WORKSPACE + '/' + name);

const ROLES = ['viewer', 'operator', 'engineer', 'admin'];
const can = (least) => ROLES.indexOf(role) >= ROLES.indexOf(least);
const platformAdmin = () => role === 'admin' && me && me.customers == null;
let VIEW = 'client';
try { if (sessionStorage.getItem('cdp-view') === 'admin') VIEW = 'admin'; } catch (e) { /* client */ }

// --- page parts -------------------------------------------------------------------------------

const page = (title, sub, ...actions) => h('div', { class: 'head' }, h('div', {}, h('h1', { class: 'h1' }, title), sub ? h('p', { class: 'sub' }, sub) : null),
  actions.filter(Boolean).length ? h('div', { class: 'acts' }, actions) : null);
const card = (title, ...children) => h('div', { class: 'c' }, title ? h('h3', {}, title) : null, children);
const kpi = (label, value, note, kind) => h('div', { class: 'c' }, h('div', { class: 'kl' }, label), h('div', { class: 'kp' }, value),
  note == null || note === '' ? null : typeof note === 'string' ? pill(kind || 'mut', note) : note);
const msg = (kind, text) => h('div', { class: 'msg ' + kind, role: kind === 'err' ? 'alert' : 'status' }, text);
const empty = (text, ...more) => h('div', { class: 'empty' }, text, more);
const note = (text) => h('p', { class: 'note' }, text);
let fieldSeq = 0;
function field(label, input, hint) {
  const id = input.id || ('f' + (++fieldSeq));
  input.id = id;
  // The visible label names the field; an aria-label would hide it from assistive technology.
  input.removeAttribute('aria-label');
  if (!input.classList.contains('in') && /^(INPUT|SELECT|TEXTAREA)$/.test(input.tagName) && input.type !== 'checkbox' && input.type !== 'file') input.classList.add('in');
  return h('div', {}, h('label', { class: 'fl', for: id }, label), input, hint ? h('div', { class: 'hint' }, hint) : null);
}
const input = (attrs) => h('input', Object.assign({ type: 'text', class: 'in', autocomplete: 'off' }, attrs));
const select = (options, value, attrs) => h('select', Object.assign({ class: 'in' }, attrs), options.map((o) => {
  const [v, l] = Array.isArray(o) ? o : [o, o];
  return h('option', { value: v, selected: v === value ? true : null }, l);
}));
// A column whose every filled cell is a plain number (1,204 · 97.8% · 24.1M) is right-aligned,
// header included, so figures line up for comparison.
const NUMERIC = /^[-+]?\d[\d,. \u00a0\u202f]*(%|[kMB])?$/;
function numericColumns(rows) {
  const width = Math.max(0, ...rows.map((r) => (Array.isArray(r) ? r : r.cells).length));
  return Array.from({ length: width }, (_, i) => {
    const vals = rows.map((r) => (Array.isArray(r) ? r : r.cells)[i]).filter((c) => c != null && c !== '' && c !== false);
    return vals.length > 0 && vals.every((c) => (typeof c === 'number' || typeof c === 'string') && NUMERIC.test(String(c).trim()));
  });
}
function table(headers, rows, onclick) {
  if (!rows.length) return null;
  const num = numericColumns(rows);
  const t = h('table', { class: 't' }, headers.some(Boolean) ? h('thead', {}, h('tr', {}, headers.map((x, i) => h('th', { scope: 'col', class: num[i] ? 'num' : null }, x)))) : null,
    h('tbody', {}, rows.map((r) => {
      const cells = Array.isArray(r) ? r : r.cells;
      const tr = h('tr', onclick ? { class: 'click' + (r.selected ? ' sel' : '') } : {}, cells.map((c, i) => h('td', { class: num[i] ? 'num' : null }, c)));
      if (onclick) {
        tr.tabIndex = 0;
        tr.addEventListener('click', (e) => { if (!e.target.closest('button,a,input,select')) onclick(r); });
        tr.addEventListener('keydown', (e) => { if (e.key === 'Enter' && e.target === tr) onclick(r); });
      }
      return tr;
    })));
  return h('div', { class: 'tw' }, t);
}
// A button that runs `fn`, stays disabled while it runs, and shows an error in `out` (or the page).
function button(label, fn, opts) {
  const o = opts || {};
  const b = h('button', { type: 'button', class: 'b' + (o.primary ? ' pr' : '') + (o.small ? ' sm' : '') + (o.danger ? ' dn' : ''), 'aria-label': o.aria || null, id: o.id || null }, label);
  b.addEventListener('click', async () => {
    b.disabled = true;
    if (o.out) o.out.replaceChildren();
    try { await fn(b); } catch (e) {
      if (o.out) o.out.replaceChildren(msg('err', e.message)); else showError(e);
    }
    b.disabled = false;
  });
  return b;
}
// A value shown once (a new key or token), with a copy button.
function shownOnce(title, value, hint) {
  const copy = h('button', { type: 'button', class: 'b sm' }, 'Copy');
  copy.addEventListener('click', async () => { try { await navigator.clipboard.writeText(value); copy.textContent = 'Copied'; } catch (e) { copy.textContent = 'Select and copy it'; } });
  return h('div', { class: 'msg info' }, h('b', {}, title), h('div', { class: 'secret', style: 'margin-top:6px' }, h('code', { id: 'shown-once' }, value), copy), hint ? h('p', { class: 'note', style: 'margin:8px 0 0' }, hint) : null);
}
function download(name, text, type) {
  const a = h('a', { href: URL.createObjectURL(new Blob([text], { type: type || 'text/plain' })), download: name });
  document.body.append(a); a.click(); a.remove();
}
// One section of a page whose data may be refused for this role: shows the reason in place.
async function section(title, build) {
  try { return await build(); } catch (e) {
    return card(title, e.status === 403 ? note('Your role (' + role + ') cannot see this.') : msg('err', e.message));
  }
}
function showError(error) {
  view.replaceChildren(msg('err', error.message), h('div', {}, button('Try again', route)));
}
function loading() {
  view.replaceChildren(h('div', { class: 'sk', style: 'width:30%;height:28px' }), h('div', { class: 'g4' }, [1, 2, 3, 4].map(() => h('div', { class: 'sk', style: 'height:96px' }))), h('div', { class: 'sk', style: 'height:180px' }));
}

// --- sign-in -----------------------------------------------------------------------------------

function forget() { token = null; try { sessionStorage.removeItem('cdp-token'); } catch (e) { /* ignore */ } }
function signOut() { forget(); me = null; role = null; route(); }
const b64url = (bytes) => btoa(String.fromCharCode(...bytes)).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
const randomText = (bytes) => b64url(crypto.getRandomValues(new Uint8Array(bytes)));
async function oidcInfo(client) {
  try { const r = await fetch('/console/oidc' + (client ? '?client=' + encodeURIComponent(client) : '')); if (!r.ok) return null; const info = await r.json(); return info.enabled ? info : null; } catch (e) { return null; }
}
async function beginSignIn(info, client) {
  const verifier = randomText(48);
  const state = randomText(24);
  try { sessionStorage.setItem('cdp-oidc', JSON.stringify({ verifier, state, client: client || null })); } catch (e) { throw new Error('this browser will not keep the sign-in state'); }
  const challenge = b64url(new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(verifier))));
  const query = new URLSearchParams({ response_type: 'code', client_id: info.client_id, redirect_uri: location.origin + '/console', scope: info.scope, state, code_challenge: challenge, code_challenge_method: 'S256' });
  const base = info.authorization_endpoint;
  location.assign(base + (base.includes('?') ? '&' : '?') + query.toString());
}
async function finishSignIn() {
  const query = new URLSearchParams(location.search);
  if (!query.has('code') && !query.has('error')) return null;
  history.replaceState(null, '', location.pathname + location.hash);
  let saved = null;
  try { saved = JSON.parse(sessionStorage.getItem('cdp-oidc')); sessionStorage.removeItem('cdp-oidc'); } catch (e) { saved = null; }
  if (query.has('error')) return 'The identity provider refused the sign-in: ' + query.get('error') + (query.get('error_description') ? ' (' + query.get('error_description') + ')' : '');
  if (!saved || saved.state !== query.get('state')) return 'The sign-in did not match this browser tab. Start again.';
  try {
    const response = await fetch('/console/oidc/token', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ code: query.get('code'), code_verifier: saved.verifier, redirect_uri: location.origin + '/console', client: saved.client || undefined }) });
    const body = await response.json();
    if (!response.ok) return (body.diagnostics || [{ message: 'sign-in failed' }]).map((d) => d.message).join('\n');
    token = body.access_token;
    try { sessionStorage.setItem('cdp-token', token); } catch (e) { /* ignore */ }
    return null;
  } catch (e) { return 'Sign-in failed: ' + e.message; }
}
// A client that signs in with its own company accounts (E37-4): the person names the client, and
// the page goes to that client's provider.
function companySignIn() {
  let remembered = '';
  try { remembered = localStorage.getItem('cdp-client') || ''; } catch (e) { /* ignore */ }
  const client = input({ placeholder: 'acme', value: remembered, 'aria-label': 'Your organisation id', style: 'max-width:12em' });
  const out = h('div', {});
  const go = async () => {
    const id = client.value.trim();
    if (!id) return;
    const info = await oidcInfo(id);
    if (!info) { out.replaceChildren(msg('err', id + ' does not sign in with its own accounts here. Ask your administrator, or use a key.')); return; }
    try { localStorage.setItem('cdp-client', id); } catch (e) { /* ignore */ }
    beginSignIn(info, id).catch((e) => login(e.message));
  };
  client.addEventListener('keydown', (e) => { if (e.key === 'Enter') go(); });
  return card(null, note('Signing in with your company account? Enter your organisation id.'),
    h('div', { class: 'acts' }, client, h('button', { type: 'button', class: 'b', onclick: go }, 'Continue')), out);
}
async function login(message) {
  document.getElementById('nav').replaceChildren();
  const info = await oidcInfo();
  const box = input({ type: 'password', placeholder: 'API key or access token', 'aria-label': 'API key or access token' });
  const go = () => { token = box.value.trim(); try { sessionStorage.setItem('cdp-token', token); } catch (e) { /* ignore */ } start(); };
  box.addEventListener('keydown', (e) => { if (e.key === 'Enter') go(); });
  view.replaceChildren(h('div', { class: 'login' },
    h('img', { class: 'logo', src: '/console/brand/logo-full.png', alt: 'Zorvek Labs: powerful next-gen platforms', width: 176, height: 176 }),
    h('h1', { class: 'h1' }, 'Sign in'),
    message ? msg('err', message) : null,
    info ? h('button', { type: 'button', class: 'b pr', onclick: () => beginSignIn(info).catch((e) => login(e.message)) }, 'Sign in with your organisation account') : null,
    companySignIn(),
    card(null, note(info ? 'Or paste an API key. It is kept for this tab only.' : 'Paste an API key. It is kept for this tab only.'), box,
      h('div', { style: 'margin-top:10px' }, h('button', { type: 'button', class: 'b' + (info ? '' : ' pr'), onclick: go }, 'Sign in with a key')))));
  box.focus();
}

// --- theme engine (E36-32) --------------------------------------------------------------------
// The look is a theme (colour tokens from /console/themes.json, in the Design Tokens Community
// Group format) plus a font, an accent, a menu style, a density and corners. The server merges a
// client's choice with the platform's defaults and locks (GET /v1/appearance); the page turns the
// result into CSS custom properties and data-* attributes on <html>. The last look is kept in this
// browser so the next visit paints in it at once.
const TOKEN_VARS = {
  bg: '--bg', surface: '--surface', surface2: '--surface2', border: '--line', borderStrong: '--line2', text: '--ink', text2: '--ink2', muted: '--mute',
  navBg: '--side', navText: '--navText', navMuted: '--navMuted', navHover: '--navHover', accent: '--brand', accentHover: '--brand2', onAccent: '--onBrand', focus: '--focus',
  okBg: '--okBg', okText: '--okText', warnBg: '--warnBg', warnText: '--warnText', badBg: '--badBg', badText: '--badText', infoBg: '--infoBg', infoText: '--infoText',
  planBg: '--planBg', planText: '--planText', codeBg: '--codeBg', logBg: '--logBg', logText: '--logText',
};
const FONT_STACK = { mono: '"Zorvek JetBrains Mono",ui-monospace,SFMono-Regular,Menlo,Consolas,monospace' };
let THEMES = null;
let FONTS = {};
let lookFor = null;
function resolveThemes(doc) {
  const at = (path) => path.split('.').reduce((v, k) => (v == null ? v : v[k]), doc);
  const hex = (v, depth) => {
    if (typeof v === 'string' && v[0] === '{' && depth < 8) { const t = at(v.slice(1, -1)); return t ? hex(t.$value, depth + 1) : null; }
    return v && v.hex ? v.hex.toLowerCase() : null;
  };
  const out = {};
  for (const [id, g] of Object.entries(doc.zorvek.themes)) {
    const ext = g.$extensions['com.zorvek.theme'];
    const colors = {};
    for (const [k, t] of Object.entries(g)) if (k[0] !== '$') colors[k] = hex(t.$value, 0);
    out[id] = { id, ...ext, colors };
  }
  FONTS = doc.zorvek.fonts.$extensions['com.zorvek.fonts'];
  return out;
}
const lum = (hx) => { const c = [1, 3, 5].map((i) => parseInt(hx.slice(i, i + 2), 16) / 255).map((v) => (v <= 0.04045 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4))); return 0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2]; };
const ratio = (a, b) => { const x = lum(a); const y = lum(b); return (Math.max(x, y) + 0.05) / (Math.min(x, y) + 0.05); };
const onColor = (a) => (ratio(a, '#ffffff') >= ratio(a, '#0b0b0b') ? '#ffffff' : '#0b0b0b');
const mix = (a, b, t) => '#' + [1, 3, 5].map((i) => Math.round(parseInt(a.slice(i, i + 2), 16) * (1 - t) + parseInt(b.slice(i, i + 2), 16) * t).toString(16).padStart(2, '0')).join('');
// The CSS for a look: custom properties and data-* attributes.
function lookStyle(look) {
  const t = THEMES[look.theme] || THEMES.graphite;
  const vars = {};
  for (const [k, v] of Object.entries(t.colors)) if (TOKEN_VARS[k] && v) vars[TOKEN_VARS[k]] = v;
  const accent = look.accent && /^#[0-9a-f]{6}$/.test(look.accent) ? look.accent : t.colors.accent;
  if (accent !== t.colors.accent) {
    vars['--brand'] = accent; vars['--focus'] = accent; vars['--onBrand'] = onColor(accent);
    vars['--brand2'] = mix(accent, t.mode === 'dark' ? '#ffffff' : '#000000', 0.14);
  }
  const f = FONTS[look.font];
  if (f && f.family) vars['--font'] = look.font === 'jetbrains-mono' ? FONT_STACK.mono : '"Zorvek ' + f.name + '",system-ui,-apple-system,"Segoe UI",Roboto,sans-serif';
  // The logo follows the menu's ground: the light version on a light menu.
  const menu = look.menu || t.menu;
  const ground = menu === 'side-light' ? t.colors.surface : t.colors.navBg;
  return { vars, data: { navtone: lum(ground) > 0.4 ? 'light' : 'dark', mode: t.mode, menu, density: look.density || 'regular', corners: look.corners || 'crisp', font: f && f.family ? look.font : 'system' } };
}
function paint(style, target) {
  const el = target || document.documentElement;
  for (const k of Object.values(TOKEN_VARS)) el.style.removeProperty(k);
  el.style.removeProperty('--font');
  for (const [k, v] of Object.entries(style.vars)) el.style.setProperty(k, v);
  for (const [k, v] of Object.entries(style.data)) el.setAttribute('data-' + k, v);
}
function applyLook(look) {
  if (!THEMES) return;
  const style = lookStyle(look);
  paint(style);
  try { localStorage.setItem('zorvek-look', JSON.stringify(style)); } catch (e) { /* this visit only */ }
}
try { const kept = JSON.parse(localStorage.getItem('zorvek-look') || 'null'); if (kept && kept.vars) paint(kept); } catch (e) { /* the built-in look */ }
async function loadThemes() {
  if (THEMES) return;
  try { THEMES = resolveThemes(await (await fetch('/console/themes.json')).json()); } catch (e) { THEMES = null; }
}
// The look for the page being shown: the platform's in the admin view, else the client's.
async function lookUp() {
  const wsId = VIEW === 'admin' && platformAdmin() ? 'default' : WORKSPACE;
  if (lookFor === wsId) return;
  lookFor = wsId;
  try { const got = await get('/v1/appearance?workspace=' + encodeURIComponent(wsId)); applyLook(got.effective); } catch (e) { /* keep the last look */ }
}

// --- shell: menu, header ----------------------------------------------------------------------

const ICONS = {
  jobs: 'M2 3h4v3H2zM6 4.5h4M10 3h4v3h-4zM12 6v3M10 10h4v3h-4z',
  overview: 'M2 8l6-5 6 5v6H2z', connections: 'M3 8h4M9 8h4M7 5v6M9 5v6', pipelines: 'M2 4h4v3H2zM10 9h4v3h-4zM6 5.5h3v4h1',
  builder: 'M3 13l8-8 2 2-8 8H3zM10 4l2 2', migration: 'M2 3h5v4H2zM9 9h5v4H9zM7 5h2v6', runs: 'M4 3l9 5-9 5z',
  runtime: 'M2 4h12v6H2zM5 13h6', quality: 'M3 8l3 3 7-7', governance: 'M8 2l5 2v4c0 3-2 5-5 6-3-1-5-3-5-6V4z',
  access: 'M5 8a3 3 0 106 0 3 3 0 00-6 0zM2 14c1-3 3-4 6-4s5 1 6 4', clients: 'M2 14V6l6-3 6 3v8zM6 14v-4h4v4',
  fleet: 'M2 4h12v6H2zM5 13h6', platform: 'M8 5a3 3 0 100 6 3 3 0 000-6zM8 1v2M8 13v2M1 8h2M13 8h2',
  appearance: 'M2 2h5v5H2zM9 2h5v5H9zM2 9h5v5H2zM9 9h5v5H9z', look: 'M2 2h5v5H2zM9 2h5v5H9zM2 9h5v5H2zM9 9h5v5H9z',
};
// [route, label, least role]
const CLIENT_NAV = [
  ['WORKSPACE', [['overview', 'Overview', 'viewer']]],
  ['CONNECT', [['connections', 'Connections and secrets', 'viewer']]],
  ['BUILD', [['pipelines', 'Pipelines', 'viewer'], ['jobs', 'Jobs', 'viewer'], ['builder', 'Pipeline builder', 'engineer'], ['migration', 'Move many tables', 'engineer']]],
  ['OPERATE', [['runs', 'Runs', 'viewer'], ['runtime', 'Where it runs', 'viewer'], ['quality', 'Data quality', 'viewer']]],
  ['GOVERN', [['governance', 'Approvals and requests', 'viewer'], ['access', 'Team and API keys', 'viewer'], ['usage', 'Usage', 'viewer'], ['appearance', 'Appearance', 'viewer']]],
];
const ADMIN_NAV = [['PLATFORM', [['clients', 'Clients', 'admin'], ['fleet', 'Workers and agents', 'admin'], ['platform', 'Platform settings', 'admin'], ['look', 'Appearance', 'admin']]]];
const LABELS = Object.fromEntries(CLIENT_NAV.concat(ADMIN_NAV).flatMap(([, items]) => items.map(([r, l]) => [r, l])));
const ADMIN_ROUTES = new Set(['clients', 'fleet', 'platform', 'look']);
function buildNav(current) {
  const groups = VIEW === 'admin' && platformAdmin() ? ADMIN_NAV : CLIENT_NAV;
  document.getElementById('nav').replaceChildren(...groups.flatMap(([group, items]) => {
    const shown = items.filter((i) => can(i[2]));
    return shown.length ? [h('div', { class: 'ng' }, group), ...shown.map(([r, label]) =>
      h('a', { class: 'nv' + (r === current ? ' on' : ''), href: '#/' + r, title: label, 'aria-current': r === current ? 'page' : null }, icon(ICONS[r]), h('span', {}, label)))] : [];
  }));
}
function header(current, crumb) {
  const admin = VIEW === 'admin' && platformAdmin();
  document.getElementById('ctx').textContent = admin ? 'Platform' : (clientNames[WORKSPACE] || WORKSPACE);
  document.getElementById('crumbs').replaceChildren(...crumb.flatMap(([label, href], i) => {
    const last = i === crumb.length - 1;
    const node = last || !href ? h('b', { 'aria-current': last ? 'page' : null }, label) : h('a', { href }, label);
    return i ? [h('span', { 'aria-hidden': 'true' }, '·'), node] : [node];
  }));
  document.getElementById('custbox').hidden = admin || Object.keys(clientNames).length < 2;
  const va = document.getElementById('viewas');
  va.hidden = !platformAdmin();
  document.getElementById('as-client').setAttribute('aria-pressed', String(!admin));
  document.getElementById('as-admin').setAttribute('aria-pressed', String(admin));
  buildNav(current);
  lookUp();
}
function setView(v) {
  VIEW = v;
  try { sessionStorage.setItem('cdp-view', v); } catch (e) { /* this page only */ }
  location.hash = v === 'admin' ? '#/clients' : '#/overview';
}
document.getElementById('as-client').addEventListener('click', () => setView('client'));
document.getElementById('as-admin').addEventListener('click', () => setView('admin'));
function setWorkspace(w, to) {
  WORKSPACE = w;
  try { sessionStorage.setItem('cdp-ws', w); } catch (e) { /* this page only */ }
  document.getElementById('cust').value = w;
  if (VIEW === 'admin') { VIEW = 'client'; try { sessionStorage.setItem('cdp-view', 'client'); } catch (e) { /* ignore */ } }
  if (to && location.hash !== to) location.hash = to; else route();
}
async function buildSwitcher() {
  const pick = document.getElementById('cust');
  let list = [];
  if (Array.isArray(me.customers)) list = me.customers.map((id) => ({ id, name: id }));
  else { try { list = (await get('/v1/accounts')).filter((a) => a.status === 'active'); } catch (e) { list = [{ id: WORKSPACE, name: WORKSPACE }]; } }
  clientNames = Object.fromEntries(list.map((a) => [a.id, a.name || a.id]));
  const ids = list.map((a) => a.id);
  if (ids.length && !ids.includes(WORKSPACE)) { WORKSPACE = ids.includes('default') ? 'default' : ids[0]; try { sessionStorage.setItem('cdp-ws', WORKSPACE); } catch (e) { /* ignore */ } }
  pick.replaceChildren(...list.map((a) => h('option', { value: a.id }, a.name && a.name !== a.id ? a.name + ' (' + a.id + ')' : a.id)));
  pick.value = WORKSPACE;
  pick.onchange = () => setWorkspace(pick.value);
}
document.getElementById('burger').addEventListener('click', () => document.getElementById('app').classList.toggle('navopen'));
document.getElementById('nav').addEventListener('click', () => document.getElementById('app').classList.remove('navopen'));

// ================================================================================================
// CLIENT WORKSPACE
// ================================================================================================

// --- Overview ------------------------------------------------------------------------------------

async function overviewScreen() {
  const [pipes, runs, feed, sources, approvals] = await Promise.all([
    settle(get(ws('/v1/pipelines'))), settle(get(ws('/v1/runs?limit=500'))), settle(get(ws('/v1/activity?limit=200'))),
    settle(get(ws('/v1/sources'))), can('admin') ? settle(get(ws('/v1/approvals'))) : Promise.resolve(null)]);
  const day = Date.now() - 864e5;
  const recent = (runs || []).filter((r) => Date.parse(r.finished_at || r.created_at) > day);
  const ended = recent.filter((r) => r.state === 'succeeded' || r.state === 'failed');
  const ok = ended.filter((r) => r.state === 'succeeded').length;
  const moved = recent.reduce((a, r) => a + (r.rows_written || 0), 0);
  const soon = (pipes || []).filter((p) => p.schedule && p.schedule.enabled && Date.parse(p.schedule.next_fire_at) - Date.now() < 3600e3).length;
  const issues = ((feed && feed.items) || []).filter((i) => i.level === 'error' || i.level === 'warning');
  const decisions = approvals ? approvals.total : 0;
  const where = (i) => (i.source || i.pipeline || i.agent || i.resource || i.kind || '').replace(/^pipeline:/, '');
  view.replaceChildren(
    page('Overview', (clientNames[WORKSPACE] || WORKSPACE) + ' · what ran, what failed, what needs a decision.'),
    h('div', { class: 'g4' },
      kpi('Pipelines', pipes ? n(pipes.length) : '–', soon ? soon + ' scheduled in the next hour' : 'none due in the next hour'),
      kpi('Runs, last 24 h', n(ended.length), ended.length ? Math.round((ok / ended.length) * 1000) / 10 + '% succeeded' : 'none finished', ended.length && ok < ended.length ? 'warn' : 'ok'),
      kpi('Rows moved, last 24 h', compact(moved), sources ? 'across ' + sources.length + ' connection' + (sources.length === 1 ? '' : 's') : ''),
      kpi('Open data issues', n(issues.length), decisions ? decisions + ' need a decision' : issues.length ? 'see Needs attention' : 'nothing open', decisions || issues.length ? 'warn' : 'ok')),
    h('div', { class: 'g2' },
      card('Needs attention', issues.length ? table(['Item', 'Where', 'Status'], issues.slice(0, 8).map((i) => [i.text, where(i), pill(i.level === 'error' ? 'bad' : 'warn', i.level === 'error' ? 'Error' : 'Warning')]))
        : empty('Nothing needs attention.')),
      card('Recent runs', (runs || []).length ? table(['Pipeline', 'Rows', 'Took', 'Result'], runs.slice(0, 6).map((r) => ({ id: r.id, cells: [r.pipeline, n(r.rows_written), took(r), runPill(r.state)] })), (r) => { location.hash = '#/runs/' + r.id; })
        : empty('No runs yet.', ' ', can('engineer') ? h('a', { href: '#/builder' }, 'Build a pipeline') : null))));
  if ((runs || []).some((r) => ['queued', 'running', 'retrying'].includes(r.state))) timer = setTimeout(route, 8000);
}

// --- Connections and secrets ------------------------------------------------------------------------

const secretRef = (config) => {
  const refs = JSON.stringify(config || {}).match(/secret:\/\/[^"]+/g) || [];
  return refs.length ? refs.join(', ') : '—';
};

async function connectionsScreen(selected) {
  const [list, health, pipes] = await Promise.all([get(ws('/v1/sources')), settle(get(ws('/v1/sources/health'))), settle(get(ws('/v1/pipelines')))]);
  const byName = Object.fromEntries(((health && health.sources) || []).map((x) => [x.name, x]));
  const usedAs = (name) => {
    const from = (pipes || []).some((p) => p.from && p.from.ref === name);
    const to = (pipes || []).some((p) => p.to && p.to.ref === name);
    return from && to ? 'Source and target' : from ? 'Source' : to ? 'Target' : 'Not used yet';
  };
  const detail = h('div', { id: 'connection-detail' });
  const rows = list.map((s) => {
    const test = s.last_test;
    return { name: s.name, selected: s.name === selected, cells: [h('b', {}, s.name), s.connector, usedAs(s.name), h('span', { class: 'm' }, secretRef(s.config)),
      test ? pill(test.ok ? 'ok' : 'bad', (test.ok ? 'Passed ' : 'Failed ') + ago(test.at)) : 'never', pill(...connectionState(s, byName[s.name], pipes || []))] };
  });
  view.replaceChildren(
    page('Connections', 'Where data comes from and goes to. A connection holds a reference to a secret, never the password.',
      can('engineer') ? h('a', { class: 'b pr', href: '#/connections/new', style: 'text-decoration:none;display:inline-flex;align-items:center' }, 'Add connection') : null),
    card(null, list.length ? table(['Name', 'Type', 'Used as', 'Secret reference', 'Last test', 'Status'], rows, (r) => { location.hash = '#/connections/' + encodeURIComponent(r.name); })
      : empty('No connections yet. ', can('engineer') ? h('a', { href: '#/connections/new' }, 'Add the first one.') : null)),
    detail,
    h('div', { class: 'g2' }, await section('Secrets', secretsCard), await section('Event intake', eventIntakeCard)));
  if (selected && list.some((s) => s.name === selected)) detail.replaceChildren(await connectionCard(list.find((s) => s.name === selected), byName[selected], pipes || []));
  else if (selected) detail.replaceChildren(msg('err', 'There is no connection called ' + selected + '.'));
}

// How a connection is doing, from what touched it last: a pause, its pipelines' latest runs, its
// connection test, or rows pushed into it.
function lastRunOf(name, pipes) {
  return pipes.filter((p) => p.last_run && ((p.from && p.from.ref === name) || (p.to && p.to.ref === name)))
    .map((p) => Object.assign({ pipeline: p.name }, p.last_run)).sort((a, b) => b.at.localeCompare(a.at))[0] || null;
}
function connectionState(src, health, pipes) {
  if (src.paused) return ['warn', 'Paused'];
  const last = lastRunOf(src.name, pipes);
  const test = src.last_test;
  if (test && !test.ok && (!last || test.at > last.at)) return ['bad', 'Test failed'];
  if (last && last.state === 'failed') return ['bad', 'Last run failed'];
  if (last && last.state === 'succeeded') return ['ok', 'Healthy'];
  if (health && health.state === 'healthy') return ['ok', 'Healthy'];
  if (health && health.state === 'failing') return ['bad', 'Failing'];
  if (test && test.ok) return ['ok', 'Tested'];
  return ['mut', 'Not used yet'];
}

async function connectionCard(src, health, pipes) {
  const out = h('div', {});
  const tables = h('div', {});
  const base = ws('/v1/sources/' + encodeURIComponent(src.name));
  const path = (suffix) => ws('/v1/sources/' + encodeURIComponent(src.name) + suffix);
  const engineer = can('engineer');
  const depends = pipes.filter((p) => (p.from && p.from.ref === src.name) || (p.to && p.to.ref === src.name));
  const checks = (test) => card('Connection test · ' + (test.ok ? 'passed' : 'failed') + ' · ' + when(test.at), table(['Check', 'Result', 'Detail'], test.checks.map((c) => [c.name, pill(c.ok ? 'ok' : 'bad', c.ok ? 'pass' : 'fail'), c.ok ? (c.note || '') : (c.code + ': ' + c.message + (c.remediation ? ' — ' + c.remediation : ''))])));
  const testBtn = button('Test connection', async () => { out.replaceChildren(checks(await post(path('/test')))); }, { out });
  const discover = button('Discover tables', async (b) => {
    const found = await get(path('/schema'));
    const t = found.tables || [];
    b.textContent = 'Discover tables (' + n(t.length) + (found.truncated ? '+' : '') + ' found)';
    tables.replaceChildren(card('Tables in ' + src.name, t.length ? table(['Table', 'Type', 'Columns', 'Primary key'], t.slice(0, 300).map((x) => [h('span', { class: 'm' }, (x.schema ? x.schema + '.' : '') + x.table), x.type, n(x.columns.length), (x.primary_key || []).join(', ') || '—'])) : empty('The account sees no tables.'),
      t.length > 300 ? note('Showing 300 of ' + n(t.length) + '.') : null));
  }, { out });
  const flip = button(src.paused ? 'Resume' : 'Pause', async () => { await post(path(src.paused ? '/resume' : '/pause')); route(); }, { out });
  const disconnect = button('Disconnect…', async () => {
    const impact = await get(path('/impact'));
    out.replaceChildren(card('Disconnecting ' + src.name + ' stops',
      impact.pipelines.length ? table(['Pipeline', 'Why', 'Jobs waiting'], impact.pipelines.map((d) => [d.pipeline, d.reason, n(d.queued_or_running_jobs)])) : note('No pipeline depends on this connection.'),
      note(impact.note),
      button('Disconnect ' + src.name, async () => { await del(base); location.hash = '#/connections'; }, { danger: true, out })));
  }, { out, danger: true });
  const facts = [
    src.description ? note(src.description) : null,
    health && health.failure ? msg('err', health.failure.source + ': ' + health.failure.message) : null,
    h('p', { class: 'note' }, (() => { const last = lastRunOf(src.name, pipes); return last ? 'Last run ' + ago(last.at) + ' (' + last.pipeline + ', ' + (STATE[last.state] || ['', last.state])[1].toLowerCase() + ')' : 'No pipeline has run on it yet'; })() + ' · ' +
      (depends.length ? 'Disconnecting would stop ' + depends.length + ' pipeline' + (depends.length === 1 ? '' : 's') + ': ' + depends.slice(0, 6).map((p) => p.name).join(', ') + (depends.length > 6 ? '…' : '') : 'no pipeline uses it yet')),
  ];
  const discoverable = ['postgresql', 'mysql', 'sqlserver', 'csv', 'sftp'].includes(src.connector);
  return h('div', { class: 'form' },
    card(src.name + ' · what it can do', facts,
      engineer ? h('div', { class: 'acts' }, testBtn, discoverable ? discover : null,
        discoverable ? h('a', { class: 'b', href: '#/migration?from=' + encodeURIComponent(src.name), style: 'text-decoration:none;display:inline-flex;align-items:center' }, 'Move many tables…') : null,
        flip, disconnect) : note('Testing and changing a connection needs the engineer role.'),
      h('details', { style: 'margin-top:12px' }, h('summary', {}, 'Settings (secret references only)'), h('pre', { class: 'doc', style: 'margin-top:8px' }, JSON.stringify(src.config, null, 2)))),
    out, tables);
}

async function secretsCard() {
  let list = null, problem = null;
  try { list = (await get(ws('/v1/secrets'))).secrets; } catch (e) {
    if (e.status === 403) throw e;
    problem = e.status === 501 || /no secret store/i.test(e.message) ? 'No secret store is set up for this installation, so connections refer to secrets kept in the environment (secret://env/...). A platform administrator can set up OpenBao; see Platform settings.' : e.message;
  }
  const out = h('div', {});
  const name = input({ placeholder: 'warehouse', 'aria-label': 'Secret name' });
  const fieldName = input({ value: 'value', 'aria-label': 'Field' });
  const value = input({ type: 'password', placeholder: 'never shown again', 'aria-label': 'Secret value', autocomplete: 'new-password' });
  const save = button('Add secret', async () => {
    const fields = {}; fields[fieldName.value.trim() || 'value'] = value.value;
    const done = await put(ws('/v1/secrets/' + encodeURIComponent(name.value.trim())), { fields });
    value.value = '';
    out.replaceChildren(msg('ok', 'Saved version ' + done.version + '. Use it in a connection as ' + Object.values(done.references)[0]));
    setTimeout(route, 1500);
  }, { primary: true, out });
  return card('Secrets',
    note('Stored in the platform\u2019s secret manager for this client only. Values are never shown.'),
    problem ? msg('info', problem) : (list.length ? table(['Name', 'Reference', 'Version', 'Updated', ''], list.map((x) => [h('span', { class: 'm' }, x.name), h('span', { class: 'm' }, x.reference), 'v' + x.version, ago(x.updated_at),
      can('engineer') ? button('Delete', async () => { if (confirm('Delete secret ' + x.name + '? Connections that use it stop working.')) { await del(ws('/v1/secrets/' + encodeURIComponent(x.name))); route(); } }, { small: true, danger: true }) : ''])) : empty('No secrets yet.')),
    !problem && can('engineer') ? h('details', { style: 'margin-top:12px' }, h('summary', {}, 'Add secret'), h('div', { class: 'row', style: 'margin-top:10px' }, field('Name', name), field('Field', fieldName), field('Value', value), h('div', { style: 'flex:0 0 auto' }, save)), out) : null);
}

async function eventIntakeCard() {
  const [streams, keys] = await Promise.all([get(ws('/v1/event-streams')), get(ws('/v1/write-keys'))]);
  const engineer = can('engineer');
  const out = h('div', {});
  const base = (x) => ws('/v1/event-streams/' + encodeURIComponent(x.name));
  const kname = input({ placeholder: 'website', 'aria-label': 'Write key name' });
  const make = button('Create write key', async () => {
    const made = await post(ws('/v1/write-keys'), { name: kname.value.trim(), rate_per_sec: 1000, kinds: [] });
    out.replaceChildren(shownOnce('New write key (shown once)', made.key, 'An application sends events with it to POST /v1/events. It can only send events into this workspace.'));
  }, { out });
  return card('Event intake',
    note('Applications can push events instead of being read on a schedule. Each one has its own write key.'),
    streams.streams.length ? table(['Stream', 'Kind', 'Behind', 'Stored', 'Rejected', 'State', ''], streams.streams.map((x) => [h('b', {}, x.name), x.kind, x.lag == null ? '–' : n(x.lag), n(x.consumed), n(x.rejected),
      pill(x.paused ? 'warn' : x.last_error ? 'bad' : 'ok', x.paused ? 'Paused' : x.last_error ? 'Error' : 'Reading'),
      engineer ? button(x.paused ? 'Resume' : 'Pause', async () => { await post(base(x) + (x.paused ? '/resume' : '/pause')); route(); }, { small: true, out }) : ''])) : null,
    keys.keys.length ? table(['Write key', 'Id', 'Events / s', 'Created', ''], keys.keys.map((k) => [h('b', {}, k.name), h('span', { class: 'm' }, k.id), n(k.rate_per_sec), ago(k.created_at),
      k.revoked_at ? pill('mut', 'Revoked') : engineer ? button('Revoke', async () => { await del(ws('/v1/write-keys/' + encodeURIComponent(k.id))); route(); }, { small: true, danger: true, out }) : ''])) : (streams.streams.length ? null : empty('No event streams or write keys yet.')),
    engineer ? h('div', { class: 'row', style: 'margin-top:12px' }, field('New write key', kname), h('div', { style: 'flex:0 0 auto' }, make)) : null, out);
}

// What the connection form can set up: the setting that names the data, and how to label it.
const CONNECT_KINDS = [
  { id: 'postgresql', label: 'PostgreSQL', key: 'table', target: 'Default table', placeholder: 'public.orders' },
  { id: 'mysql', label: 'MySQL', key: 'table', target: 'Default table', placeholder: 'orders' },
  { id: 'sqlserver', label: 'SQL Server', key: 'table', target: 'Default table', placeholder: 'dbo.orders' },
  { id: 'sftp', label: 'SFTP files', key: 'path', target: 'Path', placeholder: '/drop/orders_*.csv', file: true },
  { id: 'csv', label: 'CSV files', key: 'path', target: 'Path', placeholder: '/data/orders.csv or s3://bucket/orders/*.csv', noSecret: true },
  { id: 'json', label: 'JSON files', key: 'path', target: 'Path', placeholder: '/data/orders.json', noSecret: true },
  { id: 'parquet', label: 'Parquet files', key: 'path', target: 'Path', placeholder: '/data/orders.parquet', noSecret: true },
  { id: 'objects', label: 'Object storage files (S3)', key: 'path', target: 'Path', placeholder: 's3://bucket/orders/*.csv', noSecret: true, format: true },
  { id: 'delta', label: 'Delta table', key: 'path', target: 'Path', placeholder: 's3://bucket/delta/orders', noSecret: true },
  { id: 'kafka', label: 'Kafka topic', key: 'topic', target: 'Topic', placeholder: 'orders' },
  { id: 'nats', label: 'NATS JetStream', key: 'stream', target: 'Stream', placeholder: 'ORDERS' },
  { id: 'postgresql_cdc', label: 'PostgreSQL changes (CDC)', key: 'table', target: 'Table', placeholder: 'public.orders', cdc: true, untested: true },
  { id: 'mysql_cdc', label: 'MySQL changes (binary log)', key: 'table', target: 'Table', placeholder: 'shop.orders', logNote: 'Needs binlog_format=ROW and binlog_row_metadata=FULL, and an account with REPLICATION SLAVE and REPLICATION CLIENT. Starts at the end of the log: copy the table first.', untested: true },
  { id: 'sqlserver_cdc', label: 'SQL Server changes (CDC)', key: 'table', target: 'Table', placeholder: 'dbo.orders', logNote: 'Uses SQL Server change data capture, run by SQL Server Agent. Capture is enabled for the table when it is off (needs sysadmin and db_owner).', untested: true },
  { id: 'snowflake', label: 'Snowflake', key: 'table', target: 'Default table', placeholder: 'ANALYTICS.PUBLIC.ORDERS', logNote: 'Over the Snowflake SQL API with a token (secret reference): set token, and warehouse and role under Extra settings.', untested: true },
  { id: 'databricks', label: 'Databricks SQL', key: 'table', target: 'Default table', placeholder: 'main.sales.orders', logNote: 'Over the SQL Statement Execution API with a token (secret reference): set token and warehouse_id under Extra settings.', untested: true },
  { id: 'bigquery', label: 'BigQuery', key: 'table', target: 'Default table', placeholder: 'sales.orders', logNote: 'Over jobs.query with an access token (secret reference): set token and project under Extra settings.', untested: true },
  { id: 'iceberg', label: 'Apache Iceberg', key: 'table', target: 'Table', placeholder: 'analytics.orders', iceberg: true, untested: true },
  { id: 'odbc', label: 'ODBC database', key: 'table', target: 'Default table', placeholder: 'dbo.orders', untested: true },
  { id: 'api', label: 'REST API (JSON)', key: null, api: true, noSecret: true, untested: true },
];

async function newConnectionScreen() {
  if (!can('engineer')) { view.replaceChildren(page('Add connection'), note('Adding a connection needs the engineer role.')); return; }
  const f = {
    name: input({ maxlength: '64', placeholder: 'orders-mysql' }),
    description: input({ maxlength: '512', placeholder: 'What this data is' }),
    owner: input({ maxlength: '512', placeholder: 'Who to ask' }),
    url: input({ placeholder: 'secret://env/ORDERS_DATABASE_URL' }),
    table: input({}),
    format: select(['csv', 'json', 'parquet', 'excel', 'fixed_width'], 'csv'),
    objFormat: select(['csv', 'json', 'parquet'], 'csv'),
    hostKey: input({ placeholder: 'ssh-ed25519 AAAA… (the server public key)' }),
    apiUrl: input({ placeholder: 'https://api.example.com/v1/orders' }),
    records: input({ placeholder: 'data.items (empty when the answer is the list)' }),
    auth: select([['none', 'None'], ['api_key', 'API key in a header'], ['bearer', 'Bearer token']], 'none'),
    authName: input({ placeholder: 'X-API-Key' }),
    authSecret: input({ placeholder: 'secret://env/PARTNER_API_KEY' }),
    slot: input({ placeholder: 'cdp_orders_slot' }),
    publication: input({ placeholder: 'cdp_orders_pub' }),
    catalogType: select(['rest', 'sql'], 'rest'),
    warehouse: input({ placeholder: 's3://bucket/warehouse (optional)' }),
    extra: h('textarea', { class: 'in', rows: '3', placeholder: '{ "query": "select ..." }' }),
  };
  const connector = select(CONNECT_KINDS.map((k) => [k.id, k.label]), 'postgresql');
  const kind = () => CONNECT_KINDS.find((k) => k.id === connector.value);
  const where = h('div', { class: 'form' });
  const paint = () => {
    const k = kind();
    f.table.placeholder = k.placeholder || '';
    const authRows = f.auth.value === 'none' ? [] : [f.auth.value === 'api_key' ? field('Header', f.authName) : null, field('Key or token (secret reference)', f.authSecret)];
    where.replaceChildren(
      k.noSecret ? null : field('Connection secret', f.url, 'A reference to where the connection address and password are kept. The platform never stores a password.'),
      k.target ? field(k.target, f.table, k.key === 'table' ? 'Pipelines choose their own table; this is the one used when they name none.' : null) : null,
      k.file ? h('div', { class: 'row' }, field('File format', f.format), field('Host key', f.hostKey, 'The server public key to trust; not a secret.')) : null,
      k.format ? field('File format', f.objFormat) : null,
      k.cdc ? h('div', { class: 'row' }, field('Replication slot', f.slot), field('Publication', f.publication)) : null,
      k.cdc ? note('Needs wal_level=logical and a role with REPLICATION. An unread slot holds back WAL on the source.') : null,
      k.logNote ? note(k.logNote) : null,
      k.iceberg ? h('div', { class: 'row' }, field('Catalog', f.catalogType), field('Warehouse', f.warehouse)) : null,
      k.api ? [field('Endpoint', f.apiUrl), field('Records', f.records), field('Authentication', f.auth), authRows] : null,
      field('Extra settings (JSON, optional)', f.extra, 'Settings this form has no field for. Secrets must be references.'));
  };
  connector.addEventListener('change', paint);
  f.auth.addEventListener('change', paint);
  paint();
  const out = h('div', {});
  const save = button('Save and test', async () => {
    const name = f.name.value.trim();
    const k = kind();
    if (!/^[a-z0-9_-]{1,64}$/.test(name)) throw new Error('Name: 1 to 64 lower-case letters, digits, - or _.');
    if (!k.noSecret && !f.url.value.trim().startsWith('secret://')) throw new Error('The connection must be a secret reference such as secret://env/ORDERS_DATABASE_URL. The platform never stores a password.');
    if (k.api && f.auth.value !== 'none' && !f.authSecret.value.trim().startsWith('secret://')) throw new Error('The key or token must be a secret reference.');
    if (k.target && !k.noSecret && k.key !== 'table' && !f.table.value.trim()) throw new Error('Give the ' + k.target.toLowerCase() + '.');
    if (k.noSecret && k.key === 'path' && !f.table.value.trim()) throw new Error('Give the path.');
    const config = {};
    if (!k.noSecret) config.url = f.url.value.trim();
    if (k.key && f.table.value.trim()) config[k.key] = f.table.value.trim();
    if (k.file) { config.format = f.format.value; if (f.hostKey.value.trim()) config.host_key = f.hostKey.value.trim(); }
    if (k.cdc) { config.slot = f.slot.value.trim(); config.publication = f.publication.value.trim(); }
    if (k.iceberg) { config.catalog = { type: f.catalogType.value }; if (f.warehouse.value.trim()) config.catalog.warehouse = f.warehouse.value.trim(); config.mode = 'append'; }
    if (k.api) {
      config.url = f.apiUrl.value.trim();
      if (f.records.value.trim()) config.records = f.records.value.trim();
      if (f.auth.value === 'api_key') config.auth = { type: 'api_key', name: f.authName.value.trim(), value: f.authSecret.value.trim() };
      if (f.auth.value === 'bearer') config.auth = { type: 'bearer', token: f.authSecret.value.trim() };
    }
    if (f.extra.value.trim()) {
      let extra;
      try { extra = JSON.parse(f.extra.value); } catch (e) { throw new Error('Extra settings: not valid JSON (' + e.message + ')'); }
      if (!extra || typeof extra !== 'object' || Array.isArray(extra)) throw new Error('Extra settings: give a JSON object.');
      for (const [key, v] of Object.entries(extra)) if (!(key in config)) config[key] = v;
    }
    await put(ws('/v1/sources/' + encodeURIComponent(name)), { connector: k.format ? f.objFormat.value : k.id, config, description: f.description.value.trim() || null, owner: f.owner.value.trim() || null });
    if (k.untested) { out.replaceChildren(msg('ok', 'Saved. ' + k.label + ' connections have no connection test here: check this one by running a pipeline that uses it.'), h('a', { href: '#/connections/' + encodeURIComponent(name) }, 'Open ' + name)); return; }
    const test = await post(ws('/v1/sources/' + encodeURIComponent(name) + '/test'));
    out.replaceChildren(test.ok ? msg('ok', 'Saved and tested: every check passed.') : msg('err', 'Saved, but the test failed. Fix the settings and press Save and test again.\n' + test.checks.filter((c) => !c.ok).map((c) => c.name + ': ' + c.message + (c.remediation ? ' — ' + c.remediation : '')).join('\n')),
      h('p', {}, h('a', { href: '#/connections/' + encodeURIComponent(name) }, 'Open ' + name)));
  }, { primary: true, out });
  view.replaceChildren(page('Add connection', 'Name it, say where it lives, test it. Passwords stay in the secret manager; the connection holds a reference.'),
    h('div', { class: 'g2' },
      card('1 · What it is', h('div', { class: 'form' }, field('Name', f.name, 'lower-case letters, digits, - or _'), field('Description', f.description), field('Owner', f.owner))),
      card('2 · Where it lives', h('div', { class: 'form' }, field('Type', connector), where))),
    card('3 · Test', h('div', { class: 'acts' }, save), out));
}

// --- Pipelines --------------------------------------------------------------------------------

const scheduleText = (p) => (p.schedule ? p.schedule.cron + (p.schedule.enabled ? '' : ' (paused)') : 'Runs once');
const runsOnText = (v) => (v ? 'Agent ' + v.replace(/^agent:/, '') : 'Zorvek cloud');
const endText = (e) => (e ? (e.name || '?') + (e.table ? ' · ' + e.table : '') : '');

async function pipelinesScreen() {
  const list = await get(ws('/v1/pipelines'));
  const search = input({ type: 'search', placeholder: 'Filter by name, connection or table', 'aria-label': 'Filter pipelines' });
  const box = h('div', {});
  const importBox = h('div', {});
  const draw = () => {
    const q = search.value.trim().toLowerCase();
    const shown = list.filter((p) => !q || [p.name, endText(p.from), endText(p.to)].join(' ').toLowerCase().includes(q));
    box.replaceChildren(shown.length ? table(['Pipeline', 'From', 'To', 'Write mode', 'Schedule', 'Runs on', 'Version', 'Last run'],
      shown.slice(0, 300).map((p) => ({ name: p.name, cells: [h('b', {}, p.name), endText(p.from), endText(p.to), p.mode || '', scheduleText(p), runsOnText(p.runs_on), 'v' + p.version,
        p.last_run ? runPill(p.last_run.state) : pill('mut', 'Not run')] })),
      (r) => { location.hash = '#/pipelines/' + encodeURIComponent(r.name); }) : empty(list.length ? 'No pipeline matches.' : 'No pipelines yet.'),
      shown.length > 300 ? note('Showing 300 of ' + n(shown.length) + '. Filter to find the rest.') : null);
  };
  search.addEventListener('input', draw);
  draw();
  view.replaceChildren(
    page('Pipelines', 'Every saved pipeline, its schedule and where it runs. Each save creates a version you can compare.',
      can('engineer') ? button('Import from Kettle or Talend', async () => { importBox.replaceChildren(importCard()); }) : null,
      can('engineer') ? h('a', { class: 'b pr', href: '#/builder', style: 'text-decoration:none;display:inline-flex;align-items:center' }, 'New pipeline') : null),
    importBox,
    card(null, list.length > 8 ? h('div', { style: 'margin-bottom:10px;max-width:420px' }, search) : null, box));
}

function importCard() {
  const kind = select([['kettle', 'Kettle (.ktr, .kjb)'], ['talend', 'Talend (.item)']], 'kettle');
  const files = h('input', { type: 'file', multiple: true, accept: '.ktr,.kjb,.item,.xml', 'aria-label': 'Files to convert' });
  const tz = input({ value: 'UTC', 'aria-label': 'Time zone of the old schedules' });
  const out = h('div', { class: 'form' });
  const convert = button('Convert', async () => {
    if (!files.files.length) throw new Error('Choose the files to convert.');
    const sent = await Promise.all([...files.files].map(async (f) => ({ name: f.name, text: await f.text() })));
    const done = await post('/v1/convert', { kind: kind.value, files: sent, timezone: tz.value.trim() || 'UTC' });
    const register = async (p) => post(ws('/v1/pipelines'), p.yaml);
    const rows = done.pipelines.map((p) => {
      const state = h('span', {});
      return [h('b', {}, p.name), p.file, state, button('Register', async (b) => { await register(p); state.replaceChildren(pill('ok', 'Registered')); b.remove(); }, { small: true, out: state }),
        h('details', {}, h('summary', {}, 'Document'), h('pre', { class: 'doc' }, p.yaml))];
    });
    out.replaceChildren(
      done.pipelines.length ? card(done.pipelines.length + ' pipeline' + (done.pipelines.length === 1 ? '' : 's') + ' converted', table(['Pipeline', 'From file', '', '', ''], rows),
        done.job ? note('The Kettle job ' + done.job.name + ' runs these in ' + done.job.stages.length + ' stage' + (done.job.stages.length === 1 ? '' : 's') + ': ' + done.job.stages.map((st) => st.join(' + ')).join(' → ') + (done.job.schedule && done.job.schedule.cron ? ', on ' + done.job.schedule.cron + ' ' + done.job.schedule.timezone : '') + '. Its pipelines have no schedule of their own; the job runs them.') : null,
        h('div', { class: 'acts', style: 'margin-top:10px' }, button(done.job ? 'Register all and create job ' + done.job.name : 'Register all', async () => {
          let ok = 0; const failed = [];
          for (const p of done.pipelines) { try { await register(p); ok += 1; } catch (e) { failed.push(p.name + ': ' + e.message); } }
          if (done.job && !failed.length) {
            await put(ws('/v1/jobs/' + encodeURIComponent(done.job.name)), { stages: done.job.stages, schedule: done.job.schedule && done.job.schedule.cron ? done.job.schedule : undefined, description: 'Imported from Kettle' });
            location.hash = '#/jobs/' + encodeURIComponent(done.job.name);
            return;
          }
          out.prepend(failed.length ? msg('err', ok + ' registered. Not registered:\n' + failed.join('\n') + (done.job ? '\nThe job was not created.' : '')) : msg('ok', ok + ' registered.'));
        }, { primary: true }))) : msg('err', 'Nothing could be converted.'),
      done.notes.length ? card('What needs a look', table(['File', 'Step', 'Kind', 'Note'], done.notes.map((x) => [x.file, x.step || '', x.severity, x.message]))) : null);
  }, { primary: true, out });
  return card('Import from Kettle or Talend', note('The files are converted here and shown to you; nothing is registered until you say so. Passwords in the files are not read.'),
    h('div', { class: 'row' }, field('Kind', kind), field('Files', files), field('Time zone of the old schedules', tz), h('div', { style: 'flex:0 0 auto' }, convert)), out);
}

// What to do with a downloaded pipeline or job.
function portableNote(got) {
  return msg('info', 'Saved ' + got.file + '. Run it on your own machine with: pipeline-cli run ' + got.file + (got.pipelines ? ' (add --from-stage N to start at a later stage)' : '') + '.\n' +
    (got.secrets.length ? 'The file holds no passwords. That machine must be able to read: ' + got.secrets.join(', ') + ' (environment variables for secret://env/…, a vault token for secret://vault/…).' : 'It uses no secrets.') +
    '\nA run there reports nothing back to Zorvek; for run history here, use an agent (Where it runs).');
}

// A sealed download: the pipeline or job with its secret values, which only one registered machine
// can open, until it expires. The values are read and encrypted by the seal service, not here.
async function sealedForm(path, out) {
  const got = await settle(get(ws('/v1/machines')));
  const machines = ((got && got.machines) || []).filter((m) => m.state === 'active');
  if (!machines.length) return msg('info', 'No machine can receive a sealed file yet. On the machine, run: pipeline-cli machine init. Then an admin adds the public key it prints under Where it runs → Machines for sealed files.');
  const machine = select(machines.map((m) => [m.name, m.name + ' (' + m.fingerprint + ')']), machines[0].name, { 'aria-label': 'Machine' });
  const days = input({ type: 'number', min: '1', max: '90', value: '7', 'aria-label': 'Days' });
  const go = button('Seal and download', async () => {
    const done = await post(ws(path + '/sealed'), { machine: machine.value, days: Number(days.value) });
    download(done.file, done.sealed, 'application/octet-stream');
    out.replaceChildren(msg('ok', 'Saved ' + done.file + '. Only machine ' + done.machine + ' can open it, until ' + when(done.expires_at) + '. Run it there with: pipeline-cli run ' + done.file + ' --machine-key <its key file>.\n' +
      (done.secrets.length ? 'It holds the values of: ' + done.secrets.join(', ') + '. Revoking the machine does not recall a copied file before it expires: rotate these secrets if the machine is lost.' : 'It holds no secrets.') +
      '\nA run there reports nothing back to Zorvek.'));
  }, { primary: true, out });
  return card('Sealed download', note('The file carries the secret values, encrypted for one of your machines. Nothing decrypted is written to disk there.'),
    h('div', { class: 'row' }, field('For machine', machine), field('Can be opened for (days)', days), h('div', { style: 'flex:0 0 auto' }, go)));
}

// --- Jobs ----------------------------------------------------------------------------------------------

const JOB_STATE = { running: ['info', 'Running'], succeeded: ['ok', 'Done'], failed: ['bad', 'Failed'], cancelled: ['mut', 'Cancelled'] };
const jobPill = (state) => pill(...(JOB_STATE[state] || ['mut', state]));
const stagesText = (stages) => stages.map((st) => st.join(' + ')).join(' → ');

async function jobsScreen() {
  const jobs = await get(ws('/v1/jobs'));
  view.replaceChildren(
    page('Jobs', 'Pipelines that run together, in order. Pipelines in the same stage run side by side; the next stage starts when they have all succeeded.',
      can('engineer') ? h('a', { class: 'b pr', href: '#/jobs/new', style: 'text-decoration:none;display:inline-flex;align-items:center' }, 'New job') : null),
    card(null, jobs.length ? table(['Job', 'Steps', 'Schedule', 'Last run'], jobs.map((j) => ({ name: j.name, cells: [h('div', {}, h('b', {}, j.name), j.description ? h('div', { class: 'note' }, j.description) : null),
      h('span', { class: 'note' }, stagesText(j.stages)), j.schedule ? j.schedule.cron + ' ' + j.schedule.timezone + (j.schedule.enabled ? '' : ' (paused)') : 'Started by hand',
      j.last_run ? h('span', {}, jobPill(j.last_run.state), ' ', ago(j.last_run.started_at)) : pill('mut', 'Not run')] })), (r) => { location.hash = '#/jobs/' + encodeURIComponent(r.name); })
      : empty('No jobs yet. A job runs several pipelines in order, as one unit. ', can('engineer') ? h('a', { href: '#/jobs/new' }, 'Make the first one.') : null)));
}

async function jobScreen(name) {
  const enc = encodeURIComponent(name);
  const [job, runs, agents, pipes] = await Promise.all([get(ws('/v1/jobs/' + enc)), get(ws('/v1/jobs/' + enc + '/runs')), settle(get(ws('/v1/agents'))), settle(get(ws('/v1/pipelines')))]);
  const out = h('div', {});
  // Where the job runs is where its pipelines run: one choice here sets it for each of them.
  const members = job.stages.flat();
  const places = [...new Set((pipes || []).filter((p) => members.includes(p.name)).map((p) => p.runs_on || ''))];
  const live = ((agents && agents.agents) || []).filter((a) => !a.revoked_at);
  const where = select([['', 'Zorvek cloud workers']].concat(live.map((a) => ['agent:' + a.name, 'Agent ' + a.name])).concat(places.length > 1 ? [['mixed', 'Mixed: each pipeline as set']] : []),
    places.length > 1 ? 'mixed' : (places[0] || ''), { 'aria-label': 'Runs on' });
  const running = runs.some((r) => r.state === 'running');
  const startAt = select(job.stages.map((st, i) => [String(i), 'Stage ' + (i + 1) + ': ' + st.join(' + ')]), '0', { 'aria-label': 'Start at' });
  view.replaceChildren(
    page(job.name, (job.description ? job.description + ' · ' : '') + job.stages.length + ' stage' + (job.stages.length === 1 ? '' : 's') + ' · ' + (job.schedule ? job.schedule.cron + ' ' + job.schedule.timezone + (job.schedule.enabled ? ', next ' + when(job.schedule.next_fire_at) : ', paused') : 'started by hand'),
      can('operator') && !running ? button('Run now', async () => { const r = await post(ws('/v1/jobs/' + enc + '/runs'), {}); location.hash = '#/job-runs/' + r.id; }, { primary: true, out }) : null,
      can('operator') && job.schedule ? button(job.schedule.enabled ? 'Pause schedule' : 'Resume schedule', async () => { await post(ws('/v1/jobs/' + enc + (job.schedule.enabled ? '/pause' : '/resume'))); route(); }, { out }) : null,
      button('Download portable', async () => { const got = await get(ws('/v1/jobs/' + enc + '/portable')); download(got.file, got.yaml, 'application/yaml'); out.replaceChildren(portableNote(got)); }, { out }),
      can('engineer') ? button('Download sealed', async () => { out.replaceChildren(await sealedForm('/v1/jobs/' + enc, out)); }, { out }) : null,
      can('engineer') ? h('a', { class: 'b', href: '#/jobs/' + enc + '/edit', style: 'text-decoration:none;display:inline-flex;align-items:center' }, 'Edit') : null),
    out,
    card('Steps', h('div', { class: 'acts', style: 'align-items:stretch' }, job.stages.flatMap((st, i) => [
      i ? h('div', { 'aria-hidden': 'true', style: 'align-self:center;color:var(--mute)' }, '→') : null,
      h('div', { class: 'c', style: 'padding:10px 12px' }, h('div', { class: 'kl' }, 'Stage ' + (i + 1)), st.map((p) => h('div', {}, h('a', { href: '#/pipelines/' + encodeURIComponent(p) }, p))))])),
      can('operator') && !running && job.stages.length > 1 ? h('div', { class: 'row', style: 'margin-top:12px' }, field('Start at a later stage', startAt), h('div', { style: 'flex:0 0 auto' }, button('Run from there', async () => {
        const r = await post(ws('/v1/jobs/' + enc + '/runs'), { from_stage: Number(startAt.value) }); location.hash = '#/job-runs/' + r.id;
      }, { out }))) : null),
    card('Where it runs', h('div', { class: 'row' }, field('Every pipeline of the job runs on', where), can('engineer') ? h('div', { style: 'flex:0 0 auto' }, button('Save', async () => {
      if (where.value === 'mixed') return;
      const agent = where.value ? where.value.slice(6) : null;
      for (const p of members) await put(ws('/v1/pipelines/' + encodeURIComponent(p) + '/runs-on'), { agent });
      out.replaceChildren(msg('ok', 'Every pipeline of ' + name + ' now runs on ' + (agent ? 'agent ' + agent : 'Zorvek\u2019s workers') + '.'));
    }, { out })) : null), note('This sets each pipeline\u2019s own setting, so the pipelines also run there when started on their own.')),
    card('Runs', runs.length ? table(['Run', 'Started', 'Why', 'Reached', 'Took', 'Result'], runs.map((r) => ({ id: r.id, cells: ['#' + r.id, when(r.started_at), r.reason, 'stage ' + (r.stage + 1) + ' of ' + r.stages,
      r.finished_at ? duration((Date.parse(r.finished_at) - Date.parse(r.started_at)) / 1000) : 'running', jobPill(r.state)] })), (r) => { location.hash = '#/job-runs/' + r.id; }) : empty('Not run yet.')),
    can('engineer') ? card(null, button('Delete job', async () => { if (confirm('Delete job ' + name + '? Its pipelines stay; past runs are kept.')) { await del(ws('/v1/jobs/' + enc)); location.hash = '#/jobs'; } }, { danger: true, out })) : null);
  if (running) timer = setTimeout(route, 5000);
}

async function jobEditScreen(name) {
  if (!can('engineer')) { view.replaceChildren(page('Job'), note('Making a job needs the engineer role.')); return; }
  const [pipes, job] = await Promise.all([get(ws('/v1/pipelines')), name ? get(ws('/v1/jobs/' + encodeURIComponent(name))) : Promise.resolve(null)]);
  const names = pipes.map((p) => p.name);
  const st = { stages: job ? job.stages.map((x) => x.slice()) : [[]] };
  const jname = input({ value: name || '', placeholder: 'nightly-load', disabled: name ? true : null });
  const desc = input({ value: (job && job.description) || '', placeholder: 'What it does' });
  const cron = input({ value: (job && job.schedule && job.schedule.cron) || '', placeholder: 'empty: started by hand' });
  const tz = input({ value: (job && job.schedule && job.schedule.timezone) || 'UTC' });
  const box = h('div', { class: 'form' });
  const out = h('div', {});
  const used = () => new Set(st.stages.flat());
  const draw = () => box.replaceChildren(...st.stages.map((stage, i) => {
    const add = select([['', 'Add a pipeline…']].concat(names.filter((p) => !used().has(p)).map((p) => [p, p])), '', { 'aria-label': 'Add a pipeline to stage ' + (i + 1) });
    add.addEventListener('change', () => { if (add.value) { stage.push(add.value); draw(); } });
    const move = (d) => { const j = i + d; if (j < 0 || j >= st.stages.length) return; [st.stages[i], st.stages[j]] = [st.stages[j], st.stages[i]]; draw(); };
    return h('div', { class: 'c', style: 'padding:12px' },
      h('div', { class: 'acts', style: 'justify-content:space-between' }, h('b', {}, 'Stage ' + (i + 1) + (stage.length > 1 ? ' · these run side by side' : '')),
        h('span', { class: 'acts' }, h('button', { type: 'button', class: 'b sm', onclick: () => move(-1), disabled: i === 0 ? true : null, 'aria-label': 'Move stage ' + (i + 1) + ' up' }, '↑'),
          h('button', { type: 'button', class: 'b sm', onclick: () => move(1), disabled: i === st.stages.length - 1 ? true : null, 'aria-label': 'Move stage ' + (i + 1) + ' down' }, '↓'),
          h('button', { type: 'button', class: 'b sm dn', onclick: () => { st.stages.splice(i, 1); if (!st.stages.length) st.stages.push([]); draw(); } }, 'Remove stage'))),
      h('div', { class: 'acts', style: 'margin:8px 0' }, stage.length ? stage.map((p, k) => h('span', { class: 'p info' }, p, ' ', h('button', { type: 'button', class: 'b sm', style: 'min-height:24px;padding:0 6px', 'aria-label': 'Remove ' + p, onclick: () => { stage.splice(k, 1); draw(); } }, '×'))) : note('No pipeline yet.')),
      add);
  }), h('div', {}, h('button', { type: 'button', class: 'b', onclick: () => { st.stages.push([]); draw(); } }, 'Add a stage')));
  draw();
  const save = button('Save job', async () => {
    const id = (name || jname.value.trim());
    const stages = st.stages.filter((x) => x.length);
    if (!stages.length) throw new Error('Put at least one pipeline in a stage.');
    const body = { description: desc.value.trim(), stages };
    if (cron.value.trim()) body.schedule = { cron: cron.value.trim(), timezone: tz.value.trim() || 'UTC' };
    await put(ws('/v1/jobs/' + encodeURIComponent(id)), body);
    location.hash = '#/jobs/' + encodeURIComponent(id);
  }, { primary: true, out, id: 'job-save' });
  view.replaceChildren(page(name ? 'Edit ' + name : 'New job', 'Put pipelines in stages. A stage starts when every pipeline of the stage before has succeeded; the first failure stops the job.', save), out,
    h('div', { class: 'g2' }, card('About', h('div', { class: 'form' }, field('Name', jname, 'lower-case letters, digits, - or _'), field('Description', desc),
      h('div', { class: 'row' }, field('Schedule (cron)', cron), field('Time zone', tz)),
      note('The job\u2019s schedule starts the whole job. Pipelines keep their own schedules, if they have any; take those off if they should only run as part of the job.'))),
    card('Stages', box)));
}

async function jobRunScreen(id) {
  const r = await get(ws('/v1/job-runs/' + id));
  const out = h('div', {});
  const enc = encodeURIComponent(r.job);
  const STEP = { waiting: ['mut', 'Waiting'], skipped: ['mut', 'Skipped'] };
  view.replaceChildren(
    page('Job run #' + r.id + ' · ' + r.job, (JOB_STATE[r.state] || ['', r.state])[1] + ' · ' + r.reason + ' · started ' + when(r.started_at) + (r.from_stage ? ' at stage ' + (r.from_stage + 1) : ''),
      can('operator') && r.state === 'running' ? button('Cancel', async () => { if (confirm('Cancel job run #' + id + '? Pipelines already running stop at their next batch without committing; nothing more starts.')) { await post(ws('/v1/job-runs/' + id + '/cancel')); route(); } }, { danger: true, out }) : null,
      can('operator') && (r.state === 'failed' || r.state === 'cancelled') ? button('Resume from stage ' + (r.stage + 1), async () => { const n2 = await post(ws('/v1/job-runs/' + id + '/resume')); location.hash = '#/job-runs/' + n2.id; }, { primary: true, out }) : null,
      h('a', { class: 'b', href: '#/jobs/' + enc, style: 'text-decoration:none;display:inline-flex;align-items:center' }, 'Open job')),
    out,
    r.error ? msg('err', r.error) : null,
    ...r.stages.map((st) => card('Stage ' + (st.stage + 1) + (st.stage === r.stage && r.state === 'running' ? ' · now' : ''),
      table(['Pipeline', 'Run', 'Rows', 'Took', 'Ran on', 'Result'], st.pipelines.map((p) => ({ id: p.run && p.run.id, cells: [h('b', {}, p.pipeline), p.run ? '#' + p.run.id : '', p.run ? n(p.run.rows_written) : '',
        p.run ? took(p.run) : '', p.run ? ranOn(p.run.ran_on) : '', p.run ? runPill(p.run.state) : pill(...(STEP[p.state] || ['mut', p.state]))] })), (row) => { if (row.id) location.hash = '#/runs/' + row.id; }))));
  if (r.state === 'running') timer = setTimeout(route, 3000);
}

function lineageGraph(name, graph) {
  const byId = Object.fromEntries(graph.datasets.map((d) => [d.id, d]));
  const reads = [...new Set(graph.edges.map((e) => e.input))].map((i) => byId[i]).filter(Boolean);
  const writes = [...new Set(graph.edges.map((e) => e.output))].map((i) => byId[i]).filter(Boolean);
  const w = 250, hh = 34, rows = Math.max(reads.length, writes.length, 1);
  const H = rows * (hh + 14) + 10, W = 3 * w + 120;
  const svg = svgEl('svg', { viewBox: '0 0 ' + W + ' ' + H, width: '100%', class: 'graph', role: 'img', 'aria-label': 'What ' + name + ' reads and writes' });
  const box = (x, y, label, strong, href) => {
    const g = svgEl('g', {});
    g.append(svgEl('rect', { x, y, width: w, height: hh, rx: 8, class: strong ? 'node strong' : 'node' }), svgEl('text', { x: x + 10, y: y + 21 }, label.length > 32 ? '…' + label.slice(-31) : label));
    if (href) { g.style.cursor = 'pointer'; g.addEventListener('click', () => { location.hash = href; }); }
    return g;
  };
  const cy = H / 2 - hh / 2;
  reads.forEach((d, i) => { const y = i * (hh + 14) + 5; svg.append(svgEl('line', { x1: w, y1: y + hh / 2, x2: w + 60, y2: cy + hh / 2, class: 'edge' }), box(0, y, d.name, false, '#/datasets/' + d.id)); });
  svg.append(box(w + 60, cy, name, true, null));
  writes.forEach((d, i) => { const y = i * (hh + 14) + 5; svg.append(svgEl('line', { x1: 2 * w + 60, y1: cy + hh / 2, x2: 2 * w + 120, y2: y + hh / 2, class: 'edge' }), box(2 * w + 120, y, d.name, false, '#/datasets/' + d.id)); });
  return svg;
}

async function pipelineScreen(name) {
  const enc = encodeURIComponent(name);
  const [p, all, runs, agents] = await Promise.all([get(ws('/v1/pipelines/' + enc)), settle(get(ws('/v1/pipelines'))), get(ws('/v1/runs?pipeline=' + enc + '&limit=10')), settle(get(ws('/v1/agents')))]);
  const doc = await get(ws('/v1/pipelines/' + enc + '/versions/' + p.version));
  const summary = (all || []).find((x) => x.name === name) || {};
  const out = h('div', {});
  const operator = can('operator');
  const runNow = button('Run now', async () => { const job = await post(ws('/v1/pipelines/' + enc + '/runs'), { parameters: {} }); location.hash = '#/runs/' + job.id; }, { primary: true, out });
  const flip = p.schedule ? button(p.schedule.enabled ? 'Pause schedule' : 'Resume schedule', async () => { await post(ws('/v1/pipelines/' + enc + (p.schedule.enabled ? '/pause' : '/resume'))); route(); }, { out }) : null;
  const live = ((agents && agents.agents) || []).filter((a) => !a.revoked_at);
  const where = select([['', 'Zorvek cloud workers']].concat(live.map((a) => [a.name, 'Agent ' + a.name])), (summary.runs_on || '').replace(/^agent:/, ''), { 'aria-label': 'Runs on' });
  const setWhere = button('Save', async () => { await put(ws('/v1/pipelines/' + enc + '/runs-on'), { agent: where.value || null }); out.replaceChildren(msg('ok', 'Saved. The next run goes to ' + (where.value ? 'agent ' + where.value : 'the platform\u2019s workers') + '.')); }, { small: true, out });
  // Backfill: a range of an incremental source, approved by an administrator before it runs.
  const from = input({ placeholder: 'from (inclusive)', 'aria-label': 'Backfill from' });
  const to = input({ placeholder: 'to (exclusive, optional)', 'aria-label': 'Backfill to' });
  const why = input({ placeholder: 'reason, at least 8 characters', 'aria-label': 'Backfill reason' });
  const mine = ((await get('/v1/backfills').catch(() => ({ requests: [] }))).requests || []).filter((r) => r.pipeline === name);
  const versions = h('div', {});
  const showVersion = async (v, previous) => {
    const parts = [h('h3', {}, 'v' + v.version + ' · ' + when(v.registered_at))];
    if (previous) {
      const d = await get(ws('/v1/pipelines/' + enc + '/diff?from=' + previous.version + '&to=' + v.version));
      parts.push(note('Changes since v' + previous.version + ': +' + d.added + ' −' + d.removed));
      parts.push(d.added + d.removed === 0 ? note('The document is the same.') : h('pre', { class: 'doc diff' }, d.changes.filter((c, i, a) => c.op !== ' ' || a.slice(Math.max(0, i - 2), i + 3).some((x) => x.op !== ' ')).map((c) => h('div', { class: c.op === '+' ? 'add' : c.op === '-' ? 'del' : '' }, (c.op === ' ' ? '  ' : c.op + ' ') + c.line))));
    } else parts.push(note('The first version.'));
    versions.replaceChildren(...parts);
  };
  let lineage = null;
  try { const graph = await get(ws('/v1/pipelines/' + enc + '/lineage')); lineage = graph.edges.length ? lineageGraph(name, graph) : note('Lineage appears after the pipeline has run.'); } catch (e) { lineage = msg('err', e.message); }
  const vs = p.versions || [];
  view.replaceChildren(
    page(p.name, endText(summary.from) + ' → ' + endText(summary.to) + ' · ' + (summary.mode || '') + ' · v' + p.version, operator ? runNow : null, operator ? flip : null,
      button('Download portable', async () => { const got = await get(ws('/v1/pipelines/' + enc + '/portable')); download(got.file, got.yaml, 'application/yaml'); out.replaceChildren(portableNote(got)); }, { out }),
      can('engineer') ? button('Download sealed', async () => { out.replaceChildren(await sealedForm('/v1/pipelines/' + enc, out)); }, { out }) : null),
    out,
    h('div', { class: 'g2' },
      card('About', table(['', ''], [
        ['Schedule', p.schedule ? p.schedule.cron + ' ' + p.schedule.timezone + (p.schedule.enabled ? ' · next ' + when(p.schedule.next_fire_at) : ' · paused') : 'Runs once, when started'],
        ['Runs on', can('engineer') ? h('span', { class: 'acts' }, where, setWhere) : runsOnText(summary.runs_on)],
        ['Registered', when(p.registered_at)], ['Hash', h('span', { class: 'm' }, p.hash.slice(0, 16) + '…')]])),
      card('Recent runs', runs.length ? table(['Run', 'Started', 'Rows', 'Took', 'Result'], runs.map((r) => ({ id: r.id, cells: ['#' + r.id, when(r.started_at || r.created_at), n(r.rows_written), took(r), runPill(r.state)] })), (r) => { location.hash = '#/runs/' + r.id; }) : empty('Not run yet.'))),
    card('What it reads and writes', lineage),
    card('Backfill', note('Reloads a range of an incremental source without moving the live position. An administrator approves it before it runs.'),
      mine.length ? table(['Request', 'Range', 'Reason', 'Asked by', 'State', 'Run'], mine.map((r) => ['#' + r.id, r.from + ' to ' + (r.to || 'the end'), r.reason, r.requested_by, pill(r.state === 'pending' ? 'warn' : r.state === 'rejected' ? 'bad' : 'ok', r.state), r.job_id ? h('a', { href: '#/runs/' + r.job_id }, '#' + r.job_id) : (r.error || '')])) : null,
      operator ? h('div', { class: 'row' }, field('From', from), field('To', to), field('Reason', why), h('div', { style: 'flex:0 0 auto' }, button('Request backfill', async () => {
        if (!from.value.trim()) throw new Error('Give the start of the range.');
        await post('/v1/backfills', { pipeline: pipeKey(name), from: from.value.trim(), to: to.value.trim() || undefined, reason: why.value.trim() }); route();
      }, { out }))) : null),
    card('Versions', table(['Version', 'Saved', 'Hash'], vs.map((v, i) => ({ cells: ['v' + v.version, when(v.registered_at), h('span', { class: 'm' }, v.hash.slice(0, 16))], v, prev: vs[i + 1] })), (r) => showVersion(r.v, r.prev).catch((e) => versions.replaceChildren(msg('err', e.message)))), versions),
    card('Document', h('pre', { class: 'doc' }, doc.yaml)));
}

// --- Pipeline builder ------------------------------------------------------------------------------

const CASTS = [['', 'as it is'], ['string', 'text'], ['integer', 'whole number'], ['float', 'decimal number'], ['boolean', 'true / false'], ['date', 'date']];
const ON_FAIL = [['quarantine', 'Set the row aside'], ['warn', 'Warn only'], ['fail', 'Stop the run']];

async function builderScreen() {
  if (!can('engineer')) { view.replaceChildren(page('Pipeline builder'), note('Building a pipeline needs the engineer role.')); return; }
  const [sources, agents] = await Promise.all([get(ws('/v1/sources')), settle(get(ws('/v1/agents')))]);
  if (!sources.length) { view.replaceChildren(page('Pipeline builder'), empty('This client has no connections yet. ', h('a', { href: '#/connections/new' }, 'Add one first.'))); return; }
  const live = ((agents && agents.agents) || []).filter((a) => !a.revoked_at);
  const st = {
    step: 'read', name: '', source: sources[0].name, table: '', column: '', filter: '', columns: null, primaryKey: [],
    map: [], rules: [], target: (sources[1] || sources[0]).name, toTable: '', mode: 'append', keys: '', create: false, cron: '', tz: 'UTC', agent: '',
  };
  const discovered = {};
  const kindOf = (name) => (sources.find((s) => s.name === name) || {}).connector;
  // Discovery lists at most 500 tables, so a table is looked up again in its own schema.
  const tablesOf = async (name, schemaName) => {
    const key = name + '|' + (schemaName || '');
    if (!(key in discovered)) {
      try { discovered[key] = (await get(ws('/v1/sources/' + encodeURIComponent(name) + '/schema' + (schemaName ? '?schema=' + encodeURIComponent(schemaName) : '')))).tables; } catch (e) { discovered[key] = null; }
    }
    return discovered[key];
  };
  const tableName = (t) => (t.schema ? t.schema + '.' + t.table : t.table);
  const changed = () => st.map.filter((m) => !m.keep || m.to !== m.from || m.type).length;
  const compose = () => {
    const lines = ['apiVersion: platform/v2', 'kind: Pipeline', 'metadata: { name: ' + (st.name || 'unnamed') + ' }', 'spec:', '  lifecycle: ' + (st.cron ? 'scheduled' : 'one_time')];
    if (st.cron) lines.push('  schedule: { cron: ' + quote(st.cron) + ', timezone: ' + quote(st.tz || 'UTC') + ' }');
    const steps = [];
    if (st.filter.trim()) steps.push('    - { type: filter, expression: ' + quote(st.filter.trim()) + ' }');
    const kept = st.map.filter((m) => m.keep);
    if (st.map.length && (kept.length !== st.map.length || kept.some((m) => m.to !== m.from))) steps.push('    - { type: project, mapping: { ' + kept.map((m) => quote(m.to) + ': ' + quote(m.from)).join(', ') + ' } }');
    kept.filter((m) => m.type).forEach((m) => steps.push('    - { type: cast, field: ' + quote(m.to) + ', to: ' + m.type + ' }'));
    if (st.rules.length) {
      steps.push('    - type: quality', '      rules:');
      st.rules.forEach((r) => steps.push('        - { name: ' + r.name + ', check: ' + quote(r.check) + ', on_fail: ' + r.on_fail + ' }'));
    }
    if (steps.length) lines.push('  transformations:', ...steps);
    const read = ['table: ' + quote(st.table)];
    if (st.column) read.push('incremental: { column: ' + quote(st.column) + ' }');
    lines.push('  source:', '    ref: ' + st.source, '    config: { ' + read.join(', ') + ' }');
    const write = ['table: ' + quote(st.toTable || st.table), 'mode: ' + st.mode];
    if (st.mode === 'upsert') write.push('keys: [' + st.keys.split(',').map((k) => k.trim()).filter(Boolean).map(quote).join(', ') + ']');
    if (st.create && kindOf(st.target) === 'mysql') write.push('create_table: true');
    lines.push('  sink:', '    ref: ' + st.target, '    config: { ' + write.join(', ') + ' }');
    return lines.join('\n') + '\n';
  };
  const problem = () => {
    if (!/^[a-z0-9][a-z0-9_-]{0,63}$/.test(st.name)) return ['run', 'Give the pipeline a name: lower-case letters, digits, - or _ (step Run).'];
    if (!st.table) return ['read', 'Choose the table to read.'];
    if (st.mode === 'upsert' && !st.keys.trim()) return ['write', 'Upsert needs the key columns.'];
    if (kindOf(st.target) === 'iceberg' && st.mode !== 'append') return ['write', 'An Iceberg target takes append only.'];
    const kept = st.map.filter((m) => m.keep);
    if (st.map.length && !kept.length) return ['map', 'Keep at least one column.'];
    if (kept.some((m) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(m.to))) return ['map', 'Target column names: letters, digits and _.'];
    if (new Set(kept.map((m) => m.to)).size !== kept.length) return ['map', 'Two columns go to the same target name.'];
    if (st.rules.some((r) => !/^[a-z0-9_]{1,64}$/.test(r.name) || !r.check.trim())) return ['quality', 'Each rule needs a name (lower-case letters, digits, _) and a check.'];
    return null;
  };
  const out = h('div', {});
  const stepsBox = h('div', { style: 'display:flex;flex-direction:column;gap:8px' });
  const panel = h('div', { class: 'form' });
  const panelTitle = h('h3', {}, '');
  const docBox = h('pre', { class: 'doc', id: 'builder-yaml' });
  const STEPS = [
    ['read', 'Read', () => st.source + (st.table ? ' · ' + st.table : ' · choose a table'), () => (st.table ? 'info' : 'warn')],
    ['filter', 'Filter', () => (st.filter.trim() ? st.filter.trim().slice(0, 34) : 'every row'), 'mut'],
    ['map', 'Map and cast', () => (!st.map.length ? 'every column as it is' : changed() ? changed() + ' column' + (changed() === 1 ? '' : 's') + ' changed' : 'every column as it is'), 'ok'],
    ['quality', 'Quality gate', () => (st.rules.length ? st.rules.length + ' rule' + (st.rules.length === 1 ? '' : 's') : 'no rules'), () => (st.rules.length ? 'warn' : 'mut')],
    ['write', 'Write', () => st.target + ' · ' + st.mode, 'info'],
    ['run', 'Run', () => (st.cron || 'runs once') + ' · ' + (st.agent ? 'agent ' + st.agent : 'Zorvek cloud'), 'mut'],
  ];
  // The step buttons are made once and only their text changes, so a click that also ends an
  // edit (the field's change event fires first) still lands on the button.
  const stepButtons = STEPS.map(([id, title], i) => {
    const sub = h('span', { class: 'note' });
    const b = h('button', { type: 'button', class: 'st', onclick: () => { st.step = id; refresh(); paint(); } }, pill('mut', String(i + 1)), h('span', {}, h('b', {}, title), h('br'), sub));
    return { id, b, sub, num: b.firstChild };
  });
  stepsBox.replaceChildren(...stepButtons.map((x) => x.b));
  const refresh = () => {
    docBox.textContent = compose();
    stepButtons.forEach((x, i) => {
      const [, , noteText, kind] = STEPS[i];
      x.b.className = 'st' + (st.step === x.id ? ' on' : '');
      x.b.setAttribute('aria-pressed', String(st.step === x.id));
      x.num.className = 'p ' + (typeof kind === 'function' ? kind() : kind);
      x.sub.textContent = noteText();
    });
  };
  const bind = (el, key, after) => { el.addEventListener('input', () => { st[key] = el.type === 'checkbox' ? el.checked : el.value.trim(); if (after) after(); refresh(); }); el.addEventListener('change', () => { st[key] = el.type === 'checkbox' ? el.checked : el.value.trim(); if (after) after(); refresh(); }); return el; };
  const loadColumns = async () => {
    const dot = st.table.indexOf('.');
    const tables = await tablesOf(st.source, dot > 0 ? st.table.slice(0, dot) : '');
    const t = (tables || []).find((x) => tableName(x) === st.table || x.table === st.table);
    st.columns = t ? t.columns : null;
    st.primaryKey = t ? (t.primary_key || []) : [];
    st.map = (st.columns || []).map((c) => ({ from: c.name, to: c.name, type: '', keep: true, dbType: c.type }));
    if (!st.toTable) st.toTable = st.table;
    if (st.primaryKey.length && !st.keys) st.keys = st.primaryKey.join(', ');
  };
  async function paint() {
    const step = STEPS.find((s) => s[0] === st.step);
    panelTitle.textContent = step[1];
    if (st.step === 'read') {
      const src = select(sources.map((s) => [s.name, s.name + ' (' + s.connector + ')']), st.source);
      const tables = await tablesOf(st.source, '');
      const listId = 'tables-' + st.source.replace(/[^a-z0-9_-]/g, '');
      const tbl = input({ value: st.table, placeholder: 'schema.table', list: listId });
      const options = h('datalist', { id: listId }, (tables || []).map((t) => h('option', { value: tableName(t) }, t.columns.length + ' columns')));
      const cols = (st.columns || []).map((c) => [c.name, c.name + ' (' + c.type + ')']);
      const inc = st.columns ? select([['', 'Read every row each time']].concat(cols), st.column) : input({ value: st.column, placeholder: 'updated_at (optional)' });
      src.addEventListener('change', async () => { st.source = src.value; st.table = ''; st.columns = null; st.map = []; st.column = ''; refresh(); await paint(); });
      tbl.addEventListener('change', async () => { st.table = tbl.value.trim(); st.column = ''; st.toTable = ''; st.keys = ''; await loadColumns(); refresh(); await paint(); });
      panel.replaceChildren(field('Connection', src), field('Table', tbl, tables ? (st.table && !st.columns ? 'This table was not found, so its columns are unknown.' : 'Type to search the ' + (tables.length >= 500 ? 'first 500' : n(tables.length)) + ' tables, or type a schema.table name.') : 'This connection cannot list its tables; type the name.'), options,
        field('Only changed rows since last run', bind(inc, 'column'), 'A column that grows with every change, such as updated_at. The platform remembers where the last run stopped.'));
    } else if (st.step === 'filter') {
      panel.replaceChildren(field('Keep only rows where', bind(input({ value: st.filter, placeholder: "amount > 0 and country = 'IN'" }), 'filter'), 'Leave it empty to keep every row.'));
    } else if (st.step === 'map') {
      if (!st.map.length) { panel.replaceChildren(note(st.table ? 'The columns of ' + st.table + ' could not be read, so every column is copied as it is.' : 'Choose the table in Read first.')); return; }
      const rows = st.map.map((m) => {
        const keep = h('input', { type: 'checkbox', checked: m.keep ? true : null, 'aria-label': 'Keep ' + m.from });
        const to = input({ value: m.to, 'aria-label': 'Target name for ' + m.from, style: 'min-width:120px' });
        const type = select(CASTS, m.type, { 'aria-label': 'Type of ' + m.from });
        keep.addEventListener('change', () => { m.keep = keep.checked; refresh(); });
        to.addEventListener('input', () => { m.to = to.value.trim(); refresh(); });
        type.addEventListener('change', () => { m.type = type.value; refresh(); });
        return [keep, h('span', { class: 'm' }, m.from), h('span', { class: 'note' }, m.dbType), '→', to, type];
      });
      panel.replaceChildren(table(['Keep', 'Source column', 'Type now', '', 'Target column', 'Change type to'], rows),
        note('Columns not kept are dropped. Columns left as they are pass through unchanged.'));
    } else if (st.step === 'quality') {
      const list = h('div', { class: 'form' });
      const draw = () => list.replaceChildren(...(st.rules.length ? st.rules.map((r, i) => {
        const name = input({ value: r.name, placeholder: 'price_positive', 'aria-label': 'Rule name' });
        const check = input({ value: r.check, placeholder: 'price >= 0', 'aria-label': 'Rule check' });
        const action = select(ON_FAIL, r.on_fail, { 'aria-label': 'When a row fails' });
        name.addEventListener('input', () => { r.name = name.value.trim(); refresh(); });
        check.addEventListener('input', () => { r.check = check.value; refresh(); });
        action.addEventListener('change', () => { r.on_fail = action.value; refresh(); });
        return h('div', { class: 'row' }, field('Name', name), field('Each row must pass', check), field('When a row fails', action),
          h('div', { style: 'flex:0 0 auto' }, h('button', { type: 'button', class: 'b sm dn', onclick: () => { st.rules.splice(i, 1); draw(); refresh(); } }, 'Remove')));
      }) : [note('No rules yet.')]));
      draw();
      panel.replaceChildren(list, h('div', {}, h('button', { type: 'button', class: 'b', onclick: () => { st.rules.push({ name: 'rule_' + (st.rules.length + 1), check: '', on_fail: 'quarantine' }); draw(); refresh(); } }, 'Add a rule')),
        note('A row that fails a "set aside" rule is not written; it is kept masked and shown on the Data quality page. A "warn only" rule writes the row and counts it.'));
    } else if (st.step === 'write') {
      const target = select(sources.map((s) => [s.name, s.name + ' (' + s.connector + ')']), st.target);
      const mode = select([['append', 'Append'], ['upsert', 'Upsert on key columns'], ['replace', 'Replace the table']], st.mode);
      target.addEventListener('change', () => { st.target = target.value; refresh(); paint(); });
      mode.addEventListener('change', () => { st.mode = mode.value; refresh(); paint(); });
      panel.replaceChildren(field('Connection', target), field('Table', bind(input({ value: st.toTable, placeholder: st.table || 'schema.table' }), 'toTable'), 'Empty uses the same name as the source table.'),
        field('Write mode', mode),
        st.mode === 'upsert' ? field('Key columns', bind(input({ value: st.keys, placeholder: 'id' }), 'keys'), st.primaryKey.length ? 'The source table\u2019s primary key is ' + st.primaryKey.join(', ') + '.' : 'Comma separated.') : null,
        kindOf(st.target) === 'mysql' ? h('label', {}, bind(h('input', { type: 'checkbox', checked: st.create ? true : null }), 'create'), ' Create the table if it is missing') : null);
    } else {
      const where = select([['', 'Zorvek cloud workers']].concat(live.map((a) => [a.name, 'Agent ' + a.name])), st.agent);
      panel.replaceChildren(field('Pipeline name', bind(input({ value: st.name, placeholder: 'orders-to-warehouse' }), 'name'), 'lower-case letters, digits, - or _'),
        h('div', { class: 'row' }, field('Schedule (cron)', bind(input({ value: st.cron, placeholder: '0 2 * * *' }), 'cron'), 'Empty: it runs once when you start it.'), field('Time zone', bind(input({ value: st.tz }), 'tz'))),
        field('Runs on', bind(where, 'agent')),
        note('Choose an agent to run this pipeline inside your own network. See Where it runs.'));
    }
  }
  const check = button('Check', async () => {
    const bad = problem(); if (bad) { st.step = bad[0]; refresh(); await paint(); throw new Error(bad[1]); }
    const v = await post(ws('/v1/validate'), compose());
    let plan = null;
    try { plan = await post(ws('/v1/plan'), compose()); } catch (e) { plan = null; }
    out.replaceChildren(msg('ok', 'The pipeline is valid' + (v.warnings.length ? ' · ' + v.warnings.map((w) => w.message).join('; ') : '') + '.'),
      plan ? h('details', {}, h('summary', {}, 'How it will run'), h('pre', { class: 'doc' }, 'executor ' + (plan.plan && plan.plan.executor) + '\n' + ((plan.plan && plan.plan.explain) || []).join('\n'))) : null);
  }, { out, id: 'builder-check' });
  const save = button('Save version', async () => {
    const bad = problem(); if (bad) { st.step = bad[0]; refresh(); await paint(); throw new Error(bad[1]); }
    const done = await post(ws('/v1/pipelines'), compose());
    if (st.agent) await put(ws('/v1/pipelines/' + encodeURIComponent(st.name) + '/runs-on'), { agent: st.agent });
    location.hash = '#/pipelines/' + encodeURIComponent(done.name || st.name);
  }, { primary: true, out, id: 'builder-save' });
  refresh();
  await paint();
  view.replaceChildren(
    page('Pipeline builder', 'A new pipeline from this client\u2019s connections. Each step is on the left; the document is written for you.', check, save),
    out,
    h('div', { class: 'steps' },
      card('Steps', stepsBox, note('Join is not offered here yet: write it in the document and register it through the API.')),
      h('div', { class: 'c' }, panelTitle, panel)),
    card('The document', h('details', {}, h('summary', {}, 'Show the pipeline document'), docBox)));
}

// --- Move many tables ------------------------------------------------------------------------------

async function migrationScreen(fromName) {
  if (!can('engineer')) { view.replaceChildren(page('Move many tables'), note('Creating pipelines needs the engineer role.')); return; }
  const sources = await get(ws('/v1/sources'));
  const dbs = sources.filter((s) => ['postgresql', 'mysql', 'sqlserver'].includes(s.connector));
  if (!dbs.length) { view.replaceChildren(page('Move many tables'), empty('Add a database connection first. ', h('a', { href: '#/connections/new' }, 'Add connection'))); return; }
  const from = select(dbs.map((s) => [s.name, s.name + ' (' + s.connector + ')']), fromName && dbs.some((s) => s.name === fromName) ? fromName : dbs[0].name, { 'aria-label': 'From' });
  const to = select(sources.map((s) => [s.name, s.name + ' (' + s.connector + ')']), (sources.find((s) => s.name !== from.value) || sources[0]).name, { 'aria-label': 'To' });
  const schema = input({ placeholder: 'all schemas', 'aria-label': 'Schema' });
  const which = select([['all', 'Every base table'], ['choose', 'Choose tables']], 'all', { 'aria-label': 'Tables' });
  const noKey = select([['append', 'Append'], ['replace', 'Replace the table each run'], ['update', 'Update']], 'append', { 'aria-label': 'Tables without a key' });
  const create = h('input', { type: 'checkbox', 'aria-label': 'Create target tables' });
  const prefix = input({ placeholder: 'none', 'aria-label': 'Target name prefix' });
  const cron = input({ placeholder: 'empty: run once', 'aria-label': 'Schedule' });
  const tz = input({ value: 'UTC', 'aria-label': 'Time zone' });
  const picker = h('div', {});
  const plan = h('div', {});
  const out = h('div', {});
  let found = null;
  const chosen = new Set();
  const discover = async () => {
    const r = await get(ws('/v1/sources/' + encodeURIComponent(from.value) + '/schema' + (schema.value.trim() ? '?schema=' + encodeURIComponent(schema.value.trim()) : '')));
    found = (r.tables || []).filter((t) => t.type.includes('base table'));
    return found;
  };
  const tableId = (t) => (schema.value.trim() && t.schema ? t.schema + '.' + t.table : t.table);
  const drawPicker = async () => {
    if (which.value !== 'choose') { picker.replaceChildren(); return; }
    const list = found || await discover();
    const search = input({ type: 'search', placeholder: 'Filter tables', 'aria-label': 'Filter tables' });
    const box = h('div', { style: 'max-height:260px;overflow:auto;border:1px solid var(--line);border-radius:8px;padding:6px 10px' });
    const draw = () => box.replaceChildren(...list.filter((t) => !search.value || tableId(t).includes(search.value.trim())).slice(0, 500).map((t) => {
      const c = h('input', { type: 'checkbox', checked: chosen.has(tableId(t)) ? true : null });
      c.addEventListener('change', () => { if (c.checked) chosen.add(tableId(t)); else chosen.delete(tableId(t)); });
      return h('label', { style: 'display:block;padding:3px 0' }, c, ' ', h('span', { class: 'm' }, tableId(t)), ' ', h('span', { class: 'note' }, t.columns.length + ' columns'));
    }));
    search.addEventListener('input', draw);
    draw();
    picker.replaceChildren(h('div', { class: 'form' }, search, box, note(n(list.length) + ' base tables found.')));
  };
  which.addEventListener('change', () => drawPicker().catch((e) => picker.replaceChildren(msg('err', e.message))));
  from.addEventListener('change', () => { found = null; chosen.clear(); plan.replaceChildren(); drawPicker().catch(() => {}); });
  schema.addEventListener('change', () => { found = null; chosen.clear(); drawPicker().catch(() => {}); });
  // The platform reads every table and its primary key itself (up to 2,000 tables), so only a
  // chosen list is sent.
  const request = (register) => {
    const body = { target: to.value, mode: noKey.value, create_table: create.checked, prefix: prefix.value.trim(), register };
    if (which.value === 'choose') body.tables = [...chosen];
    if (schema.value.trim()) body.schema = schema.value.trim();
    if (cron.value.trim()) body.schedule = { cron: cron.value.trim(), timezone: tz.value.trim() || 'UTC' };
    return body;
  };
  const review = button('Review the plan', async () => {
    if (from.value === to.value) throw new Error('Choose a different target.');
    const body = request(false);
    if (body.tables && !body.tables.length) throw new Error('Choose at least one table.');
    const planned = await post(ws('/v1/sources/' + encodeURIComponent(from.value) + '/migration'), body);
    if (!planned.count) throw new Error('No base tables were found' + (schema.value.trim() ? ' in schema ' + schema.value.trim() : '') + '.');
    const list = found || await discover().catch(() => []);
    const byId = Object.fromEntries(list.map((t) => [tableId(t), t]));
    const MODES = { append: 'Append', replace: 'Replace the table', update: 'Update', upsert: 'Upsert on the key' };
    const rows = planned.pipelines.map((p) => {
      const t = byId[p.table] || {};
      const key = (p.keys || []).join(', ');
      return [h('span', { class: 'm' }, p.table), t.columns ? n(t.columns.length) : '', key ? h('span', { class: 'm' }, key) : '—', MODES[p.mode] || p.mode,
        h('span', { class: 'm' }, p.pipeline), key ? pill('ok', 'Ready') : pill('warn', 'No key: ' + (MODES[p.mode] || p.mode).toLowerCase())];
    });
    plan.replaceChildren(card('3 · Review the plan',
      note(n(planned.count) + ' pipelines, one per table. Nothing is created until you confirm.'),
      table(['Table', 'Columns', 'Key', 'Mode', 'Pipeline', 'Note'], rows.slice(0, 500)),
      rows.length > 500 ? note('Showing 500 of ' + n(rows.length) + '; all are created.') : null,
      h('div', { class: 'acts', style: 'margin-top:14px' },
        button('Download plan', async () => { download('migration-plan-' + from.value + '.json', JSON.stringify(planned, null, 2), 'application/json'); }),
        button('Create ' + n(planned.count) + ' pipelines', async () => {
          const done = await post(ws('/v1/sources/' + encodeURIComponent(from.value) + '/migration'), request(true));
          const failed = done.pipelines.filter((p) => p.error);
          out.replaceChildren(failed.length ? msg('err', (done.count - failed.length) + ' created, ' + failed.length + ' not:\n' + failed.slice(0, 20).map((p) => p.table + ': ' + p.error).join('\n'))
            : msg('ok', done.count + ' pipelines created.'), h('p', {}, h('a', { href: '#/pipelines' }, 'Open Pipelines')));
        }, { primary: true, out })), out));
  }, { primary: true, out: plan });
  view.replaceChildren(
    page('Move many tables', 'Pick a source and a target. Zorvek builds one pipeline per table, so nobody maps a thousand tables by hand.'),
    h('div', { class: 'g2' },
      card('1 · From and to', h('div', { class: 'form' }, field('From', from), field('To', to), field('Schema', schema, 'Only tables in this schema; empty reads every schema the account sees.'), field('Tables', which), picker)),
      card('2 · How to write', h('div', { class: 'form' },
        note('Tables with a primary key are upserted on it, so a run can be repeated safely.'),
        field('Tables without a key', noKey),
        h('label', {}, create, ' Create target tables that are missing (MySQL targets)'),
        h('div', { class: 'row' }, field('Target name prefix', prefix), field('Schedule (cron)', cron), field('Time zone', tz)),
        h('div', {}, review)))),
    plan);
  if (which.value === 'choose') await drawPicker();
}

// --- Runs ------------------------------------------------------------------------------------------

const GROUPS = { all: null, active: ['queued', 'running', 'retrying'], failed: ['failed', 'dead'], succeeded: ['succeeded'] };
async function runsScreen(params) {
  const filter = params.get('p') || '';
  const group = GROUPS[params.get('s')] !== undefined ? params.get('s') : 'all';
  const runs = await get(ws('/v1/runs?limit=200' + (filter ? '&pipeline=' + encodeURIComponent(filter) : '')));
  const keep = GROUPS[group];
  const shown = runs.filter((r) => !keep || keep.includes(r.state));
  const box = input({ type: 'search', value: filter, placeholder: 'Pipeline name (Enter)', 'aria-label': 'Filter by pipeline' });
  box.addEventListener('keydown', (e) => { if (e.key === 'Enter') location.hash = '#/runs?p=' + encodeURIComponent(box.value.trim()) + '&s=' + group; });
  const seg = h('div', { class: 'seg', role: 'group', 'aria-label': 'Result' }, Object.keys(GROUPS).map((k) => h('button', { type: 'button', 'aria-pressed': String(k === group), onclick: () => { location.hash = '#/runs?p=' + encodeURIComponent(filter) + '&s=' + k; } }, k[0].toUpperCase() + k.slice(1))));
  view.replaceChildren(
    page('Runs', 'Every execution, wherever it ran. Open one to read its log.'),
    card(null, h('div', { class: 'acts', style: 'margin-bottom:12px' }, h('div', { style: 'width:280px' }, box), seg),
      shown.length ? table(['Run', 'Pipeline', 'Started', 'Rows', 'Took', 'Ran on', 'Result'], shown.map((r) => ({ id: r.id, cells: [h('span', { class: 'm' }, '#' + r.id), h('b', {}, r.pipeline), when(r.started_at || r.created_at), n(r.rows_written), took(r), ranOn(r.ran_on) || (r.state === 'queued' ? 'waiting' : ''), runPill(r.state)] })), (r) => { location.hash = '#/runs/' + r.id; })
        : empty(runs.length ? 'No run in this group.' : 'No runs yet.')));
  if (runs.some((r) => GROUPS.active.includes(r.state))) timer = setTimeout(route, 4000);
}

async function runLog(id) {
  const lines = [];
  let after = 0;
  for (let i = 0; i < 10; i++) {
    const pageOf = await get(ws('/v1/runs/' + id + '/logs?after=' + after + '&limit=1000'));
    lines.push(...pageOf.lines);
    if (pageOf.lines.length < 1000) break;
    after = pageOf.next;
  }
  return lines;
}

async function runScreen(id) {
  const run = await get(ws('/v1/runs/' + id));
  const names = (run.artifacts || []).map((a) => a.name);
  let evidence = null;
  if (names.includes('evidence.json')) { try { evidence = await (await call('GET', ws('/v1/runs/' + id + '/artifacts/evidence.json'), null, true)).json(); } catch (e) { evidence = null; } }
  let lines = [];
  try { lines = await runLog(id); } catch (e) { lines = []; }
  const text = lines.map((l) => (l.at || '').slice(11, 19) + '  ' + (l.level || '').padEnd(5) + '  ' + l.message).join('\n');
  const out = h('div', {});
  const enc = encodeURIComponent(run.pipeline);
  const active = ['queued', 'running', 'retrying'].includes(run.state);
  const rules = ((evidence && evidence.quality) || []);
  let frame = null;
  if (names.includes('evidence.html')) {
    try {
      const response = await call('GET', ws('/v1/runs/' + id + '/artifacts/evidence.html'), null, true);
      frame = h('iframe', { sandbox: '', src: URL.createObjectURL(new Blob([await response.text()], { type: 'text/html' })), title: 'Run evidence', style: 'width:100%;height:420px;border:1px solid var(--line);border-radius:10px' });
    } catch (e) { frame = null; }
  }
  view.replaceChildren(
    page('Run #' + run.id + ' · ' + run.pipeline, (STATE[run.state] || ['', run.state])[1] + ' · ' + run.reason + (run.ran_on ? ' · ' + ranOn(run.ran_on) : '')),
    out,
    run.error ? msg('err', run.error) : null,
    run.state === 'running' && run.stop_requested_at ? msg('warn', 'Stopping: asked ' + when(run.stop_requested_at) + (run.stop_requested_by ? ' by ' + run.stop_requested_by : '') + '. The run stops at its next batch; nothing it wrote is committed.') : null,
    h('div', { class: 'g4' }, kpi('Rows read', n(run.rows_read) || '–'), kpi('Rows written', n(run.rows_written) || '–'), kpi('Took', took(run) || '–'), kpi('Attempt', run.attempts + ' of ' + run.max_attempts, runPill(run.state))),
    card('Log', lines.length ? h('pre', { class: 'log m' }, text) : note(active ? 'No log lines yet.' : 'This run kept no log lines.'),
      h('div', { class: 'acts', style: 'margin-top:12px' },
        can('operator') && !active ? button('Run again', async () => { const job = await post(ws('/v1/pipelines/' + enc + '/runs'), { parameters: run.parameters || {} }); location.hash = '#/runs/' + job.id; }, { primary: true, out }) : null,
        can('operator') && ['queued', 'retrying'].includes(run.state) ? button('Cancel', async () => { if (confirm('Cancel run #' + id + '?')) { await post(ws('/v1/runs/' + id + '/cancel')); route(); } }, { out, danger: true }) : null,
        can('operator') && run.state === 'running' && !run.stop_requested_at ? button('Stop', async () => { if (confirm('Stop run #' + id + '? It stops at its next batch and nothing it wrote is committed. It is not retried.')) { await post(ws('/v1/runs/' + id + '/cancel')); route(); } }, { out, danger: true }) : null,
        lines.length ? button('Download log', async () => { download('run-' + id + '.log', text + '\n'); }) : null,
        h('a', { class: 'b', href: '#/pipelines/' + enc, style: 'text-decoration:none;display:inline-flex;align-items:center' }, 'Open pipeline'))),
    rules.length ? card('Quality rules in this run', table(['Rule', 'When a row fails', 'Checked', 'Failed'], rules.map((r) => [r.name, (ON_FAIL.find((x) => x[0] === r.on_fail) || [0, r.on_fail || ''])[1], n(r.checked), r.failed ? pill('warn', n(r.failed)) : '0']))) : null,
    evidence && evidence.diagnostics && evidence.diagnostics.length ? card('Diagnosis', table(['Severity', 'Code', 'Message'], evidence.diagnostics.map((d) => [d.severity || '', d.code || '', d.message || '']))) : null,
    card('Details', table(['', ''], [['Pipeline version', 'v' + run.version], ['Scheduled for', when(run.scheduled_for)], ['Started', when(run.started_at)], ['Finished', when(run.finished_at)], ['Ran on', ranOn(run.ran_on) || '—'], ['Run id', h('span', { class: 'm' }, run.run_id || '')],
      run.backfill ? ['Backfill', run.backfill.from + ' to ' + (run.backfill.to || 'the end')] : null, run.parameters ? ['Parameters', Object.entries(run.parameters).map(([k, v]) => k + '=' + v).join(', ')] : null].filter(Boolean))),
    frame ? card('Evidence', frame) : null);
  if (active) timer = setTimeout(route, 3000);
}

// --- Where it runs ---------------------------------------------------------------------------------

const AGENT_HEALTH = { online: ['ok', 'Online'], degraded: ['warn', 'Online, last run failed'], stale: ['warn', 'Quiet'], offline: ['bad', 'Offline'], never_connected: ['mut', 'Not connected yet'], revoked: ['mut', 'Revoked'] };
async function runtimeScreen() {
  const admin = can('admin');
  const [agentsData, enrolData, pipes, runs, machineData] = await Promise.all([get(ws('/v1/agents')), settle(get(ws('/v1/agents/enrolments'))), settle(get(ws('/v1/pipelines'))), settle(get(ws('/v1/runs?limit=200'))), settle(get(ws('/v1/machines')))]);
  const machines = (machineData && machineData.machines) || [];
  const agents = agentsData.agents;
  const enrolments = (enrolData && enrolData.enrolments) || [];
  const live = agents.filter((a) => !a.revoked_at);
  const out = h('div', {});
  let shown = null;
  try { shown = JSON.parse(sessionStorage.getItem('cdp-shown') || 'null'); sessionStorage.removeItem('cdp-shown'); } catch (e) { shown = null; }
  const keep = (value, title, hint) => { try { sessionStorage.setItem('cdp-shown', JSON.stringify({ value, title, hint })); } catch (e) { /* ignore */ } };
  const cloud = (pipes || []).filter((p) => !p.runs_on);
  const cloudRuns = (runs || []).filter((r) => !r.ran_on || !(r.ran_on.startsWith('agent:') || r.ran_on.startsWith('own:')));
  const rows = agents.map((a) => [h('b', {}, a.name), [a.host, a.version ? 'v' + a.version : ''].filter(Boolean).join(' · ') || '—', ago(a.last_seen_at),
    a.last_error ? h('span', { title: a.last_error }, 'failed · ' + a.last_error.slice(0, 40)) : a.last_run_at ? 'done ' + ago(a.last_run_at) : '—',
    h('span', {}, pill(...(AGENT_HEALTH[a.health] || ['mut', a.health])), h('div', { class: 'note' }, a.jobs_waiting ? n(a.jobs_waiting) + ' job' + (a.jobs_waiting === 1 ? '' : 's') + ' waiting since ' + when(a.waiting_since) : n(a.pipelines) + ' pipeline' + (a.pipelines === 1 ? '' : 's') + ' on it')),
    admin && !a.revoked_at ? h('span', { class: 'acts' },
      button('Rotate key', async () => { const done = await post(ws('/v1/agents/' + encodeURIComponent(a.name) + '/rotate'), { grace_minutes: 60 }); keep(done.token, 'New key for agent ' + a.name + ' (shown once; the old key keeps working for an hour)', 'Put it in the agent\u2019s token file. An agent started with --rotate-every-days renews its own key and needs no hand-over.'); route(); }, { small: true, out }),
      button('Revoke', async () => { if (confirm('Revoke agent ' + a.name + '? Its pipelines wait until they are moved.')) { await del(ws('/v1/agents/' + encodeURIComponent(a.name))); route(); } }, { small: true, danger: true, out })) : '']);
  const ename = input({ placeholder: 'acme-dc2', 'aria-label': 'Agent name' });
  const enrol = button('Create enrolment key', async () => {
    const done = await post(ws('/v1/agents/enrolments'), { name: ename.value.trim(), expires_minutes: 24 * 60 });
    keep(done.enrol_token, 'Enrolment key for agent ' + done.name + ' (shown once; works once; expires ' + when(done.expires_at) + ')',
      'Save it in a file on the agent\u2019s machine and start: pipeline-cli agent --server https://<this platform> --enrol-token-file <that file> --token-file <a new file>. The agent swaps it for its own key and writes that to the new file.');
    route();
  }, { primary: true, out });
  const pipe = select((pipes || []).map((p) => [p.name, p.name]), '', { 'aria-label': 'Pipeline' });
  const where = select([['', 'Zorvek cloud workers']].concat(live.map((a) => [a.name, 'Agent ' + a.name])), '', { 'aria-label': 'Runs on' });
  view.replaceChildren(
    page('Where it runs', 'Pipelines you build here run on Zorvek\u2019s workers, or as a program inside your own network.'),
    shown ? shownOnce(shown.title, shown.value, shown.hint) : null,
    out,
    h('div', { class: 'g2' },
      card(h('span', {}, 'Zorvek cloud workers'), pill('ok', 'Available'),
        note('Runs on the platform\u2019s workers. Secrets are read by the worker for this client only.'),
        h('div', { class: 'acts', style: 'gap:28px' },
          h('div', {}, h('div', { class: 'kl' }, 'Pipelines here'), h('div', { class: 'kp' }, n(cloud.length))),
          h('div', {}, h('div', { class: 'kl' }, 'Waiting'), h('div', { class: 'kp' }, n(cloudRuns.filter((r) => r.state === 'queued').length))),
          h('div', {}, h('div', { class: 'kl' }, 'Running'), h('div', { class: 'kp' }, n(cloudRuns.filter((r) => r.state === 'running').length))))),
      card('Your own agents',
        note('Run the same pipelines inside your network. The agent asks Zorvek for work, reads its secrets locally, and sends back status, counts, the run evidence and the lineage, never the rows. If Zorvek cannot be reached, the report is kept on the agent and sent later.'),
        rows.length ? table(['Agent', 'Host · version', 'Last heard', 'Last run', 'Health', ''], rows) : empty('No agents yet: every pipeline runs on Zorvek\u2019s workers.'))),
    admin ? card('Add an agent in your environment',
      h('ol', { style: 'margin:0 0 12px;padding-left:20px;color:var(--ink2);line-height:1.9' },
        h('li', {}, 'Create an enrolment key for the agent. It is shown once, works once, and expires in 24 hours.'),
        h('li', {}, 'Start the agent with that key. It swaps it for its own key and writes it to a private file.'),
        h('li', {}, 'The agent can renew its own key on a schedule; the old key keeps working briefly so nothing stops.'),
        h('li', {}, 'Choose the agent under \u201cRuns on\u201d in any pipeline.')),
      enrolments.length ? table(['Enrolment', 'Created', 'Expires', 'State', ''], enrolments.map((e) => [h('b', {}, e.name), ago(e.created_at), when(e.expires_at),
        pill(e.state === 'pending' ? 'info' : e.state === 'used' ? 'ok' : 'mut', e.state === 'pending' ? 'Waiting' : e.state === 'used' ? 'Redeemed' : e.state),
        e.state === 'pending' ? button('Withdraw', async () => { await del(ws('/v1/agents/enrolments/' + encodeURIComponent(e.id))); route(); }, { small: true, out }) : ''])) : null,
      h('div', { class: 'row', style: 'margin-top:12px' }, field('Agent name', ename), h('div', { style: 'flex:0 0 auto' }, enrol)),
      note('Enrolments, key renewals and revokes are recorded in the audit trail. No key is ever written to it.')) : null,
    card('Machines for sealed files',
      note('A sealed file is a pipeline or job with its secret values, encrypted so only one of these machines can open it. On the machine, run pipeline-cli machine init: the private key stays there, and you add the public key it prints here.'),
      machines.length ? table(['Machine', 'Key', 'Added', 'Sealed files', 'State', ''], machines.map((m) => [h('div', {}, h('b', {}, m.name), m.description ? h('div', { class: 'note' }, m.description) : null),
        h('span', { class: 'm' }, m.fingerprint), when(m.created_at), m.seals ? n(m.seals) + ', last ' + ago(m.last_sealed_at) : '—', pill(m.state === 'active' ? 'ok' : 'mut', m.state === 'active' ? 'Active' : 'Revoked'),
        admin && m.state === 'active' ? button('Revoke', async () => { if (confirm('Revoke machine ' + m.name + '? No new sealed file is made for it. Files it already has stay readable there until they expire: rotate their secrets.')) { await del(ws('/v1/machines/' + encodeURIComponent(m.name))); route(); } }, { small: true, danger: true, out }) : '']))
        : empty('No machines yet.'),
      admin ? machineForm(out) : null),
    can('engineer') && (pipes || []).length ? card('Choose where a pipeline runs',
      h('div', { class: 'row' }, field('Pipeline', pipe), field('Runs on', where), h('div', { style: 'flex:0 0 auto' }, button('Save', async () => { await put(ws('/v1/pipelines/' + encodeURIComponent(pipe.value) + '/runs-on'), { agent: where.value || null }); out.replaceChildren(msg('ok', pipe.value + ' now runs on ' + (where.value ? 'agent ' + where.value : 'Zorvek\u2019s workers') + '.')); }, { primary: true, out }))),
      note('A run that is already going finishes where it is. A pipeline on an agent waits while that agent is offline, and the Overview says so after ten minutes.')) : null);
}

function machineForm(out) {
  const name = input({ placeholder: 'migration-laptop', 'aria-label': 'Machine name' });
  const key = input({ placeholder: 'zvk1:…', 'aria-label': 'Public key' });
  const about = input({ placeholder: 'Optional', 'aria-label': 'Description' });
  return h('div', { class: 'row', style: 'margin-top:12px' }, field('Machine name', name), field('Public key', key), field('Description', about),
    h('div', { style: 'flex:0 0 auto' }, button('Add machine', async () => {
      const done = await put(ws('/v1/machines/' + encodeURIComponent(name.value.trim())), { public_key: key.value.trim(), description: about.value.trim() || null });
      out.replaceChildren(msg('ok', 'Added machine ' + done.name + ' (key ' + done.fingerprint + ').'));
      route();
    }, { primary: true, out })));
}

// --- Data quality ----------------------------------------------------------------------------------

async function qualityScreen() {
  const [results, failed, changes, unusual] = await Promise.all([get(ws('/v1/quality/results?limit=50')), get(ws('/v1/quality/failed?status=open&limit=200')), settle(get(ws('/v1/schema-changes'))), settle(get(ws('/v1/quality/anomalies?open=true&limit=50')))]);
  // Learned from each dataset's own runs (E38-5): no rule to write.
  const KIND = { volume: 'Rows written', nulls: 'Nulls', late: 'Late' };
  const anomalies = (unusual && unusual.anomalies) || [];
  const done = results.runs.filter((r) => r.state === 'succeeded');
  // The latest run of each pipeline says how clean it is now.
  const latest = {};
  done.forEach((r) => { if (!latest[r.pipeline]) latest[r.pipeline] = r; });
  const now = Object.values(latest);
  const checked = now.reduce((a, r) => a + r.rules.reduce((b, x) => b + x.checked, 0), 0);
  const failedRows = now.reduce((a, r) => a + r.rules.reduce((b, x) => b + x.failed, 0), 0);
  const setAside = now.reduce((a, r) => a + (r.quarantined_by_rules || 0), 0);
  const breaking = results.rules.filter((x) => x.latest != null && x.latest < 1);
  const out = h('div', {});
  const engineer = can('engineer');
  const pipelineOf = (source) => source.replace(/^pipeline:/, '');
  const byRule = {};
  failed.records.forEach((r) => {
    const key = r.source + '|' + r.rules.map((x) => x.message).join(', ');
    (byRule[key] = byRule[key] || { source: r.source, rule: r.rules.map((x) => x.message).join(', '), rows: [] }).rows.push(r);
  });
  const groups = Object.values(byRule);
  const dismiss = (group) => button('Dismiss', async () => {
    const reason = prompt('Why are these rows dismissed? The note is kept with them.');
    if (!reason || !reason.trim()) return;
    for (const r of group.rows) await post(ws('/v1/quality/failed/' + r.id + '/dismiss'), { note: reason.trim() });
    route();
  }, { small: true, out });
  const rerun = (group) => (group.source.startsWith('pipeline:') && can('operator') ? button('Run again', async () => {
    const job = await post(ws('/v1/pipelines/' + encodeURIComponent(pipelineOf(group.source)) + '/runs'), { parameters: {} });
    location.hash = '#/runs/' + job.id;
  }, { small: true, out }) : null);
  const samples = h('div', {});
  view.replaceChildren(
    page('Data quality', 'The rules in your pipelines, the rows that failed them, and changes in the sources. Failed values are kept masked.'),
    out,
    h('div', { class: 'g4' },
      kpi('Rows checked', compact(checked), 'latest run of ' + now.length + ' pipeline' + (now.length === 1 ? '' : 's')),
      kpi('Rows failing a rule', compact(failedRows), checked ? (Math.round((1 - failedRows / Math.max(1, checked)) * 1000) / 10) + '% passed' : 'no rules ran', failedRows ? 'warn' : 'ok'),
      kpi('Rows set aside', compact(setAside), n(failed.counts.open || 0) + ' open to review', setAside ? 'warn' : 'ok'),
      kpi('Rules failing now', n(breaking.length), breaking.length ? breaking.slice(0, 2).map((x) => x.rule).join(', ') : 'all passing', breaking.length ? 'bad' : 'ok')),
    h('div', { class: 'g2' },
      card('Failed rows', groups.length ? table(['Pipeline · source', 'Rule', 'Rows', ''], groups.map((g) => ({ g, cells: [pipelineOf(g.source), g.rule, n(g.rows.length), h('span', { class: 'acts' }, rerun(g), engineer ? dismiss(g) : null)] })),
        (r) => samples.replaceChildren(card('Rows set aside by ' + r.g.rule + ' in ' + pipelineOf(r.g.source), table(Object.keys(r.g.rows[0].attributes).slice(0, 8), r.g.rows.slice(0, 20).map((x) => Object.values(x.attributes).slice(0, 8).map((v) => h('span', { class: 'm' }, String(v))))), note('Values are masked. Fix the data at the source, then run the pipeline again.'))))
        : empty('No rows are waiting.'), groups.length ? note('Open a row to see the masked values.') : null),
      card('Source changes', changes && changes.length ? table(['Change', 'Affects', 'Status', ''], changes.map((c) => [c.kind.replace(/_/g, ' ') + ' · ' + c.column + ((c.from || c.to) ? ' (' + (c.from || '') + (c.from && c.to ? ' → ' : '') + (c.to || '') + ')' : ''), c.dataset, pill(c.kind.includes('removed') || c.kind.includes('type') ? 'bad' : 'warn', 'Seen ' + ago(c.seen_at)),
        engineer ? button('Reviewed', async () => { await post('/v1/schema-changes/' + c.id + '/dismiss', ''); route(); }, { small: true, out }) : ''])) : empty('No column changes since the last review.'))),
    samples,
    card('Unusual runs', anomalies.length ? table(['What', 'Dataset', 'Seen', 'Expected', 'When', ''], anomalies.map((x) => [pill(x.kind === 'late' ? 'warn' : 'bad', KIND[x.kind] || x.kind), x.dataset + (x.column ? ' · ' + x.column : ''),
      x.kind === 'nulls' ? (Math.round(x.value * 1000) / 10) + '%' : x.kind === 'late' ? (Math.round(x.value * 10) / 10) + ' h' : n(x.value),
      x.kind === 'nulls' ? 'at most ' + (Math.round(x.expected[1] * 1000) / 10) + '%' : x.kind === 'late' ? 'within ' + (Math.round(x.expected[1] * 10) / 10) + ' h' : n(Math.round(x.expected[0])) + ' to ' + n(Math.round(x.expected[1])),
      ago(x.found_at), can('operator') ? button('Seen', async () => { await post(ws('/v1/quality/anomalies/' + x.id + '/ack'), ''); route(); }, { small: true, out }) : ''])) : empty('Nothing unusual. Each dataset is compared with its own last runs once it has five.')),
    card('Rules by pipeline', results.rules.length ? table(['Pipeline', 'Rule', 'Passed, latest run', 'Trend', 'Runs'], results.rules.map((x) => [h('b', {}, x.pipeline), x.rule, x.latest == null ? '–' : h('div', { class: 'bar' }, h('span', { class: 'tr' }, h('i', { style: 'width:' + Math.round(x.latest * 100) + '%' })), Math.round(x.latest * 1000) / 10 + '%'),
      pill(x.direction === 'worsening' ? 'bad' : x.direction === 'improving' ? 'ok' : 'mut', x.direction), n(x.runs)]))
      : empty('No pipeline has quality rules yet. ', can('engineer') ? h('a', { href: '#/builder' }, 'Add a quality gate in the builder.') : null)),
    results.runs.some((r) => r.state === 'failed') ? card('Runs that failed', table(['Run', 'Pipeline', 'When', 'Error'], results.runs.filter((r) => r.state === 'failed').slice(0, 10).map((r) => ({ id: r.job, cells: ['#' + r.job, r.pipeline, ago(r.finished_at), (r.error || '').slice(0, 140)] })), (r) => { location.hash = '#/runs/' + r.id; })) : null);
}

// --- Approvals and requests --------------------------------------------------------------------------

async function governanceScreen() {
  const out = h('div', {});
  const admin = can('admin');
  const approvals = await section('Waiting for approval', async () => {
    const a = await get(ws('/v1/approvals'));
    const decide = (path, approve) => button(approve ? 'Approve' : 'Reject', async () => { await post(path, { approve }); route(); }, { small: true, primary: approve, out });
    const rows = a.backfills.map((x) => ['Backfill of ' + x.pipeline + ' from ' + x.range_from + ' to ' + (x.range_to || 'now') + ' · ' + x.reason, x.requested_by, h('span', { class: 'acts' }, decide('/v1/backfills/' + x.id + '/decision', true), decide('/v1/backfills/' + x.id + '/decision', false))])
      .concat(a.exports.map((x) => ['Export with personal data (' + x.format + ') · ' + x.reason, x.requested_by, h('span', { class: 'acts' }, decide(ws('/v1/exports/' + x.id + '/decision'), true), decide(ws('/v1/exports/' + x.id + '/decision'), false))]));
    return card('Waiting for approval', rows.length ? table(['What', 'Asked by', ''], rows) : empty('Nothing is waiting.'), note('Someone other than the person who asked decides each one.'));
  });
  const requests = await section('Privacy requests', async () => {
    const r = await get(ws('/v1/subject-requests?limit=50'));
    const kind = select([['access', 'Access (show what is held)'], ['erasure', 'Erasure']], 'access', { 'aria-label': 'Kind' });
    const subject = input({ placeholder: 'id of the person in the data', 'aria-label': 'Person id' });
    const reason = input({ placeholder: 'how the request arrived', 'aria-label': 'Reason' });
    const add = button('Take in request', async () => { await post(ws('/v1/subject-requests'), { kind: kind.value, customer: subject.value.trim(), reason: reason.value.trim(), due_days: 30 }); route(); }, { primary: true, out });
    const state = (x) => pill(x.overdue ? 'bad' : x.state === 'pending' ? 'warn' : x.state === 'rejected' || x.state === 'failed' ? 'bad' : 'ok', x.overdue ? 'Overdue' : x.state);
    const acts = (x) => (!admin ? '' : h('span', { class: 'acts' },
      x.state === 'pending' ? [button('Approve', async () => { await post(ws('/v1/subject-requests/' + x.id + '/decide'), { approve: true }); route(); }, { small: true, primary: true, out }), button('Reject', async () => { await post(ws('/v1/subject-requests/' + x.id + '/decide'), { approve: false }); route(); }, { small: true, out })] : null,
      x.state === 'pending' || x.state === 'approved' ? button('Cancel', async () => { await post(ws('/v1/subject-requests/' + x.id + '/cancel')); route(); }, { small: true, out }) : null));
    return card('Privacy requests', r.requests.length ? table(['Type', 'Received', 'Due', 'Status', ''], r.requests.map((x) => [x.kind, when(x.created_at), x.days_left == null ? '' : x.days_left + ' days', state(x), acts(x)])) : empty('No requests.'),
      admin ? h('details', { style: 'margin-top:12px' }, h('summary', {}, 'Take in a request'), h('div', { class: 'row', style: 'margin-top:10px' }, field('Kind', kind), field('Person', subject), field('Reason', reason), h('div', { style: 'flex:0 0 auto' }, add))) : null);
  });
  const retention = await section('Retention', async () => {
    const r = await get(ws('/v1/retention'));
    return card('Retention', table(['Kind of data', 'Kept for', 'Last clean-up'], r.classes.map((c) => {
      const days = input({ type: 'number', min: '1', max: '3650', value: c.days == null ? '' : String(c.days), placeholder: 'forever', 'aria-label': 'Days to keep ' + c.label, style: 'width:7em' });
      return [c.label, admin ? h('span', { class: 'acts' }, days, button('Save', async () => { if (days.value.trim()) await put(ws('/v1/retention/' + c.class), { days: Number(days.value) }); else await post(ws('/v1/retention/' + c.class + '/clear')); route(); }, { small: true, out })) : (c.days == null ? 'forever' : c.days + ' days'),
        c.last_run ? when(c.last_run.at) + ' · ' + n(c.last_run.removed) + ' removed' : 'never'];
    })), note('Older data is removed about once a day. The audit trail is never removed.'));
  });
  view.replaceChildren(page('Approvals and requests', 'Decisions that need a second person, requests from the people the data is about, and how long data is kept.'), out, h('div', { class: 'g2' }, approvals, requests), retention);
}

// --- Team and API keys -------------------------------------------------------------------------------

async function accessScreen() {
  const out = h('div', {});
  const admin = can('admin');
  let shown = null;
  try { shown = JSON.parse(sessionStorage.getItem('cdp-shown') || 'null'); sessionStorage.removeItem('cdp-shown'); } catch (e) { shown = null; }
  const oidc = await oidcInfo();
  const signIn = !token ? 'Local, no sign-in' : /^cdpk_/.test(token) ? 'API key' : oidc ? 'Organisation account' : 'Access token';
  const keys = await section('API keys', async () => {
    const base = '/v1/accounts/' + encodeURIComponent(WORKSPACE) + '/keys';
    const list = (await get(base)).keys;
    const kname = input({ placeholder: 'nightly load', 'aria-label': 'Key name' });
    const krole = select(['viewer', 'operator', 'engineer'], 'operator', { 'aria-label': 'Key role' });
    const days = input({ type: 'number', min: '1', max: '3650', placeholder: 'no expiry', 'aria-label': 'Expires in days' });
    const make = button('Create key', async () => {
      const body = { name: kname.value.trim(), role: krole.value };
      if (days.value.trim()) body.expires_in_days = Number(days.value);
      const done = await post(base, body);
      try { sessionStorage.setItem('cdp-shown', JSON.stringify({ title: 'New key ' + done.id + ' (shown once, copy it now)', value: done.key, hint: 'Sign in with it on this page, or send it as a Bearer token to the API. It works for this client only.' })); } catch (e) { /* ignore */ }
      route();
    }, { primary: true, out });
    const stateOf = (k) => (k.revoked_at ? ['mut', 'Revoked'] : k.expires_at && new Date(k.expires_at) < new Date() ? ['bad', 'Expired'] : k.expires_at ? ['ok', 'Expires ' + when(k.expires_at)] : ['ok', 'No expiry']);
    return card('API keys', list.length ? table(['Key', 'Name', 'Role', 'Expires', ''], list.map((k) => [h('span', { class: 'm' }, k.id), k.name, k.role, pill(...stateOf(k)),
      !k.revoked_at ? button('Revoke', async () => { await del(base + '/' + encodeURIComponent(k.id)); route(); }, { small: true, danger: true, out }) : ''])) : empty('No keys yet.'),
    h('div', { class: 'row', style: 'margin-top:12px' }, field('Name', kname), field('Role', krole), field('Expires in days', days), h('div', { style: 'flex:0 0 auto' }, make)));
  });
  const configFile = h('input', { type: 'file', accept: '.json', 'aria-label': 'Configuration file' });
  const preview = h('div', {});
  const readFile = async () => { if (!configFile.files.length) throw new Error('Choose an exported configuration file.'); return JSON.parse(await configFile.files[0].text()); };
  const showReport = (r, applied) => preview.replaceChildren(card(applied ? 'Applied' : 'What would change', h('pre', { class: 'doc' }, JSON.stringify(r, null, 2))));
  view.replaceChildren(
    page('Team and API keys', 'Who can see, build or administer in this workspace, and the keys that programs use.'),
    shown ? shownOnce(shown.title, shown.value, shown.hint) : null,
    out,
    h('div', { class: 'g2' },
      card('Team', table(['Person', 'Role', 'Sign-in'], [[h('b', {}, me.subject + ' (you)'), pill(me.role === 'admin' ? 'plan' : me.role === 'engineer' ? 'info' : 'mut', me.role), signIn]]),
        note('Viewer reads. Operator runs and pauses pipelines. Engineer builds pipelines and connections. Admin manages keys, agents and approvals.'),
        note('People sign in with your organisation\u2019s identity provider, or with a key from this page. A list of everyone who has signed in is not shown here yet.')),
      admin ? keys : card('API keys', note('Making and revoking keys needs the admin role.'))),
    can('engineer') ? card('Configuration as code', note('Export this workspace\u2019s connections as a file, review it in Git, and apply it back. Applying shows what would change first.'),
      h('div', { class: 'acts' },
        button('Export', async () => { const c = await get(ws('/v1/config/export')); download('zorvek-config-' + WORKSPACE + '.json', JSON.stringify(c, null, 2), 'application/json'); }, { out }),
        configFile,
        button('Preview changes', async () => { showReport(await post(ws('/v1/config/apply'), Object.assign(await readFile(), { dry_run: true })), false); }, { out: preview }),
        button('Apply', async () => { if (!confirm('Apply this configuration to ' + WORKSPACE + '?')) return; showReport(await post(ws('/v1/config/apply'), Object.assign(await readFile(), { dry_run: false })), true); }, { primary: true, out: preview })),
      preview) : null);
}

// --- Datasets (opened from a pipeline's lineage) --------------------------------------------------------

async function datasetScreen(id) {
  const [d, graph] = await Promise.all([get(ws('/v1/datasets/' + id)), get(ws('/v1/datasets/' + id + '/lineage'))]);
  const writers = [...new Set(graph.edges.map((e) => e.pipeline))];
  view.replaceChildren(page(d.name, d.connector + ' · ' + d.namespace),
    card('About', table(['', ''], [['Written or read by', writers.length ? h('span', { class: 'acts' }, writers.map((p) => h('a', { href: '#/pipelines/' + encodeURIComponent(p.replace(/^[^/]+\//, '')) }, p))) : '—'], ['Owner', d.owner || '—'], ['Description', d.description || '—'], ['Last seen', when(d.last_seen)]])),
    d.schema ? card('Columns', table(['Column', 'Type', 'Classification'], d.schema.map((c) => [h('span', { class: 'm' }, c.name), c.type, ((d.classification || {})[c.name] || []).join(', ')]))) : null);
}

// ================================================================================================
// PLATFORM ADMIN
// ================================================================================================

// What the client's runs did each day (E38-4), from the platform's daily usage records.
async function usageScreen() {
  const u = await get(ws('/v1/usage'));
  const days = u.days || [];
  const sum = (k) => days.reduce((a, d) => a + (d[k] || 0), 0);
  const most = Math.max(1, ...days.map((d) => d.rows_written || 0));
  const bar = (d) => h('div', { title: n(d.rows_written) + ' rows written', style: 'height:8px;min-width:1px;background:var(--brand);width:' + Math.round(100 * (d.rows_written || 0) / most) + '%' });
  const hours = (s) => (s / 3600).toFixed(s >= 36000 ? 0 : 1) + ' h';
  view.replaceChildren(
    page('Usage', 'What your runs did each day, ' + u.from + ' to ' + u.to + ' (UTC). A run counts on the day it finished; today fills in as runs finish.'),
    h('div', { class: 'g4' }, kpi('Runs', n(sum('runs')), sum('failed') ? sum('failed') + ' failed' : 'none failed', sum('failed') ? 'warn' : 'ok'),
      kpi('Rows read', n(sum('rows_read'))), kpi('Rows written', n(sum('rows_written'))), kpi('Run time', hours(sum('run_seconds')))),
    card('By day', days.length ? table(['Day', 'Runs', 'Failed', 'Rows read', 'Rows written', 'Run time', ''],
      days.slice().reverse().map((d) => [d.day, n(d.runs), n(d.failed), n(d.rows_read), n(d.rows_written), hours(d.run_seconds), bar(d)])) : note('No runs finished in these days.')));
}

// A client's own company sign-in (E37-4, E37-11): its provider, audience, groups and the claim that
// names a person. Saving reaches the provider first, so a wrong issuer is refused at once.
async function signInSetup(a, box) {
  const enc = encodeURIComponent(a.id);
  const now = await get('/v1/accounts/' + enc + '/identity');
  const out = h('div', {});
  const issuer = input({ placeholder: 'https://login.microsoftonline.com/<tenant>/v2.0', value: now ? now.issuer : '' });
  const audience = input({ placeholder: 'zorvek', value: now ? now.audience : '' });
  const rolesClaim = input({ placeholder: 'groups', value: now ? now.roles_claim : 'groups' });
  const nameClaim = input({ placeholder: 'email', value: now ? now.name_claim : 'email' });
  const clientId = input({ placeholder: 'the application id at the provider', value: now && now.client_id ? now.client_id : '' });
  const map = h('textarea', { class: 'in', rows: '4', placeholder: 'zorvek-viewers=viewer\nzorvek-operators=operator\nzorvek-engineers=engineer' });
  map.value = now ? now.role_map.map((m) => m.value + '=' + m.role).join('\n') : '';
  const roleMap = () => map.value.split('\n').map((l) => l.trim()).filter(Boolean).map((l) => { const at = l.lastIndexOf('='); return { value: l.slice(0, at).trim(), role: l.slice(at + 1).trim() }; });
  box.replaceChildren(card('Company sign-in for ' + (a.name || a.id),
    note('People of ' + a.id + ' sign in with their company accounts. They work only in ' + a.id + ', at most as engineer, and the audit log names each person. Register Zorvek at the provider as a public client with redirect URI ' + location.origin + '/console.'),
    h('div', { class: 'g2' }, field('Issuer', issuer, 'exactly as the tokens name it (iss)'), field('Audience', audience, 'the aud the tokens carry'),
      field('Groups claim', rolesClaim), field('Name claim', nameClaim, 'email, preferred_username, ...'),
      field('Console client id', clientId, 'for sign-in from the console; leave empty for API tokens only'),
      field('Groups and roles', map, 'one per line: group=viewer, operator or engineer')),
    h('div', { class: 'acts', style: 'margin-top:12px' },
      button('Save', async () => {
        await put('/v1/accounts/' + enc + '/identity', { issuer: issuer.value.trim(), audience: audience.value.trim(), roles_claim: rolesClaim.value.trim(), name_claim: nameClaim.value.trim(), client_id: clientId.value.trim() || null, role_map: roleMap() });
        out.replaceChildren(msg('ok', 'Saved. People of ' + a.id + ' can sign in with their organisation id, ' + a.id + '.'));
      }, { primary: true, out }),
      now ? button('Remove', async () => { if (!confirm('Remove the company sign-in of ' + a.id + '? Its people can no longer sign in this way.')) return; await del('/v1/accounts/' + enc + '/identity'); route(); }, { danger: true, out }) : null,
      button('Close', async () => { box.replaceChildren(); })),
    out));
  issuer.focus();
}

async function clientsScreen() {
  const accounts = await get('/v1/accounts');
  const out = h('div', {});
  const active = accounts.filter((a) => a.status === 'active');
  const sum = (k) => accounts.reduce((a, x) => a + ((x.usage || {})[k] || 0), 0);
  const id = input({ placeholder: 'acme', 'aria-label': 'Client id' });
  const name = input({ placeholder: 'Acme Retail', 'aria-label': 'Client name' });
  const createBox = h('div', {});
  const create = button('Create client', async () => { await post('/v1/accounts', { id: id.value.trim(), name: name.value.trim() }); await buildSwitcher(); route(); }, { primary: true, out });
  const act = (a, verb, label, danger) => button(label, async () => { if (verb === 'archive' && !confirm('Archive ' + a.id + '? Its schedules stop and it can no longer sign in.')) return; await post('/v1/accounts/' + encodeURIComponent(a.id) + '/' + verb); await buildSwitcher(); route(); }, { small: true, danger, out });
  const limit = (a) => {
    const u = a.usage || {};
    const box = (key, label, width) => input({ type: 'number', min: '1', value: a[key] == null ? '' : String(a[key]), placeholder: 'none', 'aria-label': label + ' for ' + a.id, title: label, style: 'width:' + width });
    const running = box('max_concurrent_runs', 'Runs at once', '5em');
    const waiting = box('max_queued_runs', 'Runs waiting', '5em');
    const rows = box('max_rows_per_day', 'Rows a day', '8em');
    const value = (b) => (b.value.trim() === '' ? null : Number(b.value));
    return h('div', {},
      h('span', { class: 'acts' }, n(u.running || 0) + ' of', running, n(u.queued || 0) + ' waiting of', waiting),
      h('span', { class: 'acts', style: 'margin-top:4px' }, n(u.rows_24h || 0) + ' rows in 24 h of', rows,
        button('Set', async () => { await put('/v1/accounts/' + encodeURIComponent(a.id) + '/limits', { max_concurrent_runs: value(running), max_queued_runs: value(waiting), max_rows_per_day: value(rows) }); route(); }, { small: true, out })));
  };
  view.replaceChildren(
    page('Clients', 'Each client has its own workspace, connections, secrets, keys and limits. Nothing is shared between them.',
      button('Export usage (CSV)', async () => { const r = await call('GET', '/v1/usage/export', null, true); download('usage.csv', await r.text()); }, { out }),
      button('Create client', async () => { createBox.replaceChildren(card('New client', h('div', { class: 'row' }, field('Id', id, 'lower-case letters, digits, - or _'), field('Name', name), h('div', { style: 'flex:0 0 auto' }, create)))); id.focus(); }, { primary: true })),
    createBox, out,
    h('div', { class: 'g4' }, kpi('Active clients', n(active.length)), kpi('Pipelines (all)', n(sum('pipelines'))), kpi('Runs, last 24 h (all)', n(sum('runs_24h')), sum('failed_24h') ? sum('failed_24h') + ' failed' : 'none failed', sum('failed_24h') ? 'warn' : 'ok'),
      kpi('Suspended', n(accounts.filter((a) => a.status === 'suspended').length))),
    card(null, table(['Client', 'Pipelines', 'Runs, 24 h', 'Limits (empty: none)', 'Runs on', 'State', ''], accounts.map((a) => {
      const u = a.usage || {};
      return [h('div', {}, h('b', {}, a.name || a.id), h('div', { class: 'note m' }, a.id)), n(u.pipelines), n(u.runs_24h) + (u.failed_24h ? ' (' + u.failed_24h + ' failed)' : ''), limit(a),
        u.agents ? 'Cloud and ' + u.agents + ' agent' + (u.agents === 1 ? '' : 's') : 'Zorvek cloud',
        pill(a.status === 'active' ? 'ok' : a.status === 'suspended' ? 'warn' : 'mut', a.status === 'suspended' ? 'Suspended' : a.status === 'active' ? 'Active' : 'Archived'),
        h('span', { class: 'acts' },
          a.status === 'active' ? button('Open', async () => { setWorkspace(a.id, '#/overview'); }, { small: true }) : null,
          a.status === 'active' && a.id !== 'default' ? button('Sign-in', async () => { await signInSetup(a, createBox); }, { small: true, out }) : null,
          a.status === 'active' && a.id !== 'default' ? act(a, 'suspend', 'Suspend') : null,
          a.status === 'suspended' ? act(a, 'resume', 'Resume') : null,
          a.status !== 'archived' && a.id !== 'default' ? act(a, 'archive', 'Archive', true) : null)];
    }))),
    note('A suspended client\u2019s schedules are paused and its waiting runs hold. Runs at once is how many of its runs the workers take together.'));
}

async function fleetScreen() {
  const f = await get('/v1/fleet');
  const q = f.queue;
  const offline = f.agents.filter((a) => a.health === 'offline' && !a.revoked_at);
  const liveAgents = f.agents.filter((a) => !a.revoked_at);
  const failedShare = q.finished_24h ? Math.round((q.failed_24h / q.finished_24h) * 1000) / 10 : 0;
  const busyWorkers = f.workers.filter((w) => w.running > 0).length;
  const rows = f.workers.map((w) => [h('span', { class: 'm' }, w.name), 'Cloud worker', 'Zorvek', n(w.running), ago(w.last_heartbeat_at || w.last_run_started_at),
    pill(w.running ? 'info' : 'ok', w.running ? 'Running' : 'Idle · ' + n(w.runs_24h) + ' run' + (w.runs_24h === 1 ? '' : 's') + ' in 24 h')])
    .concat(liveAgents.map((a) => [h('span', { class: 'm' }, a.name), 'Client agent', clientNames[a.workspace] || a.workspace, n(a.running), ago(a.last_seen_at), pill(...(AGENT_HEALTH[a.health] || ['mut', a.health]))]));
  view.replaceChildren(
    page('Workers and agents', 'The machines that run pipelines for all clients, and the agents clients run themselves.'),
    h('div', { class: 'g4' },
      kpi('Cloud workers', n(f.workers.length), f.workers.length ? busyWorkers + ' running now' : 'none ran in 7 days', f.workers.length ? 'ok' : 'warn'),
      kpi('Jobs waiting', n(q.waiting), q.oldest_waiting_since ? 'oldest ' + ago(q.oldest_waiting_since).replace(' ago', '') : 'nothing waiting', q.waiting ? 'warn' : 'ok'),
      kpi('Client agents', n(liveAgents.length), offline.length ? offline.length + ' offline' : 'none offline', offline.length ? 'warn' : 'ok'),
      kpi('Failed in 24 h', failedShare + '%', n(q.failed_24h) + ' of ' + n(q.finished_24h) + ' run' + (q.finished_24h === 1 ? '' : 's'), failedShare > 5 ? 'bad' : 'ok')),
    card('Fleet', rows.length ? table(['Name', 'Kind', 'Belongs to', 'Running', 'Seen', 'State'], rows) : empty('Nothing has run yet.'),
      note('A cloud worker is known by the runs it takes, so a worker that has taken no run for seven days is not listed.')));
  timer = setTimeout(route, 15000);
}

async function platformScreen() {
  const [s, audit, ready] = await Promise.all([get('/v1/platform/settings'), settle(get('/v1/audit?limit=40')), settle(fetch('/readyz').then((r) => r.ok))]);
  const yes = (on, text, off) => pill(on ? 'ok' : 'mut', on ? text : off);
  view.replaceChildren(
    page('Platform settings', 'Sign-in, secret storage, health and the audit trail for the whole installation. Values that are secrets are never shown.'),
    h('div', { class: 'g2' },
      card('Health', table(['', ''], [
        ['API', pill('ok', 'Answering')],
        ['Control database', ready ? pill('ok', 'Ready') : pill('bad', 'Not ready')],
        ['Client separation in the database', s.control_database.isolation_enforced ? pill('ok', 'Enforced by row-level security') : pill('bad', 'Not enforced: the platform connects as a superuser')],
        ['Version', s.version]])),
      card('Connections to other systems', table(['', ''], [
        ['Secret manager', s.secret_store.configured ? h('span', {}, s.secret_store.kind + ' at ', h('span', { class: 'm' }, s.secret_store.host), ' ', yes(s.secret_store.writes_enabled, 'console can write', 'read only')) : pill('warn', 'Not set up: secrets come from the environment')],
        ['Sign-in', s.sign_in.organisation_accounts ? h('span', {}, 'Organisation accounts through ', h('span', { class: 'm' }, (s.sign_in.authorization_endpoint || '').split('/').slice(0, 3).join('/'))) : pill('mut', 'Keys only')],
        ['Alerts by webhook', yes(s.notifications.webhook, 'On', 'Off')],
        ['Alerts by email', yes(s.notifications.email, 'On', 'Off')],
        ['Second approver for exports and erasures', yes(s.approvals.second_approver_required, 'Required', 'Not required')],
        ['Every workspace needs a client account', yes(s.customer_accounts_required, 'Yes', 'No')]]))),
    card('Audit trail', audit && audit.length ? table(['When', 'Who', 'Did what', 'On', 'Result'], audit.map((a) => [when(a.at), a.actor + (a.role ? ' (' + a.role + ')' : ''), a.action + (a.detail ? ' · ' + a.detail : ''), h('span', { class: 'm' }, a.resource), pill(a.outcome === 'succeeded' || a.outcome === 'allowed' ? 'ok' : 'bad', a.outcome)])) : empty('No entries.'),
      note('Every change and every read of personal data is recorded here, chained so that a removed entry shows.')));
}

// --- Appearance (E36-32) ------------------------------------------------------------------------

const MENU_NAMES = { 'side-dark': 'Side menu, dark', 'side-light': 'Side menu, light', top: 'Across the top', rail: 'Icon rail' };
const DENSITY_NAMES = { compact: 'Compact (32 px rows)', regular: 'Regular (40 px rows)', comfortable: 'Comfortable (48 px rows)' };
const CORNER_NAMES = { square: 'Square (0 px)', crisp: 'Crisp (2 px)' };
const LOOK_NAMES = { theme: 'Theme', font: 'Font', accent: 'Accent colour', menu: 'Menu', density: 'Density', corners: 'Corners' };

// The form for one look: theme cards, then the other settings. `start` is the look to begin from;
// `locked` the settings that cannot change; every change previews on the page at once.
function lookForm(start, choices, locked, onchange) {
  const look = { ...start };
  const box = h('div', { class: 'form' });
  const draw = () => {
    const t = THEMES[look.theme];
    const pick = (key, names, values) => {
      const sel = select(values.map((v) => [v, names[v] || v]), look[key], { 'aria-label': LOOK_NAMES[key] });
      sel.disabled = locked.includes(key);
      sel.onchange = () => { look[key] = sel.value; changed(); };
      return field(LOOK_NAMES[key] + (sel.disabled ? ' (set by the platform)' : ''), sel);
    };
    const cards = h('div', { class: 'themes', role: 'group', 'aria-label': 'Theme' }, choices.themes.map((c) => {
      const th = THEMES[c.id];
      const sw = h('span', { class: 'sw', 'aria-hidden': 'true' }, [th.colors.navBg, th.colors.bg, th.colors.surface, th.colors.accent].map((col) => h('i', { style: 'background:' + col })));
      const b = h('button', { type: 'button', class: 'theme', 'aria-pressed': String(look.theme === c.id), disabled: locked.includes('theme') }, sw, h('b', { style: 'padding:0 12px' }, th.name), h('span', {}, th.about));
      b.onclick = () => { look.theme = c.id; look.font = th.font; look.menu = th.menu; look.accent = th.colors.accent; changed(); };
      return b;
    }));
    const chips = h('div', { class: 'chips', role: 'group', 'aria-label': 'Accent colour' }, t.accents.map((a) => {
      const c = h('button', { type: 'button', class: 'chip', style: 'background:' + a, 'aria-label': 'Accent ' + a, 'aria-pressed': String(look.accent === a), title: a, disabled: locked.includes('accent') });
      c.onclick = () => { look.accent = a; changed(); };
      return c;
    }));
    const own = input({ value: look.accent || '', placeholder: '#rrggbb', 'aria-label': 'Your own accent colour', style: 'max-width:140px' });
    const ownNote = h('div', { class: 'hint' });
    own.disabled = locked.includes('accent');
    own.oninput = () => {
      const v = own.value.trim().toLowerCase();
      if (!/^#[0-9a-f]{6}$/.test(v)) { ownNote.textContent = 'Write a colour as #rrggbb.'; return; }
      const worst = Math.min(ratio(v, t.colors.surface), ratio(v, t.colors.bg), ratio(onColor(v), v));
      if (worst < 4.5) { ownNote.textContent = 'Not readable enough on ' + t.name + ': ' + worst.toFixed(1) + ':1, and links and buttons need 4.5:1.'; return; }
      ownNote.textContent = 'Readable: ' + worst.toFixed(1) + ':1 at worst.';
      look.accent = v; onchange({ ...look });
    };
    box.replaceChildren(cards,
      h('div', {}, h('span', { class: 'fl' }, 'Accent colour' + (locked.includes('accent') ? ' (set by the platform)' : '')), chips, h('div', { class: 'row', style: 'margin-top:8px' }, h('div', { style: 'flex:0 0 auto' }, own), h('div', {}, ownNote))),
      h('div', { class: 'row' },
        pick('font', Object.fromEntries(Object.entries(choices.fonts).map(([k, f]) => [k, f.name])), Object.keys(choices.fonts)),
        pick('menu', MENU_NAMES, choices.menus), pick('density', DENSITY_NAMES, choices.densities), pick('corners', CORNER_NAMES, choices.corners)));
  };
  const changed = () => { draw(); onchange({ ...look }); };
  draw();
  box.look = () => ({ ...look });
  return box;
}

async function appearanceScreen(wsId) {
  const got = await get('/v1/appearance?workspace=' + encodeURIComponent(wsId));
  const platform = wsId === 'default';
  const out = h('div');
  const locks = platform ? [] : got.locks;
  const intro = platform
    ? 'How the admin console looks, what every client starts from, and what clients may not change. Every theme keeps thin type, sharp corners and AA contrast.'
    : 'How this console looks for everyone in ' + (clientNames[wsId] || wsId) + '. Every theme keeps thin type, sharp corners and AA contrast.';
  const mine = lookForm(got.effective, got.choices, got.can_change ? locks : ['theme', 'font', 'accent', 'menu', 'density', 'corners'], (look) => applyLook(look));
  const parts = [page('Appearance', intro), card(platform ? 'The admin console' : 'This client', mine)];
  let defaults = null;
  const lockBoxes = {};
  if (platform) {
    const start = { theme: 'graphite', density: 'regular', corners: 'crisp', ...got.client_defaults };
    const t = THEMES[start.theme];
    start.font = start.font || t.font; start.menu = start.menu || t.menu; start.accent = start.accent || t.colors.accent;
    defaults = lookForm(start, got.choices, [], () => {});
    const lockRow = h('div', { class: 'acts' }, Object.entries(LOOK_NAMES).map(([k, label]) => {
      const c = h('input', { type: 'checkbox', id: 'lock-' + k });
      c.checked = (got.locks || []).includes(k);
      lockBoxes[k] = c;
      return h('label', { for: 'lock-' + k, style: 'display:flex;gap:6px;align-items:center;min-height:32px' }, c, label);
    }));
    parts.push(card('What new clients start with', note('A client that has not chosen a setting gets these.'), defaults),
      card('Settings clients may not change', note('A locked setting is the one above for every client.'), lockRow));
  }
  const save = got.can_change ? button('Save', async () => {
    const body = { settings: mine.look() };
    if (platform) { body.client_defaults = defaults.look(); body.locks = Object.keys(lockBoxes).filter((k) => lockBoxes[k].checked); }
    else for (const k of locks) delete body.settings[k];
    const done = await put('/v1/appearance?workspace=' + encodeURIComponent(wsId), body);
    applyLook(done.effective);
    out.replaceChildren(msg('ok', 'Saved. Everyone in ' + (platform ? 'the admin console' : clientNames[wsId] || wsId) + ' sees this look from their next page.'));
  }, { primary: true, id: 'look-save', out }) : null;
  const reset = got.can_change ? button('Back to the saved look', async () => { lookFor = null; await lookUp(); route(); }, { out }) : null;
  parts.push(h('div', { class: 'acts' }, save, reset), out,
    got.can_change ? null : note('Only an admin of this client can change its look. The preview above shows the current one.'));
  view.replaceChildren(...parts);
}

// ================================================================================================
// ROUTING
// ================================================================================================

// Addresses from the console before 1.0 still open the page that replaced them.
const OLD = { sources: 'connections', connect: 'connections/new', run: 'runs', agents: 'runtime', accounts: 'clients', approvals: 'governance', requests: 'governance', privacy: 'governance', contracts: 'quality', ingestion: 'connections' };

async function route() {
  clearTimeout(timer);
  if (!me) return start();
  const hash = location.hash || '';
  const [pathPart, queryPart] = hash.replace(/^#\/?/, '').split('?');
  let parts = pathPart.split('/').filter(Boolean).map(decodeURIComponent);
  const params = new URLSearchParams(queryPart || '');
  if (parts[0] && OLD[parts[0]]) { location.replace('#/' + OLD[parts[0]] + (parts[1] && parts[0] !== 'connect' ? '/' + encodeURIComponent(parts[1]) : '')); return; }
  if (!parts.length) parts = [VIEW === 'admin' && platformAdmin() ? 'clients' : 'overview'];
  const top = parts[0];
  if (ADMIN_ROUTES.has(top) && platformAdmin() && VIEW !== 'admin') { VIEW = 'admin'; try { sessionStorage.setItem('cdp-view', 'admin'); } catch (e) { /* ignore */ } }
  if (!ADMIN_ROUTES.has(top) && VIEW === 'admin' && LABELS[top]) { VIEW = 'client'; try { sessionStorage.setItem('cdp-view', 'client'); } catch (e) { /* ignore */ } }
  const label = LABELS[top] || (top === 'datasets' ? 'Dataset' : top === 'job-runs' ? 'Job run' : 'Overview');
  const crumb = [[VIEW === 'admin' ? 'Platform' : 'Workspace', null], [label, '#/' + top]];
  if (parts[1]) crumb.push([top === 'runs' ? 'Run #' + parts[1] : parts[1], null]);
  header(top === 'job-runs' ? 'jobs' : top, crumb);
  loading();
  try {
    if (ADMIN_ROUTES.has(top) && !platformAdmin()) { view.replaceChildren(page(label), note('This page is for platform administrators.')); return; }
    if (top === 'overview') await overviewScreen();
    else if (top === 'connections' && parts[1] === 'new') await newConnectionScreen();
    else if (top === 'connections') await connectionsScreen(parts[1]);
    else if (top === 'pipelines' && parts[1]) await pipelineScreen(parts[1]);
    else if (top === 'jobs' && parts[1] === 'new') await jobEditScreen(null);
    else if (top === 'jobs' && parts[2] === 'edit') await jobEditScreen(parts[1]);
    else if (top === 'jobs' && parts[1]) await jobScreen(parts[1]);
    else if (top === 'jobs') await jobsScreen();
    else if (top === 'job-runs' && parts[1]) await jobRunScreen(parts[1]);
    else if (top === 'pipelines') await pipelinesScreen();
    else if (top === 'builder') await builderScreen();
    else if (top === 'migration') await migrationScreen(params.get('from'));
    else if (top === 'runs' && parts[1]) await runScreen(parts[1]);
    else if (top === 'runs') await runsScreen(params);
    else if (top === 'runtime') await runtimeScreen();
    else if (top === 'quality') await qualityScreen();
    else if (top === 'governance') await governanceScreen();
    else if (top === 'access') await accessScreen();
    else if (top === 'datasets' && parts[1]) await datasetScreen(parts[1]);
    else if (top === 'clients') await clientsScreen();
    else if (top === 'fleet') await fleetScreen();
    else if (top === 'platform') await platformScreen();
    else if (top === 'look') await appearanceScreen('default');
    else if (top === 'appearance') await appearanceScreen(WORKSPACE);
    else if (top === 'usage') await usageScreen();
    else view.replaceChildren(page('Not found'), note('There is no page at this address.'), h('a', { href: '#/overview' }, 'Go to the Overview'));
    window.scrollTo(0, 0);
  } catch (error) {
    if (error.status === 401) { forget(); me = null; login('The platform refused the key. Sign in again.'); } else showError(error);
  }
}

async function open() { try { const r = await fetch('/v1/me'); return r.ok; } catch (e) { return false; } }

async function start() {
  const problem = await finishSignIn();
  if (problem) return login(problem);
  if (!token && !(await open())) return login();
  await loadThemes();
  try {
    me = await get('/v1/me');
    role = me.role;
    if (!platformAdmin()) VIEW = 'client';
    await buildSwitcher();
    document.getElementById('who').replaceChildren(document.createTextNode(me.subject + ' (' + me.role + ') '),
      token ? h('a', { href: '#', onclick: (e) => { e.preventDefault(); signOut(); } }, 'Sign out') : '');
    route();
  } catch (error) {
    if (error.status === 401 || error.status === 403) { const had = token; forget(); me = null; login(had ? error.message : null); } else showError(error);
  }
}

window.addEventListener('hashchange', route);
start();
