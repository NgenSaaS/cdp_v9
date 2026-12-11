/* Zorvek Labs CDP — application shell. Shared by every page. All data is MOCK data. */
(function(){
const Z=window.Z={};
const ls={get(k,d){try{const v=localStorage.getItem(k);return v===null?d:v}catch(e){return d}},set(k,v){try{localStorage.setItem(k,v)}catch(e){}}};
Z.ls=ls;
Z.rng=function(seed){let s=seed>>>0||1;return()=>{s=(s*1664525+1013904223)>>>0;return s/4294967296}};
Z.fmt=n=>n>=1e9?(n/1e9).toFixed(2)+'B':n>=1e6?(n/1e6).toFixed(2)+'M':n>=1e4?(n/1e3).toFixed(1)+'K':n.toLocaleString('en-US');
Z.esc=s=>String(s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
Z.$=(s,r=document)=>r.querySelector(s);Z.$$=(s,r=document)=>[...r.querySelectorAll(s)];

const P={ // 24px line icons, stroke only
 grid:'M4 4h7v7H4zM13 4h7v7h-7zM4 13h7v7H4zM13 13h7v7h-7z',
 cmd:'M4 17l5-5-5-5M12 19h8',
 user:'M12 12a4 4 0 100-8 4 4 0 000 8zM4 21c0-4 4-6 8-6s8 2 8 6',
 users:'M9 11a3 3 0 100-6 3 3 0 000 6zM3 19c0-3 3-5 6-5s6 2 6 5M16 5a3 3 0 010 6M21 19c0-2.5-1.5-4-4-4.5',
 search:'M11 18a7 7 0 100-14 7 7 0 000 14zM21 21l-5-5',
 seg:'M4 5h16M7 12h10M10 19h4',
 aud:'M3 12l9-8 9 8M5 10v10h14V10',
 db:'M4 6c0-1.5 3.5-3 8-3s8 1.5 8 3-3.5 3-8 3-8-1.5-8-3zM4 6v6c0 1.5 3.5 3 8 3s8-1.5 8-3V6M4 12v6c0 1.5 3.5 3 8 3s8-1.5 8-3v-6',
 in:'M12 3v12M7 10l5 5 5-5M4 20h16',
 flow:'M3 5h6v4H3zM15 5h6v4h-6zM9 15h6v4H9zM6 9v3h12V9M12 12v3',
 map:'M4 6h6v4H4zM14 14h6v4h-6zM10 8h4a2 2 0 012 2v4',
 id:'M3 5h18v14H3zM8 11a2 2 0 100-4 2 2 0 000 4zM5 16c0-1.5 1.5-2.5 3-2.5s3 1 3 2.5M14 9h4M14 13h4',
 qual:'M12 3l8 3v6c0 5-3.5 8-8 9-4.5-1-8-4-8-9V6zM8.5 12l2.5 2.5 4.5-5',
 chart:'M4 20V4M4 20h16M8 16v-5M12 16V8M16 16v-3M20 16V6',
 pulse:'M3 12h4l2-6 4 12 2-6h6',
 brain:'M9 4a3 3 0 00-3 3 3 3 0 00-2 5 3 3 0 002 5 3 3 0 006 0V4a3 3 0 00-3 0zM15 4a3 3 0 013 3 3 3 0 012 5 3 3 0 01-2 5 3 3 0 01-6 0',
 spark:'M12 3v5M12 16v5M3 12h5M16 12h5M6 6l3 3M15 15l3 3M18 6l-3 3M9 15l-3 3',
 rec:'M5 5h14v10H9l-4 4z',
 mail:'M3 6h18v12H3zM3 7l9 7 9-7',
 route:'M5 5a2 2 0 100 4 2 2 0 000-4zM19 15a2 2 0 100 4 2 2 0 000-4zM7 7h6a3 3 0 010 6h-2a3 3 0 000 6h6',
 dest:'M4 12h13M13 6l6 6-6 6M4 5v14',
 plug:'M9 3v5M15 3v5M6 8h12v4a6 6 0 01-12 0zM12 18v3',
 shield:'M12 3l8 3v6c0 5-3.5 8-8 9-4.5-1-8-4-8-9V6z',
 lock:'M5 11h14v9H5zM8 11V7a4 4 0 018 0v4',
 book:'M5 4h12a2 2 0 012 2v14H7a2 2 0 01-2-2zM5 18a2 2 0 012-2h12',
 mon:'M3 5h18v12H3zM8 21h8M12 17v4',
 log:'M6 3h9l4 4v14H6zM9 12h7M9 16h7M9 8h3',
 cog:'M12 15a3 3 0 100-6 3 3 0 000 6zM19 12l2-1-2-4-2 1a7 7 0 00-2-1l-.5-2h-5L9 7a7 7 0 00-2 1L5 7l-2 4 2 1a7 7 0 000 2l-2 1 2 4 2-1a7 7 0 002 1l.5 2h5l.5-2a7 7 0 002-1l2 1 2-4-2-1a7 7 0 000-2z',
 key:'M8 15a4 4 0 110-8 4 4 0 010 8zM11 11h10M18 11v3',
 card:'M3 6h18v12H3zM3 10h18',
 bell:'M6 17V11a6 6 0 0112 0v6l2 2H4zM10 21h4',
 help:'M12 21a9 9 0 100-18 9 9 0 000 18zM9.5 9.5a2.5 2.5 0 115 0c0 1.5-2.5 2-2.5 3.5M12 17h.01',
 chev:'M9 6l6 6-6 6',
 menu:'M4 6h16M4 12h16M4 18h16',
 x:'M6 6l12 12M18 6L6 18',
 panel:'M3 4h18v16H3zM9 4v16',
 plus:'M12 5v14M5 12h14',
 down:'M12 4v12M7 11l5 5 5-5M5 20h14',
 filter:'M4 5h16l-6 8v6l-4-2v-4z',
 play:'M7 5l12 7-12 7z',
 refresh:'M20 12a8 8 0 10-3 6.2M20 5v5h-5',
 ext:'M14 4h6v6M20 4l-9 9M18 14v6H4V6h6',
 check:'M5 12l5 5 9-10',
 dots:'M5 12h.01M12 12h.01M19 12h.01',
 grid2:'M4 4h16v16H4zM4 10h16M10 4v16',
};
const ic=(n,c='')=>`<svg viewBox="0 0 24 24" class="${c}" aria-hidden="true"><path d="${P[n]||P.grid}" stroke-linecap="square" stroke-linejoin="miter"/></svg>`;
Z.icon=ic;

/* ---------- navigation (configurable data, not markup) ---------- */
const NAV=[
 {g:'WORKSPACE',items:[
  {id:'index',l:'Overview',i:'grid',h:'index.html'},
  {id:'command-center',l:'Command Center',i:'cmd',h:'command-center.html'},
  {id:'customer-360',l:'Customer 360',i:'user',h:'customer-360.html'},
  {id:'customer-explorer',l:'Customer Explorer',i:'search',h:'customer-explorer.html'},
  {id:'segment-builder',l:'Segments',i:'seg',h:'segment-builder.html'},
  {id:'m-audiences',l:'Audiences',i:'aud',h:'module.html?m=audiences'}]},
 {g:'DATA MANAGEMENT',items:[
  {id:'data-sources',l:'Data Sources',i:'db',h:'data-sources.html',cnt:'24'},
  {id:'m-ingestion',l:'Data Ingestion',i:'in',h:'module.html?m=ingestion'},
  {id:'pipeline-builder',l:'Data Pipelines',i:'flow',h:'pipeline-builder.html',kids:[
    {l:'Pipeline Builder',h:'pipeline-builder.html'},{l:'Execution History',h:'pipeline-builder.html#history'},{l:'Versions',h:'pipeline-builder.html#versions'}]},
  {id:'m-mapping',l:'Data Mapping',i:'map',h:'module.html?m=mapping'},
  {id:'m-identity',l:'Identity Resolution',i:'id',h:'module.html?m=identity'},
  {id:'data-quality',l:'Data Quality',i:'qual',h:'data-quality.html'}]},
 {g:'INTELLIGENCE',items:[
  {id:'analytics',l:'Customer Analytics',i:'chart',h:'analytics.html',kids:[
    {l:'Growth',h:'analytics.html#growth'},{l:'Retention & cohorts',h:'analytics.html#retention'},{l:'Lifetime value',h:'analytics.html#ltv'},{l:'Funnels',h:'analytics.html#funnels'}]},
  {id:'m-behaviour',l:'Behaviour Analytics',i:'pulse',h:'module.html?m=behaviour'},
  {id:'m-predictive',l:'Predictive Intelligence',i:'brain',h:'module.html?m=predictive'},
  {id:'m-insights',l:'AI Insights',i:'spark',h:'module.html?m=insights'},
  {id:'m-recs',l:'Recommendations',i:'rec',h:'module.html?m=recs'}]},
 {g:'ACTIVATION',items:[
  {id:'m-campaigns',l:'Campaigns',i:'mail',h:'module.html?m=campaigns'},
  {id:'m-journeys',l:'Journeys',i:'route',h:'module.html?m=journeys'},
  {id:'m-destinations',l:'Destinations',i:'dest',h:'module.html?m=destinations'},
  {id:'m-integrations',l:'Integrations',i:'plug',h:'module.html?m=integrations'}]},
 {g:'PLATFORM',items:[
  {id:'governance',l:'Data Governance',i:'shield',h:'governance.html'},
  {id:'m-consent',l:'Consent Management',i:'lock',h:'module.html?m=consent'},
  {id:'m-catalog',l:'Data Catalog',i:'book',h:'module.html?m=catalog'},
  {id:'monitoring',l:'Monitoring',i:'mon',h:'monitoring.html'},
  {id:'m-audit',l:'Audit Logs',i:'log',h:'module.html?m=audit'}]},
 {g:'ADMINISTRATION',items:[
  {id:'m-settings',l:'Workspace Settings',i:'cog',h:'module.html?m=settings'},
  {id:'m-team',l:'Team & Access',i:'users',h:'module.html?m=team'},
  {id:'m-api',l:'API Management',i:'key',h:'module.html?m=api'},
  {id:'m-billing',l:'Billing',i:'card',h:'module.html?m=billing'}]},
];
Z.NAV=NAV;

const body=document.body;
const page=body.dataset.page||'index';
const modKey=new URLSearchParams(location.search).get('m');
const activeId=page==='module'?'m-'+modKey:page;
const crumbs=(body.dataset.crumbs||'Workspace|Overview').split('|');

function sideHTML(){
 return `<a class="brand" href="index.html" aria-label="Zorvek Labs home"><img class="mk" src="assets/zorvek-mark.svg" alt="" width="34" height="26"><div class="word"><b>zorvek</b> <i>Labs</i><small>CUSTOMER DATA PLATFORM</small></div></a>
 <nav class="nav" aria-label="Main">${NAV.map(g=>`<div class="ng">${g.g}</div>`+g.items.map(it=>{
  const act=it.id===activeId;const open=act&&it.kids;
  const row=`<a class="ni${act?' active':''}" href="${it.h}" data-tip="${it.l}" ${it.kids?`data-kids="1" aria-expanded="${open?'true':'false'}"`:''} ${act?'aria-current="page"':''}>${ic(it.i)}<span class="lbl">${it.l}</span>${it.cnt?`<span class="cnt">${it.cnt}</span>`:''}${it.kids?ic('chev','chev'):''}</a>`;
  const kids=it.kids?`<div class="sub${open?' open':''}">${it.kids.map(k=>`<a class="ni" href="${k.h}"><span class="lbl">${k.l}</span></a>`).join('')}</div>`:'';
  return row+kids}).join('')).join('')}</nav>
 <div class="side-foot" id="collapse" role="button" tabindex="0" title="Collapse sidebar ( [ )">${ic('panel')}<span class="lbl">Collapse</span></div>`;
}
function topHTML(){
 return `<button class="ib burger" id="burger" aria-label="Open navigation">${ic('menu')}</button>
 <div class="crumbs" aria-label="Breadcrumb">${crumbs.map((c,i)=>i===crumbs.length-1?`<b>${c}</b>`:`<span class="${i===0?'c1':''}">${c}</span><i>/</i>`).join('')}</div>
 <div class="search"><svg viewBox="0 0 24 24"><path d="${P.search}"/></svg><input id="gs" placeholder="Search customers, segments, pipelines…" aria-label="Global search" autocomplete="off"><span class="kbd">/</span><div class="sugg" id="sugg" role="listbox"></div></div>
 <div class="tb">
  <button class="ib hide-s" id="kbtn" title="Command palette (Ctrl/⌘ K)" aria-label="Command palette"><span class="kbd">⌘K</span></button>
  <button class="sel-btn env-prod hide-s" id="env"><span id="envl">Production</span></button>
  <button class="sel-btn hide-s" id="ws"><span class="wl">Workspace:</span> <span id="wsl">Zorvek · EMEA</span></button>
  <a class="health hide-s" href="monitoring.html" title="Open monitoring"><i class="live"></i><span>All systems operational</span></a>
  <button class="ib" id="notif" aria-label="Notifications">${ic('bell')}<i class="dot"></i></button>
  <button class="ib" id="aibtn" aria-label="AI assistant (Ctrl/⌘ J)" title="AI assistant (Ctrl/⌘ J)">${ic('spark')}</button>
  <a class="ib hide-s" href="design-system.html" aria-label="Documentation and design system" title="Design system & docs">${ic('help')}</a>
  <button class="avatar" id="usr" aria-label="User menu">AK</button>
 </div>`;
}
const app=document.createElement('div');app.className='app';
const collapsed=ls.get('zv.collapsed',innerWidth<1280?'1':'0')==='1';
if(collapsed)app.classList.add('collapsed');
const main=document.getElementById('main');
app.innerHTML=`<aside class="side" id="side">${sideHTML()}</aside><div class="scrim" id="scrim"></div><div class="col"><header class="top">${topHTML()}</header><div id="slot" style="flex:1;min-height:0;display:flex;flex-direction:column"></div><footer class="mockbar"><b>MOCK DATA</b><span>All figures on this page are generated sample data. No backend is connected.</span><span style="margin-left:auto" class="mono">zorvek-cdp · design mock v1</span></footer></div><aside class="ai" id="ai" aria-label="AI assistant"></aside>`;
body.prepend(app);
Z.$('#slot').appendChild(main);
const side=Z.$('#side');

/* sidebar behaviour */
function setCollapsed(v){app.classList.toggle('collapsed',v);ls.set('zv.collapsed',v?'1':'0');window.dispatchEvent(new Event('resize'))}
Z.$('#collapse').onclick=()=>setCollapsed(!app.classList.contains('collapsed'));
Z.$$('[data-kids]').forEach(a=>a.addEventListener('click',e=>{
 if(app.classList.contains('collapsed'))return;
 if(a.getAttribute('aria-expanded')==='true'&&a.classList.contains('active')){return}
 if(!a.classList.contains('active')){return}
}));
Z.$$('[data-kids]').forEach(a=>{const sub=a.nextElementSibling;const t=document.createElement('span');t.style.cssText='position:absolute;right:0;top:0;bottom:0;width:30px';t.onclick=e=>{e.preventDefault();e.stopPropagation();const o=a.getAttribute('aria-expanded')!=='true';a.setAttribute('aria-expanded',o);sub.classList.toggle('open',o)};a.appendChild(t)});
Z.$('#burger').onclick=()=>app.classList.add('nav-open');
Z.$('#scrim').onclick=()=>app.classList.remove('nav-open');
/* tooltips (collapsed nav + [data-tip]) */
let tt=null;
document.addEventListener('mouseover',e=>{const el=e.target.closest('[data-tip]');if(!el)return;
 if(el.closest('.side')&&!app.classList.contains('collapsed'))return;
 tt=document.createElement('div');tt.className='tt';tt.textContent=el.dataset.tip;document.body.appendChild(tt);
 const r=el.getBoundingClientRect();const side=el.closest('.side');
 tt.style.left=(side?r.right+6:Math.min(r.left,innerWidth-tt.offsetWidth-8))+'px';tt.style.top=(side?r.top+(r.height-tt.offsetHeight)/2:r.bottom+6)+'px'});
document.addEventListener('mouseout',e=>{if(e.target.closest('[data-tip]')&&tt){tt.remove();tt=null}});

/* ---------- toast / modal / drawer / menu ---------- */
const tw=document.createElement('div');tw.className='toasts';tw.setAttribute('aria-live','polite');body.appendChild(tw);
Z.toast=(m,k='')=>{const t=document.createElement('div');t.className='toast '+k;t.innerHTML=m;tw.appendChild(t);setTimeout(()=>t.remove(),3600)};
const ov=document.createElement('div');ov.className='ov';ov.id='ov';body.appendChild(ov);
ov.addEventListener('mousedown',e=>{if(e.target===ov)Z.close()});
Z.close=()=>{ov.classList.remove('open');ov.innerHTML='';Z.$$('.menu').forEach(m=>m.remove())};
Z.modal=(title,html,btns=[{l:'Close'}],wide)=>{ov.innerHTML=`<div class="modal${wide?' wide':''}" role="dialog" aria-modal="true" aria-label="${Z.esc(title)}"><div class="modal-h"><h2>${title}</h2><button class="ib" aria-label="Close" data-x>${ic('x')}</button></div><div class="modal-b">${html}</div><div class="modal-f"></div></div>`;
 const f=Z.$('.modal-f',ov);btns.forEach(b=>{const x=document.createElement('button');x.className='btn '+(b.pri?'pri':'');x.textContent=b.l;x.onclick=()=>{if(!b.fn||b.fn()!==false)Z.close()};f.appendChild(x)});
 Z.$('[data-x]',ov).onclick=Z.close;ov.classList.add('open');const i=Z.$('input,select,textarea',ov);if(i)i.focus();return Z.$('.modal',ov)};
const dr=document.createElement('aside');dr.className='drawer';dr.setAttribute('aria-label','Details');body.appendChild(dr);
Z.drawer=(title,html,foot)=>{dr.innerHTML=`<div class="drawer-h"><h2>${title}</h2><button class="ib" aria-label="Close panel" data-x>${ic('x')}</button></div><div class="drawer-b">${html}</div>${foot?`<div class="modal-f">${foot}</div>`:''}`;Z.$('[data-x]',dr).onclick=()=>dr.classList.remove('open');requestAnimationFrame(()=>dr.classList.add('open'));return dr};
Z.closeDrawer=()=>dr.classList.remove('open');
Z.menu=(anchor,items,onpick)=>{Z.$$('.menu').forEach(m=>m.remove());const m=document.createElement('div');m.className='menu';m.setAttribute('role','menu');
 m.innerHTML=items.map(it=>it==='-'?'<hr>':`<div role="menuitem" tabindex="0" class="${it.on?'on':''}" data-v="${Z.esc(it.v??it.l)}"><span>${it.l}</span><span class="mute">${it.r||''}</span></div>`).join('');
 document.body.appendChild(m);const r=anchor.getBoundingClientRect();m.style.top=(r.bottom+4)+'px';m.style.left=Math.max(8,Math.min(r.left,innerWidth-m.offsetWidth-8))+'px';
 m.addEventListener('click',e=>{const d=e.target.closest('[data-v]');if(d){m.remove();onpick(d.dataset.v)}});return m};
document.addEventListener('mousedown',e=>{if(!e.target.closest('.menu')&&!e.target.closest('[data-menu]'))Z.$$('.menu').forEach(m=>m.remove())});
/* context menu helper for rows etc. */
Z.ctx=(e,items,onpick)=>{e.preventDefault();const a=document.createElement('i');a.style.cssText=`position:fixed;left:${e.clientX}px;top:${e.clientY}px`;document.body.appendChild(a);Z.menu(a,items,onpick);a.remove()};

/* ---------- top bar menus ---------- */
Z.$('#env').onclick=e=>{const el=e.currentTarget;Z.menu(el,[{l:'Production',v:'prod',on:1},{l:'Staging',v:'stg'},{l:'Sandbox',v:'sbx'}],v=>{const n={prod:['Production','env-prod'],stg:['Staging','env-stg'],sbx:['Sandbox','env-sbx']}[v];Z.$('#envl').textContent=n[0];el.className='sel-btn hide-s '+n[1];Z.toast('Environment: <b>'+n[0]+'</b> (mock)',v==='prod'?'':'warn')})};
Z.$('#ws').onclick=e=>Z.menu(e.currentTarget,[{l:'Zorvek · EMEA',on:1},{l:'Zorvek · North America'},{l:'Zorvek · APAC'},'-',{l:'Create workspace…'}],v=>{Z.$('#wsl').textContent=v;Z.toast('Workspace: <b>'+Z.esc(v)+'</b>')});
Z.$('#usr').onclick=e=>Z.menu(e.currentTarget,[{l:'Anika K. — Admin',r:'owner'},'-',{l:'Profile'},{l:'Keyboard shortcuts',r:'?'},{l:'Theme',r:'Dark only'},'-',{l:'Sign out'}],v=>{if(v.startsWith('Keyboard'))shortcuts();else Z.toast(v+' (mock)')});
const NOTES=[['err','Pipeline “crm-to-profiles” failed at validate','4 min ago'],['warn','Identity match rate below 92% threshold','38 min ago'],['ok','Segment “High-value EMEA” published','1 h ago'],['info','3 new merge suggestions need review','3 h ago']];
Z.$('#notif').onclick=e=>{Z.$('.dot').style.display='none';Z.menu(e.currentTarget,[...NOTES.map(n=>({l:`<span class="st ${n[0]}" style="margin-right:8px"></span>${n[1]}`,r:n[2],v:n[1]})),'-',{l:'Open monitoring',v:'__mon'}],v=>{if(v==='__mon')location.href='monitoring.html';else Z.toast(Z.esc(v))});const m=Z.$('.menu');m.style.minWidth='420px'};
function shortcuts(){Z.modal('Keyboard shortcuts',`<dl class="kv"><dt>Ctrl/⌘ K</dt><dd>Command palette</dd><dt>Ctrl/⌘ J</dt><dd>AI assistant</dd><dt>/</dt><dd>Focus global search</dd><dt>[</dt><dd>Collapse / expand sidebar</dd><dt>G then C</dt><dd>Go to Command Center</dd><dt>G then E</dt><dd>Go to Customer Explorer</dd><dt>G then P</dt><dd>Go to Pipelines</dd><dt>Esc</dt><dd>Close panel, menu or dialog</dd></dl>`)}
Z.shortcuts=shortcuts;

/* ---------- global search ---------- */
const SUG=[['Maya Okonkwo','customer · ZV-0048213','customer-360.html'],['Lukas Brandt','customer · ZV-0017744','customer-360.html'],['High-value EMEA','segment · 184,220','segment-builder.html'],['Lapsed 30d','segment · 96,510','segment-builder.html'],['crm-to-profiles','pipeline · v14','pipeline-builder.html'],['salesforce_contacts','source · 4.2M rows','data-sources.html'],['Identity match rate','metric','command-center.html']];
const gs=Z.$('#gs'),sg=Z.$('#sugg');let si=-1;
function renderSug(){const q=gs.value.toLowerCase();const r=SUG.filter(s=>!q||s[0].toLowerCase().includes(q)||s[1].includes(q));si=-1;
 sg.innerHTML=r.length?r.map(s=>`<div role="option" data-h="${s[2]}"><span>${s[0]}</span><small>${s[1]}</small></div>`).join(''):'<div><small>No matches — press Enter to search all customers</small></div>';sg.classList.add('open')}
gs.addEventListener('focus',renderSug);gs.addEventListener('input',renderSug);
gs.addEventListener('keydown',e=>{const it=Z.$$('div[data-h]',sg);
 if(e.key==='ArrowDown'){si=Math.min(si+1,it.length-1)}else if(e.key==='ArrowUp'){si=Math.max(si-1,0)}else if(e.key==='Enter'){if(si>=0)location.href=it[si].dataset.h;else location.href='customer-explorer.html?q='+encodeURIComponent(gs.value);return}else if(e.key==='Escape'){gs.blur();sg.classList.remove('open');return}else return;
 it.forEach((x,i)=>x.classList.toggle('sel',i===si));e.preventDefault()});
sg.addEventListener('mousedown',e=>{const d=e.target.closest('[data-h]');if(d)location.href=d.dataset.h});
gs.addEventListener('blur',()=>setTimeout(()=>sg.classList.remove('open'),120));

/* ---------- command palette ---------- */
const ACTIONS=[
 {l:'Create segment',g:'Actions',fn:()=>location.href='segment-builder.html#new'},
 {l:'Connect a data source',g:'Actions',fn:()=>location.href='data-sources.html#connect'},
 {l:'Run pipeline: crm-to-profiles',g:'Actions',fn:()=>Z.toast('Pipeline <b>crm-to-profiles</b> queued (mock)')},
 {l:'Open AI assistant',g:'Actions',fn:()=>Z.ai(true)},
 {l:'Toggle sidebar',g:'Actions',fn:()=>setCollapsed(!app.classList.contains('collapsed'))},
 {l:'Keyboard shortcuts',g:'Help',fn:shortcuts},
 {l:'Design system',g:'Help',fn:()=>location.href='design-system.html'}];
const ITEMS=[...ACTIONS,...NAV.flatMap(g=>g.items.map(i=>({l:i.l,g:'Go to · '+g.g.toLowerCase(),fn:()=>location.href=i.h})))];
function cmdk(){ov.innerHTML=`<div class="cmdk" role="dialog" aria-modal="true" aria-label="Command palette"><input id="ck" placeholder="Type a command or jump to a page…" aria-label="Command"><div class="res" id="cr"></div><div class="foot"><span>↑↓ navigate</span><span>↵ run</span><span>esc close</span></div></div>`;ov.classList.add('open');
 const inp=Z.$('#ck'),res=Z.$('#cr');let sel=0,cur=[];
 const draw=()=>{const q=inp.value.toLowerCase().trim();cur=ITEMS.filter(i=>!q||(i.l+' '+i.g).toLowerCase().includes(q)).slice(0,40);sel=Math.min(sel,Math.max(cur.length-1,0));let g='';
  res.innerHTML=cur.length?cur.map((it,i)=>(it.g!==g?`<div class="grp">${(g=it.g).toUpperCase()}</div>`:'')+`<div class="it${i===sel?' sel':''}" data-i="${i}"><span>${it.l}</span></div>`).join(''):'<div class="empty">No results for “'+Z.esc(inp.value)+'”. Try “segment” or “pipeline”.</div>';
  const s=Z.$('.sel',res);if(s)s.scrollIntoView({block:'nearest'})};
 inp.oninput=()=>{sel=0;draw()};
 inp.onkeydown=e=>{if(e.key==='ArrowDown'){sel=Math.min(sel+1,cur.length-1);draw();e.preventDefault()}else if(e.key==='ArrowUp'){sel=Math.max(sel-1,0);draw();e.preventDefault()}else if(e.key==='Enter'&&cur[sel]){Z.close();cur[sel].fn()}};
 res.onclick=e=>{const d=e.target.closest('[data-i]');if(d){const it=cur[+d.dataset.i];Z.close();it.fn()}};draw();inp.focus()}
Z.cmdk=cmdk;Z.$('#kbtn').onclick=cmdk;

/* ---------- AI assistant ---------- */
const aiEl=Z.$('#ai');
const CTX={ 'command-center':['Why did yesterday’s ingestion pipeline fail?','Summarise this week’s data quality alerts','Which source has the worst freshness?'],
 'customer-explorer':['Show me customers who purchased more than three times in the last 90 days.','Identify duplicate customer profiles.','Create a segment of customers who have not interacted in 30 days.'],
 'customer-360':['Summarise this customer’s profile','Why were these two identities merged?','What is this customer likely to buy next?'],
 'segment-builder':['Create a segment of customers who have not interacted in 30 days.','Suggest conditions to improve this audience','Estimate overlap with High-value EMEA'],
 'data-sources':['Why is salesforce_contacts stale?','Suggest a schema mapping for the new Shopify source','Which sources have credential expiry soon?'],
 'pipeline-builder':['Why did yesterday’s ingestion pipeline fail?','Suggest a transformation to normalise phone numbers','Validate this pipeline'],
 'data-quality':['Explain the drop in the accuracy score','Identify duplicate customer profiles.','Draft a rule to catch invalid emails'],
 'analytics':['Summarise retention trends for Q4','Why did LTV dip in the DACH cohort?','Compare High-value EMEA with Lapsed 30d'],
 'default':['Show me customers who purchased more than three times in the last 90 days.','Why did yesterday’s ingestion pipeline fail?','Create a segment of customers who have not interacted in 30 days.']};
const PT=body.dataset.crumbs?crumbs[crumbs.length-1]:'Overview';
aiEl.innerHTML=`<div class="ai-h"><div style="display:flex;gap:8px;align-items:center">${ic('spark').replace('<svg','<svg width="16" height="16" style="stroke:var(--lime);fill:none;stroke-width:1.25"')}<h2>Zorvek Assistant</h2><span class="tag l">PREVIEW</span></div><button class="ib" id="aix" aria-label="Close assistant">${ic('x')}</button></div>
<div class="ai-ctx"><span>Context</span><span class="tag">${Z.esc(PT)}</span><span class="tag">Production</span><span class="tag">Zorvek · EMEA</span></div>
<div class="ai-log" id="ailog" aria-live="polite"><div class="msg a"><div class="who">ASSISTANT</div>I can query customers, draft segments, explain data quality and troubleshoot pipelines. <span class="dim">I never change anything without your approval — proposed changes appear as a card you must approve or reject.</span></div></div>
<div class="prompts" id="aip"></div>
<form class="ai-in" id="aif"><input class="inp" id="aii" placeholder="Ask about your customer data…" aria-label="Message"><button class="btn pri" type="submit">Send</button></form>`;
const log=Z.$('#ailog');
function prompts(){const p=CTX[page]||CTX.default;Z.$('#aip').innerHTML=p.map(x=>`<button type="button">${Z.esc(x)}</button>`).join('')}
prompts();
Z.ai=(open)=>{app.classList.toggle('ai-open',open===undefined?!app.classList.contains('ai-open'):open);window.dispatchEvent(new Event('resize'));if(app.classList.contains('ai-open'))Z.$('#aii').focus()};
Z.$('#aibtn').onclick=()=>Z.ai();Z.$('#aix').onclick=()=>Z.ai(false);
const tbl=(h,rows)=>`<div style="overflow:auto;margin-top:8px;border:1px solid var(--bd)"><table class="tbl"><thead><tr>${h.map(x=>`<th>${x}</th>`).join('')}</tr></thead><tbody>${rows.map(r=>`<tr>${r.map(c=>`<td>${c}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`;
const appr=(title,detail,onYes)=>{const id='a'+Math.random().toString(36).slice(2,7);return {html:`<div class="appr" id="${id}"><div class="h">APPROVAL REQUIRED</div><b style="font-weight:500">${title}</b><div class="dim" style="margin:4px 0 8px">${detail}</div><div style="display:flex;gap:8px"><button class="btn pri sm" data-y>Approve</button><button class="btn sm" data-n>Reject</button><button class="btn ghost sm" data-r>Review details</button></div></div>`,id,onYes}};
const R=[
 [/purchas|bought|more than three/i,()=>{const a=appr('Create segment “Frequent buyers · 90d”','18,420 customers · static snapshot · not published');return {t:`Found <b class="lime">18,420</b> customers with more than 3 orders in the last 90 days. Preview of the top rows:`+tbl(['Customer','Orders','Spend'],[['Maya Okonkwo','9','€2,140'],['Lukas Brandt','7','€1,320'],['Aiko Tanaka','6','€980'],['Noor Haddad','5','€760']])+`<details class="why"><summary>How I got this</summary>Filter <span class="mono">transactions.status = completed</span> AND <span class="mono">transactions.at ≥ today − 90d</span>, grouped by unified profile, <span class="mono">count &gt; 3</span>. Sources: Shopify, POS. Identity-resolved profiles only; 1,204 unresolved orders excluded.</details>`+a.html,a}}],
 [/duplic/i,()=>{const a=appr('Queue 38 merge suggestions for review','Nothing is merged now. Suggestions go to the Identity Resolution review queue.');return {t:`I found <b class="lime">212</b> likely duplicate pairs (confidence ≥ 0.90). Strongest examples:`+tbl(['Profile A','Profile B','Confidence','Shared'],[['ZV-0048213','ZV-0102244','0.98','email, phone'],['ZV-0017744','ZV-0093011','0.96','device ID, name'],['ZV-0055120','ZV-0070231','0.93','email']])+`<details class="why"><summary>How I got this</summary>Blocking on normalised email and phone, then fuzzy name match (Jaro-Winkler) and shared device IDs. Same rules as the Identity Resolution job.</details>`+a.html,a}}],
 [/fail|why did|pipeline|stale/i,()=>{const a=appr('Pin field type in mapping: phone_e164 → string','Edits pipeline “crm-to-profiles” draft v15. Not deployed until you publish.');return {t:`The 02:00 run of <span class="mono">crm-to-profiles</span> failed at <b>Validate</b>. Salesforce changed <span class="mono">phone_e164</span> from string to integer on 10 Dec, so <b class="down">1,842 rows</b> failed the type rule. The other 98.6% loaded.`+`<details class="why" open><summary>Evidence</summary>Schema registry diff at 01:58 · validation rule <span class="mono">R-017 phone is string</span> · first failure at row 4,112 · no network or credential errors.</details>`+a.html,a}}],
 [/30 days|not interacted|inactive|lapsed/i,()=>{const a=appr('Create segment “Lapsed 30d”','Condition: last_interaction before today − 30d · est. 96,510 customers · draft only');return {t:`Draft segment: customers with <b>no events</b> in the last 30 days. Estimated audience <b class="lime">96,510</b> (7.5% of unified profiles).`+a.html,a}}],
 [/summar|profile/i,()=>({t:`<b>Maya Okonkwo</b> · confidence 0.97 · 14 linked identities. VIP, EMEA, email + push consent. 9 orders in 90 days (€2,140), last seen 2 h ago on mobile. Churn risk <b class="lime">Low</b>.`})],
 [/retention|ltv|cohort|compare/i,()=>({t:`Day-30 retention for the Q4 cohort is <b class="lime">41.2%</b>, up 2.1 pts on Q3, led by EMEA mobile. DACH LTV dipped 4% because of a smaller first-order basket. <span class="dim">Open Analytics → Retention to explore.</span>`})],
];
function say(role,html){const d=document.createElement('div');d.className='msg '+(role==='u'?'u':'a');d.innerHTML=role==='u'?Z.esc(html):`<div class="who">ASSISTANT</div>${html}`;log.appendChild(d);log.scrollTop=log.scrollHeight;return d}
function ask(q){if(!q.trim())return;say('u',q);const th=say('a','<div class="sk" style="width:70%;height:12px"></div><div class="sk" style="width:45%;height:12px;margin-top:6px"></div>');
 setTimeout(()=>{const m=R.find(r=>r[0].test(q));const res=m?m[1]():{t:'I can help with customer queries, segments, data quality and pipelines. Try one of the suggested prompts below — nothing I propose is applied without your approval.'};
  th.innerHTML=`<div class="who">ASSISTANT</div>${res.t}`;const a=res.t&&(typeof res==='object'&&res.t)?null:null;
  const card=Z.$('.appr',th);if(card){const y=Z.$('[data-y]',card),n=Z.$('[data-n]',card),r=Z.$('[data-r]',card);
   y.onclick=()=>{card.innerHTML='<div class="h" style="color:var(--lime)">APPROVED</div>Applied by you at '+new Date().toLocaleTimeString()+'. Recorded in Audit Logs (mock).';card.style.borderColor='var(--lime)';Z.toast('Change applied after your approval (mock)')};
   n.onclick=()=>{card.innerHTML='<div class="h" style="color:var(--tx2)">REJECTED</div>No change was made.';card.style.borderColor='var(--bd2)'};
   r.onclick=()=>Z.drawer('Proposed change',`<p>${card.querySelector('.dim').textContent}</p><dl class="kv"><dt>Proposed by</dt><dd>Zorvek Assistant</dd><dt>Scope</dt><dd>Production · Zorvek · EMEA</dd><dt>Reversible</dt><dd>Yes — via Audit Logs</dd><dt>Status</dt><dd><span class="st idle">Awaiting approval</span></dd></dl>`)}
  log.scrollTop=log.scrollHeight},650)}
Z.ask=ask;
Z.$('#aip').onclick=e=>{const b=e.target.closest('button');if(b){ask(b.textContent);Z.$('#aip').style.display='none'}};
Z.$('#aif').onsubmit=e=>{e.preventDefault();const i=Z.$('#aii');ask(i.value);i.value='';Z.$('#aip').style.display='none'};

/* ---------- global keys ---------- */
let gk=0;
document.addEventListener('keydown',e=>{
 const typing=/INPUT|TEXTAREA|SELECT/.test(e.target.tagName)||e.target.isContentEditable;
 if((e.ctrlKey||e.metaKey)&&e.key.toLowerCase()==='k'){e.preventDefault();cmdk();return}
 if((e.ctrlKey||e.metaKey)&&e.key.toLowerCase()==='j'){e.preventDefault();Z.ai();return}
 if(e.key==='Escape'){Z.close();Z.closeDrawer();return}
 if(typing)return;
 if(e.key==='/'){e.preventDefault();gs.focus()}
 else if(e.key==='['){setCollapsed(!app.classList.contains('collapsed'))}
 else if(e.key==='?'){shortcuts()}
 else if(e.key.toLowerCase()==='g'){gk=Date.now()}
 else if(Date.now()-gk<900){const m={c:'command-center.html',e:'customer-explorer.html',p:'pipeline-builder.html',s:'segment-builder.html',d:'data-sources.html'}[e.key.toLowerCase()];if(m)location.href=m}});

/* ---------- reusable table behaviours ---------- */
Z.sortable=(table)=>{const th=Z.$$('th.s',table);th.forEach((h,ci)=>h.addEventListener('click',()=>{const idx=[...h.parentNode.children].indexOf(h);const dir=h.dataset.dir==='asc'?'desc':'asc';th.forEach(x=>{x.dataset.dir='';x.textContent=x.textContent.replace(/ [↑↓]$/,'')});h.dataset.dir=dir;h.textContent+=dir==='asc'?' ↑':' ↓';
 const tb=table.tBodies[0];const rows=[...tb.rows];const val=r=>{const t=r.cells[idx].dataset.v??r.cells[idx].textContent.trim();const n=parseFloat(t.replace(/[^0-9.\-]/g,''));return isNaN(n)||/[a-z]{3}/i.test(t)&&isNaN(+t)?t.toLowerCase():n};
 rows.sort((a,b)=>{const x=val(a),y=val(b);return (x>y?1:x<y?-1:0)*(dir==='asc'?1:-1)});rows.forEach(r=>tb.appendChild(r))}))};
Z.resizer=(handle,target,min=220,max=560)=>{let drag=false;handle.addEventListener('mousedown',e=>{drag=true;handle.classList.add('drag');e.preventDefault()});
 addEventListener('mousemove',e=>{if(!drag)return;const r=target.getBoundingClientRect();target.style.width=Math.max(min,Math.min(max,e.clientX-r.left))+'px'});
 addEventListener('mouseup',()=>{drag=false;handle.classList.remove('drag')})};
Z.tabs=(root)=>{const tabs=Z.$$('.tab',root);const show=id=>{tabs.forEach(t=>t.setAttribute('aria-selected',t.dataset.t===id));Z.$$('.tp',root).forEach(p=>p.classList.toggle('on',p.dataset.t===id));root.dispatchEvent(new CustomEvent('tab',{detail:id}))};
 tabs.forEach(t=>{t.setAttribute('role','tab');t.onclick=()=>{show(t.dataset.t);if(root.dataset.hash)history.replaceState(null,'','#'+t.dataset.t)}});
 const h=location.hash.slice(1);show(root.dataset.hash&&tabs.some(t=>t.dataset.t===h)?h:tabs[0].dataset.t);
 if(root.dataset.hash)addEventListener('hashchange',()=>{const x=location.hash.slice(1);if(tabs.some(t=>t.dataset.t===x))show(x)});return show};
Z.on=(el,tog)=>{el.addEventListener('click',()=>{const v=el.getAttribute('aria-checked')!=='true';el.setAttribute('aria-checked',v);if(tog)tog(v)})};
Z.skeleton=(el,html,ms=500)=>{const h=el.innerHTML;el.innerHTML='<div class="sk" style="height:100%;min-height:80px"></div>';setTimeout(()=>{el.innerHTML=html||h},ms)};
document.dispatchEvent(new Event('zv-ready'));
})();
