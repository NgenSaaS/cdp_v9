/* Zorvek Labs CDP — small rectilinear SVG chart kit (no rounded marks). Mock data only. */
(function(){
const Z=window.Z;const NS='http://www.w3.org/2000/svg';
const C={lime:'#A8F000',lime2:'#C0FF24',g1:'#A0A0A0',g2:'#666',g3:'#3a3a3a',bd:'#292929'};
Z.C=C;
Z.series=(seed,n,base,amp,trend=0)=>{const r=Z.rng(seed);let v=base;return Array.from({length:n},(_,i)=>{v=base+trend*i+(r()-.5)*amp+Math.sin(i/3)*amp*.3;return Math.max(0,v)})};
Z.spark=(vals,w=96,h=28,col=C.lime)=>{const mn=Math.min(...vals),mx=Math.max(...vals),k=mx===mn?1:mx-mn;const pts=vals.map((v,i)=>`${(i/(vals.length-1)*(w-2)+1).toFixed(1)},${(h-2-(v-mn)/k*(h-4)).toFixed(1)}`);
 return `<svg width="${w}" height="${h}" viewBox="0 0 ${w} ${h}" aria-hidden="true"><polyline points="${pts.join(' ')}" fill="none" stroke="${col}" stroke-width="1.2"/><rect x="${pts[pts.length-1].split(',')[0]-2}" y="${pts[pts.length-1].split(',')[1]-2}" width="4" height="4" fill="${col}"/></svg>`};
const tip=document.createElement('div');tip.className='tt';tip.style.display='none';document.body.appendChild(tip);
const showTip=(e,html)=>{tip.innerHTML=html;tip.style.display='block';tip.style.left=Math.min(e.clientX+12,innerWidth-tip.offsetWidth-8)+'px';tip.style.top=(e.clientY+12)+'px'};
const hideTip=()=>tip.style.display='none';
/* interactive line/area chart. series:[{name,data,color,dash}] labels:[x labels] */
Z.line=function(el,o){
 const draw=()=>{const W=el.clientWidth||600,H=o.h||el.clientHeight||220,m={l:44,r:12,t:10,b:24};const iw=W-m.l-m.r,ih=H-m.t-m.b;
  const all=o.series.flatMap(s=>s.data);const mx=o.max!=null?o.max:Math.max(...all)*1.08,mn=o.min??0;const n=o.labels.length;
  const X=i=>m.l+i/(n-1)*iw,Y=v=>m.t+ih-(v-mn)/(mx-mn)*ih;
  let s=`<svg width="${W}" height="${H}" role="img" aria-label="${Z.esc(o.title||'Line chart')}">`;
  for(let k=0;k<=4;k++){const v=mn+(mx-mn)*k/4,y=Y(v);s+=`<line x1="${m.l}" x2="${W-m.r}" y1="${y}" y2="${y}" stroke="${C.bd}"/><text x="${m.l-8}" y="${y+3}" text-anchor="end" fill="${C.g2}" font-size="10">${o.yfmt?o.yfmt(v):Z.fmt(Math.round(v))}</text>`}
  const step=Math.ceil(n/(o.xticks||7));o.labels.forEach((l,i)=>{if(i%step===0)s+=`<text x="${X(i)}" y="${H-6}" text-anchor="middle" fill="${C.g2}" font-size="10">${l}</text>`});
  o.series.forEach((se,si)=>{const col=se.color||(si?C.g1:C.lime);const pts=se.data.map((v,i)=>`${X(i).toFixed(1)},${Y(v).toFixed(1)}`);
   if(se.area!==false&&si===0)s+=`<polygon points="${m.l},${m.t+ih} ${pts.join(' ')} ${W-m.r},${m.t+ih}" fill="${col}" opacity=".08"/>`;
   s+=`<polyline points="${pts.join(' ')}" fill="none" stroke="${col}" stroke-width="${si?1:1.5}" ${se.dash?'stroke-dasharray="4 3"':''}/>`});
  s+=`<line id="cx" y1="${m.t}" y2="${m.t+ih}" stroke="${C.lime}" opacity="0"/><rect id="hit" x="${m.l}" y="${m.t}" width="${iw}" height="${ih}" fill="transparent"/></svg>`;
  el.innerHTML=s;const svg=el.firstChild,cx=svg.querySelector('#cx'),hit=svg.querySelector('#hit');
  hit.addEventListener('mousemove',e=>{const r=svg.getBoundingClientRect();const i=Math.max(0,Math.min(n-1,Math.round((e.clientX-r.left-m.l)/iw*(n-1))));cx.setAttribute('x1',X(i));cx.setAttribute('x2',X(i));cx.setAttribute('opacity',.7);
   showTip(e,`<b style="font-weight:500">${o.labels[i]}</b>`+o.series.map(se=>`<div><span style="color:${se.color||C.lime}">■</span> ${se.name}: ${o.yfmt?o.yfmt(se.data[i]):Z.fmt(Math.round(se.data[i]))}</div>`).join(''))});
  hit.addEventListener('mouseleave',()=>{cx.setAttribute('opacity',0);hideTip()});
  if(o.onclick)hit.addEventListener('click',e=>{const r=svg.getBoundingClientRect();o.onclick(Math.max(0,Math.min(n-1,Math.round((e.clientX-r.left-m.l)/iw*(n-1)))))});
 };draw();new ResizeObserver(()=>draw()).observe(el);el._redraw=draw;return draw};
/* vertical bars; data:[{l,v,hi?}] */
Z.bars=function(el,o){const draw=()=>{const W=el.clientWidth||400,H=o.h||200,m={l:40,r:8,t:8,b:22};const iw=W-m.l-m.r,ih=H-m.t-m.b;const mx=Math.max(...o.data.map(d=>d.v))*1.1;const bw=iw/o.data.length;
 let s=`<svg width="${W}" height="${H}" role="img" aria-label="${Z.esc(o.title||'Bar chart')}">`;
 for(let k=0;k<=3;k++){const y=m.t+ih-ih*k/3;s+=`<line x1="${m.l}" x2="${W-m.r}" y1="${y}" y2="${y}" stroke="${C.bd}"/><text x="${m.l-6}" y="${y+3}" text-anchor="end" fill="${C.g2}" font-size="10">${o.yfmt?o.yfmt(mx*k/3):Z.fmt(Math.round(mx*k/3))}</text>`}
 o.data.forEach((d,i)=>{const h=d.v/mx*ih;s+=`<rect class="b" data-i="${i}" x="${m.l+i*bw+bw*.18}" y="${m.t+ih-h}" width="${bw*.64}" height="${h}" fill="${d.hi?C.lime:C.g3}" style="cursor:pointer"/><text x="${m.l+i*bw+bw/2}" y="${H-6}" text-anchor="middle" fill="${C.g2}" font-size="10">${d.l}</text>`});
 el.innerHTML=s+'</svg>';Z.$$('.b',el).forEach(b=>{const d=o.data[+b.dataset.i];b.addEventListener('mousemove',e=>{b.setAttribute('fill',C.lime2);showTip(e,`<b style="font-weight:500">${d.l}</b> · ${o.yfmt?o.yfmt(d.v):Z.fmt(d.v)}`)});b.addEventListener('mouseleave',()=>{b.setAttribute('fill',d.hi?C.lime:C.g3);hideTip()});if(o.onclick)b.addEventListener('click',()=>o.onclick(d,+b.dataset.i))})};
 draw();new ResizeObserver(draw).observe(el);return draw};
/* horizontal share bars as HTML (rectilinear alternative to donut). rows:[{l,v,c?}] */
Z.hbars=function(el,rows,o={}){const tot=rows.reduce((a,r)=>a+r.v,0),mx=Math.max(...rows.map(r=>r.v));
 el.innerHTML=rows.map((r,i)=>`<div class="hb" data-i="${i}" style="display:grid;grid-template-columns:${o.lw||110}px 1fr 64px;gap:10px;align-items:center;padding:4px 0;cursor:pointer"><span class="dim" style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${r.l}</span><span class="bar" style="height:6px"><i style="width:${r.v/mx*100}%;${i?`background:${r.c||'#7a7a7a'}`:''}"></i></span><span class="n mono" style="text-align:right">${o.fmt?o.fmt(r.v):o.pct?(r.v/tot*100).toFixed(1)+'%':Z.fmt(r.v)}</span></div>`).join('');
 Z.$$('.hb',el).forEach(h=>h.addEventListener('click',()=>o.onclick&&o.onclick(rows[+h.dataset.i])))};
/* stacked 100% bar */
Z.stack=function(el,parts){const tot=parts.reduce((a,p)=>a+p.v,0);const cols=[C.lime,'#7fb800','#5a8400','#3c5a00','#2a2a2a'];
 el.innerHTML=`<div style="display:flex;height:22px;border:1px solid var(--bd)">${parts.map((p,i)=>`<div title="${p.l}" style="width:${p.v/tot*100}%;background:${cols[i]||'#444'};border-right:1px solid #000"></div>`).join('')}</div><div class="legend" style="margin-top:8px">${parts.map((p,i)=>`<span><i style="background:${cols[i]||'#444'}"></i>${p.l} ${(p.v/tot*100).toFixed(0)}%</span>`).join('')}</div>`};
/* cohort heat grid */
Z.heat=function(el,rows,colsLbl){const mx=100;el.innerHTML=`<table class="tbl" style="table-layout:fixed"><thead><tr><th style="width:110px">Cohort</th><th class="n" style="width:70px">Users</th>${colsLbl.map(c=>`<th class="n">${c}</th>`).join('')}</tr></thead><tbody>${rows.map(r=>`<tr><td>${r.l}</td><td class="n mono">${Z.fmt(r.n)}</td>${colsLbl.map((_,i)=>{const v=r.v[i];return v==null?'<td></td>':`<td class="n mono" data-cell="${r.l}|${colsLbl[i]}|${v}" style="background:rgba(168,240,0,${(v/mx*.85).toFixed(2)});color:${v>55?'#000':'#fff'};cursor:pointer">${v}%</td>`}).join('')}</tr>`).join('')}</tbody></table>`;
 Z.$$('[data-cell]',el).forEach(c=>{c.addEventListener('mousemove',e=>{const [a,b,v]=c.dataset.cell.split('|');showTip(e,`${a} · ${b}<br><b style="font-weight:500">${v}%</b> retained`)});c.addEventListener('mouseleave',hideTip);c.addEventListener('click',()=>{const [a,b,v]=c.dataset.cell.split('|');el.dispatchEvent(new CustomEvent('cell',{detail:{a,b,v}}))})})};
/* tile map: each region a square tile sized by value (rectilinear geography) */
Z.tiles=function(el,tiles,o={}){const mx=Math.max(...tiles.map(t=>t.v));el.innerHTML=`<div style="display:grid;grid-template-columns:repeat(${o.cols||6},1fr);gap:2px">${tiles.map(t=>`<button class="tile" data-k="${t.k}" style="aspect-ratio:1;border:1px solid var(--bd);background:rgba(168,240,0,${(.06+t.v/mx*.7).toFixed(2)});color:${t.v/mx>.55?'#000':'#fff'};cursor:pointer;display:flex;flex-direction:column;justify-content:space-between;padding:6px;text-align:left;font-size:10px"><span>${t.k}</span><span class="mono" style="font-size:11px">${Z.fmt(t.v)}</span></button>`).join('')}</div>`;
 Z.$$('.tile',el).forEach(b=>{b.addEventListener('mousemove',e=>{const t=tiles.find(x=>x.k===b.dataset.k);showTip(e,`<b style="font-weight:500">${t.n||t.k}</b> · ${Z.fmt(t.v)} profiles`)});b.addEventListener('mouseleave',hideTip);b.addEventListener('click',()=>o.onclick&&o.onclick(tiles.find(x=>x.k===b.dataset.k)))})};
Z.dateLabels=(n,end=new Date(2026,11,11))=>Array.from({length:n},(_,i)=>{const d=new Date(end);d.setDate(d.getDate()-(n-1-i));return d.toLocaleDateString('en-GB',{day:'2-digit',month:'short'})});
})();
