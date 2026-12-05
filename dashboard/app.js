(() => {
'use strict';
const $ = s => document.querySelector(s);
const qs = new URLSearchParams(location.search);
const TRACKER = qs.get('tracker') || (['', 'localhost'].includes(location.hostname) ? '127.0.0.1' : location.hostname);
const DEMO = qs.has('demo');
const TOTAL = 256, MB = 0.25;
const COLORS = ['#FF5C8D', '#E9D8C8', '#85A3B2', '#C2527F', '#4F7186'];
const FALLBACK = { peer1: 'L1', peer2: 'L1', peer3: 'L2', peer4: 'L2', peer5: 'L3' };
const esc = s => String(s ?? '').replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
const fmt = n => (+n || 0).toFixed(1);
const fmtT = d => d.toLocaleTimeString([], { hour12: false });
const chip = (c, i, t) => `<span class="chip ${c}"><i>${i}</i>${t}</span>`;
const card = (l, n, s = '') => `<div class="card"><span>${l}</span><b>${n}</b><small>${s}</small></div>`;
$('#trk').textContent = `tracker ${TRACKER}:9001${DEMO ? ' (demo data)' : ''}`;

let mode = 'live';
const S = { cur: null, ghost: new Map(), hist: {}, events: [], ok: 0, down: false, restart: false };
const ROLE = { seed: ['seed', '◆', 'Seeder'], done: ['ok', '✓', 'Complete, seeding'], dl: ['dl', '↓', 'Downloading, serving'], wait: ['wait', '◌', 'Waiting'] };
const roleOf = p => p.is_seed ? 'seed' : p.chunks_held >= TOTAL ? 'done' : p.chunks_held > 0 ? 'dl' : 'wait';
const ev = (k, i, t) => { S.events.unshift({ ts: new Date(), k, i, t }); S.events.length = Math.min(S.events.length, 200); };

/* ---------- demo data (open with ?demo=1) ---------- */
const t0 = Date.now();
function demo() {
  const t = (Date.now() - t0) / 1000, dl = (d, r) => Math.max(0, Math.min(TOTAL, Math.floor((t - d) * r)));
  const P = (peer_id, host, port, is_seed, chunks_held, alive = true) => ({ peer_id, host, port, is_seed, chunks_held, alive });
  return [P('peer1', '192.168.1.20', 9101, true, 256), P('peer2', '192.168.1.20', 9102, false, dl(1, 9)),
    P('peer3', '192.168.1.21', 9101, false, dl(3, 8)), P('peer4', '192.168.1.21', 9102, false, Math.min(dl(4, 7), 120), !(t > 18 && t < 30) && true),
    P('peer5', '192.168.1.22', 9101, false, dl(5, 10))];
}

/* ---------- live polling ---------- */
async function poll() {
  const ctl = new AbortController(), to = setTimeout(() => ctl.abort(), 2000);
  try {
    const list = DEMO ? demo() : (await (await fetch(`http://${TRACKER}:9001/status`, { signal: ctl.signal, cache: 'no-store' })).json()).peers || [];
    if (S.down) ev('in', '●', 'Tracker connection restored');
    S.down = false; S.ok = Date.now(); ingest(list);
  } catch (e) {
    if (!S.down && S.ok) ev('bad', '✕', 'Tracker unreachable');
    S.down = true;
  }
  clearTimeout(to); drawLive(); setTimeout(poll, 1000);
}

function ingest(list) {
  const now = Date.now(), cur = new Map(list.map(p => [p.peer_id, p])), prev = S.cur || new Map();
  if (prev.size >= 2 && !cur.size) { S.restart = true; ev('warn', '!', 'Tracker restarted, waiting for peers to re-register'); }
  if (cur.size) S.restart = false;
  for (const [id, p] of cur) {
    const o = prev.get(id); S.ghost.delete(id);
    if (!o) ev('in', '+', `${id} joined at ${p.host}:${p.port}`);
    else {
      if (o.alive && !p.alive) ev('bad', '✕', `${id} marked dead`);
      if (!o.alive && p.alive) ev('in', '↺', `${id} returned`);
      if (!p.is_seed && !o.chunks_held && p.chunks_held) ev('dl', '↓', `${id} started receiving`);
      if (!p.is_seed && o.chunks_held < TOTAL && p.chunks_held >= TOTAL) ev('ok', '✓', `${id} has all ${TOTAL} chunks`);
    }
    S.hist[id] = [...(S.hist[id] || []), [now, p.chunks_held]].filter(h => now - h[0] < 6000);
  }
  if (cur.size) for (const [id, o] of prev) if (!cur.has(id)) { S.ghost.set(id, { ...o, at: now }); ev('warn', '–', `${id} removed from tracker`); }
  S.cur = cur;
}

const speed = id => {
  const h = S.hist[id] || []; if (h.length < 2) return 0;
  const a = h[0], b = h[h.length - 1], dt = (b[0] - a[0]) / 1000;
  return dt > .5 ? Math.max(0, (b[1] - a[1]) / dt * MB) : 0;
};

function entries() {
  const now = Date.now(), out = [];
  for (const p of (S.cur || new Map()).values()) out.push({ ...p, st: p.alive ? 'alive' : 'dead' });
  for (const [id, g] of S.ghost) now - g.at > 30000 ? S.ghost.delete(id) : out.push({ ...g, alive: false, st: 'gone' });
  return out;
}

function drawLive() {
  const age = (Date.now() - S.ok) / 1000;
  $('#live').classList.toggle('dim', S.down);
  $('#banner').hidden = !(S.down || S.restart);
  $('#banner').textContent = S.down ? `Tracker unreachable at ${TRACKER}:9001. Showing the last data received.` : 'Tracker restarted. Waiting for peers to re-register.';
  $('#dot').className = S.down ? 'bad' : 'ok';
  $('#connText').textContent = S.down ? 'Unreachable' : S.restart ? 'Waiting for peers' : 'Connected';
  $('#age').textContent = S.ok ? `updated ${Math.floor(age)} s ago` : 'no data yet';
  $('#age').classList.toggle('stale', age > 3);
  if (mode !== 'live') return;

  const es = entries(), real = es.filter(p => p.st !== 'gone'), alive = real.filter(p => p.alive).length;
  const dls = real.filter(p => !p.is_seed && p.chunks_held > 0 && p.chunks_held < TOTAL).length;
  $('#cards').innerHTML = card('Registered', real.length, 'peers on the tracker')
    + card('Alive / dead', `${alive}<em>/ ${real.length - alive}</em>`, 'heartbeat within 15 s')
    + card('Seeders', real.filter(p => p.is_seed).length, 'original source')
    + card('Downloading', dls, 'also serving chunks')
    + card('Complete', real.filter(p => !p.is_seed && p.chunks_held >= TOTAL).length, 'all chunks received');

  const hosts = [...new Set(es.map(p => p.host))].sort();
  let rows = '';
  hosts.forEach((h, i) => {
    rows += `<tr class="grp"><td colspan="5">Laptop ${i + 1}<span>${esc(h)}</span></td></tr>`;
    es.filter(p => p.host === h).sort((a, b) => a.peer_id.localeCompare(b.peer_id)).forEach(p => {
      const r = ROLE[roleOf(p)], pc = p.chunks_held / TOTAL * 100;
      const st = p.st === 'alive' ? chip('ok', '●', 'Alive') : p.st === 'dead' ? chip('dead', '✕', 'Dead') : chip('wait', '–', 'Removed');
      rows += `<tr class="${p.alive ? '' : 'off'}"><td class="mono">${esc(p.peer_id)}</td><td class="mono mute">${esc(p.host)}:${p.port}</td><td>${chip(r[0], r[1], r[2])}</td>`
        + `<td><div class="bar ${roleOf(p)}"><i style="width:${pc}%"></i></div><span class="n mono">${p.chunks_held}/${TOTAL}</span></td><td>${st}</td></tr>`;
    });
  });
  $('#tbl').innerHTML = `<thead><tr><th>Peer</th><th>Address</th><th>Role</th><th>Chunks</th><th>Status</th></tr></thead><tbody>${rows || '<tr><td colspan="5" class="empty">No peers registered yet.</td></tr>'}</tbody>`;

  swarm($('#sw'), es.map(p => ({ id: p.peer_id, host: p.host, seed: p.is_seed, pct: p.chunks_held / TOTAL * 100, dead: !p.alive, gone: p.st === 'gone' })), []);

  $('#prog').innerHTML = es.filter(p => !p.is_seed && p.st !== 'gone').map(p => {
    const pc = p.chunks_held / TOTAL * 100;
    return `<div class="pr"><div><b class="mono">${esc(p.peer_id)}</b><span class="mute mono">${Math.round(pc)}%</span></div><div class="bar ${roleOf(p)}"><i style="width:${pc}%"></i></div>`
      + `<small class="mono mute">${p.chunks_held}/${TOTAL} chunks · ${p.chunks_held >= TOTAL ? 'complete' : p.alive ? `≈ ${speed(p.peer_id).toFixed(1)} MB/s` : 'no heartbeat'}</small></div>`;
  }).join('') || '<p class="empty">No downloaders yet.</p>';

  $('#feed').innerHTML = S.events.map(e => `<li class="${e.k}"><time>${fmtT(e.ts)}</time><i>${e.i}</i><span>${esc(e.t)}</span></li>`).join('') || '<li class="empty">Waiting for activity…</li>';
}

/* ---------- swarm drawing (shared by Live and Replay) ---------- */
function swarm(svg, nodes, edges) {
  const W = 520, H = 340, hs = [...new Set(nodes.map(n => n.host))].sort(), cw = W / Math.max(hs.length, 1), pos = {};
  const ids = nodes.map(n => n.id).sort();
  let g = `<defs>${COLORS.map((c, i) => `<marker id="ah${i}" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="9" markerHeight="9" markerUnits="userSpaceOnUse" orient="auto"><path d="M0 0L10 5L0 10z" fill="${c}"/></marker>`).join('')}</defs>`;
  hs.forEach((h, i) => {
    const list = nodes.filter(n => n.host === h).sort((a, b) => a.id.localeCompare(b.id));
    g += `<rect class="box" x="${i * cw + 8}" y="8" width="${cw - 16}" height="${H - 16}" rx="14"/><text class="lbl" x="${i * cw + cw / 2}" y="30" text-anchor="middle">Laptop ${i + 1}</text>`;
    list.forEach((n, j) => pos[n.id] = { x: i * cw + cw / 2, y: 48 + (j + .5) * (H - 60) / list.length });
  });
  const mx = Math.max(1, ...edges.map(e => e.n));
  for (const e of edges) {
    const a = pos[e.a], b = pos[e.b]; if (!a || !b) continue;
    const dx = b.x - a.x, dy = b.y - a.y, L = Math.hypot(dx, dy) || 1, ux = dx / L, uy = dy / L;
    const x1 = a.x + ux * 26, y1 = a.y + uy * 26, x2 = b.x - ux * 30, y2 = b.y - uy * 30;
    const cx = (a.x + b.x) / 2 - uy * 34, cy = (a.y + b.y) / 2 + ux * 34, ci = Math.max(0, ids.indexOf(e.a)) % COLORS.length;
    g += `<path d="M${x1} ${y1}Q${cx} ${cy} ${x2} ${y2}" fill="none" stroke="${COLORS[ci]}" stroke-width="${1.2 + e.n / mx * 4}" opacity="${e.hot ? 1 : .55}"`
      + `${e.hot ? ` stroke-dasharray="7 7" stroke-dashoffset="${-(performance.now() / 25) % 14}"` : ''} marker-end="url(#ah${ci})"/>`
      + `<text class="cnt" x="${(x1 + 2 * cx + x2) / 4}" y="${(y1 + 2 * cy + y2) / 4}" text-anchor="middle">${e.n}</text>`;
  }
  for (const n of nodes) {
    const p = pos[n.id], pc = Math.min(100, n.pct), cls = n.dead ? 'dead' : n.seed ? 'seed' : pc >= 100 ? 'done' : 'dl';
    g += `<g class="node ${cls} ${n.gone ? 'gone' : ''}" transform="translate(${p.x} ${p.y})"><circle class="trk" r="22"/>`
      + `<circle class="arc" r="22" pathLength="100" stroke-dasharray="${n.seed ? 100 : pc} 100" transform="rotate(-90)"/><circle class="core" r="16"/>`
      + `<text class="pc" y="4" text-anchor="middle">${n.dead ? '✕' : n.seed ? '◆' : Math.round(pc)}</text><text class="nid" y="43" text-anchor="middle">${esc(n.id)}</text></g>`;
  }
  svg.innerHTML = g;
}

/* ---------- replay ---------- */
let R = null, rt = 0, playing = false, spd = 1, rkey = '';

function parseCSV(text) {
  const rows = []; let row = [], f = '', q = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (q) { if (c === '"') { if (text[i + 1] === '"') { f += '"'; i++; } else q = false; } else f += c; }
    else if (c === '"') q = true;
    else if (c === ',') { row.push(f); f = ''; }
    else if (c === '\n') { row.push(f); rows.push(row); row = []; f = ''; }
    else if (c !== '\r') f += c;
  }
  if (f || row.length) { row.push(f); rows.push(row); }
  return rows;
}

async function load(files) {
  const rows = [];
  for (const f of files) if (/\.csv$/i.test(f.name)) rows.push(...parseCSV(await f.text()));
  build(rows);
}

function build(rows) {
  const by = {};
  for (const r of rows) {
    if (r.length < 4 || isNaN(+r[0])) continue;
    let d = {}; try { d = JSON.parse(r[3] || '{}'); } catch { }
    (by[r[1]] ||= []).push({ t: +r[0], type: r[2], d });
  }
  const ids = Object.keys(by).sort();
  if (!ids.length) return alert('No log rows found. Drop the logs\\peerN.csv files.');
  const peers = {}, recv = [], marks = [];
  for (const id of ids) {
    let evs = by[id].sort((a, b) => a.t - b.t);
    const s = evs.map(e => e.type).lastIndexOf('PEER_STARTED');   // keep only the latest run
    if (s > 0) evs = evs.slice(s);
    const st = evs.find(e => e.type === 'DOWNLOAD_START'), base = (st || evs[0]).t;
    const p = peers[id] = { seed: !!evs.find(e => e.type === 'PEER_STARTED')?.d.seed, have: +st?.d.already_have || 0, end: null };
    const mk = (t, k, i, txt) => marks.push({ t, k, i, txt });
    for (const { t: ts, type, d } of evs) {
      const t = ts - base;
      switch (type) {
        case 'CHUNK_RECEIVED': recv.push({ t, from: d.from, to: id }); break;
        case 'DOWNLOAD_START': mk(t, 'dl', '▶', `${id} started, ${d.already_have || 0} chunks already on disk`); break;
        case 'PEER_ADDED': mk(t, 'in', '+', `${id} found source ${d.peer}`); break;
        case 'PEER_DROPPED': mk(t, 'bad', '✕', `${id} dropped ${d.peer} (${d.reason || 'failures'})`); break;
        case 'PEER_REVIVED': mk(t, 'in', '↺', `${id} revived ${d.peer}`); break;
        case 'CHUNK_FAILED': mk(t, d.reason === 'hash_mismatch' ? 'bad' : 'warn', '!', `${id}: chunk ${d.chunk} from ${d.from} failed (${d.reason})`); break;
        case 'CHUNKS_RETRIED': mk(t, 'warn', '↻', `${id} retrying ${Array.isArray(d.chunks) ? d.chunks.length : d.chunks} chunks`); break;
        case 'DOWNLOAD_COMPLETE':
          p.end = { t, secs: d.seconds ?? d.download_seconds, ok: !!d.file_hash_ok };
          mk(t, d.file_hash_ok ? 'ok' : 'bad', d.file_hash_ok ? '✓' : '✕', `${id} finished in ${fmt(p.end.secs)} s, file ${d.file_hash_ok ? 'verified' : 'NOT verified'}`); break;
        case 'DOWNLOAD_FAILED': p.end = { t, fail: true }; mk(t, 'bad', '✕', `${id} download failed: ${d.reason || ''}`); break;
      }
    }
  }
  marks.sort((a, b) => a.t - b.t); recv.sort((a, b) => a.t - b.t);
  const known = S.cur && ids.every(i => S.cur.has(i)), hosts = {};
  ids.forEach(i => hosts[i] = known ? S.cur.get(i).host : (FALLBACK[i] || 'L?'));
  R = { peers, recv, marks, hosts, dur: Math.max(1, ...recv.map(r => r.t), ...marks.map(m => m.t)) };
  rt = 0; playing = false; rkey = '';
  $('#drop').hidden = true; $('#rview').hidden = false; $('#play').textContent = 'Play';
}

function drawReplay() {
  const ids = Object.keys(R.peers).sort(), have = {}, src = {}, cnt = {}, last = {};
  let shown = 0;
  ids.forEach(id => { have[id] = R.peers[id].seed ? TOTAL : R.peers[id].have; src[id] = {}; });
  for (const r of R.recv) if (r.t <= rt && id0(r)) {
    have[r.to]++; src[r.to][r.from] = (src[r.to][r.from] || 0) + 1;
    const k = r.from + '>' + r.to; cnt[k] = (cnt[k] || 0) + 1; last[k] = r.t; shown++;
  }
  function id0(r) { return r.to in R.peers; }
  const edges = Object.keys(cnt).map(k => { const [a, b] = k.split('>'); return { a, b, n: cnt[k], hot: playing && rt - last[k] < .15 * spd + .3 }; });
  swarm($('#rsw'), ids.map(id => ({ id, host: R.hosts[id], seed: R.peers[id].seed, pct: have[id] / TOTAL * 100 })), edges);
  $('#rclock').textContent = `${fmt(rt)} / ${fmt(R.dur)} s`;
  if (playing) $('#scrub').value = rt / R.dur * 1000;

  const vis = R.marks.filter(m => m.t <= rt), key = shown + '|' + vis.length;
  if (key === rkey) return; rkey = key;
  const dls = ids.filter(i => !R.peers[i].seed), fin = id => R.peers[id].end && rt >= R.peers[id].end.t ? R.peers[id].end : null;
  $('#rcards').innerHTML = card('Peers', ids.length, `${dls.length} downloaders`)
    + card('Chunk transfers', shown, `of ${R.recv.length} logged`)
    + card('Timeline', `${fmt(rt)}<em>s</em>`, `of ${fmt(R.dur)} s`)
    + card('Files verified', `${dls.filter(i => fin(i)?.ok).length}<em>/ ${dls.length}</em>`, 'whole-file SHA-256');
  $('#bars').innerHTML = `<div class="legend">${ids.map((id, i) => `<span><u style="background:${COLORS[i % 5]}"></u>${id}</span>`).join('')}<span><u class="disk"></u>on disk</span></div>`
    + dls.map(id => {
      const from = ids.filter(s => src[id][s]);
      return `<div class="pr"><div><b class="mono">${id}</b><span class="mute mono">${Math.min(TOTAL, have[id])}/${TOTAL}</span></div>`
        + `<div class="bar stack"><i class="disk" style="width:${R.peers[id].have / TOTAL * 100}%"></i>${from.map(s => `<i style="width:${src[id][s] / TOTAL * 100}%;background:${COLORS[ids.indexOf(s) % 5]}"></i>`).join('')}</div>`
        + `<small class="mono mute">${from.map(s => `${s} ${src[id][s]}`).join(' · ') || '–'}</small></div>`;
    }).join('');
  $('#res').innerHTML = `<thead><tr><th>Peer</th><th>Transfer time</th><th>File check</th></tr></thead><tbody>${dls.map(id => {
    const e = fin(id);
    return `<tr><td class="mono">${id}</td><td class="mono">${e && !e.fail ? fmt(e.secs) + ' s' : '–'}</td><td>${e ? (e.fail ? chip('dead', '✕', 'Download failed') : e.ok ? chip('ok', '✓', 'File verified') : chip('dead', '✕', 'Not verified')) : chip('wait', '…', 'Running')}</td></tr>`;
  }).join('')}</tbody>`;
  $('#rfeed').innerHTML = vis.slice().reverse().map(m => `<li class="${m.k}"><time>${fmt(m.t)} s</time><i>${m.i}</i><span>${esc(m.txt)}</span></li>`).join('') || '<li class="empty">Press Play.</li>';
}

/* ---------- wiring ---------- */
function setMode(m) {
  mode = m;
  document.querySelectorAll('.nav').forEach(b => b.classList.toggle('on', b.dataset.mode === m));
  $('#live').hidden = m !== 'live'; $('#replay').hidden = m !== 'replay';
  $('#title').textContent = m === 'live' ? 'Live swarm' : 'Run replay';
  $('#sub').textContent = m === 'live' ? 'Tracker data, refreshed every second' : 'Rebuilt from the peers’ CSV logs';
  rkey = ''; if (m === 'live') drawLive();
}
document.querySelectorAll('.nav').forEach(b => b.onclick = () => setMode(b.dataset.mode));
document.querySelectorAll('.pickbtn').forEach(b => b.onclick = () => $('#file').click());
$('#file').onchange = e => load([...e.target.files]);
addEventListener('dragover', e => e.preventDefault());
addEventListener('drop', e => { e.preventDefault(); setMode('replay'); load([...e.dataTransfer.files]); });
$('#play').onclick = () => { if (!R) return; if (rt >= R.dur) rt = 0; playing = !playing; $('#play').textContent = playing ? 'Pause' : 'Play'; };
$('#scrub').oninput = e => { if (R) { rt = e.target.value / 1000 * R.dur; rkey = ''; } };
$('#spd').onchange = e => spd = +e.target.value;

let lastTs = 0;
(function tick(ts) {
  if (playing && R) {
    rt = Math.min(R.dur, rt + (ts - lastTs) / 1000 * spd);
    if (rt >= R.dur) { playing = false; $('#play').textContent = 'Replay'; }
  }
  lastTs = ts;
  if (mode === 'replay' && R) drawReplay();
  requestAnimationFrame(tick);
})(0);

poll();
})();