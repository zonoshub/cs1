// Kuşbakışı CS — lobi + maç aktarma sunucusu (Node 18+, paket: ws)
const { WebSocketServer } = require('ws');
const wss = new WebSocketServer({ port: process.env.PORT || 8080, maxPayload: 65536 });
let nid = 1, mid = 1, dirty = false;
const peers = new Map();   // id -> {d, ws, seen, m}
const matches = new Map(); // id -> {id, host, members:Set}
const clean = d => ({
  n: String((d && d.n) || '?').slice(0, 14),
  s: [0, 1, 2, 3, 4].includes(d && d.s) ? d.s : 0,
  tm: d && d.tm === 1 ? 1 : 0,
  rd: d && d.rd ? 1 : 0
});
const send = (ws, o) => { if (ws && ws.readyState === 1) ws.send(typeof o === 'string' ? o : JSON.stringify(o)); };
const num = id => parseInt(id.slice(1), 10);

function leave(id) {
  const p = peers.get(id); if (!p || !p.m) return;
  const m = matches.get(p.m); p.m = 0; if (!m) return;
  m.members.delete(id);
  if (m.host === id) {
    for (const x of m.members) { const q = peers.get(x); if (q) { q.m = 0; send(q.ws, { t: 'end' }); } }
    matches.delete(m.id);
  } else {
    const h = peers.get(m.host); if (h) send(h.ws, { t: 'left', f: id });
  }
}

// Lobideki herkes hazırsa (en az 2 kişi, takım başına en fazla 5) maçı başlat
function tryStart(s) {
  if (!s) return;
  const L = [...peers].filter(([, p]) => !p.m && p.d.s === s);
  if (L.length < 2 || !L.every(([, p]) => p.d.rd)) return;
  const cnt = [0, 0]; L.forEach(([, p]) => cnt[p.d.tm]++);
  if (cnt[0] > 5 || cnt[1] > 5) return;
  L.sort((a, b) => num(a[0]) - num(b[0]));
  const host = L[0][0], m = { id: mid++, host, members: new Set(L.map(([id]) => id)) };
  matches.set(m.id, m);
  const pl = L.map(([id, p]) => ({ id, n: p.d.n, tm: p.d.tm }));
  for (const [, p] of L) { p.m = m.id; p.d.s = 0; p.d.rd = 0; send(p.ws, { t: 'go', host, pl, h: s > 2 ? 1 : 0 }); }
  dirty = true;
}

wss.on('connection', ws => {
  if (wss.clients.size > 500) { ws.close(); return; }
  const id = 'p' + nid++, p = { d: clean(), ws, seen: Date.now(), m: 0 };
  ws.alive = true; ws.cnt = 0;
  peers.set(id, p);
  send(ws, { t: 'me', id });
  dirty = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    if (++ws.cnt > 400) return;            // saniyede en fazla 400 mesaj
    p.seen = Date.now();
    let j; try { j = JSON.parse(raw); } catch (_) { return; }
    if (j.t === 'p') { if (!p.m) { p.d = clean(j.d); dirty = true; tryStart(p.d.s); } }
    else if (j.t === 'x') { leave(id); }
    else if (j.t === 'm' && p.m) {
      const m = matches.get(p.m); if (!m) return;
      if (id === m.host) {
        if (j.to) { if (m.members.has(j.to)) { const q = peers.get(j.to); if (q) send(q.ws, { t: 'm', d: j.d }); } }
        else for (const x of m.members) if (x !== id) { const q = peers.get(x); if (q) send(q.ws, { t: 'm', d: j.d }); }
      } else { const h = peers.get(m.host); if (h) send(h.ws, { t: 'm', f: id, d: j.d }); }
    }
  });
  ws.on('close', () => { leave(id); peers.delete(id); dirty = true; });
});
setInterval(() => { for (const ws of wss.clients) ws.cnt = 0; }, 1000);
setInterval(() => {
  if (!dirty) return; dirty = false;
  const m = JSON.stringify({ t: 'peers', peers: [...peers].map(([peer, p]) => ({ peer, presence: p.d })) });
  for (const ws of wss.clients) if (ws.readyState === 1) ws.send(m);
}, 150);
// Hayalet temizliği: 30 sn boyunca hiç mesaj atmayan bağlantıyı kapat (proxy arkasında "close" gelmeyebilir)
setInterval(() => {
  const now = Date.now();
  for (const [, p] of peers) if (now - p.seen > 30000) p.ws.terminate();
  for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); }
}, 5000);
console.log('Lobi sunucusu hazır, port', process.env.PORT || 8080);
