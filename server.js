// Kuşbakışı CS — herkese açık lobi sunucusu (Node 18+, paket: ws)
const { WebSocketServer } = require('ws');
const wss = new WebSocketServer({ port: process.env.PORT || 8080, maxPayload: 2048 });
let nid = 1, dirty = false;
const peers = new Map();
const clean = d => ({
  n: String((d && d.n) || '?').slice(0, 14),
  s: [0, 1, 2, 3, 4].includes(d && d.s) ? d.s : 0,
  tm: d && d.tm === 1 ? 1 : 0,
  rd: d && d.rd ? 1 : 0
});
wss.on('connection', ws => {
  if (wss.clients.size > 500) { ws.close(); return; }
  const id = 'p' + nid++;
  ws.alive = true; ws.cnt = 0;
  peers.set(id, clean());
  ws.send(JSON.stringify({ t: 'me', id }));
  dirty = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', m => {
    if (++ws.cnt > 40) return;               // saniyede en fazla 40 mesaj
    try { const j = JSON.parse(m); if (j.t === 'p') { peers.set(id, clean(j.d)); dirty = true; } } catch (_) {}
  });
  ws.on('close', () => { peers.delete(id); dirty = true; });
});
setInterval(() => { for (const ws of wss.clients) ws.cnt = 0; }, 1000);
setInterval(() => {
  if (!dirty) return; dirty = false;
  const m = JSON.stringify({ t: 'peers', peers: [...peers].map(([peer, presence]) => ({ peer, presence })) });
  for (const ws of wss.clients) if (ws.readyState === 1) ws.send(m);
}, 150);
setInterval(() => {
  for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); }
}, 20000);
console.log('Lobi sunucusu hazır, port', process.env.PORT || 8080);
