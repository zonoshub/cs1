// Kuşbakışı CS — lobi + maç aktarma sunucusu (Node 18+, paket: ws)
const { WebSocketServer } = require('ws');
const wss = new WebSocketServer({ port: process.env.PORT || 8080, maxPayload: 65536 });
let nid = 1, mid = 1, dirty = false;
const opts = { 1: 1, 2: 1, 3: 1, 4: 1 }; // sunucu başına bot ayarı (1 = açık)
const peers = new Map();   // id -> {d, ws, seen, m}
const matches = new Map(); // id -> {id, host, members:Set}
// ---- Hesaplar: kullanıcı adı + şifre (scrypt ile hashlenir). Kayıt: UPSTASH_* ortam değişkenleri varsa Upstash Redis, yoksa dosya ----
const fs = require('fs'), crypto = require('crypto');
const FILE = process.env.DATA_FILE || './accounts.json';
const UURL = process.env.UPSTASH_REDIS_REST_URL, UTOK = process.env.UPSTASH_REDIS_REST_TOKEN;
let mem = {}, ft = null; try { mem = JSON.parse(fs.readFileSync(FILE, 'utf8')); } catch (_) {}
async function up(cmd) {
  const r = await fetch(UURL, { method: 'POST', headers: { Authorization: 'Bearer ' + UTOK }, body: JSON.stringify(cmd) });
  const j = await r.json(); if (j.error) throw new Error(j.error); return j.result;
}
const db = UURL ? {
  async get(k) { const r = await up(['GET', 'u:' + k]); return r ? JSON.parse(r) : null; },
  async set(k, v) { await up(['SET', 'u:' + k, JSON.stringify(v)]); }
} : {
  async get(k) { return mem[k] || null; },
  async set(k, v) { mem[k] = v; clearTimeout(ft); ft = setTimeout(() => fs.writeFile(FILE, JSON.stringify(mem), () => {}), 1000); }
};
for (const sg of ['SIGTERM', 'SIGINT']) process.on(sg, () => { try { if (!UURL) fs.writeFileSync(FILE, JSON.stringify(mem)); } catch (_) {} process.exit(0); });
const hashPw = (pw, salt) => new Promise((res, rej) => crypto.scrypt(pw, Buffer.from(salt, 'hex'), 32, (e, k) => e ? rej(e) : res(k)));
const hex = /^#[0-9a-f]{6}$/i, fails = new Map();
const san = d => {
  d = d || {};
  const ow = (Array.isArray(d.ow) ? d.ow : []).filter(x => typeof x === 'string' && /^[a-z]\d{1,2}$/.test(x)).slice(0, 60);
  for (const k of ['c0', 'o0', 'k0']) if (!ow.includes(k)) ow.push(k);
  return { cr: Math.max(0, Math.min(1e7, Math.floor(+d.cr || 0))), ow,
    cc: hex.test(d.cc) ? d.cc : '#ff4d4d', oc: hex.test(d.oc) ? d.oc : '#ffffff',
    df: typeof d.df === 'string' ? d.df.slice(0, 12) : 'Normal',
    kn: [0, 1, 2].includes(d.kn) ? d.kn : 0 };
};
async function acctMsg(p, j) {
  const reply = o => send(p.ws, Object.assign({ t: 'acct' }, o));
  if (j.t === 'save') { if (p.acct) { p.acct.d = san(j.d); await db.set(p.acct.key, p.acct); } return; }
  if (j.t === 'out') {
    if (p.acct) { p.acct.tokens = p.acct.tokens.filter(x => x !== j.k); await db.set(p.acct.key, p.acct); p.acct = null; }
    return;
  }
  const name = String(j.u || '').trim(), key = name.toLowerCase(), pw = String(j.p || '');
  if (!/^[A-Za-z0-9_]{3,14}$/.test(name)) return reply({ err: 'Kullanıcı adı 3-14 karakter olmalı: harf, rakam, _' });
  const f = fails.get(key);
  if (f && f.n >= 10 && Date.now() - f.t < 600000) return reply({ err: 'Çok fazla yanlış deneme, 10 dakika bekle' });
  const bad = () => { const g = fails.get(key) || { n: 0, t: 0 }; g.n++; g.t = Date.now(); fails.set(key, g); };
  let rec;
  if (j.t === 'reg') {
    if (pw.length < 6 || pw.length > 64) return reply({ err: 'Şifre 6-64 karakter olmalı' });
    if (await db.get(key)) return reply({ err: 'Bu kullanıcı adı alınmış' });
    const salt = crypto.randomBytes(16).toString('hex');
    rec = { key, u: name, salt, hash: (await hashPw(pw, salt)).toString('hex'), tokens: [], d: san(j.d) };
  } else if (j.t === 'login') {
    rec = await db.get(key);
    if (!rec || !crypto.timingSafeEqual(await hashPw(pw, rec.salt), Buffer.from(rec.hash, 'hex'))) { bad(); return reply({ err: 'Kullanıcı adı veya şifre yanlış' }); }
  } else {  // tok
    rec = await db.get(key);
    if (!rec || !rec.tokens.includes(j.k)) return reply({ err: 'Oturum süresi doldu, tekrar giriş yap', out: 1 });
    p.acct = rec; return reply({ ok: 1, u: rec.u, k: j.k, d: rec.d, tok: 1 });
  }
  const k = crypto.randomBytes(24).toString('hex');
  rec.tokens = rec.tokens.concat(k).slice(-5);
  await db.set(key, rec); fails.delete(key);
  p.acct = rec; reply({ ok: 1, u: rec.u, k, d: rec.d });
}

const clean = d => ({
  n: String((d && d.n) || '?').slice(0, 14),
  s: [0, 1, 2, 3, 4].includes(d && d.s) ? d.s : 0,
  tm: d && d.tm === 1 ? 1 : 0,
  rd: d && d.rd ? 1 : 0,
  kn: [0, 1, 2].includes(d && d.kn) ? d.kn : 0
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
  if (!opts[s] && (!cnt[0] || !cnt[1])) return; // botsuz maçta iki takımda da en az 1 kişi olmalı
  L.sort((a, b) => num(a[0]) - num(b[0]));
  const host = L[0][0], m = { id: mid++, host, members: new Set(L.map(([id]) => id)) };
  matches.set(m.id, m);
  const pl = L.map(([id, p]) => ({ id, n: p.d.n, tm: p.d.tm, kn: p.d.kn }));
  for (const [, p] of L) { p.m = m.id; p.d.s = 0; p.d.rd = 0; send(p.ws, { t: 'go', host, pl, h: s > 2 ? 1 : 0, b: opts[s] }); }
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
    else if (['reg', 'login', 'tok', 'out', 'save'].includes(j.t)) acctMsg(p, j).catch(() => { if (j.t !== 'save') send(ws, { t: 'acct', err: 'Sunucu hatası, tekrar dene' }); });
    else if (j.t === 'o' && !p.m && p.d.s && j.s === p.d.s) {   // bot ayarını sadece lobi lideri (en küçük id) değiştirir
      const lead = [...peers].filter(([, q]) => !q.m && q.d.s === j.s).sort((a, b) => num(a[0]) - num(b[0]))[0];
      if (lead && lead[0] === id) { opts[j.s] = j.b ? 1 : 0; dirty = true; }
    }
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
  const m = JSON.stringify({ t: 'peers', o: opts, peers: [...peers].map(([peer, p]) => ({ peer, presence: p.d })) });
  for (const ws of wss.clients) if (ws.readyState === 1) ws.send(m);
}, 150);
// Hayalet temizliği: 30 sn boyunca hiç mesaj atmayan bağlantıyı kapat (proxy arkasında "close" gelmeyebilir)
setInterval(() => {
  const now = Date.now();
  for (const [, p] of peers) if (now - p.seen > 30000) p.ws.terminate();
  for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); }
}, 5000);
console.log('Lobi sunucusu hazır, port', process.env.PORT || 8080);
