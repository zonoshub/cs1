// Classical Shooter — lobi + maç aktarma sunucusu (Node 18+, paket: ws)
const { WebSocketServer } = require('ws');
// HTTP: oyunun kendisini de buradan sun (index.html). Böylece sadece https://<servis>.onrender.com adresini açman yeter.
const http = require('http'), pathM = require('path'), fsM = require('fs');
const httpServer = http.createServer((req, res) => {
  const u = (req.url || '/').split('?')[0];
  if (u === '/healthz') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (u === '/' || u === '/index.html') {
    try { const b = fsM.readFileSync(pathM.join(__dirname, 'index.html')); res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' }); return res.end(b); }
    catch (_) { res.writeHead(500, { 'Content-Type': 'text/plain' }); return res.end('index.html bulunamadi (server.js ile ayni klasorde olmali)'); }
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('404');
});
const wss = new WebSocketServer({ server: httpServer, maxPayload: 65536 });
httpServer.listen(process.env.PORT || 8080);
let nid = 1, mid = 1, dirty = false;
const opts = { 1: 1, 2: 1, 3: 1, 4: 1 }; // bot ayarı (varsayılan açık; lobi lideri kapatıp açabilir)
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
const KBK = ['up', 'down', 'left', 'right', 'fire', 'use', 'reload', 's1', 's2', 's3', 'flash', 'smoke', 'last', 'pickup', 'inspect', 'settings'];
const LAYK = ['fire', 'sw', 'rl', 'act', 'b1', 'b2', 'b3', 'bf', 'bs', 'by', 'gear', 'fs', 'hud', 'kf', 'xh', 'map'];
const clmp = (v, a, b) => Math.max(a, Math.min(b, v));
const isN = v => typeof v === 'number' && Number.isFinite(v);
// Kontrol tuşları, düğme düzeni ve ayarlar hesapla birlikte saklanır
function sanPf(p) {
  if (!p || typeof p !== 'object') return null;
  const kb = {}, lay = {};
  for (const k of KBK) { const v = p.kb && p.kb[k]; if (typeof v === 'string' && v.length > 0 && v.length <= 16) kb[k] = v; }
  for (const id of LAYK) {
    const l = p.lay && p.lay[id];
    if (l && typeof l === 'object' && isN(l.x) && isN(l.y) && isN(l.s)) {
      lay[id] = { x: clmp(l.x, 0, 1), y: clmp(l.y, 0, 1), s: clmp(l.s, 0.3, 3) };
      if (isN(l.o)) lay[id].o = clmp(l.o, 0, 1);
      if (l.h) lay[id].h = 1;
    }
  }
  if (p.lay && p.lay.mo === 0) lay.mo = 0;
  const st = p.st || {}, fg = p.fg || {};
  return { kb, lay,
    st: { s: isN(st.s) ? clmp(st.s, 0.2, 3) : 1, r: st.r === 0 ? 0 : 1, n: st.n === 0 ? 0 : 1 },
    fg: { dk: isN(fg.dk) ? clmp(fg.dk, 0, 1) : 1, mk: isN(fg.mk) ? clmp(fg.mk, 0, 1) : 0.8 } };
}
const san = d => {
  d = d || {};
  const ow = (Array.isArray(d.ow) ? d.ow : []).filter(x => typeof x === 'string' && /^[a-z]\d{1,2}$/.test(x)).slice(0, 60);
  for (const k of ['c0', 'o0', 'k0', 'w0']) if (!ow.includes(k)) ow.push(k);
  return { cr: Math.max(0, Math.min(1e7, Math.floor(+d.cr || 0))), ow,
    cc: hex.test(d.cc) ? d.cc : '#ff4d4d', xt: Number.isInteger(d.xt) && d.xt >= 1 && d.xt <= 8 ? d.xt : 2, oc: hex.test(d.oc) ? d.oc : '#ffffff',
    df: typeof d.df === 'string' ? d.df.slice(0, 12) : 'Normal',
    kn: [0, 1, 2, 3, 4, 5].includes(d.kn) ? d.kn : 0,
    sk: Number.isInteger(d.sk) && d.sk >= 0 && d.sk <= 26 ? d.sk : 0,
    rk: Number.isInteger(d.rk) && d.rk >= 0 && d.rk <= 1e6 ? d.rk : 0,
    xs: Number.isInteger(d.xs) && d.xs >= 0 && d.xs <= 5 ? d.xs : 0, xz: isN(d.xz) ? clmp(d.xz, 0.5, 3) : 1,
    pf: sanPf(d.pf),
    ws: Array.from({ length: 11 }, (_, i) => Array.isArray(d.ws) && Number.isInteger(d.ws[i]) && d.ws[i] >= -1 && d.ws[i] <= 26 ? d.ws[i] : -1) };   // 11 silah (eski 10'luk kayıtlar -1 ile tamamlanır)
};
async function acctMsg(p, j) {
  const reply = o => send(p.ws, Object.assign({ t: 'acct' }, o));
  if (j.t === 'save') { if (p.acct) { const nd = san(j.d); if (!nd.pf && p.acct.d && p.acct.d.pf) nd.pf = p.acct.d.pf; p.acct.d = nd; await db.set(p.acct.key, p.acct); } return; }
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


// ---- Admin girişi: şifre KODDA YOK. Sunucu ortam değişkeninden okunur (Render > Environment) ----
// Seçenek 1 (kolay): ADMIN_PASSWORD = istediğin şifre
// Seçenek 2: ADMIN_SALT + ADMIN_HASH (scrypt özeti; `node make-admin.js <şifre>` ile üretilir)
// İkisi de yoksa admin paneli tamamen kapalıdır.
const admKdf = (pw, salt) => new Promise((res, rej) => crypto.scrypt(pw, Buffer.from(salt, 'hex'), 64, { N: 32768, r: 8, p: 1, maxmem: 128 * 1024 * 1024 }, (e, k) => e ? rej(e) : res(k)));
let ADM_SALT = process.env.ADMIN_SALT || '', ADM_HASH = process.env.ADMIN_HASH || '';
if (process.env.ADMIN_PASSWORD) {
  ADM_SALT = crypto.randomBytes(16).toString('hex');
  ADM_HASH = crypto.scryptSync(String(process.env.ADMIN_PASSWORD), Buffer.from(ADM_SALT, 'hex'), 64, { N: 32768, r: 8, p: 1, maxmem: 128 * 1024 * 1024 }).toString('hex');
}
if (!ADM_HASH) console.log('UYARI: ADMIN_PASSWORD ayarlanmadı, admin paneli kapalı.');
const admFails = new Map();
async function admMsg(p, j, ip) {
  const reply = o => send(p.ws, Object.assign({ t: 'adm' }, o));
  if (!ADM_HASH || !ADM_SALT) return reply({ err: 'Admin paneli kapalı' });
  const f = admFails.get(ip) || { n: 0, t: 0 };
  if (f.n >= 5 && Date.now() - f.t < 900000) return reply({ err: 'Çok fazla yanlış deneme, 15 dakika bekle' });
  if (f.n >= 5) { f.n = 0; }
  const pw = String(j.p || '').slice(0, 128);
  const ok = crypto.timingSafeEqual(await admKdf(pw, ADM_SALT), Buffer.from(ADM_HASH, 'hex'));
  if (!ok) { f.n++; f.t = Date.now(); admFails.set(ip, f); await new Promise(r => setTimeout(r, 1500)); return reply({ err: 'Şifre yanlış' }); }
  admFails.delete(ip); p.adm = 1; reply({ ok: 1 });
}

const clean = d => ({
  n: String((d && d.n) || '?').slice(0, 14),
  s: [0, 1, 2, 3, 4].includes(d && d.s) ? d.s : (Number.isInteger(d && d.s) && d.s >= 10 && d.s < 100000 ? d.s : 0),
  tm: d && d.tm === 1 ? 1 : 0,
  rd: d && d.rd ? 1 : 0,
  kn: [0, 1, 2, 3, 4, 5].includes(d && d.kn) ? d.kn : 0,
  sk: Number.isInteger(d && d.sk) && d.sk >= 0 && d.sk <= 26 ? d.sk : 0,
  wk: d && typeof d.wk === 'string' && /^-?\d{1,2}(,-?\d{1,2}){0,9}$/.test(d.wk) ? d.wk : ''
});
// ---- Özel sunucular: isim + (isteğe bağlı) şifre. Şifre scrypt ile hashlenir, düz metin saklanmaz ----
const rooms = new Map(), rfails = new Map(); let nroom = 10;   // 1-4 sabit sunucular, 10+ özel sunucular
async function roomMsg(p, j, ip) {
  const reply = o => send(p.ws, Object.assign({ t: 'room' }, o));
  p.auth = p.auth || new Set();
  if (j.t === 'rc') {
    const n = String(j.n || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 20), pw = String(j.p || '').slice(0, 32);
    if (n.length < 3) return reply({ err: 'Sunucu adı en az 3 karakter olmalı' });
    if (rooms.size >= 60) return reply({ err: 'Çok fazla sunucu var, biraz sonra dene' });
    let mine = 0; for (const r of rooms.values()) if (r.ip === ip) mine++;
    if (mine >= 3) return reply({ err: 'En fazla 3 sunucu kurabilirsin' });
    const r = { id: nroom++, n, hc: j.h ? 1 : 0, ip, ts: Date.now(), pw: null };
    if (pw) { const salt = crypto.randomBytes(16).toString('hex'); r.pw = { salt, hash: (await hashPw(pw, salt)).toString('hex') }; }
    rooms.set(r.id, r); opts[r.id] = 1; p.auth.add(r.id); dirty = true;
    return reply({ ok: 1, id: r.id, n: r.n, hc: r.hc, lock: r.pw ? 1 : 0 });
  }
  const r = rooms.get(+j.id); if (!r) return reply({ err: 'Sunucu bulunamadı' });
  if (r.pw) {
    const key = ip + ':' + r.id, f = rfails.get(key) || { n: 0, t: 0 };
    if (f.n >= 6 && Date.now() - f.t >= 300000) f.n = 0;
    if (f.n >= 6) return reply({ err: 'Çok fazla yanlış deneme, 5 dakika bekle' });
    const ok = crypto.timingSafeEqual(await hashPw(String(j.p || '').slice(0, 32), r.pw.salt), Buffer.from(r.pw.hash, 'hex'));
    if (!ok) { f.n++; f.t = Date.now(); rfails.set(key, f); return reply({ err: 'Şifre yanlış' }); }
    rfails.delete(key);
  }
  p.auth.add(r.id); dirty = true;
  reply({ ok: 1, id: r.id, n: r.n, hc: r.hc, lock: r.pw ? 1 : 0 });
}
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
  const pl = L.map(([id, p]) => ({ id, n: p.d.n, tm: p.d.tm, kn: p.d.kn, sk: p.d.sk, wk: p.d.wk }));
  const hc = s >= 10 ? ((rooms.get(s) || {}).hc ? 1 : 0) : (s > 2 ? 1 : 0);
  for (const [, p] of L) { p.m = m.id; p.d.s = 0; p.d.rd = 0; send(p.ws, { t: 'go', host, pl, h: hc, b: opts[s] }); }
  dirty = true;
}

wss.on('connection', (ws, req) => {
  const ip = String((req.headers['x-forwarded-for'] || req.socket.remoteAddress || '?')).split(',')[0].trim();
  if (wss.clients.size > 500) { ws.close(); return; }
  const id = 'p' + nid++, p = { d: clean(), ws, seen: Date.now(), m: 0 };
  ws.alive = true; ws.cnt = 0; ws.p = p;
  peers.set(id, p);
  send(ws, { t: 'me', id });
  dirty = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    if (++ws.cnt > 400) return;            // saniyede en fazla 400 mesaj
    p.seen = Date.now();
    let j; try { j = JSON.parse(raw); } catch (_) { return; }
    if (j.t === 'p') { if (!p.m) { p.d = clean(j.d); if (p.d.s >= 10) { const r = rooms.get(p.d.s); if (!r || (r.pw && !(p.auth && p.auth.has(p.d.s)))) p.d.s = 0; } dirty = true; tryStart(p.d.s); } }
    else if (j.t === 'rc' || j.t === 'rj') roomMsg(p, j, ip).catch(() => send(ws, { t: 'room', err: 'Sunucu hatası, tekrar dene' }));
    else if (j.t === 'x') { leave(id); }
    else if (['reg', 'login', 'tok', 'out', 'save'].includes(j.t)) acctMsg(p, j).catch(() => { if (j.t !== 'save') send(ws, { t: 'acct', err: 'Sunucu hatası, tekrar dene' }); });
    else if (j.t === 'o' && !p.m && p.d.s && j.s === p.d.s) {   // bot ayarını sadece lobi lideri (en küçük id) değiştirir
      const lead = [...peers].filter(([, q]) => !q.m && q.d.s === j.s).sort((a, b) => num(a[0]) - num(b[0]))[0];
      if (lead && lead[0] === id) { opts[j.s] = j.b ? 1 : 0; dirty = true; }
    }
    else if (j.t === 'adm') admMsg(p, j, ip).catch(() => send(ws, { t: 'adm', err: 'Sunucu hatası' }));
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
  const cnt = {}; for (const [, p] of peers) if (p.d.s >= 10) cnt[p.d.s] = (cnt[p.d.s] || 0) + 1;
  const rl = [...rooms.values()].map(r => ({ id: r.id, n: r.n, hc: r.hc, lock: r.pw ? 1 : 0, c: cnt[r.id] || 0 }));
  // şifreli sunucudakilerin bilgisi, içeri girmemiş kişilere gizlenir
  const build = viewer => JSON.stringify({ t: 'peers', o: opts, r: rl, peers: [...peers].map(([peer, p]) => {
    const r = p.d.s >= 10 && rooms.get(p.d.s), hide = r && r.pw && !(viewer && viewer.auth && viewer.auth.has(r.id));
    return { peer, presence: hide ? { n: '?', s: -1, tm: 0, rd: 0, kn: 0, sk: 0, wk: '' } : p.d };
  }) });
  const pub = build(null);
  for (const ws of wss.clients) if (ws.readyState === 1) {
    const need = ws.p && ws.p.auth && ws.p.auth.size && rl.some(r => r.lock && ws.p.auth.has(r.id));
    ws.send(need ? build(ws.p) : pub);
  }
}, 150);
// Hayalet temizliği: 30 sn boyunca hiç mesaj atmayan bağlantıyı kapat (proxy arkasında "close" gelmeyebilir)
setInterval(() => {
  const now = Date.now();
  const used = new Set(); for (const [, p] of peers) if (p.d.s >= 10) used.add(p.d.s);
  for (const [id, r] of rooms) { if (used.has(id)) r.ts = now; else if (now - r.ts > 120000) { rooms.delete(id); delete opts[id]; dirty = true; } }
  for (const [, p] of peers) if (now - p.seen > 30000) p.ws.terminate();
  for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); }
}, 5000);
console.log('Lobi sunucusu hazır, port', process.env.PORT || 8080);
