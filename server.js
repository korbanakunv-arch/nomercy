// Relay WebSocket untuk No Mercy. Server HANYA meneruskan pesan (tanpa logika game),
// protokol sama persis dengan nmWsLib() di client:
//  client -> {t:'j',r,id} | {t:'l',r} | {t:'m',r,a,d,to}
//  server -> {t:'pj',r,id} | {t:'pl',r,id} | {t:'m',r,a,d,from}
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_PEERS = 40, MAX_MSG = 32 * 1024, MAX_RATE = 120, MAX_BUF = 512 * 1024;
const rooms = new Map(); // rid -> Map(id -> ws)
const dir = new Map();   // hostId -> info room terakhir yang diumumkan di 'lobby' (supaya daftar SERVER langsung muncul)

const http_ = http.createServer((q, s) => { s.writeHead(200, { 'Content-Type': 'text/plain' }); s.end('nomercy relay ok · rooms ' + rooms.size); });
const wss = new WebSocketServer({ server: http_, maxPayload: MAX_MSG, perMessageDeflate: false }); // tanpa kompresi = tanpa delay CPU

const ok = (v, n) => typeof v === 'string' && v.length > 0 && v.length <= n;
const send = (ws, str) => { if (ws.readyState === 1 && ws.bufferedAmount < MAX_BUF) ws.send(str); }; // koneksi macet: buang paket, jangan numpuk jadi lag

function leave(ws, rid) {
  const r = rooms.get(rid);
  if (!r || r.get(ws.nid) !== ws) return;
  r.delete(ws.nid); ws.rooms.delete(rid);
  if (rid === 'lobby') dir.delete(ws.nid);
  const m = JSON.stringify({ t: 'pl', r: rid, id: ws.nid });
  r.forEach(p => send(p, m));
  if (!r.size) rooms.delete(rid);
}

wss.on('connection', ws => {
  ws.rooms = new Set(); ws.nid = null; ws.alive = true; ws.win = Date.now(); ws.cnt = 0;
  ws._socket.setNoDelay(true);
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    const n = Date.now();
    if (n - ws.win > 1000) { ws.win = n; ws.cnt = 0; }
    if (++ws.cnt > MAX_RATE) return; // flood
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || !ok(m.r, 40)) return;
    if (m.t === 'j') {
      if (!ok(m.id, 40) || (ws.nid && ws.nid !== m.id)) return;
      let r = rooms.get(m.r);
      if (!r) rooms.set(m.r, r = new Map());
      if (r.has(m.id) || r.size >= MAX_PEERS) return;
      ws.nid = m.id; r.set(m.id, ws); ws.rooms.add(m.r);
      const mine = JSON.stringify({ t: 'pj', r: m.r, id: m.id });
      r.forEach((p, id) => { if (p !== ws) { send(p, mine); send(ws, JSON.stringify({ t: 'pj', r: m.r, id })); } });
      if (m.r === 'lobby') dir.forEach((d, hid) => { if (hid !== m.id && r.has(hid)) send(ws, JSON.stringify({ t: 'm', r: 'lobby', a: 'rooms', d, from: hid })); });
    } else if (m.t === 'l') leave(ws, m.r);
    else if (m.t === 'm') {
      const r = rooms.get(m.r);
      if (!r || r.get(ws.nid) !== ws || !ok(m.a, 12)) return;
      if (m.r === 'lobby' && m.a === 'rooms' && m.d && typeof m.d.id === 'string') { if (m.d.st === 'closed') dir.delete(ws.nid); else dir.set(ws.nid, m.d); }
      const out = JSON.stringify({ t: 'm', r: m.r, a: m.a, d: m.d, from: ws.nid }); // 'from' diisi server -> tidak bisa dipalsukan
      if (Array.isArray(m.to)) { for (const id of m.to) { const p = r.get(id); if (p && p !== ws) send(p, out); } }
      else r.forEach(p => { if (p !== ws) send(p, out); });
    }
  });
  ws.on('close', () => { [...ws.rooms].forEach(rid => leave(ws, rid)); });
  ws.on('error', () => {});
});

// heartbeat: buang koneksi mati & jaga koneksi tetap hidup di Railway/Render
setInterval(() => wss.clients.forEach(ws => { if (!ws.alive) return ws.terminate(); ws.alive = false; ws.ping(); }), 25000);

http_.listen(PORT, () => console.log('relay listen', PORT));
