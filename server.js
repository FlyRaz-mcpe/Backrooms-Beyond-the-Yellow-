'use strict';
/* BACKROOMS: Beyond the Yellow Walls — multiplayer server (Node.js + ws), built for the Render free tier.
 * Protocol = exactly what net-multiplayer.js (client) sends/expects:
 *   server -> client : hi, joined, room, rooms, player_join, player_leave, move, state, event, pong, kicked, left, err
 *   client -> server : create, join, resume, list, leave, set{public|locked|level|max}, kick, start, event, state, move, ping
 * HTTP: GET / (and /health) -> 200 OK  (Render health-check, wakes the instance)
 * Empty rooms are deleted. A dropped player keeps its slot for 25 s (page change between levels / reconnect).
 */
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const MAX_ROOMS = 300, MAX_CLIENTS = 600, MAX_PAYLOAD = 4096, MSG_PER_SEC = 80;
const HEARTBEAT_MS = 25000, AWAY_GRACE_MS = 25000;
const ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const MAX_LEVEL = 22;

const rooms = new Map();          // code -> Room
let clients = 0, nextId = 1;

const num = (v, d = 0) => (typeof v === 'number' && Number.isFinite(v) ? v : d);
const int = (v, a, b, d) => { v = Math.round(num(v, d)); return Math.max(a, Math.min(b, v)); };
const cleanName = s => String(s == null ? '' : s).replace(/[^\p{L}\p{N} _.\-]/gu, '').trim().slice(0, 16) || 'AGENT';
const rcode = n => { let c = ''; const b = crypto.randomBytes(n); for (let i = 0; i < n; i++) c += ALPHABET[b[i] % ALPHABET.length]; return c; };
const token = () => crypto.randomBytes(12).toString('hex');

function genCode() {
  for (let i = 0; i < 300; i++) { const c = rcode(i < 150 ? 5 : 6); if (!rooms.has(c)) return c; }
  return null;
}
function send(ws, o) { if (ws && ws.readyState === WebSocket.OPEN) { try { ws.send(JSON.stringify(o)); } catch (_) { /* closed */ } } }
const err = (ws, code, msg) => send(ws, { t: 'err', code, msg });

class Player {
  constructor(name, ws) {
    this.id = nextId++; this.name = name; this.ws = ws; this.token = token();
    this.hp = 100; this.alive = true; this.away = false; this.awayTimer = null; this.room = null;
  }
  pub() { return { id: this.id, name: this.name, hp: this.hp, alive: this.alive, away: this.away }; }
}

class Room {
  constructor(code, host, opt) {
    this.code = code; this.host = host.id;
    this.level = int(opt.level, 0, MAX_LEVEL, 0);
    this.seed = crypto.randomBytes(4).readUInt32BE(0);
    this.started = false; this.public = !!opt.public; this.locked = false;
    this.max = int(opt.max, 2, 8, 4);
    this.players = new Map();
  }
  pub() {
    return { code: this.code, host: this.host, level: this.level, seed: this.seed, started: this.started,
      public: this.public, locked: this.locked, max: this.max, players: [...this.players.values()].map(p => p.pub()) };
  }
  listItem() { return { code: this.code, level: this.level, players: this.players.size, max: this.max, started: this.started }; }
  broadcast(o, except) {
    const d = JSON.stringify(o);
    for (const p of this.players.values()) {
      if (p === except || p.away || !p.ws || p.ws.readyState !== WebSocket.OPEN) continue;
      try { p.ws.send(d); } catch (_) { /* ignore */ }
    }
  }
  sync() { this.broadcast(Object.assign({ t: 'room' }, this.pub())); pushRooms(); }
}

const publicList = () => [...rooms.values()].filter(r => r.public && !r.locked && r.players.size < r.max).map(r => r.listItem()).slice(0, 30);
let pushT = null;
function pushRooms() {                      // lobby screens (players not in a room) get the public list without pressing REFRESH
  if (pushT) return;
  pushT = setTimeout(() => {
    pushT = null;
    const d = JSON.stringify({ t: 'rooms', list: publicList() });
    for (const ws of wss.clients) if (!ws.player && ws.readyState === WebSocket.OPEN) { try { ws.send(d); } catch (_) { /* ignore */ } }
  }, 400);
}

function removePlayer(p, reason) {
  const room = p.room; if (!room) return;
  clearTimeout(p.awayTimer); p.awayTimer = null;
  room.players.delete(p.id); p.room = null;
  if (room.players.size === 0) { rooms.delete(room.code); console.log(`[${room.code}] deleted (empty) rooms=${rooms.size}`); pushRooms(); return; }
  if (room.host === p.id) {                       // host left -> next present player becomes host
    const next = [...room.players.values()].find(x => !x.away) || [...room.players.values()][0];
    room.host = next.id;
  }
  room.broadcast({ t: 'player_leave', id: p.id, name: p.name, reason: reason || 'left' });
  room.sync();
}

function attach(ws, room, p, resumed) {
  p.ws = ws; ws.player = p; p.away = false; clearTimeout(p.awayTimer); p.awayTimer = null;
  send(ws, { t: 'joined', you: p.id, token: p.token, room: room.pub(), resumed: !!resumed });
}

/* ---------- HTTP ---------- */
const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  const h = { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-store', 'Access-Control-Allow-Origin': '*' };
  if (url === '/' || url === '/health' || url === '/healthz') { res.writeHead(200, h); res.end(req.method === 'HEAD' ? undefined : 'OK'); return; }
  if (url === '/stats') { res.writeHead(200, Object.assign(h, { 'Content-Type': 'application/json' })); res.end(JSON.stringify({ rooms: rooms.size, clients, uptime: Math.round(process.uptime()) })); return; }
  res.writeHead(404, h); res.end('Not found');
});

/* ---------- WebSocket ---------- */
const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD, perMessageDeflate: false });

wss.on('connection', ws => {
  if (clients >= MAX_CLIENTS) { ws.close(1013, 'busy'); return; }
  clients++; ws.isAlive = true; ws.player = null; ws.bk = { t: Date.now(), n: 0 };
  ws.on('pong', () => { ws.isAlive = true; });
  send(ws, { t: 'hi' });
  send(ws, { t: 'rooms', list: publicList() });
  ws.on('message', (raw, bin) => {
    if (bin) return;
    const now = Date.now(); if (now - ws.bk.t >= 1000) { ws.bk.t = now; ws.bk.n = 0; }
    if (++ws.bk.n > MSG_PER_SEC) return;
    let m; try { m = JSON.parse(raw.toString()); } catch (_) { return; }
    if (!m || typeof m.t !== 'string') return;
    ws.isAlive = true;
    try { handle(ws, m); } catch (e) { console.error('handler error', e); }
  });
  ws.on('close', () => {
    clients = Math.max(0, clients - 1);
    const p = ws.player; ws.player = null;
    if (!p || p.ws !== ws || !p.room) return;
    p.ws = null; p.away = true;
    p.room.sync();
    clearTimeout(p.awayTimer);
    p.awayTimer = setTimeout(() => { if (p.away) removePlayer(p, 'left'); }, AWAY_GRACE_MS);
  });
  ws.on('error', () => { try { ws.terminate(); } catch (_) { /* ignore */ } });
});

function handle(ws, m) {
  switch (m.t) {
    case 'ping': return send(ws, { t: 'pong', n: m.n });
    case 'list': return send(ws, { t: 'rooms', list: publicList() });
    case 'create': return onCreate(ws, m);
    case 'join': return onJoin(ws, m);
    case 'resume': return onResume(ws, m);
    case 'leave': { const p = ws.player; if (p) { ws.player = null; p.ws = null; removePlayer(p, 'left'); } return send(ws, { t: 'left' }); }
  }
  const p = ws.player, room = p && p.room;
  if (!room) return;

  switch (m.t) {
    case 'move':
      return room.broadcast({ t: 'move', id: p.id, x: num(m.x), y: num(m.y), z: num(m.z), yaw: num(m.yaw), pitch: num(m.pitch),
        fl: m.fl ? 1 : 0, run: m.run ? 1 : 0, lv: int(m.lv, 0, MAX_LEVEL, 0) }, p);
    case 'state':
      p.hp = int(m.hp, 0, 100, 100); p.alive = m.alive !== false;
      return room.broadcast({ t: 'state', id: p.id, hp: p.hp, alive: p.alive }, p);
    case 'event': {
      const type = typeof m.type === 'string' && /^[a-z_]{1,24}$/.test(m.type) ? m.type : null;
      if (!type || type === 'start') return;                    // 'start' is host-only via t:'start'
      let data = null;
      if (m.data && typeof m.data === 'object') { const s = JSON.stringify(m.data); if (s.length <= 500) data = JSON.parse(s); }
      if (type === 'level' && data) {                           // a player took the exit: the whole room moves to that level
        const n = int(data.n, 0, MAX_LEVEL, room.level);
        if (n !== room.level) { room.level = n; room.started = true; room.sync(); }
        data = { n };
      }
      if (type === 'death') { p.alive = false; } else if (type === 'alive') { p.alive = true; }
      return room.broadcast({ t: 'event', type, from: p.id, data }, p);
    }
    case 'set': {
      if (room.host !== p.id) return err(ws, 'NOT_HOST', 'Only the host can change room settings');
      if (typeof m.public === 'boolean') room.public = m.public;
      if (typeof m.locked === 'boolean') room.locked = m.locked;
      if (m.max != null) room.max = Math.max(room.players.size, int(m.max, 2, 8, room.max));
      if (m.level != null && !room.started) room.level = int(m.level, 0, MAX_LEVEL, room.level);
      return room.sync();
    }
    case 'kick': {
      if (room.host !== p.id) return err(ws, 'NOT_HOST', 'Only the host can kick');
      const target = [...room.players.values()].find(x => x.id === m.id);
      if (!target || target === p) return;
      send(target.ws, { t: 'kicked' });
      if (target.ws) { target.ws.player = null; }
      target.ws = null;
      return removePlayer(target, 'kicked');
    }
    case 'start': {
      if (room.host !== p.id) return err(ws, 'NOT_HOST', 'Only the host can start the game');
      if (room.started) return;
      room.started = true;
      room.sync();
      return room.broadcast({ t: 'event', type: 'start', from: p.id, data: { level: room.level, seed: room.seed } });
    }
  }
}

function onCreate(ws, m) {
  if (ws.player) { const o = ws.player; ws.player = null; o.ws = null; removePlayer(o, 'left'); }
  if (rooms.size >= MAX_ROOMS) return err(ws, 'FULL_SERVER', 'Server is full, try later');
  const code = genCode(); if (!code) return err(ws, 'FULL_SERVER', 'No free room codes');
  const p = new Player(cleanName(m.name), ws);
  const room = new Room(code, p, { level: m.level, public: !!m.public, max: m.max });
  room.players.set(p.id, p); p.room = room; rooms.set(code, room);
  console.log(`[${code}] created by ${p.name} (${room.public ? 'public' : 'private'}) rooms=${rooms.size}`);
  attach(ws, room, p, false);
  pushRooms();
}

function onJoin(ws, m) {
  const code = String(m.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
  if (code.length < 4 || code.length > 6) return err(ws, 'BAD_CODE', 'Code is 4-6 letters/digits');
  const room = rooms.get(code);
  if (!room) return err(ws, 'NO_ROOM', 'Room ' + code + ' not found');
  if (room.locked) return err(ws, 'LOCKED', 'Room is closed for new players');
  if (room.players.size >= room.max) return err(ws, 'FULL', 'Room is full (' + room.max + ')');
  if (ws.player) { const o = ws.player; ws.player = null; o.ws = null; removePlayer(o, 'left'); }
  const p = new Player(cleanName(m.name), ws);
  room.players.set(p.id, p); p.room = room;
  attach(ws, room, p, false);
  room.broadcast({ t: 'player_join', id: p.id, name: p.name }, p);
  room.sync();
  console.log(`[${code}] + ${p.name} (${room.players.size}/${room.max})`);
}

function onResume(ws, m) {
  const code = String(m.code || '').toUpperCase();
  const room = rooms.get(code);
  if (!room) return err(ws, 'NO_ROOM', 'Room closed');
  const p = [...room.players.values()].find(x => x.token === m.token);
  if (!p) return err(ws, 'NO_SLOT', 'Your slot is gone');
  if (p.ws && p.ws !== ws) { p.ws.player = null; try { p.ws.close(4000, 'replaced'); } catch (_) { /* ignore */ } }
  attach(ws, room, p, true);
  room.sync();
}

/* ---------- housekeeping ---------- */
const hb = setInterval(() => {
  for (const ws of wss.clients) { if (!ws.isAlive) { ws.terminate(); continue; } ws.isAlive = false; try { ws.ping(); } catch (_) { /* ignore */ } }
}, HEARTBEAT_MS);
wss.on('close', () => clearInterval(hb));

server.listen(PORT, '0.0.0.0', () => console.log('Backrooms MP server on :' + PORT));
const bye = () => { for (const ws of wss.clients) { try { ws.close(1001); } catch (_) { /* ignore */ } } server.close(() => process.exit(0)); setTimeout(() => process.exit(0), 2000).unref(); };
process.on('SIGTERM', bye); process.on('SIGINT', bye);
