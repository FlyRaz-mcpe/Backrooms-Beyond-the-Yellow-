'use strict';
/* BACKROOMS multiplayer server — Node.js + ws.
 *
 * - HTTP: GET / (and /health) -> 200 OK  (Render health-check, also wakes the free instance)
 * - WebSocket: rooms by code (4-6 chars A-Z0-9), per-player "level" (level-0, level-1, ...)
 * - move / ping(marker)  -> relayed only to players of the SAME room AND the SAME level
 * - state / event / player_join / player_leave -> relayed to everybody in the room
 * - empty rooms are deleted, so a free 512 MB instance never accumulates garbage
 */
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT) || 3000;

const MAX_PLAYERS_PER_ROOM = 8;
const MAX_ROOMS = 200;
const MAX_CLIENTS = 400;
const MAX_PAYLOAD = 2048;            // bytes per message
const MSG_PER_SEC = 60;              // flood protection per socket
const HEARTBEAT_MS = 25000;          // ws-level ping, keeps Render proxy from closing idle sockets
const LEAVE_GRACE_MS = 10000;        // a level change reloads the page: wait before announcing "leave"
const CODE_RE = /^[A-Z0-9]{4,6}$/;
const LEVEL_RE = /^[a-z0-9_-]{1,24}$/i;
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // no 0/O/1/I
const EVENT_KINDS = new Set(['level_exit', 'trigger', 'death', 'scare', 'custom']);

/** @type {Map<string, Room>} */
const rooms = new Map();
let clientCount = 0;

/* ---------- helpers ---------- */
const num = (v, d = 0) => (typeof v === 'number' && Number.isFinite(v) ? v : d);
const r2 = v => Math.round(v * 100) / 100;
const r3 = v => Math.round(v * 1000) / 1000;
const cleanName = s => String(s == null ? '' : s).replace(/[^\p{L}\p{N} _.\-]/gu, '').trim().slice(0, 16);
const cleanLevel = s => (typeof s === 'string' && LEVEL_RE.test(s) ? s.toLowerCase() : 'level-0');
const cleanId = s => (typeof s === 'string' && /^[A-Za-z0-9_-]{8,40}$/.test(s) ? s : null);

function genCode() {
  for (let tries = 0; tries < 200; tries++) {
    const len = tries < 100 ? 4 : 5;
    let c = '';
    const bytes = crypto.randomBytes(len);
    for (let i = 0; i < len; i++) c += CODE_ALPHABET[bytes[i] % CODE_ALPHABET.length];
    if (!rooms.has(c)) return c;
  }
  return null;
}

function send(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    try { ws.send(JSON.stringify(obj)); } catch (_) { /* socket died, close handler cleans up */ }
  }
}

/* ---------- rooms ---------- */
class Room {
  constructor(code, level) {
    this.code = code;
    this.level = level;             // level of the creator / last level_exit — informational
    this.players = new Map();       // pid -> Player
    this.createdAt = Date.now();
  }
  roster() {
    return [...this.players.values()].map(p => p.pub());
  }
  /** sendTo: 'all' | 'level' (same level as `from`), except the sender */
  broadcast(obj, from, scope) {
    const data = JSON.stringify(obj);
    for (const p of this.players.values()) {
      if (p === from) continue;
      if (!p.ws || p.ws.readyState !== WebSocket.OPEN) continue;
      if (scope === 'level' && from && p.level !== from.level) continue;
      try { p.ws.send(data); } catch (_) { /* ignore */ }
    }
  }
}

class Player {
  constructor(pid, cid, ws, name, level) {
    this.id = pid;                  // public id (per room)
    this.cid = cid;                 // persistent client id (survives page reloads between levels)
    this.ws = ws;
    this.name = name;
    this.level = level;
    this.hp = 100;
    this.status = 'menu';           // menu | play | dead | trans
    this.leaveTimer = null;
    this.room = null;
  }
  pub() {
    return { id: this.id, name: this.name, level: this.level, hp: this.hp, status: this.status };
  }
}

function deleteRoomIfEmpty(room) {
  if (room.players.size === 0) {
    rooms.delete(room.code);
    console.log(`[room ${room.code}] removed (empty). rooms=${rooms.size}`);
  }
}

function removePlayer(player, announce = true) {
  const room = player.room;
  if (!room) return;
  if (player.leaveTimer) { clearTimeout(player.leaveTimer); player.leaveTimer = null; }
  if (room.players.get(player.id) === player) room.players.delete(player.id);
  player.room = null;
  if (announce) room.broadcast({ t: 'player_leave', id: player.id, name: player.name, count: room.players.size }, null, 'all');
  deleteRoomIfEmpty(room);
}

/* ---------- HTTP (health-check) ---------- */
const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (req.method === 'GET' || req.method === 'HEAD') {
    if (url === '/' || url === '/health' || url === '/healthz') {
      res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-store', 'Access-Control-Allow-Origin': '*' });
      res.end(req.method === 'HEAD' ? undefined : 'OK');
      return;
    }
    if (url === '/stats') {
      res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', 'Access-Control-Allow-Origin': '*' });
      res.end(JSON.stringify({ rooms: rooms.size, clients: clientCount, uptime: Math.round(process.uptime()) }));
      return;
    }
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('Not found');
});

/* ---------- WebSocket ---------- */
const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD, perMessageDeflate: false });

wss.on('connection', ws => {
  if (clientCount >= MAX_CLIENTS) { ws.close(1013, 'server busy'); return; }
  clientCount++;
  ws.isAlive = true;
  ws.player = null;
  ws.bucket = { t: Date.now(), n: 0 };
  ws.on('pong', () => { ws.isAlive = true; });
  send(ws, { t: 'hello', maxPlayers: MAX_PLAYERS_PER_ROOM, serverTime: Date.now() });

  ws.on('message', (raw, isBinary) => {
    if (isBinary) return;
    const now = Date.now();
    if (now - ws.bucket.t >= 1000) { ws.bucket.t = now; ws.bucket.n = 0; }
    if (++ws.bucket.n > MSG_PER_SEC) return;           // drop flood silently

    let m;
    try { m = JSON.parse(raw.toString()); } catch (_) { return; }
    if (!m || typeof m.t !== 'string') return;
    ws.isAlive = true;
    handle(ws, m);
  });

  ws.on('close', () => {
    clientCount = Math.max(0, clientCount - 1);
    const p = ws.player;
    ws.player = null;
    if (!p || p.ws !== ws) return;                      // already replaced by a newer socket of the same client
    p.ws = null;
    // grace period: when the page just switched to another level, the same cid reconnects at once
    p.leaveTimer = setTimeout(() => { if (!p.ws) removePlayer(p, true); }, LEAVE_GRACE_MS);
  });

  ws.on('error', () => { try { ws.terminate(); } catch (_) { /* ignore */ } });
});

function handle(ws, m) {
  switch (m.t) {
    case 'ping': {
      // latency echo (always answered to the sender only)
      if (m.ts != null) send(ws, { t: 'pong', ts: num(m.ts), serverTime: Date.now() });
      // map marker: a ping carrying coordinates is relayed to teammates on the same level
      const p = ws.player;
      if (p && p.room && typeof m.x === 'number' && typeof m.z === 'number') {
        p.room.broadcast({ t: 'ping', id: p.id, name: p.name, x: r2(num(m.x)), y: r2(num(m.y)), z: r2(num(m.z)), level: p.level }, p, 'level');
      }
      return;
    }
    case 'join': return onJoin(ws, m);
    case 'leave': {
      const p = ws.player;
      if (p) { ws.player = null; p.ws = null; removePlayer(p, true); }
      send(ws, { t: 'left' });
      return;
    }
  }

  const p = ws.player;
  if (!p || !p.room) return;          // everything below needs a room

  switch (m.t) {
    case 'move': {
      p.room.broadcast({
        t: 'move', id: p.id,
        x: r2(num(m.x)), y: r2(num(m.y)), z: r2(num(m.z)),
        yaw: r3(num(m.yaw)), pitch: r3(num(m.pitch)),
        flashlightOn: !!m.flashlightOn, isRunning: !!m.isRunning
      }, p, 'level');
      return;
    }
    case 'state': {
      if (typeof m.level === 'string') p.level = cleanLevel(m.level);
      if (m.hp != null) p.hp = Math.max(0, Math.min(100, Math.round(num(m.hp, 100))));
      if (typeof m.status === 'string' && /^(menu|play|dead|trans)$/.test(m.status)) p.status = m.status;
      if (m.name != null) { const n = cleanName(m.name); if (n) p.name = n; }
      p.room.broadcast({ t: 'state', id: p.id, name: p.name, level: p.level, hp: p.hp, status: p.status }, p, 'all');
      return;
    }
    case 'event': {
      const kind = typeof m.kind === 'string' && EVENT_KINDS.has(m.kind) ? m.kind : 'custom';
      let data = null;
      if (m.data && typeof m.data === 'object' && !Array.isArray(m.data)) {
        const s = JSON.stringify(m.data);
        if (s.length <= 600) data = JSON.parse(s);
      }
      if (kind === 'level_exit' && data && typeof data.to === 'string' && LEVEL_RE.test(data.to)) {
        p.room.level = data.to.toLowerCase();
      }
      p.room.broadcast({ t: 'event', id: p.id, name: p.name, kind, level: p.level, data }, p, 'all');
      return;
    }
  }
}

function onJoin(ws, m) {
  const cid = cleanId(m.cid) || crypto.randomBytes(9).toString('hex');
  const name = cleanName(m.name) || 'PLAYER';
  const level = cleanLevel(m.level);
  const wantCreate = !!m.create;
  const resume = !!m.resume;                            // reconnect after sleep/restart: recreate the room with the same code if needed
  let code = typeof m.room === 'string' ? m.room.trim().toUpperCase() : '';

  // leave the previous room of this socket first (if any)
  if (ws.player) { const old = ws.player; ws.player = null; old.ws = null; removePlayer(old, true); }

  if (wantCreate && !code) {
    if (rooms.size >= MAX_ROOMS) return send(ws, { t: 'error', code: 'server_full', msg: 'Server is full, try later' });
    code = genCode();
    if (!code) return send(ws, { t: 'error', code: 'server_full', msg: 'No free room codes' });
  }
  if (!CODE_RE.test(code)) return send(ws, { t: 'error', code: 'bad_code', msg: 'Room code must be 4-6 letters/digits' });

  let room = rooms.get(code);
  if (!room) {
    if (!(wantCreate || resume)) return send(ws, { t: 'error', code: 'no_room', msg: 'Room ' + code + ' not found' });
    if (rooms.size >= MAX_ROOMS) return send(ws, { t: 'error', code: 'server_full', msg: 'Server is full, try later' });
    room = new Room(code, level);
    rooms.set(code, room);
    console.log(`[room ${code}] created at ${level}. rooms=${rooms.size}`);
  } else if (wantCreate && !resume) {
    return send(ws, { t: 'error', code: 'exists', msg: 'Room ' + code + ' already exists' });
  }

  // same client came back (level change / reconnect): take over its slot, no join/leave spam
  let player = null;
  for (const p of room.players.values()) if (p.cid === cid) { player = p; break; }
  let rejoin = false;
  if (player) {
    rejoin = true;
    if (player.leaveTimer) { clearTimeout(player.leaveTimer); player.leaveTimer = null; }
    const oldWs = player.ws;
    player.ws = ws;
    if (oldWs && oldWs !== ws) { oldWs.player = null; try { oldWs.close(4000, 'replaced'); } catch (_) { /* ignore */ } }
    player.name = name;
  } else {
    if (room.players.size >= MAX_PLAYERS_PER_ROOM) return send(ws, { t: 'error', code: 'room_full', msg: 'Room is full (' + MAX_PLAYERS_PER_ROOM + ')' });
    const pid = crypto.randomBytes(3).toString('hex');
    player = new Player(pid, cid, ws, name, level);
    player.room = room;
    room.players.set(pid, player);
  }
  player.level = level;
  player.status = 'menu';
  player.hp = 100;
  ws.player = player;

  send(ws, { t: 'joined', room: room.code, id: player.id, cid, name: player.name, level, players: room.roster(), roomLevel: room.level, rejoin });
  if (rejoin) {
    room.broadcast({ t: 'state', id: player.id, name: player.name, level, hp: player.hp, status: player.status }, player, 'all');
  } else {
    room.broadcast({ t: 'player_join', player: player.pub(), count: room.players.size }, player, 'all');
    console.log(`[room ${code}] + ${player.name} (${player.id}) players=${room.players.size}`);
  }
}

/* ---------- heartbeat: drop dead sockets (also keeps free-tier proxy connections warm) ---------- */
const hb = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch (_) { /* ignore */ }
  }
}, HEARTBEAT_MS);

/* safety net: sweep rooms whose players are all gone (should not normally be needed) */
const sweep = setInterval(() => {
  for (const room of rooms.values()) {
    for (const p of [...room.players.values()]) {
      if (!p.ws && !p.leaveTimer) removePlayer(p, true);
    }
    deleteRoomIfEmpty(room);
  }
}, 60000);

wss.on('close', () => { clearInterval(hb); clearInterval(sweep); });

server.listen(PORT, '0.0.0.0', () => console.log(`Backrooms MP server listening on :${PORT}`));

function shutdown() {
  console.log('shutting down');
  for (const ws of wss.clients) { try { ws.close(1001, 'server restart'); } catch (_) { /* ignore */ } }
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
