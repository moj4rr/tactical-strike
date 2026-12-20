/**
 * Tactical Strike — Dedicated WebSocket Party & Match Server
 *
 * Deploy FREE on Render.com, Railway.app, Fly.io, or any Node.js VPS.
 * Supports:
 *   - Persistent party/squad rooms (TS-XXXX) across 4G/5G/Wi-Fi worldwide
 *   - Auto-team placement (friends join the host's team when space is available)
 *   - Switching teams, room modes (1v1, 2v2, 4v4, ffa, br), host migration
 *   - Real-time state relay, match start, ping/pong, and room chat
 */
'use strict';

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 8080);

const ROOM_MODES = {
  '1v1': { b: 1, r: 1 },
  '2v2': { b: 2, r: 2 },
  '4v4': { b: 4, r: 4 },
  ffa:   { b: 4, r: 4 },
  br:    { b: 6, r: 6 }
};

const rooms = new Map(); // code -> { code, mode, map, started, hostId, players: Map(id -> p) }
const clients = new Map(); // ws -> { id, name, roomCode }
let nextClientNum = 1;

function normalizeCode(raw) {
  let c = String(raw || '').toUpperCase().replace(/[\s\u200f\u200e_—–]+/g, '-').replace(/^-+|-+$/g, '');
  if (!c) return '';
  c = c.replace(/[^A-Z0-9-]/g, '');
  if (/^[A-Z0-9]{4}$/.test(c)) return 'TS-' + c;
  if (/^TS[A-Z0-9]{4}$/.test(c)) return 'TS-' + c.slice(2);
  return c;
}

function genCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  for (let attempt = 0; attempt < 40; attempt++) {
    code = 'TS-';
    for (let i = 0; i < 4; i++) code += chars[Math.floor(Math.random() * chars.length)];
    if (!rooms.has(code)) return code;
  }
  return 'TS-' + Math.floor(1000 + Math.random() * 9000);
}

function send(ws, obj) {
  if (ws && ws.readyState === 1) {
    try { ws.send(JSON.stringify(obj)); } catch (_) {}
  }
}

function roomSnapshot(room) {
  return {
    type: 'room_state',
    code: room.code,
    roomCode: room.code,
    roomMode: room.mode,
    map: room.map,
    started: !!room.started,
    hostId: room.hostId,
    players: Array.from(room.players.values()).map(p => ({
      id: p.id,
      name: p.name,
      team: p.team,
      isHost: p.id === room.hostId
    }))
  };
}

function broadcast(room, obj, excludeId = null) {
  const raw = JSON.stringify(obj);
  for (const p of room.players.values()) {
    if (excludeId && p.id === excludeId) continue;
    if (p.ws && p.ws.readyState === 1) {
      try { p.ws.send(raw); } catch (_) {}
    }
  }
}

function leaveCurrentRoom(client) {
  if (!client || !client.roomCode) return;
  const room = rooms.get(client.roomCode);
  client.roomCode = null;
  if (!room) return;
  room.players.delete(client.id);
  if (room.players.size === 0) {
    rooms.delete(room.code);
    return;
  }
  // Auto host migration so room stays alive if host leaves/refreshes!
  if (room.hostId === client.id) {
    const next = room.players.values().next().value;
    room.hostId = next ? next.id : null;
  }
  broadcast(room, roomSnapshot(room));
}

function pickTeamForJoin(room) {
  const rm = ROOM_MODES[room.mode] || ROOM_MODES['4v4'];
  const host = room.players.get(room.hostId);
  const hostTeam = (host && (host.team === 'b' || host.team === 'r')) ? host.team : 'b';
  let bCount = 0, rCount = 0;
  for (const p of room.players.values()) {
    if (p.team === 'r') rCount++; else bCount++;
  }
  // Put friends on the SAME team as host whenever there is space!
  if (room.mode !== '1v1') {
    const hostCount = hostTeam === 'b' ? bCount : rCount;
    if (hostCount < (rm[hostTeam] || 4)) return hostTeam;
  }
  return bCount <= rCount ? 'b' : 'r';
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  if (req.url === '/health' || req.url === '/') {
    let totalPlayers = 0;
    for (const r of rooms.values()) totalPlayers += r.players.size;
    res.writeHead(200);
    res.end(JSON.stringify({
      status: 'ok',
      service: 'Tactical Strike WebSocket Server',
      rooms: rooms.size,
      players: totalPlayers,
      uptimeSec: Math.round(process.uptime())
    }));
    return;
  }
  res.writeHead(404);
  res.end(JSON.stringify({ error: 'Not found' }));
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  const id = 'p' + (nextClientNum++) + '_' + Math.random().toString(36).slice(2, 6);
  const client = { id, name: 'Player', roomCode: null, ws };
  clients.set(ws, client);
  send(ws, { type: 'welcome', id });

  ws.on('message', (buf) => {
    let msg;
    try { msg = JSON.parse(String(buf)); } catch (_) { return; }
    if (!msg || typeof msg !== 'object') return;

    if (msg.type === 'ping') {
      send(ws, { type: 'pong', t: msg.t });
      return;
    }

    if (msg.type === 'create_room') {
      leaveCurrentRoom(client);
      const code = normalizeCode(msg.code) || genCode();
      const safeCode = rooms.has(code) ? genCode() : code;
      const mode = ROOM_MODES[msg.roomMode] ? msg.roomMode : '4v4';
      client.name = String(msg.name || client.name || 'Player').slice(0, 14);
      const room = {
        code: safeCode,
        mode,
        map: String(msg.map || 'port'),
        started: false,
        hostId: client.id,
        players: new Map()
      };
      room.players.set(client.id, { id: client.id, name: client.name, team: 'b', ws });
      rooms.set(safeCode, room);
      client.roomCode = safeCode;
      broadcast(room, roomSnapshot(room));
      return;
    }

    if (msg.type === 'join_room' || msg.type === 'join_req') {
      const code = normalizeCode(msg.code || msg.roomCode);
      if (!code) { send(ws, { type: 'error', message: 'أدخل كود الغرفة أولاً' }); return; }
      const room = rooms.get(code);
      if (!room) { send(ws, { type: 'error', message: 'الغرفة ' + code + ' غير موجودة أو انتهت' }); return; }
      const rm = ROOM_MODES[room.mode] || ROOM_MODES['4v4'];
      const maxCap = (rm.b || 4) + (rm.r || 4);
      if (!room.players.has(client.id) && room.players.size >= maxCap) {
        send(ws, { type: 'error', message: 'الغرفة ممتلئة (' + maxCap + '/' + maxCap + ')' });
        return;
      }
      leaveCurrentRoom(client);
      client.name = String(msg.name || client.name || 'Player').slice(0, 14);
      const team = pickTeamForJoin(room);
      room.players.set(client.id, { id: client.id, name: client.name, team, ws });
      client.roomCode = room.code;
      broadcast(room, roomSnapshot(room));
      return;
    }

    if (msg.type === 'leave_room') {
      leaveCurrentRoom(client);
      return;
    }

    const room = client.roomCode ? rooms.get(client.roomCode) : null;
    if (!room) return;

    if (msg.type === 'switch_team') {
      const p = room.players.get(client.id);
      if (!p) return;
      p.team = p.team === 'b' ? 'r' : 'b';
      broadcast(room, roomSnapshot(room));
      return;
    }

    if (msg.type === 'set_mode' && room.hostId === client.id) {
      if (ROOM_MODES[msg.roomMode]) {
        room.mode = msg.roomMode;
        broadcast(room, roomSnapshot(room));
      }
      return;
    }

    if (msg.type === 'start_match' && room.hostId === client.id) {
      room.started = true;
      if (msg.map) room.map = String(msg.map);
      if (msg.mode) room.mode = String(msg.mode);
      broadcast(room, { type: 'start_match', map: room.map, mode: room.mode, roomMode: room.mode });
      broadcast(room, roomSnapshot(room));
      return;
    }

    if (msg.type === 'state' || msg.type === 'shoot' || msg.type === 'kill' || msg.type === 'chat') {
      msg.from = client.id;
      msg.id = client.id;
      broadcast(room, msg, client.id);
      return;
    }
  });

  ws.on('close', () => {
    leaveCurrentRoom(client);
    clients.delete(ws);
  });
});

server.listen(PORT, () => {
  console.log('Tactical Strike WebSocket server listening on port ' + PORT);
});
