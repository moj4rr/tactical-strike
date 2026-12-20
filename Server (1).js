/**
 * Tactical Strike — Dedicated Friends, Friend Requests Mailbox & Party WebSocket Server
 *
 * Supports:
 *   - Persistent Player ID registry (e.g. 10482951)
 *   - Real-time friend presence (online / in_party / in_match / offline)
 *   - Friend Requests Inbox (بريد الأصدقاء):
 *       * Player A sends request by Player B's ID (stored even if B is offline!)
 *       * Player B sees pending request in their Mailbox with badge count
 *       * On Accept -> mutual friendship added on BOTH sides immediately
 *       * On Decline -> request removed cleanly
 *   - Direct Party Invites:
 *       * relation: 'ally'  -> same team as inviter (play together)
 *       * relation: 'enemy' -> opposite team (play against each other)
 *   - Automatic hidden party management (no manual room codes needed!)
 *   - Switch team, leave party, host migration, start_match
 *   - Real-time state, shoot, kill, chat relay & ping/pong
 */
'use strict';

const fs = require('fs');
const path = require('path');
const http = require('http');
const { WebSocketServer } = require('ws');

const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, 'data.json');
let _saveTimer = null;

const PORT = Number(process.env.PORT || 8080);

const ROOM_MODES = {
  '1v1': { b: 1, r: 1 },
  '2v2': { b: 2, r: 2 },
  '4v4': { b: 4, r: 4 },
  ffa:   { b: 4, r: 4 },
  br:    { b: 6, r: 6 }
};

const parties = new Map();         // partyId -> { id, mode, map, started, hostId, members: Map }
const onlineUsers = new Map();     // playerId -> { playerId, name, ws, partyId, status, friends: Set, lastSeen }
const knownPlayers = new Map();    // playerId -> { playerId, name, lastSeen }
const pendingRequests = new Map(); // targetId -> Map(fromId -> { fromId, fromName, ts })
const socketToId = new Map();      // ws -> playerId

function loadPersistedState() {
  try {
    if (!fs.existsSync(DATA_FILE)) return;
    const raw = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    if (raw && raw.knownPlayers && typeof raw.knownPlayers === 'object') {
      for (const [k, v] of Object.entries(raw.knownPlayers)) {
        if (v && v.playerId) knownPlayers.set(k, v);
      }
    }
    if (raw && raw.pendingRequests && typeof raw.pendingRequests === 'object') {
      for (const [targetId, arr] of Object.entries(raw.pendingRequests)) {
        if (!Array.isArray(arr) || !arr.length) continue;
        const box = new Map();
        for (const r of arr) {
          if (r && r.fromId) box.set(r.fromId, r);
        }
        if (box.size) pendingRequests.set(targetId, box);
      }
    }
  } catch (err) {
    console.warn('Failed to load persisted state:', err.message);
  }
}

function scheduleSave() {
  if (_saveTimer) return;
  _saveTimer = setTimeout(() => {
    _saveTimer = null;
    try {
      const reqObj = {};
      for (const [targetId, box] of pendingRequests.entries()) {
        if (box.size) reqObj[targetId] = Array.from(box.values());
      }
      const payload = {
        knownPlayers: Object.fromEntries(knownPlayers.entries()),
        pendingRequests: reqObj
      };
      const tmp = DATA_FILE + '.tmp';
      fs.writeFileSync(tmp, JSON.stringify(payload), 'utf8');
      fs.renameSync(tmp, DATA_FILE);
    } catch (err) {
      console.warn('Failed to persist state:', err.message);
    }
  }, 800);
}

loadPersistedState();

function cleanId(raw) {
  return String(raw || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 16);
}

function cleanName(raw) {
  const s = String(raw || 'Player').trim().replace(/[<>]/g, '').slice(0, 16);
  return s || 'Player';
}

function genPartyId() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  for (let a = 0; a < 40; a++) {
    let code = 'P-';
    for (let i = 0; i < 6; i++) code += chars[Math.floor(Math.random() * chars.length)];
    if (!parties.has(code)) return code;
  }
  return 'P-' + Date.now().toString(36).toUpperCase().slice(-6);
}

function send(ws, obj) {
  if (ws && ws.readyState === 1) {
    try { ws.send(JSON.stringify(obj)); } catch (_) {}
  }
}

function getUserStatus(u) {
  if (!u || !u.ws || u.ws.readyState !== 1) return 'offline';
  if (u.partyId) {
    const p = parties.get(u.partyId);
    if (p && p.started) return 'in_match';
    return 'in_party';
  }
  return u.status || 'online';
}

function notifyPresenceToWatchers(changedId) {
  const u = onlineUsers.get(changedId);
  const payload = {
    type: 'friend_presence',
    playerId: changedId,
    name: u ? u.name : (knownPlayers.get(changedId)?.name || ''),
    status: u ? getUserStatus(u) : 'offline',
    online: !!(u && u.ws && u.ws.readyState === 1)
  };
  for (const other of onlineUsers.values()) {
    if (other.playerId === changedId) continue;
    if (other.friends && other.friends.has(changedId)) {
      send(other.ws, payload);
    }
  }
}

function sendFriendsSnapshot(u) {
  if (!u) return;
  const list = [];
  for (const fid of u.friends) {
    const fu = onlineUsers.get(fid);
    const kp = knownPlayers.get(fid);
    list.push({
      playerId: fid,
      name: fu ? fu.name : (kp ? kp.name : ''),
      status: fu ? getUserStatus(fu) : 'offline',
      online: !!(fu && fu.ws && fu.ws.readyState === 1),
      partyId: fu ? fu.partyId : null
    });
  }
  send(u.ws, { type: 'friends_snapshot', friends: list });
}

function sendPendingRequestsSnapshot(u) {
  if (!u) return;
  const box = pendingRequests.get(u.playerId);
  const list = box ? Array.from(box.values()).sort((a, b) => (b.ts || 0) - (a.ts || 0)) : [];
  send(u.ws, { type: 'pending_requests_snapshot', requests: list });
}

function partySnapshot(party) {
  return {
    type: 'room_state',
    partyId: party.id,
    code: party.id,
    roomCode: party.id,
    roomMode: party.mode,
    map: party.map,
    started: !!party.started,
    hostId: party.hostId,
    players: Array.from(party.members.values()).map(m => ({
      id: m.playerId,
      playerId: m.playerId,
      name: m.name,
      team: m.team,
      isHost: m.playerId === party.hostId
    }))
  };
}

function broadcastParty(party, obj, excludeId = null) {
  const raw = JSON.stringify(obj);
  for (const m of party.members.values()) {
    if (excludeId && m.playerId === excludeId) continue;
    if (m.ws && m.ws.readyState === 1) {
      try { m.ws.send(raw); } catch (_) {}
    }
  }
}

function leaveCurrentParty(u) {
  if (!u || !u.partyId) return;
  const party = parties.get(u.partyId);
  const oldPartyId = u.partyId;
  u.partyId = null;
  if (!party) {
    notifyPresenceToWatchers(u.playerId);
    return;
  }
  party.members.delete(u.playerId);
  if (party.members.size === 0) {
    parties.delete(oldPartyId);
    notifyPresenceToWatchers(u.playerId);
    return;
  }
  if (party.hostId === u.playerId) {
    const next = party.members.values().next().value;
    party.hostId = next ? next.playerId : null;
  }
  broadcastParty(party, partySnapshot(party));
  notifyPresenceToWatchers(u.playerId);
}

function ensurePartyForHost(hostUser, mode, map) {
  if (hostUser.partyId && parties.has(hostUser.partyId)) {
    const existing = parties.get(hostUser.partyId);
    if (mode && ROOM_MODES[mode]) existing.mode = mode;
    if (map) existing.map = String(map);
    return existing;
  }
  const id = genPartyId();
  const party = {
    id,
    mode: ROOM_MODES[mode] ? mode : '4v4',
    map: String(map || 'port'),
    started: false,
    hostId: hostUser.playerId,
    members: new Map()
  };
  party.members.set(hostUser.playerId, {
    playerId: hostUser.playerId,
    name: hostUser.name,
    team: 'b',
    ws: hostUser.ws
  });
  parties.set(id, party);
  hostUser.partyId = id;
  notifyPresenceToWatchers(hostUser.playerId);
  return party;
}

function registerKnown(playerId, name) {
  if (knownPlayers.size > 5000 && !knownPlayers.has(playerId)) {
    const firstKey = knownPlayers.keys().next().value;
    knownPlayers.delete(firstKey);
  }
  knownPlayers.set(playerId, { playerId, name, lastSeen: Date.now() });
  scheduleSave();
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  if (req.url === '/health' || req.url === '/') {
    let pendingCount = 0;
    for (const b of pendingRequests.values()) pendingCount += b.size;
    res.writeHead(200);
    res.end(JSON.stringify({
      status: 'ok',
      service: 'Tactical Strike Friends & Mailbox Server',
      onlinePlayers: onlineUsers.size,
      activeParties: parties.size,
      pendingRequests: pendingCount,
      uptimeSec: Math.round(process.uptime())
    }));
    return;
  }
  res.writeHead(404);
  res.end(JSON.stringify({ error: 'Not found' }));
});

const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

const heartbeatInterval = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      try { ws.terminate(); } catch (_) {}
      continue;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch (_) {}
  }
}, 30000);
wss.on('close', () => clearInterval(heartbeatInterval));

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  const tempId = 'G' + Math.floor(10000000 + Math.random() * 89999999);
  send(ws, { type: 'welcome', id: tempId });

  ws.on('message', (buf) => {
    let msg;
    try { msg = JSON.parse(String(buf)); } catch (_) { return; }
    if (!msg || typeof msg !== 'object') return;

    if (msg.type === 'ping') {
      send(ws, { type: 'pong', t: msg.t });
      return;
    }

    // === REGISTER PERSISTENT PLAYER ID ===
    if (msg.type === 'register') {
      const pid = cleanId(msg.playerId) || tempId;
      const name = cleanName(msg.name);
      const friendsArr = Array.isArray(msg.friends) ? msg.friends : [];
      const friendsSet = new Set(friendsArr.map(cleanId).filter(x => x && x !== pid));

      const prev = onlineUsers.get(pid);
      if (prev && prev.ws && prev.ws !== ws) {
        try { prev.ws.close(); } catch (_) {}
      }

      const oldSocketId = socketToId.get(ws);
      if (oldSocketId && oldSocketId !== pid) {
        const oldU = onlineUsers.get(oldSocketId);
        if (oldU && oldU.ws === ws) onlineUsers.delete(oldSocketId);
      }

      const user = {
        playerId: pid,
        name,
        ws,
        partyId: prev ? prev.partyId : null,
        status: 'online',
        friends: friendsSet,
        lastSeen: Date.now()
      };
      onlineUsers.set(pid, user);
      socketToId.set(ws, pid);
      registerKnown(pid, name);

      if (user.partyId && parties.has(user.partyId)) {
        const party = parties.get(user.partyId);
        const mem = party.members.get(pid);
        if (mem) {
          mem.ws = ws;
          mem.name = name;
          broadcastParty(party, partySnapshot(party));
        } else {
          user.partyId = null;
        }
      }

      send(ws, { type: 'registered', playerId: pid, name });
      sendFriendsSnapshot(user);
      sendPendingRequestsSnapshot(user);
      notifyPresenceToWatchers(pid);
      return;
    }

    const currentId = socketToId.get(ws);
    const user = currentId ? onlineUsers.get(currentId) : null;
    if (!user) return;

    // === UPDATE NAME OR FRIEND LIST ===
    if (msg.type === 'update_profile') {
      if (msg.name) {
        user.name = cleanName(msg.name);
        registerKnown(user.playerId, user.name);
        if (user.partyId && parties.has(user.partyId)) {
          const p = parties.get(user.partyId);
          const m = p.members.get(user.playerId);
          if (m) { m.name = user.name; broadcastParty(p, partySnapshot(p)); }
        }
      }
      if (Array.isArray(msg.friends)) {
        user.friends = new Set(msg.friends.map(cleanId).filter(x => x && x !== user.playerId));
        sendFriendsSnapshot(user);
      }
      notifyPresenceToWatchers(user.playerId);
      return;
    }

    // === SEND FRIEND REQUEST TO TARGET'S MAILBOX (بريد الأصدقاء) ===
    if (msg.type === 'friend_request' || msg.type === 'lookup_player') {
      const targetId = cleanId(msg.targetId);
      if (!targetId || targetId === user.playerId) {
        send(ws, { type: 'friend_request_sent', ok: false, targetId, message: 'ID غير صالح' });
        return;
      }
      if (user.friends.has(targetId)) {
        send(ws, { type: 'friend_request_sent', ok: false, targetId, message: 'هذا اللاعب موجود عندك في الأصدقاء بالفعل ✓' });
        return;
      }

      let box = pendingRequests.get(targetId);
      if (!box) {
        box = new Map();
        pendingRequests.set(targetId, box);
      }
      const reqObj = {
        fromId: user.playerId,
        fromName: user.name,
        ts: Date.now()
      };
      box.set(user.playerId, reqObj);
      scheduleSave();

      const target = onlineUsers.get(targetId);
      if (target && target.ws && target.ws.readyState === 1) {
        send(target.ws, {
          type: 'friend_request_received',
          request: reqObj
        });
        sendPendingRequestsSnapshot(target);
      }

      const targetName = target ? target.name : (knownPlayers.get(targetId)?.name || ('لاعب #' + targetId.slice(-4)));
      send(ws, {
        type: 'friend_request_sent',
        ok: true,
        targetId,
        targetName,
        targetOnline: !!(target && target.ws && target.ws.readyState === 1)
      });
      return;
    }

    // === ACCEPT / DECLINE FRIEND REQUEST FROM MAILBOX ===
    if (msg.type === 'friend_request_respond') {
      const fromId = cleanId(msg.fromId);
      const accept = !!msg.accept;
      const box = pendingRequests.get(user.playerId);
      const savedReq = box ? box.get(fromId) : null;
      if (box) {
        box.delete(fromId);
        if (box.size === 0) pendingRequests.delete(user.playerId);
        scheduleSave();
      }
      sendPendingRequestsSnapshot(user);

      const sender = onlineUsers.get(fromId);
      const senderKnown = knownPlayers.get(fromId);
      const senderName = sender ? sender.name : (savedReq?.fromName || senderKnown?.name || ('لاعب #' + fromId.slice(-4)));

      if (!accept) {
        if (sender && sender.ws && sender.ws.readyState === 1) {
          send(sender.ws, {
            type: 'friend_request_declined',
            byId: user.playerId,
            byName: user.name
          });
        }
        return;
      }

      // Mutual friendship!
      user.friends.add(fromId);
      send(ws, {
        type: 'friend_accepted',
        friend: {
          playerId: fromId,
          name: senderName,
          online: !!(sender && sender.ws && sender.ws.readyState === 1),
          status: sender ? getUserStatus(sender) : 'offline'
        }
      });

      if (sender && sender.ws && sender.ws.readyState === 1) {
        sender.friends.add(user.playerId);
        send(sender.ws, {
          type: 'friend_accepted',
          friend: {
            playerId: user.playerId,
            name: user.name,
            online: true,
            status: getUserStatus(user)
          }
        });
      }
      return;
    }

    if (msg.type === 'remove_friend') {
      const targetId = cleanId(msg.targetId);
      user.friends.delete(targetId);
      return;
    }

    // === DIRECT FRIEND INVITE (ALLY / ENEMY) ===
    if (msg.type === 'invite_friend') {
      const targetId = cleanId(msg.targetId);
      const relation = msg.relation === 'enemy' ? 'enemy' : 'ally';
      const target = onlineUsers.get(targetId);
      if (!target || !target.ws || target.ws.readyState !== 1) {
        send(ws, { type: 'error', message: 'صاحبك غير متصل حالياً' });
        return;
      }
      const party = ensurePartyForHost(user, msg.roomMode || '4v4', msg.map || 'port');
      broadcastParty(party, partySnapshot(party));
      send(target.ws, {
        type: 'friend_invite',
        fromId: user.playerId,
        fromName: user.name,
        partyId: party.id,
        relation,
        roomMode: party.mode,
        map: party.map
      });
      send(ws, {
        type: 'invite_sent',
        targetId,
        targetName: target.name,
        relation
      });
      return;
    }

    // === ACCEPT / DECLINE PARTY INVITE ===
    if (msg.type === 'invite_respond') {
      const fromId = cleanId(msg.fromId);
      const accept = !!msg.accept;
      const relation = msg.relation === 'enemy' ? 'enemy' : 'ally';
      const inviter = onlineUsers.get(fromId);
      if (!accept) {
        if (inviter) {
          send(inviter.ws, {
            type: 'invite_declined',
            byId: user.playerId,
            byName: user.name
          });
        }
        return;
      }
      const party = parties.get(msg.partyId) || (inviter && inviter.partyId ? parties.get(inviter.partyId) : null);
      if (!party) {
        send(ws, { type: 'error', message: 'انتهت صلاحية الدعوة' });
        return;
      }
      const capCfg = ROOM_MODES[party.mode] || { b: 4, r: 4 };
      const maxPlayers = capCfg.b + capCfg.r;
      if (!party.members.has(user.playerId) && party.members.size >= maxPlayers) {
        send(ws, { type: 'error', message: 'الغرفة ممتلئة حالياً' });
        return;
      }
      leaveCurrentParty(user);
      const hostMem = party.members.get(party.hostId);
      const hostTeam = (hostMem && (hostMem.team === 'b' || hostMem.team === 'r')) ? hostMem.team : 'b';
      const assignedTeam = relation === 'enemy' ? (hostTeam === 'b' ? 'r' : 'b') : hostTeam;

      party.members.set(user.playerId, {
        playerId: user.playerId,
        name: user.name,
        team: assignedTeam,
        ws: user.ws
      });
      user.partyId = party.id;
      party.started = false;
      broadcastParty(party, partySnapshot(party));
      notifyPresenceToWatchers(user.playerId);
      return;
    }

    if (msg.type === 'leave_room' || msg.type === 'leave_party') {
      leaveCurrentParty(user);
      send(ws, { type: 'party_left' });
      return;
    }

    if (msg.type === 'create_room') {
      leaveCurrentParty(user);
      const party = ensurePartyForHost(user, msg.roomMode || '4v4', msg.map || 'port');
      broadcastParty(party, partySnapshot(party));
      return;
    }

    const party = user.partyId ? parties.get(user.partyId) : null;
    if (!party) return;

    if (msg.type === 'switch_team') {
      const m = party.members.get(user.playerId);
      if (!m) return;
      m.team = m.team === 'b' ? 'r' : 'b';
      broadcastParty(party, partySnapshot(party));
      return;
    }

    if (msg.type === 'set_mode' && party.hostId === user.playerId) {
      if (ROOM_MODES[msg.roomMode]) {
        party.mode = msg.roomMode;
        broadcastParty(party, partySnapshot(party));
      }
      return;
    }

    if (msg.type === 'start_match' && party.hostId === user.playerId) {
      party.started = true;
      if (msg.map) party.map = String(msg.map);
      if (msg.roomMode && ROOM_MODES[msg.roomMode]) party.mode = msg.roomMode;
      else if (msg.mode && ROOM_MODES[msg.mode]) party.mode = msg.mode;
      const matchMode = msg.mode ? String(msg.mode) : party.mode;
      broadcastParty(party, { type: 'start_match', map: party.map, mode: matchMode, roomMode: party.mode });
      broadcastParty(party, partySnapshot(party));
      for (const m of party.members.values()) notifyPresenceToWatchers(m.playerId);
      return;
    }

    if (msg.type === 'state' || msg.type === 'shoot' || msg.type === 'kill' || msg.type === 'chat') {
      msg.from = user.playerId;
      msg.id = user.playerId;
      broadcastParty(party, msg, user.playerId);
      return;
    }
  });

  ws.on('close', () => {
    const pid = socketToId.get(ws);
    socketToId.delete(ws);
    if (!pid) return;
    const u = onlineUsers.get(pid);
    if (u && u.ws === ws) {
      leaveCurrentParty(u);
      onlineUsers.delete(pid);
      notifyPresenceToWatchers(pid);
    }
  });
});

server.listen(PORT, () => {
  console.log('Tactical Strike Friends & Mailbox Server listening on port ' + PORT);
});