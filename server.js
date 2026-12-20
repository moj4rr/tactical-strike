/**
 * Tactical Strike — Dedicated Friends, Player ID & Party WebSocket Server
 *
 * Deploy FREE on Railway.app, Render.com, Fly.io, or any Node.js VPS.
 * Supports:
 *   - Persistent Player ID registry (e.g. 10482951)
 *   - Real-time friend presence (online / in_party / in_match / offline)
 *   - Lookup & Add Friend by Player ID
 *   - Direct Party Invites:
 *       * relation: 'ally'  -> same team as inviter (play together)
 *       * relation: 'enemy' -> opposite team (play against each other)
 *   - Automatic hidden party/room management (no manual room codes needed!)
 *   - Switch team, leave party, host migration, start_match
 *   - Real-time state, shoot, kill, chat relay & ping/pong
 *   - Backward-compatible room_state messages + /health endpoint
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

// Active parties (rooms) keyed by internal party id
const parties = new Map();       // partyId -> { id, code, mode, map, started, hostId, members: Map(playerId -> member) }
// Online players keyed by persistent playerId
const onlineUsers = new Map();   // playerId -> { playerId, name, ws, partyId, status, friends: Set<string>, lastSeen }
// Recently seen players so friends can still lookup offline names (capped)
const knownPlayers = new Map();  // playerId -> { playerId, name, lastSeen }
const socketToId = new Map();    // ws -> playerId

function cleanId(raw) {
  const s = String(raw || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 16);
  return s;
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

function userPublic(u) {
  return {
    playerId: u.playerId,
    name: u.name,
    status: getUserStatus(u),
    online: !!(u.ws && u.ws.readyState === 1),
    partyId: u.partyId || null
  };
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
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200);
    res.end(JSON.stringify({
      status: 'ok',
      service: 'Tactical Strike Friends & Party Server',
      onlinePlayers: onlineUsers.size,
      activeParties: parties.size,
      uptimeSec: Math.round(process.uptime())
    }));
    return;
  }
  res.writeHead(404);
  res.end(JSON.stringify({ error: 'Not found' }));
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  let tempId = 'G' + Math.floor(10000000 + Math.random() * 89999999);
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

      // If previous socket existed for same playerId, replace it cleanly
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

      // Update live socket inside existing party if reconnected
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

    // === LOOKUP / ADD FRIEND BY ID ===
    if (msg.type === 'lookup_player') {
      const targetId = cleanId(msg.targetId);
      if (!targetId || targetId === user.playerId) {
        send(ws, { type: 'lookup_result', found: false, targetId, message: 'ID غير صالح' });
        return;
      }
      const target = onlineUsers.get(targetId);
      const kp = knownPlayers.get(targetId);
      if (target) {
        user.friends.add(targetId);
        send(ws, {
          type: 'lookup_result',
          found: true,
          playerId: target.playerId,
          name: target.name,
          status: getUserStatus(target),
          online: true
        });
        send(target.ws, {
          type: 'friend_added_you',
          fromId: user.playerId,
          fromName: user.name
        });
      } else if (kp) {
        user.friends.add(targetId);
        send(ws, {
          type: 'lookup_result',
          found: true,
          playerId: kp.playerId,
          name: kp.name,
          status: 'offline',
          online: false
        });
      } else {
        // Still allow saving ID so presence lights up as soon as friend comes online
        user.friends.add(targetId);
        send(ws, {
          type: 'lookup_result',
          found: false,
          savedOffline: true,
          playerId: targetId,
          name: 'لاعب #' + targetId.slice(-4),
          status: 'offline',
          online: false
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

    // === ACCEPT / DECLINE INVITE ===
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

    // === LEAVE PARTY ===
    if (msg.type === 'leave_room' || msg.type === 'leave_party') {
      leaveCurrentParty(user);
      send(ws, { type: 'party_left' });
      return;
    }

    // === BACKWARD-COMPATIBLE CREATE / JOIN ===
    if (msg.type === 'create_room') {
      leaveCurrentParty(user);
      const party = ensurePartyForHost(user, msg.roomMode || '4v4', msg.map || 'port');
      broadcastParty(party, partySnapshot(party));
      return;
    }

    // === IN-PARTY ACTIONS ===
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
      if (msg.mode) party.mode = String(msg.mode);
      broadcastParty(party, { type: 'start_match', map: party.map, mode: party.mode, roomMode: party.mode });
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
  console.log('Tactical Strike Friends & Party Server listening on port ' + PORT);
});
