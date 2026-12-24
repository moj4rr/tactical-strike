'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 3000);

// ===== Persistent Social Store (friends, pending friend requests, names, outfits) =====
const DATA_DIR = path.join(__dirname, 'data');
const DATA_FILE = path.join(DATA_DIR, 'social.json');

let store = {
  friends: {},   // { [playerId]: { [friendId]: { name } } }
  requests: {},  // { [targetId]: [ { fromId, fromName, ts } ] }
  names: {},     // { [playerId]: "lastKnownName" }
  outfits: {}, presets: {}, loadouts: {},   // { [playerId]: { top, bottom, shoes, back, head, mask, charSpec } }
  avatars: {},   // { [playerId]: "https://... or compressed data:image/..." }
  banners: {},   // { [playerId]: "https://... or compressed data:image/..." }
  profiles: {}   // { [playerId]: { bio, level, kills, wins, matches, rate, title } }
};

function loadStore() {
  try {
    if (fs.existsSync(DATA_FILE)) {
      const parsed = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
      if (parsed && typeof parsed === 'object') {
        store.friends = parsed.friends && typeof parsed.friends === 'object' ? parsed.friends : {};
        store.requests = parsed.requests && typeof parsed.requests === 'object' ? parsed.requests : {};
        store.names = parsed.names && typeof parsed.names === 'object' ? parsed.names : {};
        store.outfits = parsed.outfits && typeof parsed.outfits === 'object' ? parsed.outfits : {};
        store.presets = parsed.presets && typeof parsed.presets === 'object' ? parsed.presets : {};
        store.loadouts = parsed.loadouts && typeof parsed.loadouts === 'object' ? parsed.loadouts : {};
        store.avatars = parsed.avatars && typeof parsed.avatars === 'object' ? parsed.avatars : {};
        store.banners = parsed.banners && typeof parsed.banners === 'object' ? parsed.banners : {};
        store.profiles = parsed.profiles && typeof parsed.profiles === 'object' ? parsed.profiles : {};
      }
    }
  } catch (err) {
    console.warn('[TS Server] Failed to load social.json:', err.message);
  }
}

let saveTimer = null;
function saveStore() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    try {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      fs.writeFileSync(DATA_FILE, JSON.stringify(store), 'utf8');
    } catch (err) {
      console.warn('[TS Server] Failed to save social.json:', err.message);
    }
  }, 500);
}

loadStore();

// ===== Runtime State =====
const clientsById = new Map(); // playerId -> Set<ws>
const rooms = new Map();       // roomCode -> { code, hostId, mode, map, fillBots, inMatch, players: Map<playerId, playerObj> }

function cleanId(v) {
  return String(v || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 16);
}
function cleanName(v, fallbackId) {
  const s = String(v || '').trim().slice(0, 18);
  return s || ('لاعب_' + String(fallbackId || '0000').slice(-4));
}
function cleanMediaUrl(v) {
  if (typeof v !== 'string') return '';
  const s = v.trim();
  if (!s || s.length > 260000) return '';
  if (/^(https?:\/\/|data:image\/(png|jpeg|jpg|webp|gif);base64,)/i.test(s)) return s;
  return '';
}
function cleanOutfit(o) {
  if (!o || typeof o !== 'object') return null;
  const cs = (o.charSpec && typeof o.charSpec === 'object') ? o.charSpec : {};
  return {
    top: String(o.top || 'none').slice(0, 64),
    bottom: String(o.bottom || 'none').slice(0, 64),
    shoes: String(o.shoes || 'none').slice(0, 64),
    back: String(o.back || 'none').slice(0, 64),
    head: String(o.head || 'none').slice(0, 64),
    mask: String(o.mask || 'none').slice(0, 64),
    charSpec: {
      gender: cs.gender === 'female' ? 'female' : 'male',
      skin: String(cs.skin || '').slice(0, 32),
      legoHair: String(cs.legoHair || '').slice(0, 64),
      legoFace: String(cs.legoFace || '').slice(0, 64),
      hairCol: String(cs.hairCol || '').slice(0, 32),
      propScale: Number.isFinite(Number(cs.propScale)) ? Number(cs.propScale) : 1.04,
      preset: String(cs.preset || 'custom_62868').slice(0, 48)
    }
  };
}
function genCode(prefix = 'TS-') {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let out = '';
  for (let i = 0; i < 4; i++) out += chars[Math.floor(Math.random() * chars.length)];
  return prefix + out;
}

function sendJSON(ws, obj) {
  if (ws && ws.readyState === 1) {
    try { ws.send(JSON.stringify(obj)); return true; } catch (_) {}
  }
  return false;
}
function sendToPlayer(playerId, obj) {
  const set = clientsById.get(playerId);
  if (!set || !set.size) return false;
  let sent = false;
  for (const ws of set) {
    if (sendJSON(ws, obj)) sent = true;
  }
  return sent;
}
function isOnline(playerId) {
  const set = clientsById.get(playerId);
  if (!set || !set.size) return false;
  for (const ws of set) if (ws.readyState === 1) return true;
  return false;
}
function getPlayerStatus(playerId) {
  if (!isOnline(playerId)) return 'offline';
  for (const room of rooms.values()) {
    if (room.players.has(playerId)) {
      return room.inMatch ? 'in_match' : 'in_party';
    }
  }
  return 'online';
}
function ensureFriendMap(pid) {
  if (!store.friends[pid]) store.friends[pid] = {};
  return store.friends[pid];
}
function getFriendsSnapshot(pid) {
  const fmap = ensureFriendMap(pid);
  return Object.keys(fmap).map((fid) => {
    const online = isOnline(fid);
    return {
      playerId: fid,
      name: store.names[fid] || fmap[fid].name || ('لاعب #' + fid.slice(-4)),
      online,
      status: getPlayerStatus(fid),
      outfit: store.outfits[fid] || null,
      avatar: store.avatars[fid] || '',
      banner: store.banners[fid] || ''
    };
  });
}
function notifyFriendsPresence(pid, includeMedia = false) {
  const fmap = ensureFriendMap(pid);
  const online = isOnline(pid);
  const status = getPlayerStatus(pid);
  const name = store.names[pid] || ('لاعب #' + pid.slice(-4));
  const payload = {
    type: 'friend_presence',
    playerId: pid,
    name,
    online,
    status
  };
  if (includeMedia) {
    payload.avatar = store.avatars[pid] || '';
    payload.banner = store.banners[pid] || '';
  }
  for (const fid of Object.keys(fmap)) {
    sendToPlayer(fid, payload);
  }
}


const disconnectTimers = new Map();
function cancelDisconnectTimer(pid) {
  const t = disconnectTimers.get(pid);
  if (t) {
    clearTimeout(t);
    disconnectTimers.delete(pid);
  }
}
function cleanPreset(pr) {
  if (!pr || typeof pr !== 'string') return 'custom_62868';
  return String(pr).replace(/[^a-zA-Z0-9_\-]/g, '').slice(0, 48) || 'custom_62868';
}
function cleanLoadout(lo) {
  if (!lo || typeof lo !== 'object') return null;
  const out = {};
  if (typeof lo.fire === 'string') out.fire = String(lo.fire).slice(0, 32);
  if (typeof lo.melee === 'string') out.melee = String(lo.melee).slice(0, 32);
  if (typeof lo.ability === 'string') out.ability = String(lo.ability).slice(0, 24);
  if (Array.isArray(lo.grenades)) out.grenades = lo.grenades.slice(0, 2).map(g => String(g).slice(0, 24));
  return Object.keys(out).length ? out : null;
}
function serializeRoomPlayer(room, p) {
  return {
    id: p.id,
    playerId: p.id,
    name: p.name,
    team: p.team,
    isHost: p.id === room.hostId,
    ready: p.id === room.hostId ? true : !!p.ready,
    micOn: !!p.micOn,
    inMatch: !!p.inMatch,
    joinedMatchId: p.joinedMatchId || null,
    preset: p.preset || (store.presets && store.presets[p.id]) || 'custom_62868',
    outfit: p.outfit || store.outfits[p.id] || null,
    loadout: p.loadout || (store.loadouts && store.loadouts[p.id]) || null
  };
}
function buildStartMatchPayload(room, overrides) {
  const am = room.activeMatch;
  if (!am) return null;
  return Object.assign({
    type: 'start_match',
    matchId: am.matchId,
    seed: am.seed,
    roomCode: room.code,
    partyId: room.code,
    hostId: room.hostId,
    map: am.map,
    mode: am.mode,
    roomMode: am.mode,
    fillBots: !!am.fillBots,
    keepTeams: !!am.keepTeams,
    team: am.team,
    startedAt: am.startedAt,
    players: am.players
  }, overrides || {});
}

function broadcastRoomState(room) {
  if (!room) return;
  const playersArr = Array.from(room.players.values()).map((p) => serializeRoomPlayer(room, p));
  const msg = {
    type: 'room_state',
    roomCode: room.code,
    partyId: room.code,
    hostId: room.hostId,
    mode: room.mode,
    roomMode: room.mode,
    map: room.map,
    fillBots: !!room.fillBots,
    inMatch: !!room.inMatch,
    matchId: room.activeMatch ? room.activeMatch.matchId : null,
    activeMatch: room.activeMatch ? {
      matchId: room.activeMatch.matchId,
      map: room.activeMatch.map,
      mode: room.activeMatch.mode,
      fillBots: !!room.activeMatch.fillBots,
      keepTeams: !!room.activeMatch.keepTeams,
      seed: room.activeMatch.seed,
      startedAt: room.activeMatch.startedAt
    } : null,
    players: playersArr
  };
  for (const p of room.players.values()) {
    sendToPlayer(p.id, msg);
  }
}
function broadcastToRoom(room, msg, excludeId) {
  if (!room) return;
  for (const p of room.players.values()) {
    if (excludeId && p.id === excludeId) continue;
    sendToPlayer(p.id, msg);
  }
}
function findRoomOfPlayer(pid) {
  for (const r of rooms.values()) {
    if (r.players.has(pid)) return r;
  }
  return null;
}
function checkForfeitOnLeave(room, leftName) {
  if (!room || !room.inMatch || !room.activeMatch) return false;
  if (room.activeMatch.fillBots) return false; // only auto-forfeit in no-bot Room / PvP matches
  const remaining = Array.from(room.players.values()).filter((m) => m.inMatch);
  if (remaining.length === 0) return false;
  const teams = new Set(remaining.map((m) => m.team || 'b'));
  if (teams.size === 1) {
    const winTeam = Array.from(teams)[0];
    const matchId = room.activeMatch.matchId;
    broadcastToRoom(room, {
      type: 'match_over',
      matchId,
      winTeam,
      reason: 'forfeit',
      leftName: leftName || ''
    });
    room.inMatch = false;
    room.activeMatch = null;
    for (const m of room.players.values()) {
      m.inMatch = false;
      m.joinedMatchId = null;
      m.ready = m.id === room.hostId;
    }
    return true;
  }
  return false;
}
function leaveCurrentRoom(pid) {
  cancelDisconnectTimer(pid);
  const room = findRoomOfPlayer(pid);
  if (!room) return;
  const leftName = (room.players.get(pid) && room.players.get(pid).name) || store.names[pid] || pid;
  room.players.delete(pid);
  if (room.players.size === 0) {
    rooms.delete(room.code);
  } else {
    if (room.hostId === pid) {
      room.hostId = room.players.keys().next().value;
      const newHost = room.players.get(room.hostId);
      if (newHost) newHost.ready = true;
    }
    broadcastToRoom(room, {
      type: 'party_member_left',
      playerId: pid,
      name: leftName,
      roomCode: room.code
    });
    checkForfeitOnLeave(room, leftName);
    broadcastRoomState(room);
  }
  notifyFriendsPresence(pid);
}

function setCorsHeaders(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
}

// ===== HTTP Server =====
const server = http.createServer((req, res) => {
  setCorsHeaders(res);
  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  const reqUrl = String(req.url || '/').split('?')[0];
  if (reqUrl === '/health' || reqUrl === '/') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({
      ok: true,
      service: 'Tactical Strike Server',
      version: '4.0.0',
      playersOnline: clientsById.size,
      rooms: rooms.size,
      features: ['friends', 'mail', 'party_leader_ready', 'same_team', 'voice_signal', 'outfit_sync', 'emote_sync']
    }));
    return;
  }

  res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify({ ok: false, error: 'Not found' }));
});

// ===== WebSocket Server =====
const wss = new WebSocketServer({ server, perMessageDeflate: false, maxPayload: 1024 * 1024 });

wss.on('connection', (ws, req) => {
  try {
    if (req && req.socket && typeof req.socket.setNoDelay === 'function') req.socket.setNoDelay(true);
    if (ws._socket && typeof ws._socket.setNoDelay === 'function') ws._socket.setNoDelay(true);
  } catch (_) {}
  ws.isAlive = true;
  ws.playerId = '';
  ws.playerName = '';

  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('error', () => {});

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(String(raw)); } catch (_) { return; }
    if (!msg || !msg.type) return;

    // 1. Register player presence, outfit & sync friends + pending requests
    if (msg.type === 'register') {
      const pid = cleanId(msg.playerId || msg.id || crypto.randomBytes(4).toString('hex'));
      if (!pid) return;
      ws.playerId = pid;
      ws.playerName = cleanName(msg.name, pid);
      store.names[pid] = ws.playerName;

      const outfit = cleanOutfit(msg.outfit);
      if (outfit) store.outfits[pid] = outfit;
      const _av = cleanMediaUrl(msg.avatar);
      const _bn = cleanMediaUrl(msg.banner);
      if (_av) store.avatars[pid] = _av;
      if (_bn) store.banners[pid] = _bn;

      if (!clientsById.has(pid)) clientsById.set(pid, new Set());
      clientsById.get(pid).add(ws);

      const fmap = ensureFriendMap(pid);
      if (Array.isArray(msg.friends)) {
        for (const fidRaw of msg.friends) {
          const fid = cleanId(fidRaw);
          if (fid && fid !== pid && !fmap[fid]) {
            fmap[fid] = { name: store.names[fid] || ('لاعب #' + fid.slice(-4)) };
          }
        }
      }
      cancelDisconnectTimer(pid);
      store.presets = store.presets || {};
      store.loadouts = store.loadouts || {};
      if (msg.preset) store.presets[pid] = cleanPreset(msg.preset);
      const _regLo = cleanLoadout(msg.loadout);
      if (_regLo) store.loadouts[pid] = _regLo;
      saveStore();

      sendJSON(ws, {
        type: 'welcome',
        id: pid,
        playerId: pid,
        name: ws.playerName
      });
      sendJSON(ws, {
        type: 'friends_snapshot',
        friends: getFriendsSnapshot(pid)
      });
      const _existingRoom = findRoomOfPlayer(pid);
      if (_existingRoom) {
        const _ep = _existingRoom.players.get(pid);
        if (_ep) {
          if (msg.preset) _ep.preset = store.presets[pid];
          if (_regLo) _ep.loadout = _regLo;
          if (store.outfits[pid]) _ep.outfit = store.outfits[pid];
        }
        broadcastRoomState(_existingRoom);
        if (_existingRoom.inMatch && _existingRoom.activeMatch) {
          const _catchup = buildStartMatchPayload(_existingRoom, { isCatchup: true });
          if (_catchup) sendToPlayer(pid, _catchup);
        }
      }
      sendJSON(ws, {
        type: 'pending_requests_snapshot',
        requests: Array.isArray(store.requests[pid]) ? store.requests[pid] : []
      });
      notifyFriendsPresence(pid);
      return;
    }

    if (msg.type === 'ping') {
      sendJSON(ws, { type: 'pong', t: msg.t });
      return;
    }

    const pid = ws.playerId || cleanId(msg.playerId || msg.id || '');
    if (!pid) return;

    // 2. Friend Request (persisted so offline players receive it in Mail!)
    if (msg.type === 'friend_request') {
      const targetId = cleanId(msg.targetId);
      if (!targetId || targetId.length < 4 || targetId === pid) {
        sendJSON(ws, { type: 'friend_request_sent', ok: false, message: 'ID غير صحيح' });
        return;
      }
      const myFriends = ensureFriendMap(pid);
      if (myFriends[targetId]) {
        sendJSON(ws, { type: 'friend_request_sent', ok: false, message: 'هذا اللاعب صديقك بالفعل!' });
        return;
      }
      if (!Array.isArray(store.requests[targetId])) store.requests[targetId] = [];
      const reqObj = {
        fromId: pid,
        fromName: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)),
        ts: Date.now()
      };
      store.requests[targetId] = [reqObj, ...store.requests[targetId].filter(r => r.fromId !== pid)].slice(0, 50);
      saveStore();

      sendToPlayer(targetId, { type: 'friend_request_received', request: reqObj });
      sendJSON(ws, {
        type: 'friend_request_sent',
        ok: true,
        targetId,
        targetName: store.names[targetId] || targetId
      });
      return;
    }

    // 3. Respond to Friend Request
    if (msg.type === 'friend_request_respond') {
      const fromId = cleanId(msg.fromId);
      const accept = !!msg.accept;
      if (!fromId) return;
      if (Array.isArray(store.requests[pid])) {
        store.requests[pid] = store.requests[pid].filter(r => r.fromId !== fromId);
      }
      if (accept) {
        const myFriends = ensureFriendMap(pid);
        const theirFriends = ensureFriendMap(fromId);
        myFriends[fromId] = { name: store.names[fromId] || ('لاعب #' + fromId.slice(-4)) };
        theirFriends[pid] = { name: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)) };
        saveStore();

        sendJSON(ws, {
          type: 'friend_accepted',
          friend: {
            playerId: fromId,
            name: store.names[fromId] || ('لاعب #' + fromId.slice(-4)),
            online: isOnline(fromId),
            status: getPlayerStatus(fromId),
            outfit: store.outfits[fromId] || null,
            avatar: store.avatars[fromId] || '',
            banner: store.banners[fromId] || ''
          }
        });
        sendToPlayer(fromId, {
          type: 'friend_accepted',
          friend: {
            playerId: pid,
            name: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)),
            online: isOnline(pid),
            status: getPlayerStatus(pid),
            outfit: store.outfits[pid] || null,
            avatar: store.avatars[pid] || '',
            banner: store.banners[pid] || ''
          }
        });
      } else {
        saveStore();
        sendToPlayer(fromId, {
          type: 'friend_request_declined',
          byId: pid,
          byName: store.names[pid] || ws.playerName || pid
        });
      }
      return;
    }

    // 4. Remove Friend
    if (msg.type === 'remove_friend') {
      const targetId = cleanId(msg.targetId);
      if (targetId) {
        if (store.friends[pid]) delete store.friends[pid][targetId];
        if (store.friends[targetId]) delete store.friends[targetId][pid];
        saveStore();
      }
      return;
    }

    // 5. Invite Friend to Party (always same team: ally)
    if (msg.type === 'invite_friend') {
      const targetId = cleanId(msg.targetId);
      if (!targetId || targetId === pid || !isOnline(targetId)) {
        sendJSON(ws, { type: 'error', message: targetId === pid ? 'لا يمكنك دعوة نفسك' : 'صاحبك غير متصل بالسيرفر حالياً' });
        return;
      }
      let room = findRoomOfPlayer(pid);
      if (!room) {
        const code = genCode('P-');
        room = {
          code,
          hostId: pid,
          mode: msg.roomMode || 'team',
          map: msg.map || 'port',
          fillBots: true,
          inMatch: false,
          players: new Map()
        };
        room.players.set(pid, {
          id: pid,
          name: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)),
          team: 'b',
          ready: true,
          outfit: store.outfits[pid] || null
        });
        rooms.set(code, room);
        broadcastRoomState(room);
      }
      sendToPlayer(targetId, {
        type: 'friend_invite',
        fromId: pid,
        fromName: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)),
        partyId: room.code,
        relation: 'ally',
        roomMode: room.mode,
        map: room.map
      });
      sendJSON(ws, {
        type: 'invite_sent',
        targetId,
        targetName: store.names[targetId] || targetId
      });
      return;
    }

    // 6. Respond to Party Invite (always join leader's team, start as not ready)
    if (msg.type === 'invite_respond') {
      const fromId = cleanId(msg.fromId);
      const accept = !!msg.accept;
      if (!accept) {
        if (fromId) {
          sendToPlayer(fromId, {
            type: 'invite_declined',
            byId: pid,
            byName: store.names[pid] || ws.playerName || pid
          });
        }
        return;
      }
      const room = rooms.get(String(msg.partyId || '')) || findRoomOfPlayer(fromId);
      if (!room) {
        sendJSON(ws, { type: 'error', message: 'انتهت صلاحية الدعوة أو أُغلقت الغرفة' });
        return;
      }
      leaveCurrentRoom(pid);
      const hostObj = room.players.get(room.hostId);
      const hostTeam = hostObj ? hostObj.team : 'b';
      room.players.set(pid, {
        id: pid,
        name: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)),
        team: hostTeam,
        ready: false,
        outfit: store.outfits[pid] || null
      });
      broadcastRoomState(room);
      notifyFriendsPresence(pid);
      return;
    }

    // 7. Party Leader Settings (map & mode sync — leader only)
    if (msg.type === 'party_settings') {
      const room = findRoomOfPlayer(pid);
      if (!room || room.hostId !== pid) return;
      if (msg.map) room.map = String(msg.map).slice(0, 32);
      if (msg.mode) {
        room.mode = String(msg.mode).slice(0, 32);
        room.fillBots = room.mode !== 'room';
      }
      broadcastToRoom(room, {
        type: 'party_settings',
        map: room.map,
        mode: room.mode
      }, pid);
      broadcastRoomState(room);
      return;
    }

    // 8. Party Member Ready Toggle
    if (msg.type === 'party_ready') {
      const room = findRoomOfPlayer(pid);
      if (!room) return;
      const p = room.players.get(pid);
      if (!p) return;
      p.ready = !!msg.ready;
      broadcastToRoom(room, {
        type: 'party_ready',
        playerId: pid,
        ready: p.ready
      });
      broadcastRoomState(room);
      return;
    }

    // 8b. Real-time Mic Open/Closed State Sync in Lobby Party
    if (msg.type === 'mic_state') {
      const room = findRoomOfPlayer(pid);
      if (!room) return;
      const p = room.players.get(pid);
      if (p) p.micOn = !!msg.micOn;
      broadcastToRoom(room, {
        type: 'mic_state',
        playerId: pid,
        micOn: !!msg.micOn
      }, pid);
      return;
    }

    // 8c. Guaranteed Live Voice Audio Relay over WebSocket (works on 4G/5G/Wi-Fi with zero NAT issues!)
    if (msg.type === 'voice_audio') {
      const room = findRoomOfPlayer(pid);
      if (!room || !msg.pcm || typeof msg.pcm !== 'string') return;
      if (msg.pcm.length > 24000) return; // safety cap per chunk
      const sr = Math.min(48000, Math.max(8000, Math.round(Number(msg.sr) || 16000)));
      broadcastToRoom(room, {
        type: 'voice_audio',
        fromId: pid,
        sr,
        pcm: msg.pcm
      }, pid);
      return;
    }

    // 9. Lobby Voice Chat WebRTC Signaling Relay
    if (msg.type === 'voice_signal') {
      const targetId = cleanId(msg.targetId);
      if (!targetId || !msg.signal) return;
      sendToPlayer(targetId, {
        type: 'voice_signal',
        fromId: pid,
        signal: msg.signal
      });
      return;
    }

    // 10. Real-time Outfit Sync in Lobby Party
    if (msg.type === 'outfit_update') {
      const outfit = cleanOutfit(msg.outfit);
      if (!outfit) return;
      store.outfits[pid] = outfit;
      saveStore();
      const room = findRoomOfPlayer(pid);
      if (room) {
        const p = room.players.get(pid);
        if (p) p.outfit = outfit;
        broadcastToRoom(room, {
          type: 'outfit_update',
          playerId: pid,
          outfit
        }, pid);
      }
      return;
    }

    // 10a. Real-time Player Loadout & Character Preset Sync in Party
    if (msg.type === 'loadout_update') {
      store.presets = store.presets || {};
      store.loadouts = store.loadouts || {};
      const _lo = cleanLoadout(msg.loadout);
      const _pr = msg.preset ? cleanPreset(msg.preset) : null;
      if (_lo) store.loadouts[pid] = _lo;
      if (_pr) store.presets[pid] = _pr;
      if (_lo || _pr) saveStore();
      const room = findRoomOfPlayer(pid);
      if (room) {
        const p = room.players.get(pid);
        if (p) {
          if (_lo) p.loadout = _lo;
          if (_pr) p.preset = _pr;
        }
        broadcastToRoom(room, {
          type: 'loadout_update',
          playerId: pid,
          preset: _pr || (p && p.preset) || null,
          loadout: _lo || (p && p.loadout) || null
        }, pid);
      }
      return;
    }

    // 10b. Real-time Profile Avatar & Rectangular Banner Sync
    if (msg.type === 'profile_media_update') {
      const _av = cleanMediaUrl(msg.avatar);
      const _bn = cleanMediaUrl(msg.banner);
      let changed = false;
      if (_av && store.avatars[pid] !== _av) { store.avatars[pid] = _av; changed = true; }
      if (_bn && store.banners[pid] !== _bn) { store.banners[pid] = _bn; changed = true; }
      if (changed) {
        saveStore();
        notifyFriendsPresence(pid, true);
      }
      return;
    }

    // 10c. Real-time Player Profile / Bio Sync & Lookup
    if (msg.type === 'profile_update') {
      const p = (msg.profile && typeof msg.profile === 'object') ? msg.profile : {};
      store.profiles = store.profiles || {};
      store.profiles[pid] = {
        bio: String(p.bio || 'جاهز للمعركة').trim().slice(0, 80),
        level: String(p.level || 'Lv.1').trim().slice(0, 16),
        kills: Math.max(0, Math.min(9999999, Math.round(Number(p.kills) || 0))),
        wins: Math.max(0, Math.min(9999999, Math.round(Number(p.wins) || 0))),
        matches: Math.max(0, Math.min(9999999, Math.round(Number(p.matches) || 0))),
        rate: String(p.rate || '0%').trim().slice(0, 12),
        title: String(p.title || 'مقاتل الساحة التكتيكي').trim().slice(0, 60)
      };
      if (msg.name) store.names[pid] = cleanName(msg.name, pid);
      saveStore();
      return;
    }

    if (msg.type === 'get_profile') {
      const targetId = cleanId(msg.targetId);
      if (!targetId) return;
      store.profiles = store.profiles || {};
      const prof = store.profiles[targetId] || {};
      const targetOnline = isOnline(targetId);
      sendToPlayer(pid, {
        type: 'profile_data',
        playerId: targetId,
        name: store.names[targetId] || ('لاعب #' + targetId.slice(-4)),
        online: targetOnline,
        avatar: store.avatars[targetId] || '',
        banner: store.banners[targetId] || '',
        bio: prof.bio || 'جاهز للمعركة',
        level: prof.level || 'Lv.1',
        kills: Number(prof.kills || 0),
        wins: Number(prof.wins || 0),
        matches: Number(prof.matches || 0),
        rate: prof.rate || '0%',
        title: prof.title || 'مقاتل الساحة التكتيكي'
      });
      return;
    }

    // 11. Real-time Emote/Dance Sync in Lobby Party
    if (msg.type === 'party_emote') {
      const room = findRoomOfPlayer(pid);
      if (!room) return;
      broadcastToRoom(room, {
        type: 'party_emote',
        fromId: pid,
        fromName: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)),
        emote: String(msg.emote || '').slice(0, 32)
      }, pid);
      return;
    }

    // 12. Create / Join / Leave Room
    if (msg.type === 'create_room') {
      leaveCurrentRoom(pid);
      const code = cleanId(msg.roomCode) || genCode('TS-');
      const room = {
        code,
        hostId: pid,
        mode: msg.mode || '4v4',
        map: msg.map || 'port',
        fillBots: msg.fillBots !== false,
        inMatch: false,
        players: new Map()
      };
      room.players.set(pid, {
        id: pid,
        name: cleanName(msg.name || ws.playerName, pid),
        team: 'b',
        ready: true,
        outfit: store.outfits[pid] || null
      });
      rooms.set(code, room);
      broadcastRoomState(room);
      notifyFriendsPresence(pid);
      return;
    }

    if (msg.type === 'join_room' || msg.type === 'join_req') {
      const code = String(msg.roomCode || msg.code || '').trim().toUpperCase();
      const room = rooms.get(code);
      if (!room) {
        sendJSON(ws, { type: 'error', message: 'لم يتم العثور على الغرفة: ' + code });
        return;
      }
      leaveCurrentRoom(pid);
      const hostObj = room.players.get(room.hostId);
      const hostTeam = hostObj ? hostObj.team : 'b';
      room.players.set(pid, {
        id: pid,
        name: cleanName(msg.name || ws.playerName, pid),
        team: hostTeam,
        ready: false,
        outfit: store.outfits[pid] || null
      });
      broadcastRoomState(room);
      notifyFriendsPresence(pid);
      return;
    }

    if (msg.type === 'leave_party' || msg.type === 'leave_room') {
      leaveCurrentRoom(pid);
      sendJSON(ws, { type: 'party_left' });
      return;
    }

    if (msg.type === 'switch_team') {
      const room = findRoomOfPlayer(pid);
      if (!room || room.inMatch) return;
      const targetId = msg.targetId ? cleanId(msg.targetId) : pid;
      const p = room.players.get(targetId);
      if (p) {
        p.team = (msg.team === 'b' || msg.team === 'r') ? msg.team : (p.team === 'b' ? 'r' : 'b');
        broadcastRoomState(room);
      }
      return;
    }

    // Lobby-only party leadership management (strictly blocked while inMatch)
    if (msg.type === 'kick_player') {
      const room = findRoomOfPlayer(pid);
      if (!room || room.inMatch || room.hostId !== pid) return;
      const targetId = cleanId(msg.targetId);
      if (!targetId || targetId === pid || !room.players.has(targetId)) return;
      const kickedName = (room.players.get(targetId) && room.players.get(targetId).name) || targetId;
      leaveCurrentRoom(targetId);
      sendToPlayer(targetId, { type: 'party_left', kicked: true, message: 'تم طردك من الفريق بواسطة القائد' });
      broadcastToRoom(room, { type: 'error', message: 'تم طرد ' + kickedName + ' من الفريق' });
      if (room.players.size > 0) broadcastRoomState(room);
      notifyFriendsPresence(targetId);
      return;
    }

    if (msg.type === 'transfer_leader') {
      const room = findRoomOfPlayer(pid);
      if (!room || room.inMatch || room.hostId !== pid) return;
      const targetId = cleanId(msg.targetId);
      if (!targetId || targetId === pid || !room.players.has(targetId)) return;
      const oldHost = room.players.get(pid);
      const newHost = room.players.get(targetId);
      room.hostId = targetId;
      if (oldHost) oldHost.ready = false;
      if (newHost) newHost.ready = true;
      broadcastToRoom(room, { type: 'leader_changed', hostId: targetId, hostName: (newHost && newHost.name) || targetId });
      broadcastRoomState(room);
      return;
    }

    if (msg.type === 'resign_leader') {
      const room = findRoomOfPlayer(pid);
      if (!room || room.inMatch || room.hostId !== pid || room.players.size < 2) return;
      const nextId = Array.from(room.players.keys()).find((id) => id !== pid);
      if (!nextId) return;
      const oldHost = room.players.get(pid);
      const newHost = room.players.get(nextId);
      room.hostId = nextId;
      if (oldHost) oldHost.ready = false;
      if (newHost) newHost.ready = true;
      broadcastToRoom(room, { type: 'leader_changed', hostId: nextId, hostName: (newHost && newHost.name) || nextId });
      broadcastRoomState(room);
      return;
    }

    if (msg.type === 'toggle_bots') {
      const room = findRoomOfPlayer(pid);
      if (!room || room.hostId !== pid) return;
      room.fillBots = !!msg.fillBots;
      broadcastRoomState(room);
      return;
    }

    // 13. Start Match (leader only — single authoritative matchId, pull everyone in together)
    if (msg.type === 'start_match') {
      const room = findRoomOfPlayer(pid);
      if (!room || room.hostId !== pid) {
        sendJSON(ws, { type: 'error', message: 'فقط قائد الفريق يمكنه بدء المباراة' });
        return;
      }
      // Prevent creating two separate matches if leader double-taps Start within 5 seconds
      if (room.inMatch && room.activeMatch && (Date.now() - room.activeMatch.startedAt) < 5000) {
        const dupPayload = buildStartMatchPayload(room, { isRetry: true });
        if (dupPayload) {
          broadcastRoomState(room);
          for (const p of room.players.values()) {
            sendToPlayer(p.id, p.id === pid ? Object.assign({}, dupPayload, { type: 'start_match_ack' }) : dupPayload);
          }
        }
        return;
      }
      // Verify all non-host members are ready (unless explicitly bypassed)
      if (!msg.forceStart && room.players.size > 1) {
        const unready = Array.from(room.players.values()).filter((p) => p.id !== room.hostId && !p.ready);
        if (unready.length > 0) {
          sendJSON(ws, { type: 'error', message: 'انتظر حتى يضغط جميع أعضاء الفريق «مستعد» قبل بدء المباراة' });
          broadcastRoomState(room);
          return;
        }
      }

      if (msg.map) room.map = String(msg.map).slice(0, 32);
      if (msg.mode) room.mode = String(msg.mode).slice(0, 32);
      const keepTeams = !!(msg.keepTeams || room.mode === 'room');
      const noBots = !!(msg.fillBots === false || room.mode === 'room');
      room.fillBots = !noBots;
      const hostObj = room.players.get(room.hostId);
      const hostTeam = hostObj ? hostObj.team : 'b';

      const matchId = 'M-' + room.code + '-' + Date.now().toString(36).toUpperCase() + '-' + crypto.randomBytes(2).toString('hex').toUpperCase();
      const seed = Math.floor(Math.random() * 2147483647);

      // Snapshot every player's complete metadata (ID, name, preset, outfit, team, loadout, ready)
      for (const p of room.players.values()) {
        if (!keepTeams) p.team = hostTeam;
        p.ready = p.id === room.hostId;
        p.inMatch = true;
        p.joinedMatchId = null;
      }
      const matchPlayers = Array.from(room.players.values()).map((p) => serializeRoomPlayer(room, p));
      room.inMatch = true;
      room.activeMatch = {
        matchId,
        seed,
        map: room.map,
        mode: room.mode,
        fillBots: !noBots,
        keepTeams,
        team: hostTeam,
        startedAt: Date.now(),
        players: matchPlayers
      };

      const payload = buildStartMatchPayload(room);
      const ackPayload = buildStartMatchPayload(room, { type: 'start_match_ack' });

      broadcastRoomState(room);
      for (const p of room.players.values()) {
        if (p.id !== pid) {
          sendToPlayer(p.id, payload);
        } else {
          sendToPlayer(p.id, ackPayload);
        }
        notifyFriendsPresence(p.id);
      }

      // Server-side auto-retry if a teammate didn't confirm match_joined within 2.5s or 6s
      [8000, 14000].forEach((delayMs) => {
        setTimeout(() => {
          const curRoom = rooms.get(room.code);
          if (!curRoom || !curRoom.inMatch || !curRoom.activeMatch || curRoom.activeMatch.matchId !== matchId) return;
          const retryPayload = buildStartMatchPayload(curRoom, { isRetry: true });
          for (const p of curRoom.players.values()) {
            if (p.joinedMatchId !== matchId && isOnline(p.id)) {
              sendToPlayer(p.id, retryPayload);
            }
          }
        }, delayMs);
      });
      return;
    }

    // 13b. Client confirms it entered the match room
    if (msg.type === 'match_joined') {
      const room = findRoomOfPlayer(pid);
      if (!room || !room.activeMatch) return;
      const mid = String(msg.matchId || '');
      if (mid && mid !== room.activeMatch.matchId) return;
      const p = room.players.get(pid);
      if (p) {
        p.inMatch = true;
        p.joinedMatchId = room.activeMatch.matchId;
      }
      broadcastToRoom(room, {
        type: 'match_member_joined',
        matchId: room.activeMatch.matchId,
        playerId: pid,
        name: (p && p.name) || store.names[pid] || pid
      });
      return;
    }

    // 13c. Client requests auto-rejoin into active party match
    if (msg.type === 'rejoin_match') {
      const room = findRoomOfPlayer(pid);
      if (!room || !room.inMatch || !room.activeMatch) return;
      const catchup = buildStartMatchPayload(room, { isCatchup: true });
      if (catchup) sendToPlayer(pid, catchup);
      return;
    }

    // 13d. Client finished match and returned to lobby (keep party intact!)
    if (msg.type === 'match_end') {
      const room = findRoomOfPlayer(pid);
      if (!room) return;
      const p = room.players.get(pid);
      if (p) {
        p.inMatch = false;
        p.joinedMatchId = null;
        p.ready = p.id === room.hostId;
      }
      const leftName = (p && p.name) || store.names[pid] || '';
      const forfeited = checkForfeitOnLeave(room, leftName);
      const anyStillIn = Array.from(room.players.values()).some((m) => m.inMatch);
      if (!forfeited && (room.hostId === pid || !anyStillIn)) {
        room.inMatch = false;
        room.activeMatch = null;
        for (const m of room.players.values()) {
          m.inMatch = false;
          m.joinedMatchId = null;
          m.ready = m.id === room.hostId;
        }
      }
      broadcastRoomState(room);
      notifyFriendsPresence(pid);
      return;
    }

    // Relay match packets to everyone else in the same room (tagged with active matchId)
    if (['state', 'hit', 'kill', 'shoot', 'chat', 'bots_state', 'match_sync', 'match_over', 'zombie_hit', 'zombie_kill', 'zombie_wave', 'flash_blind', 'reload', 'grenade', 'ability', 'bot_shot'].includes(msg.type)) {
      const room = findRoomOfPlayer(pid);
      if (!room) return;
      const activeMid = room.activeMatch ? room.activeMatch.matchId : null;
      if (activeMid && msg.matchId && msg.matchId !== activeMid) return;
      const sender = room.players.get(pid);
      const isFfaLike = room.mode === 'ffa' || room.mode === 'gun';
      const out = Object.assign({}, msg, { id: pid, fromId: pid, matchId: activeMid || msg.matchId || null });
      if (msg.type === 'hit') {
        const amt = Number(msg.amount);
        if (!Number.isFinite(amt) || amt <= 0) return;
        out.amount = Math.min(200, Math.round(amt * 10) / 10);
        out.isBotHit = !!msg.isBotHit;
        if (!out.isBotHit && sender && (sender.team === 'b' || sender.team === 'r')) {
          out.fromTeam = sender.team;
        }
        if (!isFfaLike && msg.targetId) {
          const target = room.players.get(cleanId(msg.targetId));
          if (target && out.fromTeam && target.team === out.fromTeam) return; // block friendly fire
        }
      } else if (msg.type === 'state' && sender && (sender.team === 'b' || sender.team === 'r')) {
        out.team = sender.team;
      }
      broadcastToRoom(room, out, pid);
    }
  });

  ws.on('close', () => {
    const pid = ws.playerId;
    if (!pid) return;
    const set = clientsById.get(pid);
    if (set) {
      set.delete(ws);
      if (set.size === 0) {
        clientsById.delete(pid);
        notifyFriendsPresence(pid);
        // 20-second grace window so mobile Wi-Fi/4G blips don't kick players from the party/match
        cancelDisconnectTimer(pid);
        const timer = setTimeout(() => {
          disconnectTimers.delete(pid);
          if (!isOnline(pid)) {
            leaveCurrentRoom(pid);
            notifyFriendsPresence(pid);
          }
        }, 20000);
        disconnectTimers.set(pid, timer);
      }
    }
  });
});

// Keep-alive heartbeat to prevent idle drops on Railway/mobile
const heartbeat = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      try { ws.terminate(); } catch (_) {}
      return;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch (_) {}
  });
}, 30000);

wss.on('close', () => clearInterval(heartbeat));

function flushStoreSync() {
  if (saveTimer) { clearTimeout(saveTimer); saveTimer = null; }
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    fs.writeFileSync(DATA_FILE, JSON.stringify(store), 'utf8');
  } catch (_) {}
}
process.on('SIGINT', () => { flushStoreSync(); process.exit(0); });
process.on('SIGTERM', () => { flushStoreSync(); process.exit(0); });

server.listen(PORT, '0.0.0.0', () => {
  console.log(`[TS Server v4.0.0] Listening on port ${PORT} (friends + party ready + voice + outfits + emotes)`);
});
