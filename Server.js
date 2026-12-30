'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 3000);

// ===== Persistent Social Store (friends, pending friend requests, names, outfits) =====
// Railway sets RAILWAY_VOLUME_MOUNT_PATH by itself when a volume is attached
const DATA_DIR = process.env.DATA_DIR || process.env.RAILWAY_VOLUME_MOUNT_PATH || path.join(__dirname, 'data');
const PERSISTENT = !process.env.RAILWAY_ENVIRONMENT || !!process.env.RAILWAY_VOLUME_MOUNT_PATH;
if (!PERSISTENT) console.warn('[TS Server] WARNING: no Railway volume attached, data is lost on every redeploy');
const DATA_FILE = path.join(DATA_DIR, 'social.json');

let store = {
  friends: {},   // { [playerId]: { [friendId]: { name } } }
  requests: {},  // { [targetId]: [ { fromId, fromName, ts } ] }
  names: {},     // { [playerId]: "lastKnownName" }
  outfits: {}, presets: {}, loadouts: {}, ranks: {},   // { [playerId]: { top, bottom, shoes, back, head, mask, charSpec } }
  avatars: {},   // { [playerId]: "https://... or compressed data:image/..." }
  banners: {},   // { [playerId]: "https://... or compressed data:image/..." }
  profiles: {},  // { [playerId]: { bio, level, kills, wins, matches, rate, title } }
  wallets: {},   // { [playerId]: { coins, gems, crystals, updatedAt } }
  queuedInvites: {}, // { [targetId]: Array<inviteObj> }
  removed: {}, // { [playerId]: { [friendId]: true } }
  auth: {} // { [playerId]: sha256(device secret) }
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
    store.ranks = parsed.ranks && typeof parsed.ranks === 'object' ? parsed.ranks : {};
        store.avatars = parsed.avatars && typeof parsed.avatars === 'object' ? parsed.avatars : {};
        store.banners = parsed.banners && typeof parsed.banners === 'object' ? parsed.banners : {};
        store.presets = parsed.presets && typeof parsed.presets === 'object' ? parsed.presets : {};
        store.loadouts = parsed.loadouts && typeof parsed.loadouts === 'object' ? parsed.loadouts : {};
        store.profiles = parsed.profiles && typeof parsed.profiles === 'object' ? parsed.profiles : {};
        store.wallets = parsed.wallets && typeof parsed.wallets === 'object' ? parsed.wallets : {};
        store.removed = parsed.removed && typeof parsed.removed === 'object' ? parsed.removed : {};
        store.auth = parsed.auth && typeof parsed.auth === 'object' ? parsed.auth : {};
        store.queuedInvites = parsed.queuedInvites && typeof parsed.queuedInvites === 'object' ? parsed.queuedInvites : {};
      }
    }
  } catch (err) {
    console.warn('[TS Server] Failed to load social.json:', err.message);
    // keep a copy so the next save does not destroy the data
    try { fs.copyFileSync(DATA_FILE, DATA_FILE + '.corrupt-' + Date.now()); } catch (_) {}
  }
}

let saveTimer = null;
function writeStoreNow() {
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    // write then rename, so a crash mid-write cannot leave a half file
    fs.writeFileSync(DATA_FILE + '.tmp', JSON.stringify(store), 'utf8');
    fs.renameSync(DATA_FILE + '.tmp', DATA_FILE);
  } catch (err) {
    console.warn('[TS Server] Failed to save social.json:', err.message);
  }
}
function saveStore() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    writeStoreNow();
  }, 500);
}
for (const sig of ['SIGTERM', 'SIGINT']) {
  process.once(sig, () => { writeStoreNow(); process.exit(0); });
}

loadStore();
function _persistQueuedInvites() {
  store.queuedInvites = {};
  for (const [k, v] of queuedInvites.entries()) {
    if (Array.isArray(v) && v.length) store.queuedInvites[k] = v;
  }
  saveStore();
}

// ===== Runtime State =====
const clientsById = new Map(); // playerId -> Set<ws>
const rooms = new Map();       // roomCode -> { code, hostId, mode, map, fillBots, inMatch, players: Map<playerId, playerObj> }
const playerSpectating = new Map(); // spectatorId -> roomCode
const queuedInvites = new Map(); // targetId -> Array<inviteObj> (held while target is in_match)
try {
  const _nowInit = Date.now();
  for (const [tid, arr] of Object.entries(store.queuedInvites || {})) {
    if (Array.isArray(arr)) {
      const fresh = arr.filter((x) => x && (_nowInit - (x.queuedAt || 0)) < 10 * 60 * 1000);
      if (fresh.length) queuedInvites.set(tid, fresh);
    }
  }
} catch (_) {}

function isPlayerInMatch(playerId) {
  return getPlayerStatus(playerId) === 'in_match';
}

function queueInviteForPlayer(targetId, inviteObj) {
  if (!targetId || !inviteObj) return;
  const list = queuedInvites.get(targetId) || [];
  const filtered = list.filter((x) => x && x.fromId !== inviteObj.fromId && (Date.now() - (x.queuedAt || 0)) < 10 * 60 * 1000);
  filtered.push(inviteObj);
  queuedInvites.set(targetId, filtered);
  try { _persistQueuedInvites(); } catch (_) {}
}

function flushQueuedInvites(targetId) {
  if (!targetId || !queuedInvites.has(targetId) || !isOnline(targetId)) return;
  if (isPlayerInMatch(targetId)) return;
  const list = queuedInvites.get(targetId) || [];
  queuedInvites.delete(targetId);
  try { _persistQueuedInvites(); } catch (_) {}
  const now = Date.now();
  const valid = list.filter((inv) => {
    if (!inv || (now - (inv.queuedAt || 0)) > 10 * 60 * 1000) return false;
    return rooms.has(inv.partyId) || !!findRoomOfPlayer(inv.fromId);
  });
  if (!valid.length) return;
  setTimeout(() => {
    if (!isOnline(targetId) || isPlayerInMatch(targetId)) {
      valid.forEach((inv) => queueInviteForPlayer(targetId, inv));
      return;
    }
    valid.forEach((inv) => {
      if (_isInSameRoom(targetId, inv.fromId)) return;
      if (rooms.has(inv.partyId) || findRoomOfPlayer(inv.fromId)) {
        sendToPlayer(targetId, inv);
      }
    });
  }, 450);
}

// Track live mutual party invites to prevent same-team & cross-over collisions
const activeInvites = new Map(); // key: "FROM->TO", val: { fromId, targetId, partyId, ts }
const ACTIVE_INVITE_TTL = 25 * 1000;

function _invKey(fromId, toId) {
  return String(fromId || '') + '->' + String(toId || '');
}
function _isInSameRoom(idA, idB) {
  if (!idA || !idB) return false;
  const rA = findRoomOfPlayer(idA);
  return !!(rA && rA.players && rA.players.has(idB));
}
function _hasActiveInvite(fromId, toId) {
  const k = _invKey(fromId, toId);
  const rec = activeInvites.get(k);
  if (!rec) return false;
  if ((Date.now() - rec.ts) > ACTIVE_INVITE_TTL) {
    activeInvites.delete(k);
    return false;
  }
  return true;
}
function _recordActiveInvite(fromId, toId, partyId) {
  activeInvites.set(_invKey(fromId, toId), { fromId, targetId: toId, partyId, ts: Date.now() });
}
function _removeQueuedBetween(idA, idB) {
  let changed = false;
  [[idA, idB], [idB, idA]].forEach(([a, b]) => {
    const list = queuedInvites.get(b);
    if (!list || !list.length) return;
    const next = list.filter((inv) => inv && inv.fromId !== a);
    if (next.length !== list.length) {
      changed = true;
      if (next.length) queuedInvites.set(b, next);
      else queuedInvites.delete(b);
    }
  });
  if (changed) { try { _persistQueuedInvites(); } catch (_) {} }
}
function _clearMutualInvites(idA, idB, notifyClients = true) {
  if (!idA || !idB) return;
  const hadAB = activeInvites.delete(_invKey(idA, idB));
  const hadBA = activeInvites.delete(_invKey(idB, idA));
  _removeQueuedBetween(idA, idB);
  if (notifyClients && (hadAB || hadBA)) {
    sendToPlayer(idA, { type: 'invite_cancelled', fromId: idB });
    sendToPlayer(idB, { type: 'invite_cancelled', fromId: idA });
  }
}
function _clearAllActiveInvitesFor(pid) {
  if (!pid) return;
  for (const [k, rec] of Array.from(activeInvites.entries())) {
    if (!rec) { activeInvites.delete(k); continue; }
    if (rec.fromId === pid || rec.targetId === pid) {
      activeInvites.delete(k);
      const otherId = rec.fromId === pid ? rec.targetId : rec.fromId;
      _removeQueuedBetween(pid, otherId);
      sendToPlayer(otherId, { type: 'invite_cancelled', fromId: pid });
    }
  }
}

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

const MAX_ROOM_PLAYERS = 8;
const COUNTDOWN_MS = 3000;
function cancelCountdown(room) {
  if (!room || !room.countdown) return;
  clearTimeout(room.countdown.timer);
  room.countdown = null;
  broadcastToRoom(room, { type: 'match_countdown', seconds: 0 });
}
// '2v1' => { b: 2, r: 1 }; every other mode allows 4 a side
function sideSizes(mode) {
  const m = /^([1-4])v([1-4])$/.exec(String(mode || ''));
  return m ? { b: Number(m[1]), r: Number(m[2]) } : { b: 4, r: 4 };
}
function roomCapacity(mode) { const s = sideSizes(mode); return Math.min(MAX_ROOM_PLAYERS, s.b + s.r); }
function sideCount(room, team) { return Array.from(room.players.values()).filter((p) => p.team === team).length; }
function pickTeam(room) {
  const size = sideSizes(room.mode);
  const host = room.players.get(room.hostId);
  const hostTeam = host ? host.team : 'b';
  const other = hostTeam === 'b' ? 'r' : 'b';
  // versus modes (1v1, 2v2...) fill both sides evenly; other modes stay with friends
  if (/^[1-4]v[1-4]$/.test(room.mode) && sideCount(room, other) / size[other] < sideCount(room, hostTeam) / size[hostTeam]) return other;
  return sideCount(room, hostTeam) < size[hostTeam] ? hostTeam : other;
}
function fitTeams(room) {
  const size = sideSizes(room.mode);
  for (const p of room.players.values()) {
    const other = p.team === 'b' ? 'r' : 'b';
    if (sideCount(room, p.team) > size[p.team] && sideCount(room, other) < size[other]) p.team = other;
  }
}
// The server keeps score only when there are no bots; with bots one device (simId) does
function serverScores(room) {
  const am = room.activeMatch;
  return !!am && !am.fillBots && !['koth', 'ffa', 'gun', 'zombies'].includes(am.mode);
}
// simId = the device that runs the bots. It is a technical job, not a rank.
function ensureSim(room) {
  if (!room || !room.activeMatch) return;
  const ok = (p) => !!p && p.inMatch !== false && isOnline(p.id);
  if (ok(room.players.get(room.simId))) return;
  const next = Array.from(room.players.values()).find(ok);
  if (next && next.id !== room.simId) { room.simId = next.id; broadcastRoomState(room); }
}
// Most a wallet may GAIN per day, and the most accepted the first time the server sees it
const DAILY_GAIN_CAP = { coins: 60000, gems: 300, crystals: 100 };
const FIRST_SYNC_CAP = { coins: 200000, gems: 5000, crystals: 1000 };
// The first device to use an id claims it; later connections need the same secret
function checkAuth(pid, secret) {
  const given = typeof secret === 'string' && secret.length >= 32 ? crypto.createHash('sha256').update(secret).digest('hex') : '';
  if (store.auth[pid]) return store.auth[pid] === given;
  if (given) store.auth[pid] = given;
  return true;
}
function genRoomCode(prefix) {
  let code = genCode(prefix);
  while (rooms.has(code)) code = genCode(prefix);
  return code;
}
function clearRemoved(a, b) {
  if (store.removed[a]) delete store.removed[a][b];
  if (store.removed[b]) delete store.removed[b][a];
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
    if (ws.readyState > 1) {
      set.delete(ws);
      continue;
    }
    if (sendJSON(ws, obj)) sent = true;
  }
  if (set.size === 0) clientsById.delete(playerId);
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
      const me = room.players.get(playerId);
      return (room.inMatch && me && me.inMatch === true) ? 'in_match' : 'in_party';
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
      banner: store.banners[fid] || '',
      rank: (store.ranks && store.ranks[fid]) || null
    };
  });
}
function notifyFriendsPresence(pid) {
  const fmap = ensureFriendMap(pid);
  const online = isOnline(pid);
  const status = getPlayerStatus(pid);
  const name = store.names[pid] || ('لاعب #' + pid.slice(-4));
  for (const fid of Object.keys(fmap)) {
    sendToPlayer(fid, {
      type: 'friend_presence',
      avatar: store.avatars[pid] || '',
      banner: store.banners[pid] || '',
      playerId: pid,
      name,
      online,
      status
    });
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
    simId: room.simId,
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
    simId: room.activeMatch ? room.simId : null,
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
const SPECTATOR_RELAY_TYPES = new Set(['state', 'kill', 'bot_kill', 'bots_state', 'match_sync', 'room_forfeit', 'party_chat']);
function stopSpectating(pid) {
  const code = playerSpectating.get(pid);
  if (!code) return;
  playerSpectating.delete(pid);
  const r = rooms.get(code);
  if (r && r.spectators) r.spectators.delete(pid);
}
function notifySpectatorsEnd(room, message) {
  if (!room || !room.spectators || !room.spectators.size) return;
  for (const sid of Array.from(room.spectators)) {
    playerSpectating.delete(sid);
    sendToPlayer(sid, { type: 'spectate_end', message: message || 'انتهت المباراة' });
  }
  room.spectators.clear();
}
function broadcastToRoom(room, msg, excludeId) {
  if (!room) return;
  for (const p of room.players.values()) {
    if (excludeId && p.id === excludeId) continue;
    sendToPlayer(p.id, msg);
  }
  if (room.spectators && room.spectators.size && msg && SPECTATOR_RELAY_TYPES.has(msg.type)) {
    for (const sid of Array.from(room.spectators)) {
      if (excludeId && sid === excludeId) continue;
      if (!isOnline(sid)) { room.spectators.delete(sid); playerSpectating.delete(sid); continue; }
      sendToPlayer(sid, msg);
    }
  }
}
function findRoomOfPlayer(pid) {
  for (const r of rooms.values()) {
    if (r.players.has(pid)) return r;
  }
  return null;
}
function checkRoomForfeit(room) {
  if (!room || room.mode !== 'room' || !room.activeMatch) return;
  let onlineB = 0, onlineR = 0;
  for (const [id, p] of room.players.entries()) {
    if (!isOnline(id)) continue;
    if (p && p.team === 'r') onlineR++; else onlineB++;
  }
  if ((onlineB === 0 && onlineR > 0) || (onlineR === 0 && onlineB > 0)) {
    const winnerTeam = onlineR > 0 ? 'r' : 'b';
    const mid = room.activeMatch.matchId || null;
    room.inMatch = false;
    room.activeMatch = null;
    for (const m of room.players.values()) {
      m.inMatch = false;
      m.joinedMatchId = null;
      m.ready = (m.id === room.hostId);
    }
    broadcastToRoom(room, { type: 'room_forfeit', winnerTeam, matchId: mid, roomCode: room.code });
    notifySpectatorsEnd(room, 'انتهت المباراة');
    broadcastRoomState(room);
  }
}

function leaveCurrentRoom(pid) {
  cancelDisconnectTimer(pid);
  const room = findRoomOfPlayer(pid);
  if (!room) return;
  const leftName = (room.players.get(pid) && room.players.get(pid).name) || store.names[pid] || pid;
  cancelCountdown(room);
  room.players.delete(pid);
  // Always clear active/queued invites for pid so re-inviting works immediately after leaving a party
  _clearAllActiveInvitesFor(pid);
  if (room.players.size === 0) {
    rooms.delete(room.code);
    for (const [k, rec] of Array.from(activeInvites.entries())) {
      if (rec && rec.partyId === room.code) {
        activeInvites.delete(k);
        const otherId = rec.fromId === pid ? rec.targetId : rec.fromId;
        _removeQueuedBetween(pid, otherId);
        sendToPlayer(otherId, { type: 'invite_cancelled', fromId: rec.fromId });
      }
    }
  } else {
    const _wasHost = (room.hostId === pid);
    if (_wasHost) {
      room.hostId = room.players.keys().next().value;
      const newHost = room.players.get(room.hostId);
      if (newHost) newHost.ready = true;
      broadcastToRoom(room, {
        type: 'host_changed',
        hostId: room.hostId,
        hostName: (newHost && newHost.name) || store.names[room.hostId] || room.hostId,
        roomCode: room.code,
        matchId: room.activeMatch ? room.activeMatch.matchId : null
      });
    }
    broadcastToRoom(room, {
      type: 'party_member_left',
      playerId: pid,
      name: leftName,
      roomCode: room.code
    });
    broadcastRoomState(room);
    checkRoomForfeit(room);
    ensureSim(room);
  }
  notifyFriendsPresence(pid);
}

function setCorsHeaders(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
}

// ===== Embedded PWA Assets (sw.js & manifest.json) =====
const EMBEDDED_SW_JS = "const CACHE_NAME = 'tactical-strike-v84-portredesign';\nconst STATIC_ASSETS = ['./', './index.html', './manifest.json'];\n\nself.addEventListener('install', (event) => {\n  event.waitUntil(\n    caches.open(CACHE_NAME)\n      .then((cache) => cache.addAll(STATIC_ASSETS).catch(() => {}))\n  );\n});\n\nself.addEventListener('activate', (event) => {\n  event.waitUntil(\n    caches.keys()\n      .then((keys) => Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k))))\n      .then(() => self.clients.claim())\n  );\n});\n\nself.addEventListener('message', (event) => {\n  if (event.data && event.data.type === 'SKIP_WAITING') {\n    self.skipWaiting();\n  }\n});\n\n// Network-first (no-store) for HTML/navigation so players ALWAYS get fresh updates immediately\nself.addEventListener('fetch', (event) => {\n  const req = event.request;\n  if (req.method !== 'GET') return;\n  const url = new URL(req.url);\n  if (url.origin !== self.location.origin) return;\n\n  const isHtml = req.mode === 'navigate' || (req.headers.get('accept') || '').includes('text/html');\n  if (isHtml) {\n    event.respondWith(\n      fetch(req, { cache: 'no-store' })\n        .then((res) => {\n          if (res && res.ok) {\n            const copy = res.clone();\n            caches.open(CACHE_NAME).then((c) => c.put(req, copy)).catch(() => {});\n          }\n          return res;\n        })\n        .catch(() => caches.match(req).then((r) => r || caches.match('./index.html')))\n    );\n    return;\n  }\n\n  event.respondWith(\n    caches.match(req).then((cached) => {\n      const networkFetch = fetch(req)\n        .then((res) => {\n          if (res && res.ok) {\n            const copy = res.clone();\n            caches.open(CACHE_NAME).then((c) => c.put(req, copy)).catch(() => {});\n          }\n          return res;\n        })\n        .catch(() => cached || Response.error());\n      return cached || networkFetch;\n    })\n  );\n});\n";
const EMBEDDED_MANIFEST_JSON = "{\n  \"name\": \"Tactical Strike\",\n  \"short_name\": \"TacticalStrike\",\n  \"description\": \"\u0644\u0639\u0628\u0629 \u062a\u0635\u0648\u064a\u0628 \u0648\u0623\u0643\u0634\u0646 \u0623\u0648\u0646\u0644\u0627\u064a\u0646 \u0645\u062a\u0639\u062f\u062f\u0629 \u0627\u0644\u0644\u0627\u0639\u0628\u064a\u0646 \u0645\u0639 \u0623\u0635\u062f\u0642\u0627\u0621 \u0648\u063a\u0631\u0641 \u0648\u0645\u0647\u0645\u0627\u062a \u064a\u0648\u0645\u064a\u0629.\",\n  \"start_url\": \"./index.html\",\n  \"scope\": \"./\",\n  \"display\": \"standalone\",\n  \"orientation\": \"landscape\",\n  \"background_color\": \"#0b0e14\",\n  \"theme_color\": \"#0b0e14\",\n  \"lang\": \"ar\",\n  \"dir\": \"rtl\",\n  \"icons\": [\n    {\n      \"src\": \"./icon-192.png\",\n      \"sizes\": \"192x192\",\n      \"type\": \"image/png\",\n      \"purpose\": \"any maskable\"\n    },\n    {\n      \"src\": \"./icon-512.png\",\n      \"sizes\": \"512x512\",\n      \"type\": \"image/png\",\n      \"purpose\": \"any maskable\"\n    }\n  ]\n}";

// ===== HTTP Server =====
const server = http.createServer((req, res) => {
  setCorsHeaders(res);
  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  const reqUrl = String(req.url || '/').split('?')[0];
  if (reqUrl === '/sw.js') {
    res.writeHead(200, { 'Content-Type': 'application/javascript; charset=utf-8', 'Cache-Control': 'no-cache' });
    res.end(EMBEDDED_SW_JS);
    return;
  }
  if (reqUrl === '/manifest.json') {
    res.writeHead(200, { 'Content-Type': 'application/manifest+json; charset=utf-8', 'Cache-Control': 'no-cache' });
    res.end(EMBEDDED_MANIFEST_JSON);
    return;
  }
  if (reqUrl === '/health' || reqUrl === '/') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({
      ok: true,
      service: 'Tactical Strike Server',
      version: '4.1.0',
      persistentStorage: PERSISTENT,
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

  ws.on('error', (err) => console.warn('[TS Server] socket error:', err.message));

  const handleMessage = (raw) => {
    ws.isAlive = true;
    let msg;
    try { msg = JSON.parse(String(raw)); } catch (_) { return; }
    if (!msg || !msg.type) return;

    // 1. Register player presence, outfit & sync friends + pending requests
    if (msg.type === 'register') {
      const pid = cleanId(msg.playerId || msg.id || crypto.randomBytes(4).toString('hex'));
      if (!pid) return;
      if (!checkAuth(pid, msg.secret)) {
        sendJSON(ws, { type: 'error', code: 'auth', message: 'هذا الحساب مربوط بجهاز آخر، تعذّر الدخول' });
        return;
      }
      if (ws.playerId && ws.playerId !== pid) {
        const oldSet = clientsById.get(ws.playerId);
        if (oldSet) { oldSet.delete(ws); if (!oldSet.size) clientsById.delete(ws.playerId); }
      }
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
        for (const fidRaw of msg.friends.slice(0, 200)) {
          const fid = cleanId(fidRaw);
          if (fid && fid !== pid && !fmap[fid] && !(store.removed[pid] && store.removed[pid][fid])) {
            fmap[fid] = { name: store.names[fid] || ('لاعب #' + fid.slice(-4)) };
          }
        }
      }
      saveStore();

      sendJSON(ws, {
        type: 'welcome',
      rank: (store.ranks && store.ranks[pid]) || null,
        id: pid,
        playerId: pid,
        name: ws.playerName
      });
      cancelDisconnectTimer(pid);
      store.presets = store.presets || {};
      store.loadouts = store.loadouts || {};
      if (msg.preset) store.presets[pid] = cleanPreset(msg.preset);
      const _regLo = cleanLoadout(msg.loadout);
      if (_regLo) store.loadouts[pid] = _regLo;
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
        if (_existingRoom.inMatch && _existingRoom.activeMatch && _ep && _ep.inMatch !== false) {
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

    const pid = ws.playerId; // only registered sockets; never trust an id inside the message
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
      const pending = Array.isArray(store.requests[pid]) && store.requests[pid].some(r => r.fromId === fromId);
      if (!pending) return; // no friendship without a real request
      store.requests[pid] = store.requests[pid].filter(r => r.fromId !== fromId);
      if (accept) {
        const myFriends = ensureFriendMap(pid);
        const theirFriends = ensureFriendMap(fromId);
        clearRemoved(pid, fromId);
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
            outfit: store.outfits[fromId] || null
          }
        });
        sendToPlayer(fromId, {
          type: 'friend_accepted',
          friend: {
            playerId: pid,
            name: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)),
            online: isOnline(pid),
            status: getPlayerStatus(pid),
            outfit: store.outfits[pid] || null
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
        (store.removed[pid] = store.removed[pid] || {})[targetId] = true;
        (store.removed[targetId] = store.removed[targetId] || {})[pid] = true;
        sendToPlayer(targetId, { type: 'friend_removed', playerId: pid });
        saveStore();
      }
      return;
    }

    // 5. Invite Friend to Party (always same team: ally)
    if (msg.type === 'invite_friend') {
      const targetId = cleanId(msg.targetId);
      if (!targetId || targetId === pid) return;
      if (!isOnline(targetId)) {
        sendJSON(ws, { type: 'error', message: 'صاحبك غير متصل بالسيرفر حالياً' });
        return;
      }
      if (_isInSameRoom(pid, targetId)) {
        _clearMutualInvites(pid, targetId, true);
        sendJSON(ws, { type: 'error', message: 'هذا اللاعب موجود في فريقك بالفعل ✓' });
        return;
      }
      if (_hasActiveInvite(targetId, pid)) {
        sendJSON(ws, { type: 'error', message: 'صاحبك أرسل لك دعوة بالفعل — اقبلها أو ارفضها أولاً لتجنب التداخل' });
        return;
      }
      if (_hasActiveInvite(pid, targetId)) {
        sendJSON(ws, { type: 'error', message: 'لديك دعوة معلّقة مرسلة لهذا اللاعب بالفعل' });
        return;
      }
      let room = findRoomOfPlayer(pid);
      if (!room) {
        const code = genRoomCode('P-');
        room = {
          code,
          hostId: pid,
          mode: msg.roomMode || 'team',
          map: msg.map || 'port',
          fillBots: (msg.roomMode || 'team') !== 'room',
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
      const invitePayload = {
        type: 'friend_invite',
        fromId: pid,
        fromName: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)),
        partyId: room.code,
        relation: 'ally',
        roomMode: room.mode,
        map: room.map,
        queuedAt: Date.now()
      };
      _recordActiveInvite(pid, targetId, room.code);
      if (isPlayerInMatch(targetId)) {
        queueInviteForPlayer(targetId, invitePayload);
        sendJSON(ws, {
          type: 'invite_sent',
          targetId,
          targetName: store.names[targetId] || targetId,
          queued: true
        });
      } else {
        sendToPlayer(targetId, invitePayload);
        sendJSON(ws, {
          type: 'invite_sent',
          targetId,
          targetName: store.names[targetId] || targetId,
          queued: false
        });
      }
      return;
    }

    // 6. Respond to Party Invite (always join leader's team, start as not ready)
    if (msg.type === 'invite_respond') {
      const fromId = cleanId(msg.fromId);
      const accept = !!msg.accept;
      if (!accept) {
        if (fromId) {
          activeInvites.delete(_invKey(fromId, pid));
          _removeQueuedBetween(fromId, pid);
          sendToPlayer(fromId, {
            type: 'invite_declined',
            byId: pid,
            byName: store.names[pid] || ws.playerName || pid
          });
        }
        return;
      }
      if (isPlayerInMatch(pid)) {
        sendJSON(ws, { type: 'error', message: 'لا يمكنك قبول الدعوة أثناء المباراة، اخرج إلى اللوبي أولاً' });
        return;
      }
      const room = rooms.get(String(msg.partyId || '')) || findRoomOfPlayer(fromId);
      if (!room) {
        sendJSON(ws, { type: 'error', message: 'انتهت صلاحية الدعوة أو أُغلقت الغرفة' });
        return;
      }
      if (room.players.has(pid)) { _clearMutualInvites(pid, fromId, true); broadcastRoomState(room); return; } // already inside: clear stale invites & keep room
      if (room.players.size >= roomCapacity(room.mode)) {
        sendJSON(ws, { type: 'error', message: 'الغرفة ممتلئة' });
        return;
      }
      leaveCurrentRoom(pid);
      cancelCountdown(room);
      const joinTeam = pickTeam(room);
      room.players.set(pid, {
        id: pid,
        name: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)),
        team: joinTeam,
        ready: false,
        inMatch: false,
        outfit: store.outfits[pid] || null
      });
      // Wipe all mutual & stale invites with every member now in the same party
      room.players.forEach((_, memberId) => {
        if (memberId !== pid) _clearMutualInvites(pid, memberId, true);
      });
      broadcastRoomState(room);
      notifyFriendsPresence(pid);
      return;
    }

    // 7. Party Leader Settings (map & mode sync — leader only)
    if (msg.type === 'party_settings') {
      const room = findRoomOfPlayer(pid);
      if (!room || room.hostId !== pid || room.inMatch) return;
      cancelCountdown(room);
      if (msg.map) room.map = String(msg.map).slice(0, 32);
      if (msg.mode) {
        const mode = String(msg.mode).slice(0, 32);
        if (room.players.size > roomCapacity(mode)) {
          sendJSON(ws, { type: 'error', message: 'عدد اللاعبين أكبر من هذا النمط' });
          broadcastRoomState(room);
          return;
        }
        room.mode = mode;
        room.fillBots = room.mode !== 'room';
        fitTeams(room);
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
      if (!p.ready) cancelCountdown(room);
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

    // 10a-4. Spectate Friend (read-only live match viewer)
    if (msg.type === 'spectate_friend') {
      const targetId = cleanId(msg.targetId);
      if (!targetId || targetId === pid) return;
      const myRoom = findRoomOfPlayer(pid);
      if (myRoom && myRoom.inMatch) {
        sendToPlayer(pid, { type: 'spectate_error', message: 'لا يمكنك المشاهدة وأنت داخل مباراة' });
        return;
      }
      const targetRoom = findRoomOfPlayer(targetId);
      if (!targetRoom || !targetRoom.inMatch || !targetRoom.activeMatch) {
        sendToPlayer(pid, { type: 'spectate_error', message: 'صديقك ليس داخل مباراة حالياً' });
        return;
      }
      stopSpectating(pid);
      if (!targetRoom.spectators) targetRoom.spectators = new Set();
      targetRoom.spectators.add(pid);
      playerSpectating.set(pid, targetRoom.code);
      const tPlayer = targetRoom.players.get(targetId);
      const playersArr = Array.from(targetRoom.players.values()).map((pl) => ({
        playerId: pl.id,
        name: pl.name || store.names[pl.id] || ('لاعب #' + String(pl.id || '').slice(-4)),
        team: pl.team || 'b',
        inMatch: pl.inMatch !== false
      }));
      sendToPlayer(pid, {
        type: 'spectate_start',
        targetId,
        targetName: (tPlayer && tPlayer.name) || store.names[targetId] || ('لاعب #' + targetId.slice(-4)),
        roomCode: targetRoom.code,
        mode: targetRoom.mode || 'team',
        map: targetRoom.map || 'port',
        matchId: targetRoom.activeMatch.matchId || null,
        players: playersArr
      });
      return;
    }
    if (msg.type === 'spectate_stop') {
      stopSpectating(pid);
      return;
    }

    // 10a-3. Party / Team Text Chat Relay
    if (msg.type === 'party_chat') {
      const room = findRoomOfPlayer(pid);
      if (!room) return;
      const raw = typeof msg.text === 'string' ? msg.text.replace(/[\r\n]+/g, ' ').trim().slice(0, 140) : '';
      if (!raw) return;
      const sender = room.players.get(pid);
      const name = (sender && sender.name) || store.names[pid] || ('لاعب #' + pid.slice(-4));
      broadcastToRoom(room, {
        type: 'party_chat',
        fromId: pid,
        name,
        text: raw,
        ts: Date.now()
      }, pid);
      return;
    }

    // 10a-2. Server-persisted Rank & Season Sync
    if (msg.type === 'rank_update') {
      store.ranks = store.ranks || {};
      const rIn = msg.rank;
      if (!rIn || typeof rIn !== 'object') return;
      const season = (typeof rIn.season === 'string' && /^\d{4}-\d{2}$/.test(rIn.season)) ? rIn.season : '';
      if (!season) return;
      const cleanInt = (v) => Math.max(0, Math.min(999999, Math.round(Number(v) || 0)));
      const cleanRank = {
        season,
        pts: cleanInt(rIn.pts),
        wins: cleanInt(rIn.wins),
        losses: cleanInt(rIn.losses),
        bestPts: cleanInt(Math.max(Number(rIn.bestPts) || 0, Number(rIn.pts) || 0))
      };
      store.ranks[pid] = cleanRank;
      saveStore();
      const room = findRoomOfPlayer(pid);
      if (room) {
        broadcastToRoom(room, { type: 'rank_update', playerId: pid, rank: cleanRank }, pid);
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
        notifyFriendsPresence(pid);
      }
      return;
    }


    // 10d. Persistent Wallet Sync (coins, gems, crystals saved to server store)
    if (msg.type === 'wallet_get') {
      store.wallets = store.wallets || {};
      const w = store.wallets[pid] || null;
      sendJSON(ws, { type: 'wallet_state', wallet: w });
      return;
    }
    if (msg.type === 'wallet_sync') {
      store.wallets = store.wallets || {};
      const incoming = (msg.wallet && typeof msg.wallet === 'object') ? msg.wallet : {};
      const prev = store.wallets[pid] || { coins: 0, gems: 0, crystals: 0, updatedAt: 0 };
      const cleanNum = (v, max) => Math.max(0, Math.min(max, Math.floor(Number(v) || 0)));
      const limits = { coins: 50000000, gems: 500000, crystals: 100000 };
      const isInitial = !prev.updatedAt;
      const today = new Date().toISOString().slice(0, 10);
      const gained = Object.assign({ coins: 0, gems: 0, crystals: 0 }, prev.day === today ? prev.gained : null);
      const next = { day: today, gained, updatedAt: Date.now() };
      let clamped = false;
      for (const k of ['coins', 'gems', 'crystals']) {
        const want = cleanNum(incoming[k], limits[k]);
        const have = Number(prev[k]) || 0;
        let value = want;
        if (isInitial) {
          value = Math.min(want, FIRST_SYNC_CAP[k]);
        } else if (want > have) {
          value = Math.min(want, have + Math.max(0, DAILY_GAIN_CAP[k] - gained[k]));
          gained[k] += value - have;
        }
        if (value < want) clamped = true;
        next[k] = value;
      }
      store.wallets[pid] = next;
      saveStore();
      sendJSON(ws, { type: 'wallet_state', wallet: store.wallets[pid], clamped });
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
      if (msg.name) store.names[pid] = String(msg.name).trim().slice(0, 24);
      saveStore();
      return;
    }

    if (msg.type === 'get_profile') {
      const targetId = cleanId(msg.targetId);
      if (!targetId) return;
      store.profiles = store.profiles || {};
      const prof = store.profiles[targetId] || {};
      const online = isOnline(targetId);
      sendToPlayer(pid, {
        type: 'profile_data',
        playerId: targetId,
        name: store.names[targetId] || ('لاعب #' + targetId.slice(-4)),
        online,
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

    // quick lobby messages: fixed list only, at most one every 1.5s
    if (msg.type === 'quick_chat') {
      const room = findRoomOfPlayer(pid);
      const id = Number(msg.id);
      if (!room || ![0, 1, 2, 3].includes(id) || Date.now() - (ws.lastQuick || 0) < 1500) return;
      ws.lastQuick = Date.now();
      broadcastToRoom(room, { type: 'quick_chat', fromId: pid, name: store.names[pid] || ws.playerName, id });
      return;
    }

    // 12. Create / Join / Leave Room
    if (msg.type === 'create_room') {
      leaveCurrentRoom(pid);
      const code = genRoomCode('TS-');
      const room = {
        code,
        hostId: pid,
        mode: String(msg.mode || msg.roomMode || '4v4').slice(0, 32),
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
      if (room.players.has(pid)) { broadcastRoomState(room); return; } // already inside: leaving first would delete a solo room
      if (room.players.size >= roomCapacity(room.mode)) {
        sendJSON(ws, { type: 'error', message: 'الغرفة ممتلئة' });
        return;
      }
      leaveCurrentRoom(pid);
      cancelCountdown(room);
      const joinTeam = pickTeam(room);
      room.players.set(pid, {
        id: pid,
        name: cleanName(msg.name || ws.playerName, pid),
        team: joinTeam,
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
      const p = room.players.get(pid);
      if (p) {
        const team = (msg.team === 'b' || msg.team === 'r') ? msg.team : (p.team === 'b' ? 'r' : 'b');
        if (team !== p.team && sideCount(room, team) >= sideSizes(room.mode)[team]) {
          sendJSON(ws, { type: 'error', message: 'الفريق الآخر ممتلئ' });
          return;
        }
        cancelCountdown(room);
        p.team = team;
        broadcastRoomState(room);
      }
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
        sendJSON(ws, { type: 'error', message: 'اضغط «مستعد» وانتظر بدء المباراة' });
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
      if (room.inMatch && Array.from(room.players.values()).some((m) => m.id !== pid && m.inMatch && isOnline(m.id))) {
        sendJSON(ws, { type: 'error', message: 'المباراة ما زالت شغالة، انتظر انتهاءها' });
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
      if (msg.mode && room.players.size <= roomCapacity(String(msg.mode))) room.mode = String(msg.mode).slice(0, 32);
      const versus = /^[1-4]v[1-4]$/.test(room.mode);
      const keepTeams = !!(versus || msg.keepTeams || room.mode === 'room' || room.mode === 'team' || room.mode === 'koth' || room.mode === 'sniper');
      const noBots = !!(msg.fillBots === false || room.mode === 'room');
      room.fillBots = !noBots;
      const hostObj = room.players.get(room.hostId);
      const hostTeam = hostObj ? hostObj.team : 'b';

      const matchId = 'M-' + room.code + '-' + Date.now().toString(36).toUpperCase() + '-' + crypto.randomBytes(2).toString('hex').toUpperCase();
      const seed = Math.floor(Math.random() * 2147483647);

      if (keepTeams) fitTeams(room);
      if (noBots && keepTeams && (!sideCount(room, 'b') || !sideCount(room, 'r'))) {
        sendJSON(ws, { type: 'error', message: 'لازم لاعب واحد على الأقل في كل فريق' });
        broadcastRoomState(room);
        return;
      }
      if (room.players.size > 1 && !(room.countdown && msg.countdownToken === room.countdown.token)) {
        if (!room.countdown) {
          const token = crypto.randomBytes(8).toString('hex');
          const again = JSON.stringify(Object.assign({}, msg, { countdownToken: token }));
          room.countdown = { token, timer: setTimeout(() => {
            if (rooms.get(room.code) !== room || room.hostId !== pid) return cancelCountdown(room);
            try { handleMessage(again); } catch (err) { console.warn('[TS Server] start error:', err.message); }
            cancelCountdown(room); // only still set if the start was refused
          }, COUNTDOWN_MS) };
          broadcastToRoom(room, { type: 'match_countdown', seconds: COUNTDOWN_MS / 1000 });
        }
        return;
      }
      room.countdown = null;
      room.simId = room.hostId;

      // Snapshot every player's complete metadata (ID, name, preset, outfit, team, loadout, ready)
      for (const p of room.players.values()) {
        if (!keepTeams) p.team = hostTeam;
        p.ready = p.id === room.hostId;
        p.inMatch = true;
        p.joinedMatchId = null;
      }
      const matchPlayers = Array.from(room.players.values()).map((p) => serializeRoomPlayer(room, p));
      room._seenHitIds = new Map();
      room._seenKillSigs = new Map();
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
        sc: { b: 0, r: 0 },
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
      [2500, 6000].forEach((delayMs) => {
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
      const anyStillIn = Array.from(room.players.values()).some((m) => m.inMatch && isOnline(m.id));
      if (!anyStillIn) {
        notifySpectatorsEnd(room, 'انتهت المباراة');
        room.inMatch = false;
        room.activeMatch = null;
        room._seenHitIds = new Map();
        room._seenKillSigs = new Map();
        for (const m of room.players.values()) {
          m.inMatch = false;
          m.joinedMatchId = null;
          m.ready = m.id === room.hostId;
        }
      }
      broadcastRoomState(room);
      ensureSim(room);
      notifyFriendsPresence(pid);
      flushQueuedInvites(pid);
      for (const m of room.players.values()) {
        if (m.id !== pid && !m.inMatch) flushQueuedInvites(m.id);
      }
      return;
    }

    // Relay match packets to everyone else in the same room (tagged with active matchId)
    if (['state', 'hit', 'kill', 'shoot', 'chat', 'bots_state', 'match_sync', 'reload', 'grenade', 'ability', 'bot_shot', 'bot_hit', 'bot_kill'].includes(msg.type)) {
      const room = findRoomOfPlayer(pid);
      if (!room) return;
      if ((msg.type === 'bots_state' || msg.type === 'bot_shot' || msg.type === 'match_sync') && room.simId !== pid) return;
      const activeMid = room.activeMatch ? room.activeMatch.matchId : null;
      if (activeMid && msg.matchId && msg.matchId !== activeMid) return;
      if (msg.type === 'hit') {
        if (msg.hitId) {
          if (!room._seenHitIds) room._seenHitIds = new Map();
          const nowTs = Date.now();
          const hKey = pid + '|' + String(msg.hitId).slice(0, 64);
          if (room._seenHitIds.has(hKey) && (nowTs - room._seenHitIds.get(hKey)) < 4000) return;
          room._seenHitIds.set(hKey, nowTs);
          if (room._seenHitIds.size > 500) {
            for (const [k, t] of room._seenHitIds) {
              if (nowTs - t > 4000) room._seenHitIds.delete(k);
            }
          }
        }
        let amt = Math.max(0, Number(msg.amount) || 0);
        if (room.mode === 'room' && amt > 0) {
          const wp = String(msg.wp || 'smg').toLowerCase();
          const isSniper = (wp.includes('sniper') && wp !== 'dmr');
          const isDmr = (wp === 'dmr');
          const isShotgun = wp.includes('shotgun');
          const cap = isSniper ? (msg.hd ? 110 : 70) : isDmr ? (msg.hd ? 65 : 40) : isShotgun ? (msg.hd ? 18 : 12) : (msg.hd ? 42 : 26);
          amt = (isSniper && msg.hd) ? 110 : Math.min(cap, Math.round(amt));
        } else {
          amt = Math.min(200, Math.round(amt));
        }
        msg.amount = amt;
      }
      if (msg.type === 'kill') {
        // a device may only report its OWN death, and the server decides the teams
        if (String(msg.victimId || '') !== pid) return;
        const victim = room.players.get(pid);
        const killer = room.players.get(String(msg.killerId || ''));
        if (victim) msg.victimTeam = victim.team;
        if (killer) msg.killerTeam = killer.team;
        else if (room.activeMatch && !room.activeMatch.fillBots) return;
        delete msg.scB;
        delete msg.scR;
        if (serverScores(room)) {
          if (!room.activeMatch.sc) room.activeMatch.sc = { b: 0, r: 0 };
          if (!room._seenKillSigs) room._seenKillSigs = new Map();
          const kNow = Date.now();
          const kTeam = msg.killerTeam === 'r' ? 'r' : (msg.killerTeam === 'b' ? 'b' : null);
          const vTeam = msg.victimTeam === 'r' ? 'r' : (msg.victimTeam === 'b' ? 'b' : null);
          const kSig = String(msg.victimId || '') + '|' + String(msg.killerId || '');
          const isTeamKill = !!(kTeam && vTeam && room.mode !== 'ffa' && kTeam === vTeam);
          const isDup = room._seenKillSigs.has(kSig) && (kNow - room._seenKillSigs.get(kSig)) < 2000;
          if (!isDup && !isTeamKill && kTeam && room.activeMatch.sc[kTeam] !== undefined) {
            room._seenKillSigs.set(kSig, kNow);
            if (room._seenKillSigs.size > 300) {
              for (const [kk, kt] of room._seenKillSigs) {
                if (kNow - kt > 15000) room._seenKillSigs.delete(kk);
              }
            }
            room.activeMatch.sc[kTeam]++;
          }
          msg.scB = room.activeMatch.sc.b;
          msg.scR = room.activeMatch.sc.r;
        }
      }
      const out = Object.assign({}, msg, { id: pid, fromId: pid, matchId: activeMid || msg.matchId || null });
      if (out.type === 'match_sync' && serverScores(room)) {
        out.scB = room.activeMatch.sc.b;
        out.scR = room.activeMatch.sc.r;
        if (out.phase === 'over') out.winner = out.scB >= out.scR ? 'b' : 'r';
      }
      // players who went back to the lobby do not get match packets
      const playing = (p) => p.inMatch !== false;
      for (const p of room.players.values()) if (p.id !== pid && playing(p)) sendToPlayer(p.id, out);
      if (room.spectators && room.spectators.size && SPECTATOR_RELAY_TYPES.has(out.type)) {
        for (const sid of Array.from(room.spectators)) {
          if (sid === pid) continue;
          if (!isOnline(sid)) { room.spectators.delete(sid); playerSpectating.delete(sid); continue; }
          sendToPlayer(sid, out);
        }
      }
      if (msg.type === 'kill' && serverScores(room)) {
        broadcastToRoom(room, {
          type: 'score_sync',
          matchId: activeMid || msg.matchId || null,
          scB: room.activeMatch.sc.b,
          scR: room.activeMatch.sc.r
        });
      }
    }
  };

  // one bad message must never crash the whole server
  ws.on('message', (raw) => {
    try { handleMessage(raw); } catch (err) { console.warn('[TS Server] message error:', err.message); }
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
        ensureSim(findRoomOfPlayer(pid)); // hand the bots over right away
        // 20-second grace window so mobile Wi-Fi/4G blips don't falsely forfeit or kick players
        cancelDisconnectTimer(pid);
        const timer = setTimeout(() => {
          disconnectTimers.delete(pid);
          if (!isOnline(pid)) {
            _clearAllActiveInvitesFor(pid);
            stopSpectating(pid);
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
}, 20000);

wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, '0.0.0.0', () => {
  console.log(`[TS Server v4.0.0] Listening on port ${PORT} (friends + party ready + voice + outfits + emotes)`);
});