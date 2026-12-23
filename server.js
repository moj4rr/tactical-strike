'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 3000);
const GEMINI_API_KEY = (process.env.GEMINI_API_KEY || '').trim();
const GEMINI_MODEL = (process.env.GEMINI_MODEL || 'gemini-2.0-flash').trim();
const AI_MAX_PER_MIN = Math.max(1, Number(process.env.AI_MAX_PER_MIN || 20));
const AI_MAX_PER_DAY = Math.max(1, Number(process.env.AI_MAX_PER_DAY || 150));

// ===== Persistent Social Store (friends & pending friend requests) =====
const DATA_DIR = path.join(__dirname, 'data');
const DATA_FILE = path.join(DATA_DIR, 'social.json');

let store = {
  friends: {},   // { [playerId]: { [friendId]: { name } } }
  requests: {},  // { [targetId]: [ { fromId, fromName, ts } ] }
  names: {}      // { [playerId]: "lastKnownName" }
};

function loadStore() {
  try {
    if (fs.existsSync(DATA_FILE)) {
      const parsed = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
      if (parsed && typeof parsed === 'object') {
        store.friends = parsed.friends && typeof parsed.friends === 'object' ? parsed.friends : {};
        store.requests = parsed.requests && typeof parsed.requests === 'object' ? parsed.requests : {};
        store.names = parsed.names && typeof parsed.names === 'object' ? parsed.names : {};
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
const rooms = new Map();       // roomCode -> { code, hostId, mode, map, fillBots, players: Map<playerId, playerObj> }

function cleanId(v) {
  return String(v || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 16);
}
function cleanName(v, fallbackId) {
  const s = String(v || '').trim().slice(0, 18);
  return s || ('لاعب_' + String(fallbackId || '0000').slice(-4));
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
      status: getPlayerStatus(fid)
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
      playerId: pid,
      name,
      online,
      status
    });
  }
}

function broadcastRoomState(room) {
  if (!room) return;
  const playersArr = Array.from(room.players.values()).map((p) => ({
    id: p.id,
    playerId: p.id,
    name: p.name,
    team: p.team,
    isHost: p.id === room.hostId,
    ready: true
  }));
  const msg = {
    type: 'room_state',
    roomCode: room.code,
    partyId: room.code,
    hostId: room.hostId,
    mode: room.mode,
    map: room.map,
    fillBots: !!room.fillBots,
    players: playersArr
  };
  for (const p of room.players.values()) {
    sendToPlayer(p.id, msg);
  }
}
function findRoomOfPlayer(pid) {
  for (const r of rooms.values()) {
    if (r.players.has(pid)) return r;
  }
  return null;
}
function leaveCurrentRoom(pid) {
  const room = findRoomOfPlayer(pid);
  if (!room) return;
  room.players.delete(pid);
  if (room.players.size === 0) {
    rooms.delete(room.code);
  } else {
    if (room.hostId === pid) {
      room.hostId = room.players.keys().next().value;
    }
    broadcastRoomState(room);
  }
  notifyFriendsPresence(pid);
}

// ===== Rate Limiting for /api/ai-chat =====
const aiRateMap = new Map(); // key -> { minTs, minCnt, dayKey, dayCnt }
function checkAiRateLimit(key) {
  const now = Date.now();
  const dayKey = new Date(now).toISOString().slice(0, 10);
  let rec = aiRateMap.get(key);
  if (!rec) {
    rec = { minTs: now, minCnt: 0, dayKey, dayCnt: 0 };
    aiRateMap.set(key, rec);
  }
  if (now - rec.minTs > 60000) { rec.minTs = now; rec.minCnt = 0; }
  if (rec.dayKey !== dayKey) { rec.dayKey = dayKey; rec.dayCnt = 0; }
  if (rec.minCnt >= AI_MAX_PER_MIN) return { ok: false, reason: 'rate_limit_minute' };
  if (rec.dayCnt >= AI_MAX_PER_DAY) return { ok: false, reason: 'rate_limit_day' };
  rec.minCnt++;
  rec.dayCnt++;
  return { ok: true };
}

function setCorsHeaders(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
}

function readJsonBody(req, maxBytes = 64 * 1024) {
  return new Promise((resolve, reject) => {
    let raw = '';
    req.on('data', (chunk) => {
      raw += chunk;
      if (raw.length > maxBytes) {
        reject(new Error('Payload too large'));
        try { req.destroy(); } catch (_) {}
      }
    });
    req.on('end', () => {
      try { resolve(raw ? JSON.parse(raw) : {}); } catch (e) { reject(e); }
    });
    req.on('error', reject);
  });
}

function normalizeGeminiContents(rawHistory, userText) {
  const turns = [];
  if (Array.isArray(rawHistory)) {
    for (const m of rawHistory.slice(-14)) {
      if (!m || !m.text) continue;
      const role = m.from === 'me' || m.role === 'user' ? 'user' : 'model';
      const txt = String(m.text).trim().slice(0, 600);
      if (!txt) continue;
      if (!turns.length && role !== 'user') continue;
      if (turns.length && turns[turns.length - 1].role === role) {
        turns[turns.length - 1].parts[0].text += '\n' + txt;
      } else {
        turns.push({ role, parts: [{ text: txt }] });
      }
    }
  }
  const cleanUser = String(userText || '').trim().slice(0, 600);
  if (cleanUser) {
    if (!turns.length || turns[turns.length - 1].role !== 'user') {
      turns.push({ role: 'user', parts: [{ text: cleanUser }] });
    }
  }
  return turns;
}

async function handleAiChat(req, res) {
  setCorsHeaders(res);
  res.setHeader('Content-Type', 'application/json; charset=utf-8');

  if (!GEMINI_API_KEY) {
    res.writeHead(503);
    res.end(JSON.stringify({ ok: false, error: 'GEMINI_API_KEY not configured on server' }));
    return;
  }

  let body;
  try {
    body = await readJsonBody(req);
  } catch (_) {
    res.writeHead(400);
    res.end(JSON.stringify({ ok: false, error: 'Invalid JSON body' }));
    return;
  }

  const userText = String(body.userText || body.message || '').trim().slice(0, 600);
  if (!userText) {
    res.writeHead(400);
    res.end(JSON.stringify({ ok: false, error: 'Empty message' }));
    return;
  }

  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || 'unknown').split(',')[0].trim();
  const pid = cleanId(body.playerId || '');
  const limitRes = checkAiRateLimit(pid || ip);
  if (!limitRes.ok) {
    res.writeHead(429);
    res.end(JSON.stringify({ ok: false, error: limitRes.reason }));
    return;
  }

  const systemPrompt = String(
    body.systemPrompt ||
    'أنت رفيق ذكاء اصطناعي داخل لعبة إطلاق النار Tactical Strike. رد بعفوية وذكاء وخفة دم وبلهجة عربية طبيعية قصيرة (جملة إلى جملتين غالباً) كصديق في الفريق.'
  ).slice(0, 1200);

  const contents = normalizeGeminiContents(body.history, userText);
  const url = 'https://generativelanguage.googleapis.com/v1beta/models/' +
    encodeURIComponent(GEMINI_MODEL) + ':generateContent?key=' + encodeURIComponent(GEMINI_API_KEY);

  const ctrl = new AbortController();
  const tid = setTimeout(() => ctrl.abort(), 15000);
  try {
    const gRes = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      signal: ctrl.signal,
      body: JSON.stringify({
        system_instruction: { parts: [{ text: systemPrompt }] },
        contents,
        generationConfig: { temperature: 0.85, maxOutputTokens: 220 }
      })
    });
    if (!gRes.ok) {
      res.writeHead(502);
      res.end(JSON.stringify({ ok: false, error: 'Gemini HTTP ' + gRes.status }));
      return;
    }
    const data = await gRes.json();
    const reply = data && data.candidates && data.candidates[0] && data.candidates[0].content && data.candidates[0].content.parts
      ? data.candidates[0].content.parts.map(p => p.text || '').join(' ').trim()
      : '';
    if (!reply) {
      res.writeHead(502);
      res.end(JSON.stringify({ ok: false, error: 'Empty AI reply' }));
      return;
    }
    res.writeHead(200);
    res.end(JSON.stringify({ ok: true, reply }));
  } catch (err) {
    res.writeHead(502);
    res.end(JSON.stringify({ ok: false, error: err && err.name === 'AbortError' ? 'AI timeout' : 'AI upstream error' }));
  } finally {
    clearTimeout(tid);
  }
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
  if (reqUrl === '/api/ai-chat' && req.method === 'POST') {
    handleAiChat(req, res);
    return;
  }
  if (reqUrl === '/health' || reqUrl === '/') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({
      ok: true,
      service: 'Tactical Strike Server',
      playersOnline: clientsById.size,
      rooms: rooms.size,
      aiConfigured: !!GEMINI_API_KEY,
      aiModel: GEMINI_MODEL
    }));
    return;
  }

  res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify({ ok: false, error: 'Not found' }));
});

// ===== WebSocket Server =====
const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.playerId = '';
  ws.playerName = '';

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(String(raw)); } catch (_) { return; }
    if (!msg || !msg.type) return;

    // 1. Register player presence & sync friends + pending friend requests
    if (msg.type === 'register') {
      const pid = cleanId(msg.playerId || msg.id || crypto.randomBytes(4).toString('hex'));
      if (!pid) return;
      ws.playerId = pid;
      ws.playerName = cleanName(msg.name, pid);
      store.names[pid] = ws.playerName;

      if (!clientsById.has(pid)) clientsById.set(pid, new Set());
      clientsById.get(pid).add(ws);

      // Merge any friend IDs sent by client
      const fmap = ensureFriendMap(pid);
      if (Array.isArray(msg.friends)) {
        for (const fidRaw of msg.friends) {
          const fid = cleanId(fidRaw);
          if (fid && fid !== pid && !fmap[fid]) {
            fmap[fid] = { name: store.names[fid] || ('لاعب #' + fid.slice(-4)) };
          }
        }
      }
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
      sendJSON(ws, {
        type: 'pending_requests_snapshot',
        requests: Array.isArray(store.requests[pid]) ? store.requests[pid] : []
      });
      notifyFriendsPresence(pid);
      return;
    }

    // Ping/Pong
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
            status: getPlayerStatus(fromId)
          }
        });
        sendToPlayer(fromId, {
          type: 'friend_accepted',
          friend: {
            playerId: pid,
            name: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)),
            online: isOnline(pid),
            status: getPlayerStatus(pid)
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

    // 5. Invite Friend to Party
    if (msg.type === 'invite_friend') {
      const targetId = cleanId(msg.targetId);
      if (!targetId || !isOnline(targetId)) {
        sendJSON(ws, { type: 'error', message: 'صاحبك غير متصل بالسيرفر حالياً' });
        return;
      }
      let room = findRoomOfPlayer(pid);
      if (!room) {
        const code = genCode('P-');
        room = {
          code,
          hostId: pid,
          mode: msg.roomMode || '4v4',
          map: msg.map || 'port',
          fillBots: true,
          inMatch: false,
          players: new Map()
        };
        room.players.set(pid, {
          id: pid,
          name: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)),
          team: 'b'
        });
        rooms.set(code, room);
        broadcastRoomState(room);
      }
      const relation = msg.relation === 'enemy' ? 'enemy' : 'ally';
      sendToPlayer(targetId, {
        type: 'friend_invite',
        fromId: pid,
        fromName: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)),
        partyId: room.code,
        relation,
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

    // 6. Respond to Party Invite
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
      const targetTeam = msg.relation === 'enemy' ? (hostTeam === 'b' ? 'r' : 'b') : hostTeam;
      room.players.set(pid, {
        id: pid,
        name: store.names[pid] || ws.playerName || ('لاعب #' + pid.slice(-4)),
        team: targetTeam
      });
      broadcastRoomState(room);
      notifyFriendsPresence(pid);
      return;
    }

    // 7. Create / Join / Leave Room (4v4 WebSocket mode)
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
      room.players.set(pid, { id: pid, name: cleanName(msg.name || ws.playerName, pid), team: 'b' });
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
      const bCount = Array.from(room.players.values()).filter(p => p.team === 'b').length;
      const rCount = Array.from(room.players.values()).filter(p => p.team === 'r').length;
      room.players.set(pid, {
        id: pid,
        name: cleanName(msg.name || ws.playerName, pid),
        team: bCount <= rCount ? 'b' : 'r'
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
      if (!room) return;
      const p = room.players.get(pid);
      if (p) {
        p.team = p.team === 'b' ? 'r' : 'b';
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

    if (msg.type === 'start_match') {
      const room = findRoomOfPlayer(pid);
      if (!room || room.hostId !== pid) return;
      room.inMatch = true;
      const payload = Object.assign({}, msg, { type: 'start_match', roomCode: room.code });
      for (const p of room.players.values()) {
        sendToPlayer(p.id, payload);
        notifyFriendsPresence(p.id);
      }
      return;
    }

    // Relay match packets to everyone else in the same room
    if (['state', 'hit', 'kill', 'shoot', 'chat'].includes(msg.type)) {
      const room = findRoomOfPlayer(pid);
      if (!room) return;
      const out = Object.assign({}, msg, { id: pid, fromId: pid });
      for (const p of room.players.values()) {
        if (p.id !== pid) sendToPlayer(p.id, out);
      }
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
        leaveCurrentRoom(pid);
        notifyFriendsPresence(pid);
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

server.listen(PORT, '0.0.0.0', () => {
  console.log(`[TS Server] Listening on port ${PORT} | AI configured: ${!!GEMINI_API_KEY} (${GEMINI_MODEL})`);
});
