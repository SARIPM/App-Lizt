const express = require('express');
const fs = require('fs');
const http = require('http');
const path = require('path');
const WebSocket = require('ws');

const app = express();
const PORT = Number(process.env.PORT || 8080);
const MAX_TEXT_LENGTH = Number(process.env.MAX_TEXT_LENGTH || 1000);
const MAX_HISTORY_PER_ROOM = Number(process.env.MAX_HISTORY_PER_ROOM || 100);
const MAX_ATTACHMENT_BASE64_LENGTH = Number(
  process.env.MAX_ATTACHMENT_BASE64_LENGTH || 2_800_000 // ~2MB file setelah base64
);
const HISTORY_FILE_PATH =
  process.env.HISTORY_FILE_PATH || path.join(__dirname, 'data', 'history.json');

const RATE_LIMIT_WINDOW_MS = Number(process.env.RATE_LIMIT_WINDOW_MS || 5000);
const RATE_LIMIT_MAX_MESSAGES = Number(process.env.RATE_LIMIT_MAX_MESSAGES || 8);

const ALLOWED_ROOMS = (process.env.ALLOWED_ROOMS || 'umum,tim-kerja,bantuan')
  .split(',')
  .map((r) => r.trim())
  .filter(Boolean);

const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || '')
  .split(',')
  .map((o) => o.trim())
  .filter(Boolean);

const roomHistory = new Map();
for (const room of ALLOWED_ROOMS) {
  roomHistory.set(room, []);
}

let saveTimer = null;
let isSaving = false;
let pendingSave = false;
let clientSeq = 0;

function getRoomHistory(room) {
  if (!roomHistory.has(room)) {
    roomHistory.set(room, []);
  }
  return roomHistory.get(room);
}

function appendRoomHistory(room, message) {
  const list = getRoomHistory(room);
  list.push(message);
  if (list.length > MAX_HISTORY_PER_ROOM) {
    list.splice(0, list.length - MAX_HISTORY_PER_ROOM);
  }
  scheduleSaveHistory();
}

function loadHistoryFromDisk() {
  try {
    if (!fs.existsSync(HISTORY_FILE_PATH)) return;
    const raw = fs.readFileSync(HISTORY_FILE_PATH, 'utf8');
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== 'object') return;

    for (const [room, msgs] of Object.entries(parsed)) {
      if (!Array.isArray(msgs)) continue;
      if (!ALLOWED_ROOMS.includes(room)) continue;
      roomHistory.set(room, msgs.slice(-MAX_HISTORY_PER_ROOM));
    }
    console.log(`Loaded history from ${HISTORY_FILE_PATH}`);
  } catch (err) {
    console.warn('Failed to load history file:', err.message);
  }
}

function writeHistoryAtomic() {
  if (isSaving) {
    pendingSave = true;
    return;
  }
  isSaving = true;

  try {
    const dir = path.dirname(HISTORY_FILE_PATH);
    fs.mkdirSync(dir, { recursive: true });

    const payload = {};
    for (const room of ALLOWED_ROOMS) {
      payload[room] = getRoomHistory(room).slice(-MAX_HISTORY_PER_ROOM);
    }

    const tmpPath = `${HISTORY_FILE_PATH}.tmp`;
    fs.writeFileSync(tmpPath, JSON.stringify(payload, null, 2), 'utf8');
    fs.renameSync(tmpPath, HISTORY_FILE_PATH);
  } catch (err) {
    console.warn('Failed to persist history file:', err.message);
  } finally {
    isSaving = false;
    if (pendingSave) {
      pendingSave = false;
      writeHistoryAtomic();
    }
  }
}

function scheduleSaveHistory() {
  if (saveTimer) clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    saveTimer = null;
    writeHistoryAtomic();
  }, 400);
}

function safeJsonParse(raw) {
  try {
    return JSON.parse(raw.toString());
  } catch {
    return null;
  }
}

function broadcastToRoom(wss, room, payload, excludeWs = null) {
  const encoded = JSON.stringify(payload);
  wss.clients.forEach((client) => {
    if (
      client !== excludeWs &&
      client.readyState === WebSocket.OPEN &&
      client.room === room
    ) {
      client.send(encoded);
    }
  });
}

function broadcastRoomCounts(wss) {
  const counts = {};
  for (const room of ALLOWED_ROOMS) {
    counts[room] = 0;
  }
  wss.clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN && client.room) {
      counts[client.room] = (counts[client.room] || 0) + 1;
    }
  });

  const encoded = JSON.stringify({ type: 'presence', counts });
  wss.clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(encoded);
    }
  });
}

function sanitizeReplyTo(replyTo) {
  if (!replyTo || typeof replyTo !== 'object') return null;
  const id = typeof replyTo.id === 'string' ? replyTo.id.slice(0, 80) : '';
  const sender = String(replyTo.sender || 'Pengguna').trim().slice(0, 40) || 'Pengguna';
  const text = String(replyTo.text || '').trim().slice(0, 160);
  if (!text) return null;
  return { id, sender, text };
}

function sanitizeAttachment(attachment) {
  if (!attachment || typeof attachment !== 'object') return null;
  const name = String(attachment.name || 'lampiran').trim().slice(0, 140);
  const mime = String(attachment.mime || 'application/octet-stream').trim().slice(0, 100);
  const size = Number(attachment.size || 0);
  const dataUrl = typeof attachment.dataUrl === 'string' ? attachment.dataUrl : '';

  if (!dataUrl.startsWith('data:')) return null;
  if (dataUrl.length > MAX_ATTACHMENT_BASE64_LENGTH) return null;

  return {
    name,
    mime,
    size: Number.isFinite(size) && size >= 0 ? size : 0,
    dataUrl,
  };
}

function checkRateLimit(ws) {
  const now = Date.now();
  if (!Array.isArray(ws.msgTimestamps)) {
    ws.msgTimestamps = [];
  }
  ws.msgTimestamps = ws.msgTimestamps.filter((ts) => now - ts < RATE_LIMIT_WINDOW_MS);
  if (ws.msgTimestamps.length >= RATE_LIMIT_MAX_MESSAGES) {
    return false;
  }
  ws.msgTimestamps.push(now);
  return true;
}

app.use((_req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  next();
});

app.get('/health', (_req, res) => {
  res.status(200).json({
    ok: true,
    uptime: process.uptime(),
    rooms: ALLOWED_ROOMS,
    persistence: HISTORY_FILE_PATH,
  });
});

app.get('/history/:room', (req, res) => {
  const room = String(req.params.room || '').trim();
  if (!ALLOWED_ROOMS.includes(room)) {
    return res.status(404).json({ ok: false, error: 'Room tidak ditemukan' });
  }
  return res.status(200).json({
    ok: true,
    room,
    messages: getRoomHistory(room),
  });
});

loadHistoryFromDisk();

const server = http.createServer(app);
const wss = new WebSocket.Server({
  server,
  maxPayload: 4_500_000,
  verifyClient: (info, done) => {
    if (ALLOWED_ORIGINS.length === 0) {
      return done(true);
    }
    const origin = info.origin || '';
    done(ALLOWED_ORIGINS.includes(origin));
  },
});

wss.on('connection', (ws) => {
  clientSeq += 1;
  ws.peerId = `peer-${clientSeq}-${Math.random().toString(36).slice(2, 6)}`;
  ws.isAlive = true;
  ws.room = ALLOWED_ROOMS[0] || 'umum';
  ws.sender = 'Pengguna';
  ws.msgTimestamps = [];

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.send(
    JSON.stringify({
      type: 'init',
      peerId: ws.peerId,
      rooms: ALLOWED_ROOMS,
      room: ws.room,
      messages: getRoomHistory(ws.room),
    })
  );
  broadcastRoomCounts(wss);

  ws.on('message', (raw) => {
    const data = safeJsonParse(raw);
    if (!data || typeof data !== 'object') return;

    if (data.type === 'join') {
      const targetRoom = String(data.room || '').trim();
      if (!ALLOWED_ROOMS.includes(targetRoom)) return;

      const prevRoom = ws.room;
      ws.room = targetRoom;
      if (data.sender) {
        ws.sender = String(data.sender).trim().slice(0, 40) || 'Pengguna';
      }

      if (prevRoom && prevRoom !== targetRoom) {
        broadcastToRoom(
          wss,
          prevRoom,
          {
            type: 'typing',
            room: prevRoom,
            sender: ws.sender,
            isTyping: false,
          },
          ws
        );
      }

      ws.send(
        JSON.stringify({
          type: 'history',
          room: ws.room,
          messages: getRoomHistory(ws.room),
        })
      );
      broadcastRoomCounts(wss);
      return;
    }

    if (data.type === 'typing') {
      const sender = String(data.sender || ws.sender || 'Pengguna').trim().slice(0, 40) || 'Pengguna';
      ws.sender = sender;
      broadcastToRoom(
        wss,
        ws.room,
        {
          type: 'typing',
          room: ws.room,
          sender,
          isTyping: Boolean(data.isTyping),
        },
        ws
      );
      return;
    }

    // WebRTC Signaling antar peer dalam room yang sama
    if (
      data.type === 'call_offer' ||
      data.type === 'call_answer' ||
      data.type === 'call_ice' ||
      data.type === 'call_hangup' ||
      data.type === 'call_reject'
    ) {
      const signalPayload = {
        type: data.type,
        room: ws.room,
        fromPeerId: ws.peerId,
        fromSender: String(data.fromSender || ws.sender || 'Pengguna').slice(0, 40),
        targetPeerId: data.targetPeerId || null,
        mode: data.mode === 'video' ? 'video' : 'audio',
        sdp: data.sdp || null,
        candidate: data.candidate || null,
      };

      wss.clients.forEach((client) => {
        if (client === ws || client.readyState !== WebSocket.OPEN || client.room !== ws.room) {
          return;
        }
        if (data.targetPeerId && client.peerId !== data.targetPeerId) {
          return;
        }
        client.send(JSON.stringify(signalPayload));
      });
      return;
    }

    if (data.type === 'clear_history') {
      const targetRoom = ALLOWED_ROOMS.includes(data.room) ? data.room : ws.room;
      roomHistory.set(targetRoom, []);
      scheduleSaveHistory();
      broadcastToRoom(wss, targetRoom, {
        type: 'history_cleared',
        room: targetRoom,
      });
      return;
    }

    if (data.type === 'chat') {
      if (!checkRateLimit(ws)) {
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(
            JSON.stringify({
              type: 'error',
              code: 'RATE_LIMITED',
              message: 'Terlalu banyak pesan. Tunggu beberapa detik lalu coba lagi.',
            })
          );
        }
        return;
      }

      const text = String(data.text || '').trim();
      const attachment = sanitizeAttachment(data.attachment);

      if (!text && !attachment) {
        if (data.attachment && ws.readyState === WebSocket.OPEN) {
          ws.send(
            JSON.stringify({
              type: 'error',
              code: 'FILE_TOO_LARGE',
              message: 'Ukuran lampiran melebihi batas (~2 MB untuk mode langsung).',
            })
          );
        }
        return;
      }

      if (text.length > MAX_TEXT_LENGTH) return;

      const msgId =
        typeof data.id === 'string' && data.id.trim()
          ? data.id.trim().slice(0, 80)
          : `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;

      const sender = String(data.sender || ws.sender || 'Pengguna').trim().slice(0, 40) || 'Pengguna';
      ws.sender = sender;

      const payload = {
        type: 'chat',
        id: msgId,
        room: ws.room,
        sender,
        text,
        attachment,
        replyTo: sanitizeReplyTo(data.replyTo),
        ts: new Date().toISOString(),
      };

      appendRoomHistory(ws.room, payload);
      broadcastToRoom(wss, ws.room, payload);

      broadcastToRoom(
        wss,
        ws.room,
        {
          type: 'typing',
          room: ws.room,
          sender,
          isTyping: false,
        },
        ws
      );

      if (ws.readyState === WebSocket.OPEN) {
        ws.send(
          JSON.stringify({
            type: 'ack',
            id: msgId,
            room: ws.room,
            status: 'delivered',
          })
        );
      }
    }
  });

  ws.on('close', () => {
    broadcastToRoom(
      wss,
      ws.room,
      {
        type: 'call_hangup',
        room: ws.room,
        fromPeerId: ws.peerId,
        fromSender: ws.sender,
      },
      ws
    );
    broadcastToRoom(
      wss,
      ws.room,
      {
        type: 'typing',
        room: ws.room,
        sender: ws.sender,
        isTyping: false,
      },
      ws
    );
    broadcastRoomCounts(wss);
  });
});

const heartbeat = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on('close', () => clearInterval(heartbeat));

function shutdown() {
  if (saveTimer) {
    clearTimeout(saveTimer);
    saveTimer = null;
  }
  writeHistoryAtomic();
  clearInterval(heartbeat);
  wss.clients.forEach((client) => client.terminate());
  server.close(() => process.exit(0));
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`RuangChat server listening on port ${PORT}`);
});
