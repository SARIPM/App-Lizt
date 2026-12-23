const express = require('express');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const PORT = Number(process.env.PORT || 8080);
const MAX_TEXT_LENGTH = Number(process.env.MAX_TEXT_LENGTH || 1000);
const MAX_HISTORY_PER_ROOM = Number(process.env.MAX_HISTORY_PER_ROOM || 100);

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

app.use((_req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  next();
});

app.get('/health', (_req, res) => {
  res.status(200).json({
    ok: true,
    uptime: process.uptime(),
    rooms: ALLOWED_ROOMS,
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

const server = http.createServer(app);
const wss = new WebSocket.Server({
  server,
  verifyClient: (info, done) => {
    if (ALLOWED_ORIGINS.length === 0) {
      return done(true);
    }
    const origin = info.origin || '';
    done(ALLOWED_ORIGINS.includes(origin));
  },
});

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.room = ALLOWED_ROOMS[0] || 'umum';
  ws.sender = 'Pengguna';

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.send(
    JSON.stringify({
      type: 'init',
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
        broadcastToRoom(wss, prevRoom, {
          type: 'typing',
          room: prevRoom,
          sender: ws.sender,
          isTyping: false,
        }, ws);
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

    if (data.type === 'clear_history') {
      const targetRoom = ALLOWED_ROOMS.includes(data.room) ? data.room : ws.room;
      roomHistory.set(targetRoom, []);
      broadcastToRoom(wss, targetRoom, {
        type: 'history_cleared',
        room: targetRoom,
      });
      return;
    }

    if (data.type === 'chat') {
      const text = String(data.text || '').trim();
      if (!text || text.length > MAX_TEXT_LENGTH) return;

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
        replyTo: sanitizeReplyTo(data.replyTo),
        ts: new Date().toISOString(),
      };

      appendRoomHistory(ws.room, payload);
      broadcastToRoom(wss, ws.room, payload);

      // Hentikan indikator mengetik pengirim setelah pesan terkirim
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
    broadcastToRoom(wss, ws.room, {
      type: 'typing',
      room: ws.room,
      sender: ws.sender,
      isTyping: false,
    }, ws);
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
  clearInterval(heartbeat);
  wss.clients.forEach((client) => client.terminate());
  server.close(() => process.exit(0));
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`RuangChat server listening on port ${PORT}`);
});
