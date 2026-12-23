const http = require("http");
const path = require("path");
const express = require("express");
const { WebSocketServer, WebSocket } = require("ws");

function parsePositiveInt(value, fallback) {
  const parsed = Number.parseInt(value, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function parseAllowedRooms(value) {
  const defaultRooms = ["umum", "tim-kerja", "bantuan"];
  if (!value || typeof value !== "string") return defaultRooms;

  const rooms = value
    .split(",")
    .map((room) => room.trim().toLowerCase())
    .filter((room) => /^[a-z0-9-_]{1,32}$/.test(room));

  return rooms.length > 0 ? Array.from(new Set(rooms)) : defaultRooms;
}

const PORT = parsePositiveInt(process.env.PORT, 3000);
const ROOM_LIST = parseAllowedRooms(process.env.ALLOWED_ROOMS);
const ALLOWED_ROOMS = new Set(ROOM_LIST);
const DEFAULT_ROOM = ROOM_LIST[0];
const MAX_HISTORY_PER_ROOM = parsePositiveInt(process.env.MAX_HISTORY_PER_ROOM, 100);
const MAX_TEXT_LENGTH = parsePositiveInt(process.env.MAX_TEXT_LENGTH, 2000);

const app = express();
app.disable("x-powered-by");

// Health check untuk Railway (sekaligus info konfigurasi aktif)
app.get("/health", (_req, res) => {
  res.status(200).json({
    ok: true,
    uptime: process.uptime(),
    rooms: ROOM_LIST,
    maxHistoryPerRoom: MAX_HISTORY_PER_ROOM,
    maxTextLength: MAX_TEXT_LENGTH,
  });
});

// Sajikan index.html jika diakses langsung lewat domain Railway
app.get("/", (_req, res) => {
  res.sendFile(path.join(__dirname, "index.html"));
});

const server = http.createServer(app);
const wss = new WebSocketServer({
  server,
  maxPayload: Math.max(64 * 1024, MAX_TEXT_LENGTH * 8),
});

// Inisialisasi riwayat di memori secara dinamis sesuai ALLOWED_ROOMS
const history = Object.fromEntries(ROOM_LIST.map((room) => [room, []]));

function sanitizeRoom(room) {
  if (typeof room !== "string") return DEFAULT_ROOM;
  const normalized = room.trim().toLowerCase();
  return ALLOWED_ROOMS.has(normalized) ? normalized : DEFAULT_ROOM;
}

function broadcastToRoom(room, messageObj, excludeSocket = null) {
  const raw = JSON.stringify(messageObj);
  for (const client of wss.clients) {
    if (client === excludeSocket) continue;
    if (client.readyState !== WebSocket.OPEN) continue;
    if (client.room && client.room !== room) continue;
    client.send(raw);
  }
}

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.room = DEFAULT_ROOM;

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  // Kirim riwayat awal & daftar room yang diizinkan ke klien
  ws.send(
    JSON.stringify({
      type: "history",
      allowedRooms: ROOM_LIST,
      rooms: history,
    })
  );

  ws.on("message", (rawData) => {
    let data;
    try {
      data = JSON.parse(rawData.toString());
    } catch {
      return;
    }

    if (data?.type === "join") {
      ws.room = sanitizeRoom(data.room);
      return;
    }

    if (data?.type !== "chat" || !data.payload) return;

    const p = data.payload;
    const text = typeof p.text === "string" ? p.text.trim().slice(0, MAX_TEXT_LENGTH) : "";
    if (!text) return;

    const room = sanitizeRoom(p.room);
    const id =
      typeof p.id === "string" && p.id.trim()
        ? p.id.trim().slice(0, 80)
        : `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;

    const payload = {
      id,
      room,
      sender: typeof p.sender === "string" && p.sender.trim() ? p.sender.trim().slice(0, 24) : "Pengguna",
      clientId: typeof p.clientId === "string" ? p.clientId.slice(0, 80) : "",
      text,
      ts: typeof p.ts === "number" && Number.isFinite(p.ts) ? p.ts : Date.now(),
    };

    ws.room = room;

    const existing = history[room].some((item) => item.id === payload.id);
    if (!existing) {
      history[room].push(payload);
      while (history[room].length > MAX_HISTORY_PER_ROOM) {
        history[room].shift();
      }
    }

    // Konfirmasi penerimaan (ACK) ke pengirim untuk membersihkan outbox
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(
        JSON.stringify({
          type: "ack",
          id: payload.id,
          room,
          ts: Date.now(),
        })
      );
    }

    broadcastToRoom(room, { type: "chat", payload });
  });
});

// Heartbeat tiap 30 detik agar koneksi idle tidak diputus proxy
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30_000);

function shutdown(signal) {
  console.log(`Menerima ${signal}, menutup server...`);
  clearInterval(heartbeat);

  for (const ws of wss.clients) {
    ws.close(1001, "Server restarting");
  }

  wss.close(() => {
    server.close(() => {
      process.exit(0);
    });
  });
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));

server.listen(PORT, "0.0.0.0", () => {
  console.log(
    `RuangChat server berjalan di port ${PORT} | rooms=[${ROOM_LIST.join(", ")}] | maxHistory=${MAX_HISTORY_PER_ROOM} | maxText=${MAX_TEXT_LENGTH}`
  );
});
