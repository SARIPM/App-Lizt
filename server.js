const http = require("http");
const path = require("path");
const express = require("express");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number(process.env.PORT) || 3000;
const ALLOWED_ROOMS = new Set(["umum", "tim-kerja", "bantuan"]);
const MAX_HISTORY_PER_ROOM = 100;
const MAX_TEXT_LENGTH = 2000;

const app = express();
app.disable("x-powered-by");

app.get("/health", (_req, res) => {
  res.status(200).json({ ok: true, uptime: process.uptime() });
});

app.get("/", (_req, res) => {
  res.sendFile(path.join(__dirname, "index.html"));
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

const history = {
  umum: [],
  "tim-kerja": [],
  bantuan: [],
};

function sanitizeRoom(room) {
  return ALLOWED_ROOMS.has(room) ? room : "umum";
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
  ws.room = "umum";

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.send(
    JSON.stringify({
      type: "history",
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
      if (history[room].length > MAX_HISTORY_PER_ROOM) {
        history[room].shift();
      }
    }

    // Konfirmasi penerimaan ke pengirim sebelum/bersamaan dengan broadcast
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
  console.log(`RuangChat server berjalan di port ${PORT}`);
});
