/**
 * AR//STRIKE — minimal 1v1 multiplayer relay.
 *
 * The relay only routes JSON messages between the two clients in a room. It never
 * decides damage, health or match results: the host client is authoritative.
 *
 *   npm init -y
 *   npm i ws
 *   node relay.mjs            # ws://localhost:8787
 *   PORT=9000 node relay.mjs  # custom port
 *
 * For phones on another network, put it behind HTTPS/WSS (Caddy, nginx, ngrok or
 * a VPS) and enter wss://your-host in the lobby's relay URL field.
 *
 * Production hardening (not required for a LAN demo):
 *  - assign player IDs server-side instead of trusting the client's `from`
 *  - rate-limit messages per socket
 *  - authenticate players with a short-lived token
 *  - validate message schemas before relaying
 */
import http from "node:http";
import { WebSocketServer } from "ws";

const PORT = Number(process.env.PORT || process.argv[2] || 8787);
const rooms = new Map(); // roomId -> Set<WebSocket>

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, clients: [...rooms.values()].reduce((n, r) => n + r.size, 0) }));
    return;
  }
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("AR//STRIKE relay — connect with a WebSocket client.\n");
});

const wss = new WebSocketServer({ server });

function broadcast(roomId, message, except) {
  const room = rooms.get(roomId);
  if (!room) return;
  const data = JSON.stringify(message);
  for (const client of room) {
    if (client !== except && client.readyState === 1) client.send(data);
  }
}

wss.on("connection", (ws) => {
  ws.roomId = null;
  ws.isAlive = true;

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!msg || typeof msg !== "object" || typeof msg.t !== "string") return;

    if (msg.t === "hello") {
      const roomId = String(msg.roomId || "").toUpperCase();
      if (!/^[A-Z0-9]{6}$/.test(roomId)) {
        ws.send(JSON.stringify({ t: "deny", roomId, from: "server", to: msg.from, reason: "invalid" }));
        return;
      }
      let room = rooms.get(roomId);
      if (!room) {
        room = new Set();
        rooms.set(roomId, room);
      }
      if (room.size >= 2 && !room.has(ws)) {
        ws.send(JSON.stringify({ t: "deny", roomId, from: "server", to: msg.from, reason: "full" }));
        return;
      }
      if (ws.roomId && ws.roomId !== roomId) {
        const previous = rooms.get(ws.roomId);
        previous?.delete(ws);
      }
      ws.roomId = roomId;
      room.add(ws);
      broadcast(roomId, { ...msg, roomId }, ws);
      return;
    }

    if (!ws.roomId) return;
    // Never trust a client-supplied room id once the socket is bound to a room.
    broadcast(ws.roomId, { ...msg, roomId: ws.roomId }, ws);
  });

  ws.on("close", () => {
    if (!ws.roomId) return;
    const room = rooms.get(ws.roomId);
    if (!room) return;
    room.delete(ws);
    broadcast(ws.roomId, { t: "leave", roomId: ws.roomId, from: "peer" }, ws);
    if (room.size === 0) rooms.delete(ws.roomId);
  });

  ws.on("error", () => {
    /* socket errors are handled by close */
  });
});

// Drop silently dead sockets so rooms do not leak.
const heartbeat = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      ws.terminate();
      return;
    }
    ws.isAlive = false;
    try {
      ws.ping();
    } catch {
      /* ignore */
    }
  });
}, 30000);

server.listen(PORT, () => {
  console.log(`AR//STRIKE relay listening on ws://localhost:${PORT}`);
  console.log("Rooms are created on first hello and removed when empty.");
});

process.on("SIGINT", () => {
  clearInterval(heartbeat);
  wss.close();
  server.close(() => process.exit(0));
});
