const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = process.env.PORT || 3000;
const rooms = new Map();
const server = http.createServer((req, res) => {
  res.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
  res.end("3D卓球 online server is running");
});
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}
function snapshot(room) {
  const peers = [...room.clients].filter(c => c.readyState === WebSocket.OPEN)
    .map(c => ({ id: c.peerId, presence: c.presence || {} }));
  for (const c of room.clients) send(c, { type: "snapshot", peers });
}
function remove(ws) {
  const room = ws.room;
  if (!room) return;
  room.clients.delete(ws);
  ws.room = null;
  if (room.clients.size === 0) rooms.delete(room.code);
  else snapshot(room);
}
wss.on("connection", ws => {
  ws.on("message", raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (msg.type === "join") {
      if (ws.room) return;
      const code = String(msg.room || "");
      if (!/^tt-\d{4}$/.test(code) || typeof msg.peer !== "string") {
        send(ws, { type: "error", message: "ルーム番号が正しくありません。" }); return;
      }
      let room = rooms.get(code);
      if (!room) { room = { code, clients: new Set() }; rooms.set(code, room); }
      if (room.clients.size >= 2) { send(ws, { type: "full" }); return; }
      ws.room = room;
      ws.peerId = msg.peer;
      ws.presence = msg.presence || {};
      room.clients.add(ws);
      send(ws, { type: "joined" });
      snapshot(room);
      return;
    }
    if (msg.type === "presence" && ws.room && msg.room === ws.room.code) {
      ws.presence = { ...(ws.presence || {}), ...(msg.presence || {}) };
      snapshot(ws.room);
    }
  });
  ws.on("close", () => remove(ws));
  ws.on("error", () => remove(ws));
});
server.listen(PORT, () => console.log(`3D table tennis server listening on ${PORT}`));
