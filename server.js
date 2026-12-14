const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Sandstone 3D Signaling Server OK');
});

const wss = new WebSocketServer({ server });
const rooms = new Map();

function leaveRoom(ws) {
  if (!ws.roomCode || !ws.peerId) return;
  const room = rooms.get(ws.roomCode);
  if (room) {
    room.delete(ws.peerId);
    if (room.size === 0) rooms.delete(ws.roomCode);
  }
}

wss.on('connection', ws => {
  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (e) { return; }
    if (!msg || !msg.type) return;

    if (msg.type === 'join' && msg.roomCode && msg.peerId) {
      leaveRoom(ws);
      ws.roomCode = String(msg.roomCode);
      ws.peerId = String(msg.peerId);
      if (!rooms.has(ws.roomCode)) rooms.set(ws.roomCode, new Map());
      const room = rooms.get(ws.roomCode);
      room.set(ws.peerId, ws);

      room.forEach((client, pid) => {
        if (pid !== ws.peerId && client.readyState === 1) {
          client.send(JSON.stringify({ type: 'peer_joined', peerId: ws.peerId, roomCode: ws.roomCode }));
          ws.send(JSON.stringify({ type: 'peer_joined', peerId: pid, roomCode: ws.roomCode }));
        }
      });
      return;
    }

    const room = rooms.get(ws.roomCode || String(msg.roomCode || ''));
    if (!room) return;

    if (msg.targetId) {
      const target = room.get(String(msg.targetId));
      if (target && target.readyState === 1) target.send(JSON.stringify(msg));
      return;
    }

    room.forEach((client, pid) => {
      if (pid !== ws.peerId && client.readyState === 1) {
        client.send(JSON.stringify(msg));
      }
    });
  });

  ws.on('close', () =>
