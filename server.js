const { WebSocketServer } = require('ws');
const http = require('http');

const PORT = process.env.PORT || 3001;
const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'ok', clients: wss ? wss.clients.size : 0 }));
  } else {
    res.writeHead(200);
    res.end('Voice Chat Signaling Server Running');
  }
});

const wss = new WebSocketServer({ server });

// rooms: { roomId: Set<ws> }
const rooms = new Map();
// wsInfo: { ws: { id, roomId, username } }
const wsInfo = new Map();

function genId() {
  return Math.random().toString(36).slice(2, 10);
}

function broadcast(roomId, data, excludeWs = null) {
  const room = rooms.get(roomId);
  if (!room) return;
  const msg = JSON.stringify(data);
  for (const client of room) {
    if (client !== excludeWs && client.readyState === 1) {
      client.send(msg);
    }
  }
}

function getRoomMembers(roomId) {
  const room = rooms.get(roomId);
  if (!room) return [];
  return [...room].map(ws => {
    const info = wsInfo.get(ws);
    return { id: info.id, username: info.username };
  });
}

wss.on('connection', (ws) => {
  const id = genId();
  wsInfo.set(ws, { id, roomId: null, username: 'Unknown' });
  ws.send(JSON.stringify({ type: 'connected', id }));
  console.log(`[+] Client connected: ${id} | Total: ${wss.clients.size}`);

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    const info = wsInfo.get(ws);

    if (msg.type === 'join') {
      const roomId = msg.room || 'default';
      info.roomId = roomId;
      info.username = msg.username || `User-${id.slice(0, 4)}`;
      if (!rooms.has(roomId)) rooms.set(roomId, new Set());
      rooms.get(roomId).add(ws);

      const members = getRoomMembers(roomId);
      // Tell joiner who is already in room
      ws.send(JSON.stringify({ type: 'room-joined', roomId, members, myId: id }));
      // Tell others about new joiner
      broadcast(roomId, { type: 'peer-joined', peer: { id, username: info.username }, members }, ws);
      console.log(`[R] ${info.username}(${id}) joined room "${roomId}" | Members: ${members.length}`);
    }

    // WebRTC signaling relay
    if (msg.type === 'offer' || msg.type === 'answer' || msg.type === 'ice-candidate') {
      const room = rooms.get(info.roomId);
      if (!room) return;
      const target = [...room].find(ws2 => wsInfo.get(ws2)?.id === msg.to);
      if (target && target.readyState === 1) {
        target.send(JSON.stringify({ ...msg, from: id }));
      }
    }

    if (msg.type === 'leave') {
      leaveRoom(ws);
    }
  });

  ws.on('close', () => {
    leaveRoom(ws);
    wsInfo.delete(ws);
    console.log(`[-] Client disconnected: ${id} | Total: ${wss.clients.size}`);
  });

  function leaveRoom(ws) {
    const info = wsInfo.get(ws);
    if (!info || !info.roomId) return;
    const room = rooms.get(info.roomId);
    if (room) {
      room.delete(ws);
      broadcast(info.roomId, {
        type: 'peer-left',
        peerId: info.id,
        members: getRoomMembers(info.roomId)
      });
      if (room.size === 0) rooms.delete(info.roomId);
    }
    info.roomId = null;
  }
});

server.listen(PORT, () => {
  console.log(`✅ Signaling server running on port ${PORT}`);
  console.log(`📡 WebSocket: ws://localhost:${PORT}`);
  console.log(`🌐 Health: http://localhost:${PORT}/health`);
});
