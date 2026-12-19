// Math Grand Prix room server: keeps rooms in memory and relays every player's state.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 12;
const rooms = new Map(); // code -> { members: {id: presence}, order: [id], socks: Map(id -> ws), timer }

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
  res.end('Math Grand Prix server is running. Rooms: ' + rooms.size);
});
const wss = new WebSocketServer({ server, maxPayload: 4096 });

function merge(o, p) { for (const k in p) { if (p[k] === null) delete o[k]; else o[k] = p[k]; } }
function bcast(room) {
  if (room.timer) return;
  room.timer = setTimeout(() => {
    room.timer = null;
    const msg = JSON.stringify({ t: 's', o: room.order, m: room.members });
    for (const ws of room.socks.values()) if (ws.readyState === 1) ws.send(msg);
  }, 50);
}
function leave(ws) {
  const room = ws.room; if (!room) return;
  room.socks.delete(ws.id); delete room.members[ws.id];
  room.order = room.order.filter(x => x !== ws.id);
  ws.room = null;
  if (room.socks.size === 0) { clearTimeout(room.timer); rooms.delete(ws.code); } else bcast(room);
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', (raw) => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'join' && !ws.room) {
      const code = String(m.code || '').toLowerCase();
      if (!/^[a-z0-9]{4}$/.test(code)) return ws.send(JSON.stringify({ t: 'err', e: 'badcode' }));
      let room = rooms.get(code);
      if (m.create) {
        if (room) return ws.send(JSON.stringify({ t: 'err', e: 'exists' }));
        room = { members: {}, order: [], socks: new Map(), timer: null };
        rooms.set(code, room);
      } else if (!room) return ws.send(JSON.stringify({ t: 'err', e: 'noroom' }));
      if (room.socks.size >= MAX_PLAYERS) return ws.send(JSON.stringify({ t: 'err', e: 'full' }));
      ws.id = 'p' + Math.random().toString(36).slice(2, 8);
      ws.code = code; ws.room = room;
      room.socks.set(ws.id, ws); room.members[ws.id] = {}; room.order.push(ws.id);
      ws.send(JSON.stringify({ t: 'ok', id: ws.id }));
      bcast(room);
    } else if (m.t === 'p' && ws.room && m.p && typeof m.p === 'object') {
      merge(ws.room.members[ws.id], m.p);
      bcast(ws.room);
    }
  });
  ws.on('close', () => leave(ws));
  ws.on('error', () => leave(ws));
});

// Drop dead connections and keep the host's proxy from closing idle sockets.
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false; ws.ping();
  });
}, 25000);

server.listen(PORT, () => console.log('Listening on ' + PORT));
