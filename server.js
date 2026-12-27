const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
  fs.createReadStream(path.join(__dirname, 'index.html')).pipe(res);
});
const rooms = new Map();
let nextId = 1;
const send = (ws, m) => ws.readyState === 1 && ws.send(JSON.stringify(m));

new WebSocketServer({ server, maxPayload: 65536 }).on('connection', ws => {
  const id = String(nextId++);
  let room, code;
  ws.on('message', data => {
    let m; try { m = JSON.parse(data); } catch { return; }
    if (!m) return;
    if (m.t === 'join' && !room) {
      code = String(m.room).slice(0, 12);
      room = rooms.get(code) || { peers: new Map(), cfg: m.cfg };
      if (room.peers.size >= 10) { room = null; return ws.close(); }
      rooms.set(code, room);
      send(ws, { t: 'welcome', id, peers: [...room.peers.keys()], cfg: room.cfg,
        host: room.peers.keys().next().value || id });
      room.peers.set(id, ws);
    } else if (room) {
      m.from = id;
      if (m.t === 'round' && id === room.peers.keys().next().value) room.cfg = m.cfg;
      if (m.to) { const p = room.peers.get(m.to); if (p) send(p, m); }
      else room.peers.forEach((p, k) => k !== id && send(p, m));
    }
  });
  ws.on('close', () => {
    if (!room) return;
    room.peers.delete(id);
    if (!room.peers.size) return rooms.delete(code);
    const host = room.peers.keys().next().value;
    room.peers.forEach(p => send(p, { t: 'leave', id, host }));
  });
});
server.listen(process.env.PORT || 3000, () => console.log('Monke horror server running'));
