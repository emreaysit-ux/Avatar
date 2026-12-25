// Crash Room server: sends the game page and passes messages between players in the same room.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PAGE = path.join(__dirname, 'index.html');
const MAX_IN_ROOM = 8;      // the game itself allows 6 players
const MAX_ROOMS_EACH = 3;   // rooms one player can be in, besides the lobby
const MAX_PLAYERS = 300;
const NAME = /^cr-[a-z]{6}$/;

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/healthz') { res.writeHead(200); return res.end('ok'); }
  if (url !== '/' && url !== '/index.html') { res.writeHead(404); return res.end('Not found'); }
  fs.readFile(PAGE, (err, page) => {
    if (err) { res.writeHead(500); return res.end('index.html is missing next to server.js'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    res.end(page);
  });
});

const rooms = new Map([['lobby', new Map()]]); // room name -> Map(player id -> { ws, state })
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });

const send = (ws, msg) => { if (ws.readyState === 1) ws.send(typeof msg === 'string' ? msg : JSON.stringify(msg)); };
const list = room => [...room].map(([id, p]) => [id, p.state]);

function tell(name, from, msg) {
  const room = rooms.get(name);
  if (!room) return;
  const text = JSON.stringify(msg);
  // skip a player whose connection is far behind; the next update replaces this one anyway
  for (const [id, p] of room) if (id !== from && p.ws.bufferedAmount < 256 * 1024) send(p.ws, text);
}

function leave(name, id) {
  const room = rooms.get(name);
  if (!room || !room.delete(id)) return;
  tell(name, id, { t: 'l', r: name, p: id });
  if (!room.size && name !== 'lobby') rooms.delete(name);
}

wss.on('connection', ws => {
  if (wss.clients.size > MAX_PLAYERS) return ws.close(1013, 'Server is full');
  const id = crypto.randomBytes(8).toString('hex');
  const mine = new Set(['lobby']);
  let budget = 120;
  const refill = setInterval(() => { budget = Math.min(120, budget + 60); }, 1000);
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });

  send(ws, { t: 'hi', peer: id, ps: list(rooms.get('lobby')) });
  rooms.get('lobby').set(id, { ws, state: {} });
  tell('lobby', id, { t: 'p', r: 'lobby', p: id, d: {} });

  ws.on('message', data => {
    if (budget-- <= 0) return;
    let m;
    try { m = JSON.parse(data); } catch { return; }
    if (!m || typeof m.r !== 'string') return;
    if (m.t === 'j' && NAME.test(m.r) && !mine.has(m.r)) {
      const room = rooms.get(m.r) || new Map();
      if (room.size >= MAX_IN_ROOM || mine.size > MAX_ROOMS_EACH) return send(ws, { t: 'full', r: m.r });
      rooms.set(m.r, room);
      send(ws, { t: 'j', r: m.r, ps: list(room) });
      room.set(id, { ws, state: {} });
      mine.add(m.r);
      tell(m.r, id, { t: 'p', r: m.r, p: id, d: {} });
    } else if (m.t === 'p' && mine.has(m.r) && m.d && typeof m.d === 'object' && !Array.isArray(m.d)) {
      rooms.get(m.r).get(id).state = m.d;
      tell(m.r, id, { t: 'p', r: m.r, p: id, d: m.d });
    } else if (m.t === 'l' && m.r !== 'lobby' && mine.delete(m.r)) {
      leave(m.r, id);
    }
  });
  ws.on('error', () => {});
  ws.on('close', () => { clearInterval(refill); for (const name of mine) leave(name, id); });
});

// drop players whose device vanished without saying goodbye
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 10000);

server.listen(PORT, '0.0.0.0', () => console.log('Crash Room is running on port ' + PORT));
