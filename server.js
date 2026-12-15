// Kerala 28 table server.
// Each table is a room named by its code. Every player in a room has a small
// "presence" object; the server shares everyone's presence with the whole room.
// The table's host phone runs the game and publishes the game state in its presence;
// other phones publish their moves in theirs.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_MSG = 16 * 1024;         // bytes per message (room for small player photos)
const MAX_PER_ROOM = 8;            // 4 players + a few reconnects
const GRACE_MS = +process.env.GRACE_MS || 30 * 1000; // keep a dropped player's seat this long
const ROOM_RE = /^[a-z0-9][a-z0-9_.-]{0,47}$/;
const PEER_RE = /^[a-z0-9]{4,24}$/;

const rooms = new Map(); // name -> Map(peer -> {ws, p, timer})

// Servers that help phones find each other for voice chat. Set ICE_SERVERS to a JSON array
// (for example with a TURN server) for players on strict mobile networks.
let ICE = [{ urls: 'stun:stun.l.google.com:19302' }];
try { if (process.env.ICE_SERVERS) ICE = JSON.parse(process.env.ICE_SERVERS); } catch { console.warn('ICE_SERVERS is not valid JSON; using the default'); }

function snapshot(room) {
  return JSON.stringify({ t: 'peers', peers: [...room].map(([peer, m]) => ({ peer, p: m.p })) });
}
function broadcast(name) {
  const room = rooms.get(name);
  if (!room) return;
  const msg = snapshot(room);
  for (const m of room.values()) if (m.ws && m.ws.readyState === 1) m.ws.send(msg);
}
function drop(name, peer) {
  const room = rooms.get(name);
  if (!room) return;
  room.delete(peer);
  if (!room.size) rooms.delete(name);
  else broadcast(name);
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain' });
  res.end(`Kerala 28 server is running. Tables open: ${rooms.size}\n`);
});
const wss = new WebSocketServer({ server, maxPayload: MAX_MSG });

wss.on('connection', ws => {
  let name = null, peer = null;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'join' && !name) {
      if (typeof m.room !== 'string' || !ROOM_RE.test(m.room) || typeof m.peer !== 'string' || !PEER_RE.test(m.peer)) return ws.close(1008, 'bad join');
      const room = rooms.get(m.room) || new Map();
      const existing = room.get(m.peer);
      if (!existing && room.size >= MAX_PER_ROOM) return ws.close(1008, 'table full');
      if (existing) { clearTimeout(existing.timer); if (existing.ws && existing.ws !== ws) existing.ws.terminate(); }
      name = m.room; peer = m.peer;
      room.set(peer, { ws, p: m.p && typeof m.p === 'object' ? m.p : (existing ? existing.p : {}), timer: null });
      rooms.set(name, room);
      ws.send(JSON.stringify({ t: 'hello', ice: ICE }));
      broadcast(name);
    } else if (m.t === 'list' && !name) {
      // The open public tables, for the "Online tables" screen.
      const tables = [];
      for (const [rn, room] of rooms) {
        if (!rn.startsWith('p28-')) continue;
        for (const mm of room.values()) {
          const p = mm.p, g = p && p.g;
          if (!mm.ws || !p || p.role !== 'host' || !p.pub || !g || !Array.isArray(g.seats)) continue;
          const people = g.seats.filter(x => x && !x.b).length;
          tables.push({ room: rn, people, open: 4 - people, ph: g.ph === 'lobby' ? 'lobby' : 'play', host: String(p.name || '').slice(0, 14) });
        }
        if (tables.length >= 30) break;
      }
      ws.send(JSON.stringify({ t: 'tables', tables }));
    } else if (m.t === 'find' && !name) {
      // "Play online with anyone": suggest an open public table (a free seat, or a seat a computer is playing).
      let best = null, bestScore = -1;
      for (const [rn, room] of rooms) {
        if (!rn.startsWith('p28-') || room.size >= MAX_PER_ROOM) continue;
        for (const mm of room.values()) {
          const p = mm.p, g = p && p.g;
          if (!mm.ws || !p || p.role !== 'host' || !p.pub || !g || !Array.isArray(g.seats) || g.ph === 'end') continue;
          const open = g.seats.filter(x => !x || x.b).length;
          if (!open) continue;
          const score = (g.ph === 'lobby' ? 10 : 0) + (4 - open);
          if (score > bestScore) { bestScore = score; best = rn; }
        }
      }
      ws.send(JSON.stringify({ t: 'found', room: best }));
    } else if (m.t === 'p' && name) {
      const me = rooms.get(name)?.get(peer);
      if (!me || !m.p || typeof m.p !== 'object') return;
      me.p = m.p;
      broadcast(name);
    } else if (m.t === 'sig' && name && typeof m.to === 'string') {
      // Voice-chat setup messages, passed only to another player at the same table.
      const to = rooms.get(name)?.get(m.to);
      if (to && to.ws && to.ws.readyState === 1) to.ws.send(JSON.stringify({ t: 'sig', from: peer, d: m.d }));
    }
  });
  ws.on('close', () => {
    if (!name) return;
    const me = rooms.get(name)?.get(peer);
    if (!me || me.ws !== ws) return; // replaced by a reconnect
    me.ws = null;
    me.timer = setTimeout(() => drop(name, peer), GRACE_MS);
  });
});

// Find dead connections (phones that lost signal without closing).
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 15000);

server.listen(PORT, () => console.log(`Kerala 28 server on port ${PORT}`));
