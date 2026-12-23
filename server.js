// Kerala 28 table server.
// Each table is a room named by its code. Every player in a room has a small
// "presence" object; the server shares everyone's presence with the whole room.
// The table's host phone runs the game and publishes the game state in its presence;
// other phones publish their moves in theirs.
const http = require('http');
const crypto = require('crypto');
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

// A host counts as present only if its app showed activity recently (not asleep in the background).
const AWAKE_MS = +process.env.AWAKE_MS || 30 * 1000;
const awake = mm => Date.now() - (mm.at || 0) < AWAKE_MS;
function snapshot(room) {
  return JSON.stringify({ t: 'peers', peers: [...room].map(([peer, m]) => ({ peer, p: m.p, st: m.ws ? (m.st || '') : 'off' })) });
}
// A player's connection: '' fine, 'off' lost (the seat is held for a while), 'zz' the app stopped answering (asleep in the
// background). The table is told at once, so the game does not wait for that player.
function setSt(name, peer, st) {
  const room = rooms.get(name), me = room && room.get(peer);
  if (!me || (me.st || '') === st) return;
  me.st = st;
  const msg = JSON.stringify({ t: 'st', peer, s: st });
  for (const [pid, mm] of room) if (pid !== peer && mm.ws && mm.ws.readyState === 1 && mm.v2) mm.ws.send(msg);
}
setInterval(() => {
  const now = Date.now();
  for (const [rn, room] of rooms) for (const [peer, m] of room) if (m.ws && m.hb && now - m.at > 17000) setSt(rn, peer, 'zz');
}, 4000).unref();
function broadcast(name) {
  const room = rooms.get(name);
  if (!room) return;
  const msg = snapshot(room);
  for (const m of room.values()) if (m.ws && m.ws.readyState === 1) m.ws.send(msg);
}
function drop(name, peer) {
  const room = rooms.get(name);
  if (!room) return;
  room.delete(peer); sessEnd(name, peer);
  if (!room.size) { rooms.delete(name); lastPh.delete(name); holds.delete(name); }
  else broadcast(name);
}

// ---------- admin page: /admin (password = the ADMIN_KEY setting on Render) ----------
const ADMIN_KEY = process.env.ADMIN_KEY || '';
const STARTED = Date.now();
const S = { conns: 0, peak: 0, peakAt: 0, deals: 0, matches: 0, tables: 0, day: '', today: new Set(), all: new Set() };
const lastPh = new Map();
const reports = []; // player reports from the app, newest first (kept until the server restarts) // room -> last game phase seen from its host
function seen(peer) {
  const d = new Date().toISOString().slice(0, 10);
  if (S.day !== d) { S.day = d; S.today = new Set(); }
  S.today.add(peer); if (S.all.size < 100000) S.all.add(peer);
}
// ---------- player history for the admin page ----------
// One row per player visit to a table: name, table, when they came and left, deals played. Kept in memory for 30 days
// (at most 5000 rows); with DATA_DIR set (a Render disk) it is also saved to a file, so it survives restarts.
const SESS_MAX = 5000, SESS_DAYS = 30, sessions = [], liveS = new Map(); // room|peer -> row
const HOURS = []; // {t, on, play}: players online and at tables, every 5 minutes, 7 days
let sessN = 0;
const sname = x => String(x == null ? '' : x).replace(/[\u0000-\u001f]/g, '').slice(0, 14);
function sessTouch(room, peer, p) {
  if (!/^[pt]28-/.test(room) || !p || typeof p !== 'object') return;
  const k = room + '|' + peer; let r = liveS.get(k);
  if (!r) {
    if (!p.name) return;
    r = { id: ++sessN, name: sname(p.name), pid: typeof p.pid === 'string' ? p.pid.slice(0, 12) : '', table: room.slice(4).toUpperCase(), pub: room.startsWith('p28-') ? 1 : 0, start: Date.now(), end: 0, deals: 0, app: p.dv ? 1 : 0, host: 0 };
    sessions.push(r); liveS.set(k, r);
    while (sessions.length > SESS_MAX) sessions.shift();
  }
  if (p.name && sname(p.name) !== r.name) r.name = sname(p.name);
  if (p.role === 'host') r.host = 1;
  if (p.dv) r.app = 1;
}
function sessEnd(room, peer) { const k = room + '|' + peer, r = liveS.get(k); if (r) { r.end = Date.now(); liveS.delete(k); } }
function sessDeal(room, g) {
  // a deal finished: every real player at that table played one more deal
  const ids = new Set((Array.isArray(g.seats) ? g.seats : []).filter(x => x && !x.b && x.id).map(x => String(x.id)));
  for (const [k, r] of liveS) if (k.startsWith(room + '|') && ids.has(r.pid)) r.deals++;
}
const DATA_FILE = process.env.DATA_DIR ? require('path').join(process.env.DATA_DIR, 'kerala28-admin.json') : '';
function saveHist() {
  if (!DATA_FILE) return;
  try { require('fs').writeFileSync(DATA_FILE + '.tmp', JSON.stringify({ sessions, HOURS, sessN })); require('fs').renameSync(DATA_FILE + '.tmp', DATA_FILE); } catch (e) { console.warn('could not save admin history:', e.message); }
}
try {
  if (DATA_FILE) {
    const d = JSON.parse(require('fs').readFileSync(DATA_FILE, 'utf8'));
    // a visit still open when the server stopped ends at the last time it was seen
    for (const r of d.sessions || []) { if (!r.end) r.end = r.start; sessions.push(r); }
    for (const h of d.HOURS || []) HOURS.push(h);
    sessN = d.sessN || sessions.length;
  }
} catch (_) {}
setInterval(() => {
  const now = Date.now(), old = now - SESS_DAYS * 864e5;
  while (sessions.length && sessions[0].start < old && sessions[0].end) sessions.shift();
  let play = 0; for (const [rn, room] of rooms) if (/^[pt]28-/.test(rn)) for (const m of room.values()) if (m.ws) play++;
  HOURS.push({ t: now, on: online(), play });
  while (HOURS.length && HOURS[0].t < now - 7 * 864e5) HOURS.shift();
  saveHist();
}, 5 * 60 * 1000).unref();

// ---------- Player accounts: "Continue with Google" ----------
// A player who signs in keeps their name, picture, stats and friends on any phone.
// We keep only: the Google account number (not the email), the first name, and the game's own saved data.
// GOOGLE_CLIENT_ID is the "Web application" client ID from Google Cloud (public, not a secret).
// Accounts are saved to a file only when DATA_DIR (a Render disk) is set; without it they are lost on restart.
const GOOGLE_IDS = String(process.env.GOOGLE_CLIENT_ID || '').split(',').map(x => x.trim()).filter(Boolean);
const ACC_FILE = process.env.DATA_DIR ? require('path').join(process.env.DATA_DIR, 'kerala28-accounts.json') : '';
const ACC_MAX = 40000; // biggest saved data per player (bytes)
let accounts = new Map(), accSecret = process.env.ACCOUNT_SECRET || '', accDirty = false;
try {
  if (ACC_FILE) { const d = JSON.parse(require('fs').readFileSync(ACC_FILE, 'utf8')); accounts = new Map(Object.entries(d.a || {})); if (!accSecret) accSecret = d.k || ''; }
} catch (_) {}
if (!accSecret) accSecret = crypto.randomBytes(32).toString('hex');
function saveAcc() {
  if (!ACC_FILE || !accDirty) return; accDirty = false;
  try { const fs = require('fs'); fs.writeFileSync(ACC_FILE + '.tmp', JSON.stringify({ k: accSecret, a: Object.fromEntries(accounts) })); fs.renameSync(ACC_FILE + '.tmp', ACC_FILE); }
  catch (e) { console.warn('could not save accounts', e.message); }
}
setInterval(saveAcc, 15000).unref();
// The game's own sign-in token (kept on the phone): account key and time, signed with accSecret. Lasts a year.
const accSign = k => { const b = Buffer.from(JSON.stringify({ k, t: Date.now() })).toString('base64url'); return b + '.' + crypto.createHmac('sha256', accSecret).update(b).digest('base64url'); };
function accCheck(tok) {
  const [b, sig] = String(tok || '').split('.'); if (!b || !sig) return '';
  const want = crypto.createHmac('sha256', accSecret).update(b).digest('base64url');
  if (sig.length !== want.length || !crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(want))) return '';
  try { const x = JSON.parse(Buffer.from(b, 'base64url').toString()); return Date.now() - x.t < 366 * 864e5 && accounts.has(x.k) ? x.k : ''; } catch (_) { return ''; }
}
// Google's sign-in token is checked here: Google's signature, our client ID, not expired.
let gCerts = { keys: [], at: 0 };
async function googleKeys(force) {
  if (!force && gCerts.keys.length && Date.now() - gCerts.at < 3600e3) return gCerts.keys;
  const r = await fetch('https://www.googleapis.com/oauth2/v3/certs'); const j = await r.json();
  gCerts = { keys: j.keys || [], at: Date.now() }; return gCerts.keys;
}
async function googleCheck(idt) {
  const parts = String(idt || '').split('.'); if (parts.length !== 3) throw new Error('bad token');
  const head = JSON.parse(Buffer.from(parts[0], 'base64url').toString()), body = JSON.parse(Buffer.from(parts[1], 'base64url').toString());
  if (head.alg !== 'RS256') throw new Error('bad token');
  let jwk = (await googleKeys()).find(k => k.kid === head.kid); if (!jwk) jwk = (await googleKeys(true)).find(k => k.kid === head.kid);
  if (!jwk) throw new Error('unknown key');
  const ok = crypto.verify('RSA-SHA256', Buffer.from(parts[0] + '.' + parts[1]), crypto.createPublicKey({ key: jwk, format: 'jwk' }), Buffer.from(parts[2], 'base64url'));
  if (!ok) throw new Error('bad signature');
  if (!['accounts.google.com', 'https://accounts.google.com'].includes(body.iss)) throw new Error('bad issuer');
  if (!GOOGLE_IDS.includes(body.aud)) throw new Error('not our app');
  if (!(body.exp * 1000 > Date.now() - 60000)) throw new Error('expired');
  if (!body.sub) throw new Error('no account');
  return { sub: String(body.sub), name: String(body.given_name || body.name || '').slice(0, 14) };
}
function readJson(req, max) {
  return new Promise((ok, no) => { let n = 0; const b = [];
    req.on('data', c => { n += c.length; if (n > max) { no(new Error('too big')); req.destroy(); } else b.push(c); });
    req.on('end', () => { try { ok(JSON.parse(Buffer.concat(b).toString() || '{}')); } catch (e) { no(e); } }); req.on('error', no); });
}
const apiOut = (res, code, obj) => { res.writeHead(code, { 'content-type': 'application/json', 'cache-control': 'no-store', 'access-control-allow-origin': '*' }); res.end(JSON.stringify(obj)); };
async function accountApi(req, res, path) {
  if (req.method === 'OPTIONS') { res.writeHead(204, { 'access-control-allow-origin': '*', 'access-control-allow-methods': 'POST, GET', 'access-control-allow-headers': 'content-type', 'access-control-max-age': '86400' }); return res.end(); }
  if (path === '/api/config') return apiOut(res, 200, { google: GOOGLE_IDS[0] || '', kept: !!ACC_FILE, fest: process.env.FESTIVAL_DATES || '' });
  if (req.method !== 'POST') return apiOut(res, 405, { err: 'post' });
  let q; try { q = await readJson(req, ACC_MAX + 4000); } catch (_) { return apiOut(res, 400, { err: 'bad request' }); }
  if (path === '/api/login') {
    if (!GOOGLE_IDS.length) return apiOut(res, 503, { err: 'Google sign-in is not set up yet' });
    let g; try { g = await googleCheck(q.google); } catch (e) { return apiOut(res, 401, { err: 'Google sign-in failed: ' + e.message }); }
    const k = 'g:' + g.sub, a = accounts.get(k), now = Date.now();
    if (a) { a.l = now; accDirty = true; return apiOut(res, 200, { tok: accSign(k), name: a.n || g.name, data: a.d || null, t: a.t || 0 }); }
    accounts.set(k, { n: g.name, c: now, l: now, t: 0, d: null }); accDirty = true; S.accNew = (S.accNew || 0) + 1;
    return apiOut(res, 200, { tok: accSign(k), name: g.name, data: null, t: 0, fresh: 1 });
  }
  const k = accCheck(q.tok); if (!k) return apiOut(res, 401, { err: 'signed out' });
  const a = accounts.get(k);
  if (path === '/api/load') { a.l = Date.now(); accDirty = true; return apiOut(res, 200, { data: a.d || null, t: a.t || 0, name: a.n }); }
  if (path === '/api/save') {
    const d = typeof q.data === 'string' ? q.data : '';
    if (!d || d.length > ACC_MAX) return apiOut(res, 400, { err: 'too big' });
    a.d = d; a.t = Date.now(); a.l = a.t; accDirty = true; return apiOut(res, 200, { ok: 1, t: a.t });
  }
  if (path === '/api/delete') { accounts.delete(k); accDirty = true; saveAcc(); return apiOut(res, 200, { ok: 1 }); }
  return apiOut(res, 404, { err: 'unknown' });
}
process.on('SIGTERM', () => { const now = Date.now(); for (const r of liveS.values()) r.end = now; saveHist(); accDirty = true; saveAcc(); process.exit(0); });

function trackGame(room, p) {
  const ph = p && p.role === 'host' && p.g && p.g.ph;
  if (!ph) return;
  const was = lastPh.get(room);
  if (ph !== was) {
    if (ph === 'done' || ph === 'end') { S.deals++; if (was !== 'done' && was !== 'end') sessDeal(room, p.g); }
    if (ph === 'end') S.matches++;
    lastPh.set(room, ph);
  }
}
function online() { let n = 0; for (const ws of wss.clients) if (ws.readyState === 1) n++; return n; }
function adminData() {
  const tables = [];
  let players = 0;
  for (const [rn, room] of rooms) {
    const people = [...room.values()];
    const host = people.find(m => m.p && m.p.role === 'host');
    const g = host && host.p.g;
    const seats = g && Array.isArray(g.seats) ? g.seats.map(x => x ? { n: String(x.n || '').slice(0, 14), cpu: !!x.b } : null) : [];
    const connected = people.filter(m => m.ws).length;
    players += connected;
    tables.push({
      code: rn.replace(/^[pt]28-/, '').toUpperCase(), pub: rn.startsWith('p28-'),
      host: host ? String(host.p.name || '').slice(0, 14) : '', connected, away: people.length - connected,
      ph: g ? g.ph : 'waiting', score: g && Array.isArray(g.sc) ? g.sc.slice(0, 2) : null, seats,
    });
  }
  return {
    now: Date.now(), up: Date.now() - STARTED, online: online(), players, tables,
    peak: S.peak, peakAt: S.peakAt, conns: S.conns, today: S.today.size, all: S.all.size,
    deals: S.deals, matches: S.matches, tablesMade: S.tables, reports: reports.slice(0, 50),
    sessions: sessions.slice(-1500).reverse(),
    hours: HOURS, saved: !!DATA_FILE, accounts: accounts.size, accNew: S.accNew || 0, google: GOOGLE_IDS.length > 0,
  };
}
function keyOk(k) {
  if (!ADMIN_KEY || typeof k !== 'string') return false;
  const a = crypto.createHash('sha256').update(k).digest(), b = crypto.createHash('sha256').update(ADMIN_KEY).digest();
  return crypto.timingSafeEqual(a, b);
}
const ADMIN_HTML = `<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Kerala 28 admin</title><style>
body{margin:0;font:15px system-ui,sans-serif;background:#2a0610;color:#fbf5e4}
header{padding:14px 18px;background:linear-gradient(#7a1428,#3a0612);border-bottom:3px solid #d4a72c;display:flex;align-items:center;gap:12px}
h1{margin:0;font-size:22px}h1 b{color:#f1d27a}
main{padding:16px;max-width:1000px;margin:auto}
.k{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin-bottom:18px}
.k div{background:#fbf5e4;color:#2a1f0c;border-radius:14px;padding:12px 14px;border:3px solid #d4a72c}
.k b{display:block;font-size:30px;line-height:1.1}.k span{font-size:13px;color:#6b5a3a}
table{width:100%;border-collapse:collapse;background:#fbf5e4;color:#2a1f0c;border-radius:14px;overflow:hidden}
th,td{padding:8px 10px;text-align:left;border-bottom:1px solid #e0d2ac;vertical-align:top}th{background:#ecdfb8;font-size:13px}
.pub{background:#2e9e4f;color:#fff;border-radius:8px;padding:1px 7px;font-size:12px}.prv{background:#555;color:#fff;border-radius:8px;padding:1px 7px;font-size:12px}
.cpu{color:#8a7a5a}.empty{color:#b0a080}
form{max-width:340px;margin:60px auto;background:#fbf5e4;color:#2a1f0c;padding:20px;border-radius:16px;border:3px solid #d4a72c}
input,button{font:inherit;padding:10px;border-radius:10px;border:1px solid #b0a080;width:100%;box-sizing:border-box;margin-top:8px}
button{background:#c62828;color:#fff;border:0;font-weight:700}
#st{margin-left:auto;font-size:13px;opacity:.85}.err{color:#c62828}
h2{margin:26px 0 8px;font-size:19px;color:#f1d27a}
.bars{display:flex;align-items:flex-end;gap:3px;height:150px;background:#fbf5e4;border-radius:14px;padding:12px 10px 0;border:3px solid #d4a72c}
.bars div{flex:1;display:flex;flex-direction:column;align-items:center;justify-content:flex-end;height:100%;min-width:0}
.bars i{display:block;width:100%;background:#c9971c;border-radius:4px 4px 0 0;min-height:2px}
.bars b{font-size:11px;color:#2a1f0c;margin-bottom:2px}.bars span{font-size:10px;color:#6b5a3a;padding:3px 0 4px;white-space:nowrap}
.tools{display:flex;gap:8px;flex-wrap:wrap;margin:6px 0 10px}.tools input,.tools select{width:auto;flex:1;min-width:150px;margin:0;background:#fbf5e4}
.tabs{display:flex;gap:6px;margin-bottom:8px}.tabs button{width:auto;margin:0;padding:7px 14px;background:#5a1020;border:2px solid #d4a72c}.tabs button.on{background:#d4a72c;color:#2a1f0c}
.now{background:#2e9e4f;color:#fff;border-radius:8px;padding:1px 7px;font-size:12px;white-space:nowrap}
.dev{font-size:12px;color:#6b5a3a}.note{font-size:13px;opacity:.75}
</style></head><body><header><h1>Kerala 28 <b>admin</b></h1><span id="st"></span></header><main><div id="m"></div><div id="hist" hidden>
<h2>Players online by hour · last 24 hours</h2><div class="bars" id="hrs"></div>
<h2>Last 7 days</h2><div id="days"></div>
<h2>Player history</h2>
<div class="tools"><input id="q" type="search" placeholder="Search a player name" autocomplete="off"><select id="when"><option value="all">Last 30 days</option><option value="today">Today</option><option value="now">Playing now</option></select></div>
<div class="tabs"><button id="tP" class="on">By player</button><button id="tV">Each visit</button></div>
<div id="ss"></div><p class="note" id="hnote"></p></div></main>
<script>
const m=document.getElementById('m'),st=document.getElementById('st');let key=sessionStorage.getItem('k28admin')||'';
const esc=s=>String(s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const dur=ms=>{const m=Math.floor(ms/60000);return m<60?m+' min':Math.floor(m/60)+' h '+(m%60)+' min'};
const PH={lobby:'Waiting for players',bid:'Bidding',trump:'Choosing trump',play:'Playing',ask:'Asking trump',trick:'Playing',done:'Deal finished',end:'Match finished',waiting:'Starting'};
function login(msg){m.innerHTML='<form id="f"><b>Admin password</b><p class="err">'+(msg||'')+'</p><input id="k" type="password" autocomplete="current-password" placeholder="ADMIN_KEY"><button>Open</button></form>';
 document.getElementById('f').onsubmit=e=>{e.preventDefault();key=document.getElementById('k').value;sessionStorage.setItem('k28admin',key);load()}}
async function load(){
 if(!key)return login();
 let r;try{r=await fetch('admin/data',{headers:{'x-admin-key':key},cache:'no-store'})}catch(e){st.textContent='Offline, retrying…';return}
 if(r.status===401){key='';sessionStorage.removeItem('k28admin');return login('Wrong password')}
 if(r.status===503)return m.innerHTML='<p>Admin page is off. Add ADMIN_KEY in Render → Environment.</p>';
 const d=await r.json();D=d;setTimeout(hist,0);st.textContent='Updated '+new Date(d.now).toLocaleTimeString()+' · server up '+dur(d.up);
 const K=(v,l)=>'<div><b>'+v+'</b><span>'+l+'</span></div>';
 const rows=d.tables.map(t=>'<tr><td><b>'+esc(t.code)+'</b><br>'+(t.pub?'<span class="pub">Public</span>':'<span class="prv">Private</span>')+'</td><td>'+esc(t.host||'—')+'</td><td>'+(PH[t.ph]||esc(t.ph))+(t.score?'<br><small>Score '+t.score[0]+' – '+t.score[1]+'</small>':'')+'</td><td>'+[0,1,2,3].map(i=>{const s=t.seats[i];return s?(s.cpu?'<span class="cpu">'+esc(s.n)+' (CPU)</span>':esc(s.n)):'<span class="empty">empty</span>'}).join('<br>')+'</td><td>'+t.connected+(t.away?' <small>(+'+t.away+' reconnecting)</small>':'')+'</td></tr>').join('');
 m.innerHTML='<div class="k">'+K(d.online,'Online now')+K(d.players,'At tables now')+K(d.tables.length,'Tables open')+K(d.tables.filter(t=>t.pub).length,'Public tables')+K(d.today,'Players today')+K(d.all,'Players since restart')+K(d.peak,'Most online at once')+K(d.deals,'Deals played')+K(d.matches,'Matches finished')+K(d.tablesMade,'Tables created')+'</div>'+
 (d.tables.length?'<table><tr><th>Table</th><th>Host</th><th>Stage</th><th>Seats</th><th>Phones</th></tr>'+rows+'</table>':'<p>No tables open right now.</p>')+
 '<h2>Player reports</h2>'+(d.reports&&d.reports.length?'<table><tr><th>When</th><th>Reported player</th><th>By</th><th>Table</th><th>Their last messages</th></tr>'+d.reports.map(r=>'<tr><td>'+new Date(r.at).toLocaleString()+'</td><td><b>'+esc(r.who)+'</b></td><td>'+esc(r.by)+'</td><td>'+esc(r.table)+'</td><td>'+(r.msgs.length?r.msgs.map(esc).join('<br>'):'<span class="empty">none</span>')+'</td></tr>').join('')+'</table>':'<p>No reports.</p>')+
 '<p style="font-size:13px;opacity:.75">Counts start again when the server restarts (the free Render plan sleeps after 15 minutes without players).</p>';
}
let D=null,tab='P';
const IST={timeZone:'Asia/Kolkata'};
const tm=t=>new Date(t).toLocaleString('en-IN',Object.assign({day:'numeric',month:'short',hour:'numeric',minute:'2-digit'},IST));
const dkey=t=>new Date(t).toLocaleDateString('en-CA',IST);
const len=r=>Math.max(0,(r.end||Date.now())-r.start);
const hm=ms=>{const m=Math.round(ms/60000);return m<1?'under 1 min':m<60?m+' min':Math.floor(m/60)+' h '+(m%60)+' min'};
const who=r=>r.pid||('n:'+r.name);
function hist(){
 const d=D;if(!d||!d.sessions)return;document.getElementById('hist').hidden=false;
 // by hour: the most players online in each of the last 24 hours (India time)
 const now=Date.now(),H=3600000,start=Math.floor(now/H)*H-23*H,b=[];
 for(let i=0;i<24;i++)b.push({t:start+i*H,v:0});
 for(const h of d.hours||[]){const i=Math.floor((h.t-start)/H);if(i>=0&&i<24)b[i].v=Math.max(b[i].v,h.on)}
 b[23].v=Math.max(b[23].v,d.online);const mx=Math.max(1,...b.map(x=>x.v));
 document.getElementById('hrs').innerHTML=b.map((x,i)=>'<div title="'+tm(x.t)+': '+x.v+' online"><b>'+(x.v||'')+'</b><i style="height:'+Math.round(x.v/mx*100)+'%"></i><span>'+(i%3===0?new Date(x.t).toLocaleTimeString('en-IN',Object.assign({hour:'numeric'},IST)).replace(' ',''):'&nbsp;')+'</span></div>').join('');
 // last 7 days
 const days={};for(const r of d.sessions){const k=dkey(r.start);const o=days[k]||(days[k]={p:new Set(),v:0,ms:0,dl:0,app:new Set()});o.p.add(who(r));o.v++;o.ms+=len(r);o.dl+=r.deals;if(r.app)o.app.add(who(r))}
 const ks=Object.keys(days).sort().reverse().slice(0,7);
 document.getElementById('days').innerHTML=ks.length?'<table><tr><th>Day</th><th>Players</th><th>Visits</th><th>Time played</th><th>Deals</th><th>Using the app</th></tr>'+ks.map(k=>{const o=days[k];return '<tr><td>'+new Date(k+'T12:00:00').toLocaleDateString('en-IN',{weekday:'short',day:'numeric',month:'short'})+'</td><td><b>'+o.p.size+'</b></td><td>'+o.v+'</td><td>'+hm(o.ms)+'</td><td>'+o.dl+'</td><td>'+o.app.size+'</td></tr>'}).join('')+'</table>':'<p>No games yet.</p>';
 // player history
 const q=document.getElementById('q').value.trim().toLowerCase(),w=document.getElementById('when').value,today=dkey(now);
 const rows=d.sessions.filter(r=>(!q||r.name.toLowerCase().includes(q))&&(w==='all'||(w==='now'?!r.end:dkey(r.start)===today)));
 let html;
 if(tab==='P'){
  const P=new Map();for(const r of rows){const k=who(r);let o=P.get(k);if(!o){o={name:r.name,v:0,ms:0,dl:0,last:0,first:r.start,now:0,app:0,names:new Set()};P.set(k,o)}o.v++;o.ms+=len(r);o.dl+=r.deals;o.last=Math.max(o.last,r.end||now);o.first=Math.min(o.first,r.start);if(!r.end)o.now=1;if(r.app)o.app=1;o.names.add(r.name)}
  const ps=[...P.values()].sort((a,b)=>b.now-a.now||b.last-a.last).slice(0,300);
  html=ps.length?'<table><tr><th>Player</th><th>Last seen</th><th>Visits</th><th>Time played</th><th>Deals</th><th>First seen</th></tr>'+ps.map(o=>'<tr><td><b>'+esc(o.name)+'</b>'+(o.names.size>1?'<br><small class="dev">also: '+esc([...o.names].filter(n=>n!==o.name).join(', '))+'</small>':'')+'<br><span class="dev">'+(o.app?'App':'Browser')+'</span></td><td>'+(o.now?'<span class="now">Playing now</span>':tm(o.last))+'</td><td>'+o.v+'</td><td>'+hm(o.ms)+'</td><td>'+o.dl+'</td><td>'+tm(o.first)+'</td></tr>').join('')+'</table>':'<p>No players found.</p>';
 }else{
  const vs=rows.slice(0,400);
  html=vs.length?'<table><tr><th>Player</th><th>Came</th><th>Left</th><th>Time</th><th>Table</th><th>Deals</th></tr>'+vs.map(r=>'<tr><td><b>'+esc(r.name)+'</b>'+(r.host?' <small class="dev">(opened the table)</small>':'')+'<br><span class="dev">'+(r.app?'App':'Browser')+'</span></td><td>'+tm(r.start)+'</td><td>'+(r.end?tm(r.end):'<span class="now">Playing now</span>')+'</td><td>'+hm(len(r))+'</td><td>'+esc(r.table)+' '+(r.pub?'<span class="pub">Public</span>':'<span class="prv">Private</span>')+'</td><td>'+r.deals+'</td></tr>').join('')+'</table>'+(rows.length>400?'<p class="note">Showing the newest 400 of '+rows.length+' visits. Search a name to find older ones.</p>':''):'<p>No visits found.</p>';
 }
 document.getElementById('ss').innerHTML=html;
 document.getElementById('hnote').textContent='Times are India time. The history keeps the last 30 days'+(d.saved?'.':', but starts again when the server restarts or is updated (add a Render disk and set DATA_DIR to keep it).'); document.getElementById('hnote').textContent+=' Google accounts: '+(d.google?d.accounts+' saved'+(d.accNew?' ('+d.accNew+' new since the server started)':''):'sign-in not set up (GOOGLE_CLIENT_ID)')+'.';
}
document.getElementById('q').oninput=hist;document.getElementById('when').onchange=hist;
document.getElementById('tP').onclick=()=>{tab='P';document.getElementById('tP').className='on';document.getElementById('tV').className='';hist()};
document.getElementById('tV').onclick=()=>{tab='V';document.getElementById('tV').className='on';document.getElementById('tP').className='';hist()};
load();setInterval(()=>{if(key)load()},5000);
</script></body></html>`;

// ---------- privacy policy: /privacy (the link for the Google Play listing) ----------
// Set PRIVACY_CONTACT on Render to the email address players can write to.
const esc = t => String(t).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' })[c]);
const PRIVACY_HTML = () => `<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Kerala 28 – Privacy policy</title><style>body{font:16px/1.6 system-ui,sans-serif;max-width:760px;margin:0 auto;padding:24px;color:#222}h1{color:#7a1230}h2{margin-top:28px;font-size:19px}</style></head><body>
<h1>Kerala 28 – Privacy policy</h1><p>Last updated: 23 December 2026</p>
<p>Kerala 28 is a card game. This policy explains what information the game uses and why. You can play without an account. Signing in with Google is optional. The game does not show ads or use analytics or tracking tools.</p>
<h2>Information kept only on your phone</h2>
<p>Your player name, your chosen picture (or a photo you pick from your phone), your settings, your game statistics (games played and won) and your last few chat messages are saved on your phone only. A player number identifies your phone, so that you get your seat back if your connection drops during a game and your friends can find you. Uninstalling the game, or clearing its data, deletes all of this (in the Android app the player number is made from the scrambled phone code below, so it comes back the same after a reinstall).</p>
<h2>Signing in with Google (optional)</h2>
<p>If you choose &quot;Continue with Google&quot;, Google tells the game server your Google account number and your first name. The server keeps your Google account number (to recognise you next time), your first name, and the game data you save to your account: your player name, picture or photo, player number, game statistics, friends list and friend requests. This lets you get your progress back on another phone or after reinstalling the game. The game does not keep your email address and cannot see your Google password, contacts or anything else in your Google account.</p>
<h2>Deleting your account</h2>
<p>You can delete your account at any time: in the game, open Profile and tap &quot;Delete account&quot; (tap it twice to confirm), or go to <a href="/delete-account">play.kerala28.in/delete-account</a>. Your account and everything saved in it are deleted from the server straight away. Game data on your own phone stays there until you clear the game&#39;s data or uninstall it. You can also sign out without deleting anything.</p>
<h2>Playing on Facebook</h2>
<p>Kerala 28 can also be played on Facebook and in Messenger (Facebook Instant Games). There, Facebook gives the game your public first name, which is used as your player name at the table, and the language of your Facebook app, which chooses whether the game opens in Malayalam or English. If you open the game from a Messenger chat, Facebook gives the game a number for that chat, used only to put the people from that chat at the same table. When you invite friends or share a result, Facebook shows you what will be sent and you choose who gets it. The game does not receive your friends list, your profile picture, your email address or anything you post on Facebook. To remove the game and its saved data from your Facebook account, go to Facebook Settings &gt; Apps and websites (or Instant Games) and remove Kerala 28. See also <a href="/delete-data">play.kerala28.in/delete-data</a>.</p>
<h2>One seat per phone</h2>
<p>So that one person cannot take two seats at the same table (and see their partner&#39;s cards), the game checks whether two players at a table are on the same phone. In the Android app it uses a scrambled code made from the phone&#39;s Android ID; in a web browser it uses a few details of the screen and graphics chip. Before anything leaves the phone, this code is scrambled again with the table code, so it is different at every table and cannot be used to follow you from one table to another. It is used only at the table you are playing at, for this check, is not saved by the server, and is not used for ads or analytics.</p>
<h2>Information shared when you play online</h2>
<p>When you join an online table, the game sends your player name, picture or photo, level and game statistics, your moves, and your chat messages to the other players at that table, through the Kerala 28 game server. The server passes this information on while the game is being played. It does not save your moves or chat messages.</p>
<p>So the game can be run well (how many people play, at what times, and to deal with reports), the server keeps a short play history: your player name, your player number, the table code, when you joined and left the table, how many deals you played, and whether you used the app or a web browser. Only the game&#39;s operator can see it. It is deleted after 30 days.</p>
<p>The server is hosted by DigitalOcean (digitalocean.com), in its data centre in Bangalore, India. Like any internet service, it receives your phone's IP address in order to connect. That address is used only to run the connection and is not stored by the game.</p>
<h2>Reports</h2>
<p>If a player reports another player for bad chat messages, the report (the two player names, the table code and the reported player's last few messages) is kept on the server so it can be reviewed. Reports are deleted when the server restarts, usually within a few days.</p>
<h2>What we do not collect</h2>
<p>Apart from the first name Google shares when you choose to sign in, the game does not collect your real name, email address, phone number, contacts, location, or payment information, and it does not sell or share information with advertisers or other companies.</p>
<h2>Children</h2>
<p>Kerala 28 is meant for players aged 13 and over. It is not directed at children under 13.</p>
<h2>Changes</h2>
<p>If this policy changes, the new version will be posted on this page with a new date.</p>
<h2>Contact</h2>
<p>${process.env.PRIVACY_CONTACT ? `For any privacy question or request, email <a href="mailto:${esc(process.env.PRIVACY_CONTACT)}">${esc(process.env.PRIVACY_CONTACT)}</a>.` : 'For any privacy question or request, message the Kerala 28 Facebook page or use the developer email address on the game&#39;s Google Play page.'}</p>
</body></html>`;

// ---------- /delete-account: delete a Google sign-in account from the web (the link Google Play asks for) ----------
const DELETE_HTML = () => `<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Kerala 28 – Delete your account</title><style>body{font:16px/1.6 system-ui,sans-serif;max-width:640px;margin:0 auto;padding:24px;color:#222}h1{color:#7a1230}#out{font-weight:700;margin-top:16px}button{font:inherit;padding:10px 18px;border-radius:10px;border:0;background:#7a1230;color:#fff;cursor:pointer}</style></head><body>
<h1>Delete your Kerala 28 account</h1>
<p>If you signed in to Kerala 28 with Google, you can delete your account here. This deletes, straight away and for good: your Google account number, your first name, and the game data saved to your account (player name, picture, player number, game statistics and friends).</p>
<p>You can also do this in the game: open <b>Profile</b> and tap <b>Delete account</b> twice.</p>
${GOOGLE_IDS.length ? `<p>Sign in with the same Google account to confirm it is yours:</p><div id="g"></div><p id="out"></p>
<script src="https://accounts.google.com/gsi/client" async onload="start()"></script>
<script>let idt='';function start(){google.accounts.id.initialize({client_id:${JSON.stringify(GOOGLE_IDS[0])},callback:r=>{idt=r.credential;ask()}});google.accounts.id.renderButton(document.getElementById('g'),{theme:'filled_blue',size:'large',text:'continue_with'})}
function ask(){const o=document.getElementById('out');o.innerHTML='Delete your Kerala 28 account? <button id="y">Delete my account</button>';document.getElementById('y').onclick=go}
async function go(){const o=document.getElementById('out');o.textContent='Deleting…';try{
 const r=await fetch('/api/login',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({google:idt})}).then(x=>x.json());if(!r.tok)throw 0;
 const d=await fetch('/api/delete',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({tok:r.tok})}).then(x=>x.json());if(!d.ok)throw 0;
 o.textContent='Your account has been deleted.'}catch(e){o.textContent='Something went wrong. Please try again.'}}</script>` : '<p>Sign-in with Google is not turned on, so there are no accounts to delete.</p>'}
<p>Questions: see the contact details in the <a href="/privacy">privacy policy</a>.</p>
</body></html>`;

// ---------- /delete-data: how to have your data deleted (the data deletion instructions URL Facebook asks for) ----------
const DELDATA_HTML = () => `<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Kerala 28 – Delete your data</title><style>body{font:16px/1.6 system-ui,sans-serif;max-width:680px;margin:0 auto;padding:24px;color:#222}h1{color:#7a1230}h2{margin-top:26px;font-size:19px}</style></head><body>
<h1>Delete your Kerala 28 data</h1>
<p>Kerala 28 keeps very little about you. This page explains what is kept and how to have it deleted.</p>
<h2>If you play on Facebook or in Messenger</h2>
<p>The game does not create an account for you. Your name, settings and game statistics are saved only on your own device. To remove them and the game's access to your Facebook account:</p>
<ol><li>Open Facebook and go to <b>Settings &amp; privacy &gt; Settings</b>.</li><li>Open <b>Apps and websites</b> (or <b>Instant Games</b>).</li><li>Find <b>Kerala 28</b> and choose <b>Remove</b>.</li></ol>
<h2>If you signed in with Google</h2>
<p>Delete your account at <a href="/delete-account">play.kerala28.in/delete-account</a>, or in the game: open <b>Profile</b> and tap <b>Delete account</b> twice. It is deleted from the server straight away.</p>
<h2>Play history and reports on the server</h2>
<p>To run the game, the server keeps a short play history (player name, player number, table code and times) for up to 30 days, and reports about bad chat messages until the server restarts (usually within a few days). Both are deleted automatically. To have them deleted sooner, ${process.env.PRIVACY_CONTACT ? `email <a href="mailto:${esc(process.env.PRIVACY_CONTACT)}">${esc(process.env.PRIVACY_CONTACT)}</a>` : 'message the Kerala 28 Facebook page'} with your player name, and they will be deleted within 7 days.</p>
<p>More details: <a href="/privacy">privacy policy</a>.</p>
</body></html>`;

// ---------- invite links: /t/CODE opens the game at that table, or the Play Store ----------
const APP_ID = 'com.kerala28.game';
// Android trusts links to this server only if the app's signing certificate is listed here.
// The first is the upload key; add Google Play's app signing key (Play Console > Test and release >
// App integrity > App signing) in the APP_CERTS setting, comma separated.
const CERTS = ['8D:F6:99:4A:30:96:7E:85:AC:AF:50:3E:2B:5A:35:47:84:12:4E:91:E1:8D:FE:7D:5F:EA:E5:EB:55:ED:AA:CE']
  .concat((process.env.APP_CERTS || '').split(',').map(x => x.trim().toUpperCase()).filter(x => /^([0-9A-F]{2}:){31}[0-9A-F]{2}$/.test(x)));
const ASSETLINKS = JSON.stringify([{ relation: ['delegate_permission/common.handle_all_urls'],
  target: { namespace: 'android_app', package_name: APP_ID, sha256_cert_fingerprints: [...new Set(CERTS)] } }]);
const IMG = {};
// ---------- the browser version of the game: / and /play (built by build-web.sh) ----------
const PLAY = {};
try {
  PLAY.raw = require('fs').readFileSync(require('path').join(__dirname, 'play.html'));
  PLAY.gz = require('zlib').gzipSync(PLAY.raw, { level: 9 });
  PLAY.etag = '"' + crypto.createHash('sha1').update(PLAY.raw).digest('hex').slice(0, 16) + '"';
} catch (_) {}
function sendPlay(req, res) {
  const h = { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache', etag: PLAY.etag, vary: 'Accept-Encoding',
    'x-frame-options': 'SAMEORIGIN', 'referrer-policy': 'strict-origin-when-cross-origin' };
  if (req.headers['if-none-match'] === PLAY.etag) { res.writeHead(304, h); return res.end(); }
  const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
  if (gz) h['content-encoding'] = 'gzip';
  res.writeHead(200, h);
  res.end(req.method === 'HEAD' ? undefined : gz ? PLAY.gz : PLAY.raw);
}
// ---------- the website: search-friendly pages in ./site (built by web-site/build.py) ----------
// Search Console: set GOOGLE_SITE_VERIFICATION (and BING_SITE_VERIFICATION) on Render to the code from the verification meta tag.
// When the app is live on Google Play, set PLAY_STORE_LIVE=1 to show the "Get it on Google Play" button.
const SITE = {};
const SITE_ROUTES = { '/': 'index.html', '/ml': 'ml.html', '/how-to-play': 'how-to-play.html', '/robots.txt': 'robots.txt', '/sitemap.xml': 'sitemap.xml' };
const TYPES = { html: 'text/html; charset=utf-8', txt: 'text/plain; charset=utf-8', xml: 'application/xml; charset=utf-8', jpg: 'image/jpeg', png: 'image/png' };
(function loadSite() {
  const fs = require('fs'), path = require('path'), zlib = require('zlib'), dir = path.join(__dirname, 'site');
  const vtag = (n, v) => v && /^[\w.-]{8,100}$/.test(v) ? `<meta name="${n}" content="${v}">` : '';
  const verify = vtag('google-site-verification', process.env.GOOGLE_SITE_VERIFICATION) + vtag('msvalidate.01', process.env.BING_SITE_VERIFICATION);
  const app = process.env.PLAY_STORE_LIVE === '1' ? `<a class="btn s" href="https://play.google.com/store/apps/details?id=com.kerala28.game">Get it on Google Play</a>` : '';
  const add = (route, file) => {
    let body; try { body = fs.readFileSync(path.join(dir, file)); } catch (_) { return; }
    const ext = file.split('.').pop();
    if (ext === 'html') body = Buffer.from(body.toString('utf8').replace('<!--VERIFY-->', verify).split('<!--APP-->').join(app));
    const text = ext !== 'jpg' && ext !== 'png';
    SITE[route] = { body, gz: text ? zlib.gzipSync(body, { level: 9 }) : null, type: TYPES[ext] || 'application/octet-stream',
      etag: '"' + crypto.createHash('sha1').update(body).digest('hex').slice(0, 16) + '"', cache: text ? 'public, max-age=600' : 'public, max-age=604800' };
  };
  for (const [r, f] of Object.entries(SITE_ROUTES)) add(r, f);
  try { for (const f of fs.readdirSync(path.join(dir, 'img'))) add('/img/' + f, 'img/' + f); } catch (_) {}
})();
function sendStatic(req, res, f, extra) {
  const h = Object.assign({ 'content-type': f.type, 'cache-control': f.cache, etag: f.etag, vary: 'Accept-Encoding' }, extra || {});
  if (req.headers['if-none-match'] === f.etag) { res.writeHead(304, h); return res.end(); }
  const gz = f.gz && /\bgzip\b/.test(req.headers['accept-encoding'] || '');
  if (gz) h['content-encoding'] = 'gzip';
  res.writeHead(200, h);
  res.end(req.method === 'HEAD' ? undefined : gz ? f.gz : f.body);
}
const CANON_HOST = process.env.CANON_HOST || 'play.kerala28.in';
for (const f of ['og.jpg', 'icon.png', 'icon-512.png']) { try { IMG[f] = require('fs').readFileSync(require('path').join(__dirname, f)); } catch (_) {} }
const playUrl = code => `https://play.google.com/store/apps/details?id=${APP_ID}${code ? '&referrer=' + encodeURIComponent('table=' + code) : ''}`;
const INVITE_HTML = (code, base, android) => {
  const link = `${base}/t/${code}`, store = playUrl(code), web = `/play?t=${code}`;
  const intent = `intent://${link.replace(/^https?:\/\//, '')}#Intent;scheme=https;package=${APP_ID};S.browser_fallback_url=${encodeURIComponent(store)};end`;
  return `<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Join my Kerala 28 table</title>
<meta property="og:title" content="Join my Kerala 28 table (${code})"><meta property="og:description" content="Tap to play 28, the classic Kerala card game, with me. Just for fun.">
<meta property="og:image" content="${base}/og.jpg"><meta property="og:image:width" content="1024"><meta property="og:image:height" content="500"><meta property="og:url" content="${link}"><meta name="twitter:card" content="summary_large_image">
<link rel="icon" href="/icon.png"><style>
body{margin:0;min-height:100vh;display:grid;place-items:center;font:17px/1.5 system-ui,sans-serif;color:#fff;background:radial-gradient(ellipse at 50% 30%,#b3133f,#3e0717)}
main{width:min(420px,92vw);text-align:center;padding:24px}img{width:120px;height:120px;border-radius:26px;box-shadow:0 8px 24px #0008}
h1{margin:14px 0 4px;font-size:26px}.code{display:inline-block;margin:8px 0 18px;padding:6px 18px;border-radius:12px;background:#2a0612;border:2px dashed #f1c84a;color:#f7dc7a;font-size:32px;font-weight:800;letter-spacing:.12em}
a.b{display:block;margin:10px 0;padding:14px;border-radius:14px;font-weight:800;text-decoration:none}.p{background:linear-gradient(#fff3b0,#e0a91a);color:#3a2500}.s{border:2px solid #f1c84a;color:#f7dc7a}
small{display:block;margin-top:16px;opacity:.75}</style></head><body><main>
<img src="/icon.png" alt="Kerala 28"><h1>Join my Kerala 28 table</h1><div>എന്റെ 28 മേശയിലേക്ക് വരൂ</div><div class="code">${code}</div>
${android ? `<a class="b p" href="${intent}">Open Kerala 28 and join</a><a class="b s" href="${web}">Play in the browser</a><a class="b s" href="${store}">Get Kerala 28 on Google Play</a>`
  : `<a class="b p" href="${web}">Play now in the browser</a><a class="b s" href="${store}">Get the Android app</a>`}
<small>${android ? 'New to the game? Install it, open it, and you will join this table automatically.' : 'Works on laptops, iPhones and tablets. No download needed.'} Or type the code ${code} in the game and tap “Join”.<br>Just for fun · No real money</small>
</main></body></html>`;
};

// A tiny service worker so Android browsers offer "Add to home screen". It does not cache anything: the game always loads fresh.
const SW_JS = "self.addEventListener('install',()=>self.skipWaiting());self.addEventListener('activate',e=>e.waitUntil(self.clients.claim()));self.addEventListener('fetch',()=>{});\n";
const MANIFEST = JSON.stringify({ id: '/play', name: 'Kerala 28', short_name: 'Kerala 28', description: 'Play 28, the classic Kerala card game, with friends.', start_url: '/play', scope: '/', display: 'fullscreen', orientation: 'landscape',
  background_color: '#3e0717', theme_color: '#7a0c2a', icons: [{ src: '/icon.png', sizes: '192x192', type: 'image/png' }, { src: '/icon-512.png', sizes: '512x512', type: 'image/png' }, { src: '/icon-512.png', sizes: '512x512', type: 'image/png', purpose: 'maskable' }] });
const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  // One address for Google: pages on the old onrender.com address move to play.kerala28.in (game connections are not affected).
  const reqHost = String(req.headers['x-forwarded-host'] || req.headers.host || '').toLowerCase();
  if (reqHost.endsWith('.onrender.com') && (req.method === 'GET' || req.method === 'HEAD') &&
      !/^\/(\.well-known\/|health$|admin\/data$)/.test(url.pathname)) {
    res.writeHead(301, { location: `https://${CANON_HOST}${url.pathname}${url.search}` });
    return res.end();
  }
  if (url.pathname.length > 1 && url.pathname.endsWith('/') && SITE[url.pathname.slice(0, -1)]) {
    res.writeHead(301, { location: url.pathname.slice(0, -1) + url.search }); return res.end();
  }
  if (url.pathname === '/.well-known/assetlinks.json') {
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'public, max-age=3600' });
    return res.end(ASSETLINKS);
  }
  const inv = /^\/t\/([A-Za-z0-9]{4})\/?$/.exec(url.pathname);
  if (inv) {
    const host = String(req.headers['x-forwarded-host'] || req.headers.host || '').replace(/[^a-z0-9.:-]/gi, '');
    const ua = req.headers['user-agent'] || '', code = inv[1].toUpperCase();
    // People go straight to the table. Link previews (WhatsApp, Facebook, Telegram…) still get the page with its picture.
    // Once the app is on Google Play, Android phones without the app see the page, to choose the app or the browser.
    const bot = /bot|crawler|spider|facebookexternalhit|whatsapp|telegram|slack|discord|twitter|linkedin|skype|preview/i.test(ua);
    if (!bot && !(process.env.PLAY_STORE_LIVE === '1' && /Android/i.test(ua))) {
      res.writeHead(302, { location: `/play?t=${code}`, 'cache-control': 'no-store', 'x-robots-tag': 'noindex' });
      return res.end();
    }
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store', 'x-frame-options': 'DENY', 'x-robots-tag': 'noindex' });
    return res.end(INVITE_HTML(inv[1].toUpperCase(), 'https://' + host, /Android/i.test(req.headers['user-agent'] || '')));
  }
  if (/^\/(og\.jpg|icon\.png|icon-512\.png)$/.test(url.pathname) && IMG[url.pathname.slice(1)]) {
    res.writeHead(200, { 'content-type': url.pathname.endsWith('.jpg') ? 'image/jpeg' : 'image/png', 'cache-control': 'public, max-age=86400' });
    return res.end(IMG[url.pathname.slice(1)]);
  }
  if (url.pathname === '/delete-account' || url.pathname === '/delete-account/') {
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' });
    return res.end(DELETE_HTML());
  }
  if (url.pathname === '/delete-data' || url.pathname === '/delete-data/') {
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'public, max-age=3600' });
    return res.end(DELDATA_HTML());
  }
  if (url.pathname === '/privacy' || url.pathname === '/privacy/') {
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'public, max-age=3600' });
    return res.end(PRIVACY_HTML());
  }
  if (url.pathname === '/admin' || url.pathname === '/admin/') {
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store', 'x-frame-options': 'DENY', 'referrer-policy': 'no-referrer', 'x-robots-tag': 'noindex' });
    return res.end(ADMIN_HTML);
  }
  if (url.pathname.startsWith('/api/')) { accountApi(req, res, url.pathname).catch(e => { try { apiOut(res, 500, { err: 'server error' }); } catch (_) {} }); return; }
  if (url.pathname === '/admin/data') {
    if (!ADMIN_KEY) { res.writeHead(503, { 'content-type': 'text/plain' }); return res.end('ADMIN_KEY is not set'); }
    if (!keyOk(req.headers['x-admin-key'])) { res.writeHead(401, { 'content-type': 'text/plain' }); return res.end('no'); }
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
    return res.end(JSON.stringify(adminData()));
  }
  // The Android app: from Google Play once it is live there (PLAY_STORE_LIVE=1), until then the latest APK file.
  if (url.pathname === '/download' || url.pathname === '/download/') {
    if (process.env.PLAY_STORE_LIVE === '1') { res.writeHead(302, { location: 'https://play.google.com/store/apps/details?id=com.kerala28.game' }); return res.end(); }
    const fs = require('fs'), f = require('path').join(__dirname, 'Kerala28.apk');
    let st; try { st = fs.statSync(f); } catch (_) { res.writeHead(404, { 'content-type': 'text/plain' }); return res.end('The app download is not available yet.\n'); }
    res.writeHead(200, { 'content-type': 'application/vnd.android.package-archive', 'content-length': st.size,
      'content-disposition': 'attachment; filename="Kerala28.apk"', 'cache-control': 'public, max-age=300' });
    if (req.method === 'HEAD') return res.end();
    return fs.createReadStream(f).pipe(res);
  }
  if ((url.pathname === '/play' || url.pathname === '/play/') && PLAY.raw) return sendPlay(req, res);
  if (SITE[url.pathname]) return sendStatic(req, res, SITE[url.pathname]);
  if (url.pathname === '/' && PLAY.raw) return sendPlay(req, res);
  if (url.pathname === '/sw.js') {
    res.writeHead(200, { 'content-type': 'text/javascript; charset=utf-8', 'cache-control': 'no-cache' });
    return res.end(SW_JS);
  }
  if (url.pathname === '/manifest.webmanifest') {
    res.writeHead(200, { 'content-type': 'application/manifest+json', 'cache-control': 'public, max-age=86400' });
    return res.end(MANIFEST);
  }
  res.writeHead(url.pathname === '/' || url.pathname === '/health' ? 200 : 404, { 'content-type': 'text/plain' });
  res.end(`Kerala 28 server is running. Tables open: ${rooms.size}\n`);
});
// Messages are compressed (game states shrink to about a third), with small settings so each player costs little memory.
const wss = new WebSocketServer({ server, maxPayload: MAX_MSG, perMessageDeflate: {
  threshold: 300, serverNoContextTakeover: true, clientNoContextTakeover: true, serverMaxWindowBits: 10, concurrencyLimit: 4,
  zlibDeflateOptions: { memLevel: 4, level: 3 } } });
// Seats just offered by "Play online": held for a few seconds so players who tap at the same moment spread across tables.
const HOLD_MS = 6000, holds = new Map(); // room -> [time offered]
const held = rn => { const h = (holds.get(rn) || []).filter(t => Date.now() - t < HOLD_MS); if (h.length) holds.set(rn, h); else holds.delete(rn); return h.length; };

wss.on('connection', ws => {
  let name = null, peer = null;
  S.conns++;
  const n = online(); if (n > S.peak) { S.peak = n; S.peakAt = Date.now(); }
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
      room.set(peer, { ws, p: m.p && typeof m.p === 'object' ? m.p : (existing ? existing.p : {}), timer: null, v2: m.v === 2, at: Date.now() });
      if (!existing && holds.has(name)) { const h = holds.get(name); h.shift(); if (!h.length) holds.delete(name); }
      if (!rooms.has(name)) S.tables++;
      rooms.set(name, room);
      seen(peer); sessTouch(name, peer, room.get(peer).p); trackGame(name, room.get(peer).p);
      ws.send(JSON.stringify({ t: 'hello', ice: ICE }));
      broadcast(name);
    } else if (m.t === 'list' && !name) {
      // The open public tables, for the "Online tables" screen.
      const tables = [];
      for (const [rn, room] of rooms) {
        if (!rn.startsWith('p28-')) continue;
        for (const mm of room.values()) {
          const p = mm.p, g = p && p.g;
          if (!mm.ws || !p || p.role !== 'host' || !p.pub || !g || !Array.isArray(g.seats) || !awake(mm)) continue;
          const people = g.seats.filter(x => x && !x.b).length;
          tables.push({ room: rn, people, open: 4 - people, ph: g.ph === 'lobby' ? 'lobby' : 'play', host: String(p.name || '').slice(0, 14) });
        }
        if (tables.length >= 30) break;
      }
      ws.send(JSON.stringify({ t: 'tables', tables }));
    } else if (m.t === 'find' && !name) {
      // "Play online with anyone": suggest an open public table (a free seat, or a seat a computer is playing).
      let best = null, bestScore = -1, bestPeople = 0;
      // real: a player alone with computer players looks for a table where real players are playing
      const real = m.real === 1;
      const skip = new Set(Array.isArray(m.not) ? m.not.slice(0, 20).map(String) : []);
      // the player's friends: a table where one of them is playing comes first
      const fr = new Set(Array.isArray(m.fr) ? m.fr.slice(0, 50).map(String) : []);
      const heldNow = rn => held(rn);
      for (const [rn, room] of rooms) {
        if (!/^[pt]28-/.test(rn) || room.size >= MAX_PER_ROOM || skip.has(rn)) continue;
        for (const mm of room.values()) {
          const p = mm.p, g = p && p.g;
          if (!mm.ws || !p || p.role !== 'host' || !p.pub || !g || !Array.isArray(g.seats) || g.ph === 'end' || !awake(mm)) continue;
          // seats a waiting player has already taken for the next deal are not free
          const held = g.wq && typeof g.wq === 'object' ? Object.keys(g.wq).length : 0, offered = heldNow(rn);
          // open: empty seats, computer players, and inactive players (left, or the computer plays their turns)
          const inactive = (x, i) => !!x && x.p !== 'H' && (!!x.hp || (!x.b && Array.isArray(g.miss) && g.miss[i] >= 2));
          const nInactive = g.seats.filter(inactive).length;
          const open = g.seats.filter((x, i) => !x || x.b || inactive(x, i)).length - held - offered;
          if (open <= 0) continue;
          // best: a table waiting to start, then one between deals; joining mid-deal means waiting for the next deal
          const withFriend = fr.size && (g.seats.some(x => x && !x.b && fr.has(String(x.id))) || (g.wq && typeof g.wq === 'object' && Object.values(g.wq).some(w => w && fr.has(String(w.id)))));
          const people = g.seats.filter((x, i) => x && !x.b && !inactive(x, i)).length;
          if (real && people < 1) continue;
          const score = real ? people * 20 + (g.ph === 'lobby' ? 6 : g.ph === 'done' ? 4 : 0) + (withFriend ? 40 : 0)
            : (withFriend ? 40 : 0) + (nInactive ? 25 : 0) + (g.ph === 'lobby' ? 20 : g.ph === 'done' ? 10 : 0) + (4 - open);
          if (score > bestScore) { bestScore = score; best = rn; bestPeople = people; }
        }
      }
      if (best) holds.set(best, [...(holds.get(best) || []), Date.now()]);
      ws.send(JSON.stringify({ t: 'found', room: best, people: bestPeople }));
    } else if (m.t === 'report' && name && m.r && typeof m.r === 'object') {
      const s = (x, n) => String(x == null ? '' : x).replace(/[\u0000-\u001f]/g, '').slice(0, n);
      const by = rooms.get(name)?.get(peer)?.p?.name;
      reports.unshift({ at: Date.now(), table: s(m.r.table, 8), who: s(m.r.who, 14), by: s(by, 14), msgs: Array.isArray(m.r.msgs) ? m.r.msgs.slice(-5).map(x => s(x, 40)) : [] });
      reports.length = Math.min(reports.length, 200);
    } else if (m.t === 'leave' && name) {
      // Left on purpose: free the seat now instead of holding it for a reconnect.
      const me = rooms.get(name)?.get(peer);
      if (me && me.ws === ws) { clearTimeout(me.timer); me.ws = null; drop(name, peer); }
      name = null;
    } else if (m.t === 'hb' && name) {
      // "Still here": sent every few seconds while the app is open. A phone with the app in the background stops sending it.
      const me = rooms.get(name)?.get(peer);
      if (me) { me.at = Date.now(); me.hb = 1; if (me.st) setSt(name, peer, ''); }
      // answer, so a phone coming back from the background can tell its connection still works
      try { ws.send('{"t":"hb"}'); } catch (_) {}
    } else if (m.t === 'p' && name) {
      const me = rooms.get(name)?.get(peer);
      if (!me || !m.p || typeof m.p !== 'object') return;
      me.p = m.p; me.at = Date.now(); if (me.st) setSt(name, peer, '');
      sessTouch(name, peer, me.p); trackGame(name, me.p);
      // Newer apps get only the player who changed (much less data per move); older apps still get everyone.
      const room = rooms.get(name);
      let full = null;
      const delta = JSON.stringify({ t: 'peer', peer, p: me.p });
      for (const [pid, mm] of room) {
        if (!mm.ws || mm.ws.readyState !== 1) continue;
        if (mm.v2) { if (pid !== peer) mm.ws.send(delta); }
        else mm.ws.send(full || (full = snapshot(room)));
      }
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
    me.ws = null; setSt(name, peer, 'off');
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
}, 4000); // every 4 s, so a phone that lost its signal is noticed within 8 s

server.listen(PORT, () => console.log(`Kerala 28 server on port ${PORT}`));

// Keep the server awake: Render's free plan puts a server to sleep after 15 minutes with no visits,
// so the server visits its own public address every 10 minutes. Render sets RENDER_EXTERNAL_URL itself.
// Turn off with KEEP_AWAKE=0 (not needed on a paid plan).
const SELF_URL = process.env.RENDER_EXTERNAL_URL, AWAKE_EVERY = +process.env.KEEP_AWAKE_MS || 10 * 60 * 1000;
if (SELF_URL && process.env.KEEP_AWAKE !== '0' && typeof fetch === 'function') {
  setInterval(() => { fetch(SELF_URL.replace(/\/$/, '') + '/health', { signal: AbortSignal.timeout(20000) }).then(r => r.arrayBuffer()).catch(e => console.warn('keep-awake visit failed:', e.message)); }, AWAKE_EVERY).unref();
  console.log('Keep-awake visits every', AWAKE_EVERY / 60000, 'minutes to', SELF_URL);
}
