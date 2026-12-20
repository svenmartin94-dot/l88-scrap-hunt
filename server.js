// L88 Scrap Hunt – kleiner Spielserver ohne Zusatzpakete (nur Node.js).
// Liefert das Spiel aus und verbindet alle Spieler live (Positionen und Namen).
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const https = require('https');

const PORT = Number(process.env.PORT) || 8088;
const ROOT = path.join(__dirname, 'public');
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.json': 'application/json' };

// ---------- Webseite ausliefern ----------
const server = http.createServer((req, res) => {
  let p = decodeURIComponent((req.url || '/').split('?')[0]);
  if (p === '/' || p === '') p = '/index.html';
  const file = path.join(ROOT, path.normalize(p));
  if (!file.startsWith(ROOT)) { res.writeHead(403); return res.end(); }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain' }); return res.end('Nicht gefunden'); }
    res.writeHead(200, { 'Content-Type': TYPES[path.extname(file)] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

// ---------- Gemeinsamer Berg ----------
// Alle Spieler graben am selben Berg. Der Server merkt sich, welche Teile weg sind,
// und speichert das in world.json, damit es einen Neustart übersteht.
const WORLD_FILE = path.join(__dirname, 'world.json');
const starsNeeded = n => Math.min(30, 10 + 4 * n);
let world = { seed: 0, n: 0, v: 3, gone: new Set(), stars: 0 };
try {
  const w = JSON.parse(fs.readFileSync(WORLD_FILE, 'utf8'));
  world = { seed: w.seed, n: w.n | 0, v: w.v || 3, gone: new Set(w.gone || []), stars: w.stars | 0 };
} catch (e) { world.seed = 1 + Math.floor(Math.random() * 999998); }
let dirty = true;
function saveWorld() {
  if (!dirty) return; dirty = false;
  fs.writeFile(WORLD_FILE, JSON.stringify({ seed: world.seed, n: world.n, v: world.v, gone: [...world.gone], stars: world.stars }), () => {});
}
setInterval(saveWorld, 5000);
const worldMsg = () => ({ t: 'world', seed: world.seed, n: world.n, v: world.v, gone: [...world.gone], stars: world.stars });
function newWorld() {
  world = { seed: 1 + Math.floor(Math.random() * 999998), n: world.n + 1, v: 3, gone: new Set(), stars: 0 };
  dirty = true; saveWorld();
  const msg = frame(JSON.stringify(worldMsg()));
  for (const [, pl] of players) if (!pl.sock.destroyed) pl.sock.write(msg);
  console.log('Neuer gemeinsamer Berg Nr. ' + (world.n + 1) + ' angeliefert');
}

// ---------- WebSocket (RFC 6455, nur Text) ----------
const players = new Map(); // id -> { sock, state, last }
let nextId = 1;

function frame(text) {
  const payload = Buffer.from(text);
  const len = payload.length;
  let head;
  if (len < 126) head = Buffer.from([0x81, len]);
  else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x81; head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x81; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  return Buffer.concat([head, payload]);
}
function send(sock, obj) { if (!sock.destroyed) sock.write(frame(JSON.stringify(obj))); }

function clean(s) {
  if (!s || typeof s !== 'object') return null;
  const p = Array.isArray(s.p) ? s.p.slice(0, 3).map(v => Math.max(-500, Math.min(500, Number(v) || 0))) : [0, 0, 0];
  return {
    p,
    yaw: Number(s.yaw) || 0,
    n: String(s.n || 'Spieler').replace(/[<>&"]/g, '').slice(0, 16),
    c: /^#[0-9a-fA-F]{6}$/.test(s.c) ? s.c : '#ffffff'
  };
}

server.on('upgrade', (req, sock) => {
  if ((req.url || '').split('?')[0] !== '/ws' || !req.headers['sec-websocket-key']) { sock.destroy(); return; }
  if (players.size >= 64) { sock.destroy(); return; }
  const accept = crypto.createHash('sha1').update(req.headers['sec-websocket-key'] + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);
  const id = String(nextId++);
  players.set(id, { sock, state: null, last: Date.now() });
  send(sock, { t: 'hello', id });
  send(sock, worldMsg());
  console.log('Spieler ' + id + ' verbunden (' + players.size + ' online)');

  let buf = Buffer.alloc(0);
  sock.on('data', chunk => {
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 2) {
      const op = buf[0] & 0x0f, masked = buf[1] & 0x80;
      let len = buf[1] & 0x7f, off = 2;
      if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { sock.destroy(); return; }
      if (len > 8192) { sock.destroy(); return; }
      const need = off + (masked ? 4 : 0) + len;
      if (buf.length < need) return;
      let data = buf.subarray(off + (masked ? 4 : 0), need);
      if (masked) { const m = buf.subarray(off, off + 4); data = Buffer.from(data.map((b, i) => b ^ m[i % 4])); }
      buf = buf.subarray(need);
      if (op === 0x8) { sock.end(); return; }                       // schließen
      if (op === 0x9) { sock.write(Buffer.from([0x8a, 0])); continue; } // ping -> pong
      if (op !== 0x1) continue;
      try {
        const d = JSON.parse(data.toString('utf8'));
        const pl = players.get(id);
        if (pl && d && d.t === 'p') { const st = clean(d.s); if (st) { pl.state = st; pl.last = Date.now(); } }
        else if (pl && d && d.t === 'take' && Number.isInteger(d.i) && d.i >= 0 && d.i < 200000 && !world.gone.has(d.i)) {
          world.gone.add(d.i); dirty = true;
          if (d.type === 5) world.stars++;
          const msg = frame(JSON.stringify({ t: 'gone', i: d.i, s: world.stars }));
          for (const [oid, o] of players) if (oid !== id && !o.sock.destroyed) o.sock.write(msg);
          if (world.stars >= starsNeeded(world.n)) setTimeout(newWorld, 1500);
        }
        else if (pl && d && d.t === 'empty' && world.gone.size > 200) newWorld();
      } catch (e) { /* ungültige Nachricht ignorieren */ }
    }
  });
  const bye = () => { if (players.delete(id)) console.log('Spieler ' + id + ' weg (' + players.size + ' online)'); };
  sock.on('close', bye); sock.on('error', bye);
});

// Zehnmal pro Sekunde alle Positionen an alle schicken
setInterval(() => {
  const now = Date.now();
  for (const [id, pl] of players) if (now - pl.last > 30000) { pl.sock.destroy(); players.delete(id); }
  const list = [...players].filter(([, pl]) => pl.state).map(([id, pl]) => ({ id, s: pl.state }));
  const msg = frame(JSON.stringify({ t: 'peers', list }));
  for (const [, pl] of players) if (!pl.sock.destroyed) pl.sock.write(msg);
}, 100);


// ---------- Automatische Updates von GitHub ----------
// Holt jede Minute die neueste Spielseite von GitHub. Ist sie neu, wird sie gespeichert
// und alle Spieler bekommen einen Hinweis. Abschalten: in start.bat  set AUTOUPDATE=0
const UPDATE_URL = process.env.UPDATE_URL || 'https://raw.githubusercontent.com/svenmartin94-dot/l88-scrap-hunt/main/public/index.html';
function checkUpdate() {
  if (process.env.AUTOUPDATE === '0') return;
  https.get(UPDATE_URL + '?t=' + Date.now(), { headers: { 'Cache-Control': 'no-cache' } }, res => {
    if (res.statusCode !== 200) { res.resume(); return; }
    const parts = []; let size = 0;
    res.on('data', d => { size += d.length; if (size < 20e6) parts.push(d); });
    res.on('end', () => {
      const data = Buffer.concat(parts);
      if (size >= 20e6 || !data.includes('L88') || !data.includes('</html>')) return;
      const file = path.join(ROOT, 'index.html');
      let old = null; try { old = fs.readFileSync(file); } catch (e) {}
      if (old && old.equals(data)) return;
      fs.writeFileSync(file + '.neu', data); fs.renameSync(file + '.neu', file);
      console.log('Neue Spielversion von GitHub geladen (' + new Date().toLocaleString('de-DE') + ')');
      const msg = frame(JSON.stringify({ t: 'update' }));
      for (const [, pl] of players) if (!pl.sock.destroyed) pl.sock.write(msg);
    });
  }).on('error', () => {});
}
setTimeout(checkUpdate, 5000);
setInterval(checkUpdate, 60000);

server.listen(PORT, () => console.log('L88 Scrap Hunt läuft: http://localhost:' + PORT));
