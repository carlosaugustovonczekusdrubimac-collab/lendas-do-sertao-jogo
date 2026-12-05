// Lendas do Sertão — site do jogo + servidor de multiplayer (Node.js, roda no Railway).
// Cada sala ("sertao" por padrão, ou ?sala=nome no link) repassa o estado de cada jogador para os outros.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8787, PUB = path.join(__dirname, 'public');
const MAX_PLAYERS = 40, MAX_MSG = 12000, MAX_RATE = 60; // mensagens por segundo por jogador
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.png': 'image/png', '.mp3': 'audio/mpeg', '.json': 'application/json', '.ico': 'image/x-icon' };

const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x');
  if (u.pathname === '/saude') { res.writeHead(200, { 'content-type': 'application/json' }); return res.end(JSON.stringify({ ok: true, salas: rooms.size, jogadores: [...rooms.values()].reduce((a, r) => a + r.size, 0) })); }
  const f = path.normalize(path.join(PUB, u.pathname === '/' ? 'index.html' : decodeURIComponent(u.pathname)));
  if (!f.startsWith(PUB) || !fs.existsSync(f) || fs.statSync(f).isDirectory()) { res.writeHead(404); return res.end('Não encontrado'); }
  res.writeHead(200, { 'content-type': TYPES[path.extname(f)] || 'application/octet-stream', 'cache-control': f.endsWith('.html') ? 'no-cache' : 'public, max-age=3600' });
  fs.createReadStream(f).pipe(res);
});

const rooms = new Map(); // nome -> Map(peer -> { ws, d })
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: MAX_MSG });

function bcast(room, s, except) { for (const p of room.values()) if (p.ws !== except && p.ws.readyState === 1) p.ws.send(s); }

wss.on('connection', (ws, req) => {
  const u = new URL(req.url, 'http://x');
  const name = (u.searchParams.get('room') || 'sertao').toLowerCase().replace(/[^a-z0-9_-]/g, '').slice(0, 40) || 'sertao';
  if (!rooms.has(name)) rooms.set(name, new Map());
  const room = rooms.get(name);
  if (room.size >= MAX_PLAYERS) { ws.send(JSON.stringify({ t: 'full' })); return ws.close(4000, 'sala cheia'); }
  const peer = crypto.randomUUID().replace(/-/g, '').slice(0, 14);
  const me = { ws, d: null, n: 0, t: Date.now() };
  ws.send(JSON.stringify({ t: 'hello', peer, peers: [...room].map(([p, o]) => ({ peer: p, d: o.d })) }));
  room.set(peer, me);
  bcast(room, JSON.stringify({ t: 'join', peer }), ws);
  ws.isAlive = true; ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (buf, isBin) => {
    if (isBin) return; const now = Date.now(); if (now - me.t > 1000) { me.t = now; me.n = 0; } if (++me.n > MAX_RATE) return;
    let m; try { m = JSON.parse(buf.toString()); } catch (e) { return; }
    if (m && m.t === 'p' && m.d && typeof m.d === 'object' && !Array.isArray(m.d)) { me.d = m.d; bcast(room, JSON.stringify({ t: 'p', peer, d: m.d }), ws); }
    else if (m && m.t === 'ping') ws.send('{"t":"pong"}');
  });
  ws.on('close', () => { room.delete(peer); bcast(room, JSON.stringify({ t: 'left', peer })); if (!room.size) rooms.delete(name); });
  ws.on('error', () => { });
});

// derruba conexões mortas (celular que perdeu sinal etc.)
setInterval(() => { for (const ws of wss.clients) { if (!ws.isAlive) { ws.terminate(); continue; } ws.isAlive = false; try { ws.ping(); } catch (e) { } } }, 30000);

server.listen(PORT, () => console.log('Lendas do Sertão no ar na porta ' + PORT));
