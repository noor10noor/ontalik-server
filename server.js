// O'NTALIK vositachi serveri.
// O'yin qoidalarini bilmaydi: xona kodini beradi va xona ichida xabarlarni kerakli odamga uzatadi.
// Hech narsani diskka yozmaydi, ovozni saqlamaydi.
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const ALPHA = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const MAX_PLAYERS = 10;
const MAX_ROOMS = 300;
const MAX_PER_IP = 40;
const MSG_PER_SEC = 200;
const BYTES_PER_SEC = 200 * 1024;
const BACKLOG = 512 * 1024; // sekin internetda ovoz navbatga yig'ilib qolmasin

const rooms = new Map(); // kod -> { host, peers: Map(id -> ws), next }
const perIp = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end(`O'NTALIK serveri ishlayapti. Ochiq xonalar: ${rooms.size}\n`);
});
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024, perMessageDeflate: false });

const tell = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };

function newCode() {
  for (;;) {
    let c = '';
    for (const b of crypto.randomBytes(4)) c += ALPHA[b % 32];
    if (!rooms.has(c)) return c;
  }
}

// Oradagi proksi yopilish kadrini 30 soniyagacha ushlab qoladi: sababini xabar qilib aytamiz, keyin o'zimiz uzamiz
function fail(ws, why) {
  tell(ws, { t: 'err', why });
  ws.close();
  setTimeout(() => ws.terminate(), 1500);
}

function control(ws, d) {
  if (d.t === 'bye') {
    leave(ws);
    ws.close();
    setTimeout(() => ws.terminate(), 1500);
    return;
  }
  if (!ws.room) {
    if (d.t === 'host') {
      if (rooms.size >= MAX_ROOMS) return fail(ws, 'busy');
      const code = newCode();
      ws.room = { code, host: ws, peers: new Map(), next: 2 };
      ws.id = 1;
      rooms.set(code, ws.room);
      tell(ws, { t: 'room', code });
    } else if (d.t === 'join') {
      const room = rooms.get(String(d.code || '').toUpperCase());
      if (!room) return fail(ws, 'nocode');
      if (room.peers.size >= MAX_PLAYERS - 1) return fail(ws, 'full');
      ws.room = room;
      ws.id = room.next++;
      room.peers.set(ws.id, ws);
      tell(room.host, { t: 'in', id: ws.id });
      tell(ws, { t: 'joined', id: ws.id });
    }
  } else if (d.t === 'kick' && ws.room.host === ws) {
    const p = ws.room.peers.get(Number(d.id));
    if (p) { leave(p); fail(p, 'host'); }
  }
}

function forward(ws, buf) {
  const room = ws.room;
  if (!room || buf.length < 6) return;
  const kind = buf[0];
  const to = buf.readInt32LE(1);
  buf.writeInt32LE(ws.id, 1); // kimdan kelganini server o'zi yozadi, soxtalashtirib bo'lmaydi
  const isHost = room.host === ws;
  const send = (p) => {
    if (p.readyState !== 1) return;
    if (kind === 2 && p.bufferedAmount > BACKLOG / 8) return;
    if (p.bufferedAmount > BACKLOG * 4) return p.terminate();
    p.send(buf, { binary: true });
  };
  if (kind === 2) {
    if (!isHost) send(room.host);
    for (const [id, p] of room.peers) if (id !== ws.id) send(p);
  } else if (kind === 1) {
    if (!isHost) send(room.host); // oddiy o'yinchi faqat xona egasiga yoza oladi
    else if (to === 0) for (const p of room.peers.values()) send(p);
    else if (room.peers.has(to)) send(room.peers.get(to));
  }
}

function leave(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  if (room.host === ws) {
    rooms.delete(room.code);
    for (const p of room.peers.values()) { p.room = null; fail(p, 'host'); }
  } else if (room.peers.delete(ws.id)) {
    tell(room.host, { t: 'out', id: ws.id });
  }
}

wss.on('connection', (ws, req) => {
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress).split(',')[0].trim();
  const n = (perIp.get(ip) || 0) + 1;
  perIp.set(ip, n);
  ws.alive = true;
  ws.msgs = 0;
  ws.bytes = 0;
  ws.on('close', () => {
    leave(ws);
    const k = perIp.get(ip) - 1;
    if (k > 0) perIp.set(ip, k); else perIp.delete(ip);
  });
  ws.on('error', () => {});
  ws.on('pong', () => { ws.alive = true; });
  if (n > MAX_PER_IP) return ws.terminate();
  setTimeout(() => { if (!ws.room) ws.terminate(); }, 10000);
  ws.on('message', (data, binary) => {
    ws.alive = true;
    ws.bytes += data.length;
    if (++ws.msgs > MSG_PER_SEC * 3 || ws.bytes > BYTES_PER_SEC * 3) return ws.terminate();
    if (binary) return forward(ws, data);
    let d;
    try { d = JSON.parse(data.toString()); } catch { return; }
    if (d && typeof d === 'object') control(ws, d);
  });
});

setInterval(() => { // 3 soniyalik oyna: haddan tashqari ko'p yuborgan uziladi
  for (const ws of wss.clients) { ws.msgs = 0; ws.bytes = 0; }
}, 3000);

setInterval(() => { // javob bermay qolganlarni (tarmoq uzilgan) chiqarib yuboramiz
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 20000);

server.listen(PORT, () => console.log(`Server ${PORT}-portda ishlayapti`));
