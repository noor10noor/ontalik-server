// NOOR vositachi serveri.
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
const QUICK_PER_IP = 6; // bitta manzildan bir vaqtda ko'pi bilan shuncha ochiq tasodifiy xona
const HOST_WAIT = 75000; // xona egasining aloqasi uzilsa, xona shuncha vaqt kutib turadi
const BACKLOG = 512 * 1024; // sekin internetda ovoz navbatga yig'ilib qolmasin

const rooms = new Map(); // kod -> { host, peers: Map(id -> ws), next }
const perIp = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end(`NOOR serveri ishlayapti. Ochiq xonalar: ${rooms.size}\n`);
});
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024, perMessageDeflate: false });

const tell = (ws, o) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); };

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
  setTimeout(() => ws.close(), 400); // darrov yopilsa, telefon sababini o'qib ulgurmaydi
  setTimeout(() => ws.terminate(), 1500);
}

const secret = () => crypto.randomBytes(12).toString('hex');

// Xona egasi uzilgan aloqadan keyin o'z xonasiga qaytdi
function hostBack(ws, room) {
  const old = room.host;
  if (old) { old.room = null; old.terminate(); }
  clearTimeout(room.timer);
  room.host = ws;
  ws.room = room;
  ws.id = 1;
  tell(ws, { t: 'room', code: room.code, key: room.key, back: true, peers: [...room.peers.keys()] });
  for (const p of room.peers.values()) tell(p, { t: 'back' });
}

const word = (x) => String(x || '').toLowerCase().replace(/[^a-z0-9]/g, '').slice(0, 12);

function makeRoom(ws, more) {
  const code = newCode();
  ws.room = { code, key: secret(), host: ws, peers: new Map(), next: 2, timer: null, ...more };
  ws.id = 1;
  rooms.set(code, ws.room);
  tell(ws, { t: 'room', code, key: ws.room.key, pub: !!ws.room.pub });
}

function enterRoom(ws, room) {
  ws.room = room;
  ws.id = room.next++;
  ws.key = secret();
  room.peers.set(ws.id, ws);
  tell(room.host, { t: 'in', id: ws.id });
  tell(ws, { t: 'joined', id: ws.id, key: ws.key, code: room.code });
  if (!room.host) tell(ws, { t: 'wait' });
}

// Butun dunyo bilan o'yin: shu o'yinni kutayotgan ochiq xonaga qo'shadi, bo'lmasa yangisini ochadi.
// Eng ko'p odam yig'ilgan xona birinchi to'ladi.
function quick(ws, d) {
  const pub = word(d.mode);
  if (!pub) return fail(ws, 'nocode');
  const v = Number(d.v) || 0;
  const cap = Math.max(2, Math.min(MAX_PLAYERS, Number(d.n) || 4));
  let best = null;
  let mine = 0;
  for (const r of rooms.values()) {
    if (r.ip === ws.ip && r.pub) mine++;
    if (r.pub !== pub || r.v !== v || !r.open || !r.host || r.host.readyState !== 1 || r.peers.size + 1 >= r.cap) continue;
    if (!best || r.peers.size > best.peers.size) best = r;
  }
  if (best) return enterRoom(ws, best);
  if (rooms.size >= MAX_ROOMS || mine >= QUICK_PER_IP) return fail(ws, 'busy');
  makeRoom(ws, { pub, v, cap, open: true, ip: ws.ip });
}

function control(ws, d) {
  if (d.t === 'bye') {
    leave(ws, true);
    ws.close();
    setTimeout(() => ws.terminate(), 1500);
    return;
  }
  if (!ws.room) {
    if (d.t === 'host' && d.key) {
      const room = rooms.get(String(d.code || ''));
      if (!room || room.key !== d.key) return fail(ws, 'nocode');
      hostBack(ws, room);
    } else if (d.t === 'host') {
      if (rooms.size >= MAX_ROOMS) return fail(ws, 'busy');
      makeRoom(ws, {});
    } else if (d.t === 'quick') {
      quick(ws, d);
    } else if (d.t === 'join') {
      const room = rooms.get(String(d.code || '').toUpperCase());
      if (!room) return fail(ws, 'nocode');
      if (d.re) { // eski ulanishi hali o'chmagan bo'lsa, o'rnini bo'shatadi
        for (const p of room.peers.values()) if (p.key === d.re) { leave(p, true); p.terminate(); }
      }
      if (room.peers.size >= MAX_PLAYERS - 1) return fail(ws, 'full');
      enterRoom(ws, room);
    }
  } else if (d.t === 'open' && ws.room.host === ws && ws.room.pub) {
    ws.room.open = !!d.on; // o'yin boshlandi yoki yana odam kutyapti
  } else if (d.t === 'kick' && ws.room.host === ws) {
    const p = ws.room.peers.get(Number(d.id));
    if (p) { leave(p, true); fail(p, 'host'); }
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
    if (!p || p.readyState !== 1) return;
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

function endRoom(room) {
  clearTimeout(room.timer);
  rooms.delete(room.code);
  for (const p of room.peers.values()) { p.room = null; fail(p, 'host'); }
}

// bye: o'zi chiqdi. Aks holda aloqa uzilgan: xona egasini biroz kutamiz
function leave(ws, bye) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  if (room.host === ws) {
    room.host = null;
    if (bye || room.peers.size === 0) return endRoom(room);
    for (const p of room.peers.values()) tell(p, { t: 'wait' });
    room.timer = setTimeout(() => endRoom(room), HOST_WAIT);
  } else if (room.peers.delete(ws.id)) {
    tell(room.host, { t: 'out', id: ws.id });
    if (!room.host && room.peers.size === 0) endRoom(room);
  }
}

wss.on('connection', (ws, req) => {
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress).split(',')[0].trim();
  const n = (perIp.get(ip) || 0) + 1;
  perIp.set(ip, n);
  ws.ip = ip;
  ws.alive = true;
  ws.msgs = 0;
  ws.bytes = 0;
  ws.on('close', () => {
    leave(ws, false);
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
