const express = require('express');
const http = require('http');
const geoip = require('geoip-lite');
const { Server } = require('socket.io');

// الدول المسموحة (السعودية والشرق الأوسط)
const ALLOWED = new Set(['SA','AE','KW','QA','BH','OM','YE','IQ','JO','LB','SY','PS','EG','TR','IR','IL']);
const app = express();
app.get('/', (req, res) => res.sendFile(__dirname + '/index.html'));
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 2e4 });

const waiting = { text: [], voice: [] };
const reports = new Map(); // ip -> Set من المبلّغين
const banned = new Map();  // ip -> وقت انتهاء الحظر

// خلف استضافة وسيطة شغّل بـ TRUST_PROXY=1
function ipOf(s) {
  const fwd = process.env.TRUST_PROXY && s.handshake.headers['x-forwarded-for'];
  return (fwd ? fwd.split(',')[0].trim() : s.handshake.address).replace('::ffff:', '');
}

io.use((s, next) => {
  const ip = ipOf(s);
  const geo = geoip.lookup(ip);
  const local = /^(127\.|10\.|192\.168\.|::1)/.test(ip);
  if ((banned.get(ip) || 0) > Date.now()) return next(new Error('تم حظرك مؤقتاً بسبب البلاغات.'));
  if (!local && !(geo && ALLOWED.has(geo.country))) return next(new Error('الموقع متاح في الشرق الأوسط فقط.'));
  s.data = { ip, partner: null, blocked: new Set(), last: 0 };
  next();
});

function leave(s) {
  for (const q of Object.values(waiting)) {
    const i = q.indexOf(s);
    if (i > -1) q.splice(i, 1);
  }
  const p = s.data.partner;
  if (p) { p.data.partner = null; s.data.partner = null; p.emit('ended'); }
}

io.on('connection', s => {
  s.on('find', mode => {
    if (!waiting[mode]) return;
    leave(s);
    const q = waiting[mode];
    const i = q.findIndex(o => !s.data.blocked.has(o.data.ip) && !o.data.blocked.has(s.data.ip));
    if (i < 0) return q.push(s);
    const o = q.splice(i, 1)[0];
    s.data.partner = o; o.data.partner = s;
    s.emit('matched', { mode, caller: true });
    o.emit('matched', { mode, caller: false });
  });
  s.on('msg', text => {
    if (typeof text !== 'string' || !text.trim() || Date.now() - s.data.last < 500) return;
    s.data.last = Date.now();
    s.data.partner?.emit('msg', text.slice(0, 500));
  });
  s.on('signal', d => s.data.partner?.emit('signal', d));
  s.on('report', () => {
    const p = s.data.partner;
    if (!p) return;
    s.data.blocked.add(p.data.ip);
    const set = reports.get(p.data.ip) || new Set();
    reports.set(p.data.ip, set.add(s.data.ip));
    if (set.size >= 3) { banned.set(p.data.ip, Date.now() + 864e5); reports.delete(p.data.ip); leave(p); p.disconnect(); }
    else leave(s);
    s.emit('ended');
  });
  s.on('stop', () => leave(s));
  s.on('disconnect', () => leave(s));
});

server.listen(process.env.PORT || 3000, () => console.log('http://localhost:' + (process.env.PORT || 3000)));
