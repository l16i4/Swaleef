const express = require('express');
const http = require('http');
const geoip = require('geoip-lite');
const { Server } = require('socket.io');

const ALLOWED = new Set(['SA','AE','KW','QA','BH','OM','YE','IQ','JO','LB','SY','PS','EG','TR','IR','IL']);
const GRACE = 5 * 60 * 1000; // how long a dropped user keeps the chat
const app = express();
app.get('/', (req, res) => res.sendFile(__dirname + '/index.html'));
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 2e4 });

const users = new Map();   // session id -> user (survives reconnects)
const waiting = { text: [], voice: [] };
const reports = new Map();
const banned = new Map();

function ipOf(s) {
  const fwd = process.env.TRUST_PROXY && s.handshake.headers['x-forwarded-for'];
  return (fwd ? fwd.split(',')[0].trim() : s.handshake.address).replace('::ffff:', '');
}

// rough distance from IP location, shown as 10 km ranges
function distance(a, b) {
  if (!a || !b) return null;
  const r = x => x * Math.PI / 180;
  const h = Math.sin(r(b[0] - a[0]) / 2) ** 2 + Math.cos(r(a[0])) * Math.cos(r(b[0])) * Math.sin(r(b[1] - a[1]) / 2) ** 2;
  const low = Math.floor(12742 * Math.asin(Math.sqrt(h)) / 10) * 10;
  return low ? low + '–' + (low + 10) + ' km' : 'under 10 km';
}

io.use((s, next) => {
  const ip = ipOf(s);
  const geo = geoip.lookup(ip);
  const local = /^(127\.|10\.|192\.168\.|::1)/.test(ip);
  const id = s.handshake.auth.id;
  if (typeof id !== 'string' || id.length < 20 || id.length > 64) return next(new Error('Please refresh the page.'));
  if ((banned.get(ip) || 0) > Date.now()) return next(new Error('You are temporarily banned.'));
  if (!local && !(geo && ALLOWED.has(geo.country))) return next(new Error('Only available in the Middle East.'));
  s.data = { ip, id, ll: geo?.ll };
  next();
});

const send = (u, ...args) => u?.socket?.emit(...args);
const flush = u => u.inbox.forEach(m => send(u, 'msg', m, () => u.inbox = u.inbox.filter(x => x !== m)));

function unqueue(u) {
  for (const q of Object.values(waiting)) {
    const i = q.indexOf(u);
    if (i > -1) q.splice(i, 1);
  }
}
function leave(u) {
  unqueue(u);
  const p = u.partner;
  u.partner = null; u.inbox = [];
  if (p) { p.partner = null; send(p, 'ended'); }
}

const online = () => io.emit('online', [...users.values()].filter(x => x.socket).length);

io.on('connection', s => {
  const { id, ip } = s.data;
  let u = users.get(id);
  if (!u) users.set(id, u = { ip, partner: null, inbox: [], blocked: new Set(), seen: new Set(), times: [] });
  clearTimeout(u.timer);
  const old = u.socket;
  u.socket = s; u.ip = ip; u.ll = s.data.ll;
  old?.disconnect();
  online();

  s.emit('state', u.partner ? { mode: u.mode, caller: u.caller, partner: u.partner.gender, km: distance(u.ll, u.partner.ll) } : null);
  flush(u);
  if (u.partner) { send(u, 'resync'); send(u.partner, 'resync'); }

  s.on('find', (mode, gender) => {
    if (!waiting[mode]) return;
    leave(u);
    u.gender = gender === 'girl' ? 'girl' : 'boy';
    const q = waiting[mode];
    const i = q.findIndex(o => !u.blocked.has(o.ip) && !o.blocked.has(u.ip));
    if (i < 0) return q.push(u);
    const o = q.splice(i, 1)[0];
    u.partner = o; o.partner = u;
    u.mode = o.mode = mode; u.caller = true; o.caller = false;
    send(u, 'matched', { mode, caller: true, partner: o.gender, km: distance(u.ll, o.ll) });
    send(o, 'matched', { mode, caller: false, partner: u.gender, km: distance(u.ll, o.ll) });
  });
  s.on('msg', (m, ack) => {
    if (typeof ack !== 'function' || typeof m?.text !== 'string' || typeof m.id !== 'string') return;
    if (u.seen.has(m.id) || !u.partner) return ack();
    u.times = u.times.filter(t => Date.now() - t < 10000);
    if (u.times.length >= 15 || !m.text.trim()) return;
    u.times.push(Date.now()); u.seen.add(m.id.slice(0, 64));
    if (u.partner.inbox.length < 100) u.partner.inbox.push({ id: m.id.slice(0, 64), text: m.text.slice(0, 500) });
    ack();
    flush(u.partner);
  });
  s.on('signal', d => send(u.partner, 'signal', d));
  s.on('report', () => {
    const p = u.partner;
    if (!p) return;
    u.blocked.add(p.ip);
    const set = reports.get(p.ip) || new Set();
    reports.set(p.ip, set.add(u.ip));
    leave(u);
    send(u, 'ended');
    if (set.size >= 3) { banned.set(p.ip, Date.now() + 864e5); reports.delete(p.ip); p.socket?.disconnect(); }
  });
  s.on('stop', () => leave(u));
  s.on('disconnect', () => {
    if (u.socket !== s) return;
    u.socket = null;
    online();
    unqueue(u);
    u.timer = setTimeout(() => { leave(u); users.delete(id); }, GRACE);
  });
});

server.listen(process.env.PORT || 3000);
