require('dotenv').config();
const path = require('path');
const http = require('http');
const express = require('express');
const mongoose = require('mongoose');
const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');
const { Server } = require('socket.io');

const { MONGODB_URI, JWT_SECRET, PORT = 3000 } = process.env;
if (!MONGODB_URI || !JWT_SECRET) {
  console.error('Missing MONGODB_URI or JWT_SECRET');
  process.exit(1);
}

const LANGS = ['en','fr','es','pt','de','it','ha','yo','ig','sw','ar','zh','ja','hi','ru'];
const MAX_LEN = 300;

const User = mongoose.model('User', new mongoose.Schema({
  username: { type: String, unique: true, required: true, lowercase: true, trim: true },
  passwordHash: { type: String, required: true },
  language: { type: String, default: 'en' },
}));
const Message = mongoose.model('Message', new mongoose.Schema({
  room: { type: String, index: true },
  from: String,
  lang: String,
  text: String,
  at: { type: Date, default: Date.now },
}));

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));
app.get('/health', (_req, res) => res.send('ok'));

const sign = (u) => jwt.sign({ id: u.id, username: u.username }, JWT_SECRET, { expiresIn: '30d' });

app.post('/api/register', async (req, res) => {
  try {
    const username = String(req.body.username || '').trim().toLowerCase();
    const password = String(req.body.password || '');
    const language = LANGS.includes(req.body.language) ? req.body.language : 'en';
    if (!/^[a-z0-9_]{3,20}$/.test(username)) return res.status(400).json({ error: 'Username: 3-20 letters, numbers or _' });
    if (password.length < 6) return res.status(400).json({ error: 'Password must be at least 6 characters' });
    const passwordHash = await bcrypt.hash(password, 10);
    const user = await User.create({ username, passwordHash, language });
    res.json({ token: sign(user), username, language });
  } catch (e) {
    if (e.code === 11000) return res.status(409).json({ error: 'Username already taken' });
    console.error(e);
    res.status(500).json({ error: 'Server error' });
  }
});

app.post('/api/login', async (req, res) => {
  try {
    const username = String(req.body.username || '').trim().toLowerCase();
    const user = await User.findOne({ username });
    if (!user || !(await bcrypt.compare(String(req.body.password || ''), user.passwordHash))) {
      return res.status(401).json({ error: 'Wrong username or password' });
    }
    res.json({ token: sign(user), username, language: user.language });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: 'Server error' });
  }
});

const server = http.createServer(app);
const io = new Server(server);

// Free translation (MyMemory). Fine for testing; swap for a paid API later.
const cache = new Map();
async function translate(text, from, to) {
  if (from === to) return null;
  const key = `${from}|${to}|${text}`;
  if (cache.has(key)) return cache.get(key);
  try {
    const url = `https://api.mymemory.translated.net/get?q=${encodeURIComponent(text)}&langpair=${from}|${to}`;
    const r = await fetch(url);
    const j = await r.json();
    const out = j && j.responseData && j.responseData.translatedText;
    if (out && Number(j.responseStatus) === 200) {
      if (cache.size > 2000) cache.clear();
      cache.set(key, out);
      return out;
    }
  } catch (e) {
    console.error('translate failed:', e.message);
  }
  return null;
}

const cleanRoom = (r) => String(r || 'general').toLowerCase().replace(/[^a-z0-9-]/g, '').slice(0, 30) || 'general';

async function presence(room) {
  const n = (await io.in(room).fetchSockets()).length;
  io.to(room).emit('presence', n);
}

io.use((socket, next) => {
  try {
    const p = jwt.verify(socket.handshake.auth.token, JWT_SECRET);
    socket.data.username = p.username;
    socket.data.lang = 'en';
    next();
  } catch (_e) {
    next(new Error('auth'));
  }
});

io.on('connection', (socket) => {
  socket.on('setLang', (lang) => {
    if (LANGS.includes(lang)) socket.data.lang = lang;
  });

  socket.on('join', async (roomName) => {
    const old = socket.data.room;
    const room = cleanRoom(roomName);
    if (old) { socket.leave(old); presence(old); }
    socket.join(room);
    socket.data.room = room;
    const rows = await Message.find({ room }).sort({ at: -1 }).limit(50).lean();
    socket.emit('history', { room, messages: rows.reverse().map((m) => ({ from: m.from, text: m.text, lang: m.lang, at: m.at })) });
    presence(room);
  });

  socket.on('message', async (text) => {
    const room = socket.data.room;
    text = String(text || '').trim().slice(0, MAX_LEN);
    if (!room || !text) return;
    const msg = { room, from: socket.data.username, lang: socket.data.lang, text, at: new Date() };
    Message.create(msg).catch((e) => console.error(e));
    const sockets = await io.in(room).fetchSockets();
    const targets = [...new Set(sockets.map((s) => s.data.lang))];
    const translated = {};
    await Promise.all(targets.map(async (t) => { translated[t] = await translate(text, msg.lang, t); }));
    for (const s of sockets) {
      s.emit('message', { from: msg.from, text, lang: msg.lang, at: msg.at, translated: translated[s.data.lang] || null });
    }
  });

  socket.on('disconnect', () => {
    if (socket.data.room) presence(socket.data.room);
  });
});

mongoose.connect(MONGODB_URI)
  .then(() => server.listen(PORT, () => console.log('Amuse running on port ' + PORT)))
  .catch((e) => { console.error('MongoDB connection failed:', e.message); process.exit(1); });
