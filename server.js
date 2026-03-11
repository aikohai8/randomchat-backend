const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');

const app = express();
app.use(cors({ origin: '*' }));

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  pingTimeout: 60000,
});

const waitingQueue = [];
const pairs = new Map();

function removeFromQueue(socket) {
  const idx = waitingQueue.findIndex((s) => s.id === socket.id);
  if (idx !== -1) waitingQueue.splice(idx, 1);
}

function unpair(socket) {
  removeFromQueue(socket);
  const partnerId = pairs.get(socket.id);
  if (!partnerId) return;
  pairs.delete(socket.id);
  pairs.delete(partnerId);
  const partnerSocket = io.sockets.sockets.get(partnerId);
  if (partnerSocket) {
    partnerSocket.emit('partner-disconnected');
    waitingQueue.push(partnerSocket);
    partnerSocket.emit('waiting');
    tryMatch();
  }
}

function tryMatch() {
  while (waitingQueue.length >= 2) {
    const a = waitingQueue.shift();
    const b = waitingQueue.shift();
    if (!io.sockets.sockets.has(a.id) || !io.sockets.sockets.has(b.id)) {
      if (io.sockets.sockets.has(a.id)) waitingQueue.unshift(a);
      if (io.sockets.sockets.has(b.id)) waitingQueue.unshift(b);
      continue;
    }
    pairs.set(a.id, b.id);
    pairs.set(b.id, a.id);
    a.emit('paired', { initiator: true });
    b.emit('paired', { initiator: false });
  }
}

io.on('connection', (socket) => {
  console.log(`[+] ${socket.id} connected (total: ${io.engine.clientsCount})`);
  waitingQueue.push(socket);
  socket.emit('waiting');
  tryMatch();

  socket.on('offer', (data) => {
    const pid = pairs.get(socket.id);
    if (pid) io.to(pid).emit('offer', data);
  });
  socket.on('answer', (data) => {
    const pid = pairs.get(socket.id);
    if (pid) io.to(pid).emit('answer', data);
  });
  socket.on('ice-candidate', (candidate) => {
    const pid = pairs.get(socket.id);
    if (pid) io.to(pid).emit('ice-candidate', candidate);
  });
  socket.on('chat-message', (text) => {
    if (typeof text !== 'string' || text.length > 1000) return;
    const pid = pairs.get(socket.id);
    if (pid) io.to(pid).emit('chat-message', text);
  });
  socket.on('skip', () => {
    unpair(socket);
    if (!waitingQueue.find((s) => s.id === socket.id)) {
      waitingQueue.push(socket);
      socket.emit('waiting');
      tryMatch();
    }
  });
  socket.on('disconnect', () => {
    console.log(`[-] ${socket.id} disconnected`);
    unpair(socket);
    removeFromQueue(socket);
  });
});

app.get('/', (_, res) =>
  res.json({ status: 'ok', waiting: waitingQueue.length, paired: pairs.size / 2 })
);

const PORT = process.env.PORT || 3001;
server.listen(PORT, () => console.log(`Server running on port ${PORT}`));
