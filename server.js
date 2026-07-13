const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 10 * 1024 * 1024,
  transports: ['websocket', 'polling'],
  cors: { origin: '*' },
  connectionStateRecovery: {},
});

app.set('trust proxy', 1);

app.use(express.static(__dirname));

app.get('/health', (_, res) => res.json({ ok: true, rooms: rooms.size, timestamp: Date.now() }));

const rooms = new Map();
const ROOM_EXPIRY_MS = 30 * 60 * 1000;

function generateId() {
  return Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
}

io.on('connection', (socket) => {
  let currentRoom = null;
  let currentNickname = '';

  socket.on('createRoom', ({ code, nickname, name }) => {
    if (rooms.has(code)) {
      socket.emit('error', 'Room code already exists');
      return;
    }
    const room = {
      code,
      name: name || `${nickname}'s Room`,
      creator: nickname,
      creatorId: socket.id,
      createdAt: new Date(),
      users: new Map(),
      mutedUsers: new Set(),
      messages: [],
      expiryTimer: null,
    };
    room.users.set(socket.id, { nickname, muted: false, admin: true });
    rooms.set(code, room);
    currentRoom = code;
    currentNickname = nickname;
    socket.join(code);

    socket.emit('roomCreated', { code });
    socket.emit('roomJoined', {
      users: Array.from(room.users.values()).map(u => ({ nickname: u.nickname })),
      roomName: room.name,
      isCreator: true,
    });
    socket.emit('message', { type: 'system', text: `You created room <strong>#${code}</strong> as <strong>${nickname}</strong>` });

    room.expiryTimer = setTimeout(() => {
      io.to(code).emit('roomExpired');
      const r = rooms.get(code);
      if (r) {
        r.users.forEach((_, sid) => { io.sockets.sockets.get(sid)?.leave(code); });
        r.expiryTimer = null;
      }
      rooms.delete(code);
    }, ROOM_EXPIRY_MS);
  });

  socket.on('joinRoom', ({ code, nickname }) => {
    const room = rooms.get(code);
    if (!room) {
      socket.emit('joinError', `Invalid room code: ${code}`);
      return;
    }
    currentRoom = code;
    currentNickname = nickname;
    socket.join(code);
    room.users.set(socket.id, { nickname, muted: false, admin: false });
    socket.emit('roomJoined', {
      users: Array.from(room.users.values()).map(u => ({ nickname: u.nickname, muted: u.muted })),
      roomName: room.name,
      isCreator: false,
      messages: room.messages,
    });
    io.to(code).emit('userJoined', { nickname });
    socket.emit('message', { type: 'system', text: `You joined room <strong>#${code}</strong> as <strong>${nickname}</strong>` });
    io.to(code).emit('message', { type: 'system', text: `${nickname} joined the room` });
  });

  socket.on('chatMessage', ({ code, text, nickname, replyTo }) => {
    const room = rooms.get(code || currentRoom);
    if (!room) return;
    const msg = { id: generateId(), type: 'friend', name: nickname, text, time: new Date(), replyTo: replyTo || null, reactions: [] };
    room.messages.push(msg);
    socket.to(code || currentRoom).emit('chatMessage', msg);
  });

  socket.on('fileMessage', ({ code, file, nickname }) => {
    const room = rooms.get(code || currentRoom);
    if (!room) return;
    const msg = { id: generateId(), type: 'friend', name: nickname, file, time: new Date(), reactions: [] };
    room.messages.push(msg);
    socket.to(code || currentRoom).emit('fileMessage', msg);
  });

  socket.on('voiceMessage', ({ code, url, nickname }) => {
    const room = rooms.get(code || currentRoom);
    if (!room) return;
    const msg = { id: generateId(), type: 'friend', name: nickname, voice: url, time: new Date(), reactions: [] };
    room.messages.push(msg);
    socket.to(code || currentRoom).emit('voiceMessage', msg);
  });

  socket.on('reaction', ({ code, msgId, emoji, add }) => {
    const room = rooms.get(code || currentRoom);
    if (!room) return;
    socket.to(code || currentRoom).emit('reaction', { msgId, emoji, add });
  });

  socket.on('typing', ({ code, nickname }) => {
    socket.to(code || currentRoom).emit('typing', { nickname });
  });

  socket.on('kick', ({ code, nickname }) => {
    const room = rooms.get(code);
    if (!room) return;
    if (room.creatorId !== socket.id) return;
    const targetEntry = [...room.users.entries()].find(([, u]) => u.nickname === nickname);
    if (!targetEntry) return;
    const [targetId] = targetEntry;
    room.users.delete(targetId);
    const targetSocket = io.sockets.sockets.get(targetId);
    if (targetSocket) {
      targetSocket.leave(code);
      targetSocket.emit('kicked');
    }
    io.to(code).emit('userLeft', { nickname });
    io.to(code).emit('message', { type: 'system', text: `${nickname} was kicked from the room` });
  });

  socket.on('mute', ({ code, nickname, target, muted }) => {
    const room = rooms.get(code);
    if (!room) return;
    if (room.creatorId !== socket.id) return;
    const targetEntry = [...room.users.entries()].find(([, u]) => u.nickname === target);
    if (!targetEntry) return;
    const [, userData] = targetEntry;
    userData.muted = muted;
    const targetSocket = io.sockets.sockets.get(targetEntry[0]);
    if (targetSocket && muted) {
      targetSocket.emit('muted');
    }
    io.to(code).emit('userMuted', { nickname: target, muted });
  });

  socket.on('leaveRoom', ({ code }) => {
    const room = rooms.get(code || currentRoom);
    if (room) {
      room.users.delete(socket.id);
      socket.leave(code || currentRoom);
      if (room.users.size === 0) {
        if (room.expiryTimer) clearTimeout(room.expiryTimer);
        rooms.delete(code || currentRoom);
      } else {
        io.to(code || currentRoom).emit('userLeft', { nickname: currentNickname });
        io.to(code || currentRoom).emit('message', { type: 'system', text: `${currentNickname} left the room` });
        // Transfer creator if the creator left
        if (room.creatorId === socket.id) {
          const nextAdmin = [...room.users.entries()][0];
          if (nextAdmin) {
            room.creatorId = nextAdmin[0];
            nextAdmin[1].admin = true;
            const nextSocket = io.sockets.sockets.get(nextAdmin[0]);
            if (nextSocket) nextSocket.emit('newAdmin');
          }
        }
      }
    }
    currentRoom = null;
    currentNickname = '';
  });

  socket.on('disconnect', () => {
    if (currentRoom) {
      const room = rooms.get(currentRoom);
      if (room) {
        room.users.delete(socket.id);
        if (room.users.size === 0) {
          if (room.expiryTimer) clearTimeout(room.expiryTimer);
          rooms.delete(currentRoom);
        } else {
          io.to(currentRoom).emit('userLeft', { nickname: currentNickname });
          io.to(currentRoom).emit('message', { type: 'system', text: `${currentNickname} disconnected` });
          if (room.creatorId === socket.id) {
            const nextAdmin = [...room.users.entries()][0];
            if (nextAdmin) {
              room.creatorId = nextAdmin[0];
              nextAdmin[1].admin = true;
              const nextSocket = io.sockets.sockets.get(nextAdmin[0]);
              if (nextSocket) nextSocket.emit('newAdmin');
            }
          }
        }
      }
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
  console.log(`Void chat server running on port ${PORT}`);
});
