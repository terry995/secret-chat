const http = require('http');
const WebSocket = require('ws');
const path = require('path');
const fs = require('fs');

const PORT = 8080;
const LOG_FILE = 'server.log';

// Логирование с уровнями и записью в файл //
function log(level, message) {
  const timestamp = new Date().toISOString();
  const entry = `[${timestamp}] [${level}] ${message}`;
  console.log(entry);

  // Попытка записать в файл (без падения сервера, если файл заблокирован/нет прав) //
  try {
    // Если файл новый, добавиться заголвок
    const stats = fs.existsSync(LOG_FILE) ? fs.statSync(LOG_FILE) : null;
    if (!stats || stats.size === 0) {
      fs.appendFileSync(LOG_FILE, '=== Secret-Chat Server Log ===\n', 'utf8');
    }
    fs.appendFileSync(LOG_FILE, entry + '\n', 'utf8');
  } catch (e) {
    console.error(`[ERROR] Failed to write to log file: ${e.message}`);
  }
}

// экранирование Html защита от XSS //
function escapeHtml(str) {
  if (!str) return '';
  return str
  .replace(/&/g, '&amp;')
  .replace(/</g, '&lt;')
  .replace(/>/g, '&gt;')
  .replace(/"/g, '&quot;')
  .replace(/'/g, '&#039;');
}
// Вспомогательные функции (валидация) ///
function validateNick(nick) {
  if (!nick) {
    log('WARN', 'Validation failed: nick is missing');
    return 'Anonymous';
  }
  const trimmed = nick.trim();
  if (trimmed.length === 0) {
    log('WARN', 'Validation failed: nick is empty after trim');
    return 'Anonymous';
  }
  if (trimmed.length > 32) {
    log('WARN', `Validation warning: nick truncated from ${trimmed.length} to 32 chars`);
  }
  return trimmed.slice(0, 32);
}

function validateMessage(msg) {
  if (!msg) {
    log('WARN', 'Validation failed: message is missing');
    return null;
  }
  const trimmed = msg.trim();
  if (trimmed.length === 0) {
    log('WARN', 'Validation failed: message is empty after trim');
    return null;
  }
  if (trimmed.length > 500) {
    log('WARN', `Validation warning: message truncated from ${trimmed.length} to 500 chars`);
  }
  return trimmed.slice(0, 500);
}

// Хранилище комнат //
const rooms = new Map();

// HTTP-сервер //
const server = http.createServer((req, res) => {
  const ip = req.socket.remoteAddress;
  log('INFO', `HTTP ${req.method} ${req.url} from ${ip}`);

  // Эндпоинт /status (JSON)//
  if (req.method === 'GET' && req.url === '/status') {
    const activeConnections = wss ? wss.clients.size : 0;
    const totalRooms = rooms.size;

    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      activeConnections,
      totalRooms,
      timestamp: new Date().toISOString()
    }));
    return;
  }

  // Всё остальное — отдаём index.html //
  if (req.method !== 'GET') {
    log('WARN', `HTTP ${req.method} ${req.url} rejected: method not allowed from ${ip}`);
    res.writeHead(405, { 'Content-Type': 'text/plain' });
    res.end('Method not allowed');
    return;
  }

  const filePath = path.join(__dirname, 'index.html');
  fs.readFile(filePath, (err, data) => {
    if (err) {
      log('ERROR', `Error reading index.html: ${err.message}`);
      res.writeHead(500);
      res.end('Error loading index.html');
    } else {
      res.writeHead(200, { 'Content-Type': 'text/html' });
      res.end(data);
    }
  });
});

// WebSocket-сервер //
const wss = new WebSocket.Server({ server });
let clientIdCounter = 0; // Глобальный счётчик ID клиентов

wss.on('connection', (ws, req) => {
  const clientId = ++clientIdCounter;
  ws.id = clientId;
  const ip = req.socket.remoteAddress;

  log('INFO', `WS CONNECT client#${clientId} from ${ip}`);

  const url = new URL(req.url, `http://${req.headers.host}`);
  const roomId = url.searchParams.get('room');
  const ttlRaw = parseInt(url.searchParams.get('ttl') || '3600', 10);
  const ttlSeconds = (isNaN(ttlRaw) || ttlRaw <= 0) ? 3600 : ttlRaw;

  if (isNaN(ttlRaw) || ttlRaw <= 0) {
    log('WARN', `Client#${clientId} provided invalid TTL, using default 3600s`);

  }

  if (!roomId) {
    log('WARN', `Client#${clientId} rejected: no room specified`);
    ws.close(1008, 'Room ID is required');
    return;
  }

  // Отправляем таймер клиенту //
  ws.send(JSON.stringify({
    type: 'ttl_update',
    remaining: ttlSeconds
  }));

  let room = rooms.get(roomId);

  // Создание комнаты, если её нет //
  if (!room) {
    room = {
      clients: new Set(),
      messages: [],
      ttlSeconds,
      startedAt: Date.now(),
      timer: null,
      warnTimer: null
    };
    rooms.set(roomId, room);

    // защита от отрицательной задержки если ttl<30 //
    const warnDelay = ttlSeconds > 30 ? ttlSeconds - 30 : 0;
    // таймер предупреждения за N секунд до конца //
    room.warnTimer = setTimeout(() => warnRoomBeforeExpire(roomId), warnDelay * 1000);
    // таймер удаления комнаты //
    room.timer = setTimeout(() => finishRoom(roomId), ttlSeconds * 1000);
    log('INFO', `Room created: ${roomId} (TTL: ${ttlSeconds}s, warn at ${warnDelay}s)`);
  }

  room.clients.add(ws);

  const elapsed = Math.floor((Date.now() - room.startedAt) / 1000);
  const remaining = Math.max(0, room.ttlSeconds - elapsed);

  ws.nick = 'Anonymous';
  ws.isReady = false;

  ws.send(JSON.stringify({
    type: 'ttl_update',
    remaining
  }));

  ws.send(JSON.stringify({
    type: 'history',
    messages: room.messages
  }));

  ws.on('message', (message) => {
    let data;
    try {
      data = JSON.parse(message.toString());
    } catch (e) {
      log('WARN', `Client#${ws.id} sent invalid JSON (${e.message}): {message.toString().slice(0, 100)}...`);
      return;
    }

    if (!data.type) {
      log('WARN', `Client#${ws.id} sent message without type`);
      return;
    }

    // Установка ника c проверкой уникальности //
    if (data.type === 'nick' && data.nick) {
      const safeNick = validateNick(data.nick);

       log('DEBUG', `[NICK-CHECK] Client#${ws.id} wants nick: "${safeNick}" in room ${roomId}`);
      // Проверка уникальности //
      let nickTaken = false;

       log('DEBUG', `[NICK-CHECK] Room ${roomId} has ${room.clients.size} clients before check`);

      for (const client of room.clients) {

         log('DEBUG', `[NICK-CHECK] Comparing: my="${safeNick}" vs client.nick="${client.nick}" (id=${client.id})`);
    
        if (client.nick === safeNick && client !== ws) {
          nickTaken = true;
          log('DEBUG', `[NICK-CHECK] CONFLICT FOUND for "${safeNick}"`);
          break;
        }
      }

      if (nickTaken) {
        // отправление ошибки человеку //
        ws.send(JSON.stringify({
          type: 'error',
          message: `Ник "${escapeHtml(safeNick)}" уже занят в этой комнате. Выбери другой.`
        }));
        log('WARN', `Client#${ws.id} rejected: nickname ${safeNick} is taken in room ${roomId}`);
        return;
      }

      ws.nick = safeNick;
      ws.isReady = true;
      updateUserList(roomId);
      broadcastRoom(roomId, {
        type: 'system',
        content: `${escapeHtml(ws.nick)} вошёл в чат`,
        isUrgent: false
      });
      log('INFO', `Client#${ws.id} set nickname: ${ws.nick}`);
      return;
    }

    if (!ws.isReady) {
      // log('WARN', `Client#${ws.id} tried to send message before setting nickname`);
      return;
    }

    const start = performance.now();

    // Отправка сообщения //
    if (data.type === 'message' && data.content) {
      const content = validateMessage(data.content);
      if (!content) return;

      const now = new Date();
      const timestampISO = now.toISOString();

      const msg = {
        nick: ws.nick,
        content,
        timestamp: timestampISO
      };

      room.messages.push(msg);
      if (room.messages.length > 50) {
        room.messages.shift();
      }

      broadcastRoom(roomId, {
        type: 'message',
        nick: ws.nick,
        content,
        timestamp: timestampISO
      });

      const end = performance.now();
      log('INFO', `Perf: message processing & broadcast took ${(end - start).toFixed(3)} ms`);

      log('INFO', `Client#${ws.id} sent message in room ${roomId}`);
      return;
    }
  });

  ws.on('close', () => {
    if (room) {
      room.clients.delete(ws);
      updateUserList(roomId);
      if (room.clients.size === 0 && !room.timer) {
        finishRoom(roomId);
      }
    }
    log('INFO', `WS DISCONNECT client#${ws.id} from room ${roomId || 'unknown'}`);
  });

  ws.on('error', (err) => {
    log('ERROR', `WebSocket error in room ${roomId || 'unknown'} for client#${ws.id}: ${err.message}`);
  });
});

function warnRoomBeforeExpire(roomId) {
  const room = rooms.get(roomId);
  if (!room) return;
  broadcastRoom(roomId, {
    type: 'system',
    content: '⚠️ комната скоро исчезнет (осталось 30 с)',
    isUrgent: true 
});
}
// Вспомогательные функции для комнат //

function broadcastRoom(roomId, payload) {
  const room = rooms.get(roomId);
  if (!room) return;

  const json = JSON.stringify(payload);
  for (const client of room.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(json);
    }
  }
}

function updateUserList(roomId) {
  const room = rooms.get(roomId);
  if (!room) return;

  const nicks = Array.from(room.clients).map(c => c.nick);
  broadcastRoom(roomId, {
    type: 'user_list',
    nicks
  });
}

function finishRoom(roomId) {
  const room = rooms.get(roomId);
  if (!room) return;

  rooms.delete(roomId);
  log('INFO', `Room expired: ${roomId}`);

  for (const client of room.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(JSON.stringify({
        type: 'system',
        content: 'Время жизни комнаты истекло. Создайте новую комнату.'
      }));
      client.close(1001, 'Room expired');
    }
  }
}

// Запуск сервера //
server.listen(PORT, () => {
  log('INFO', `Server started on port ${PORT}`);
  log('INFO', 'Open http://localhost:8080 to use the chat');
});
