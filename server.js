'use strict';

const http = require('http');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 8080);
const HOST = process.env.HOST || '0.0.0.0';
const HOST_GRACE_MS = Math.max(2000, Number(process.env.HOST_GRACE_MS || 25000));
const IDLE_CUTOFF_MS = Math.max(15000, Number(process.env.IDLE_CUTOFF_MS || 45000));
const PROXY_PING_MS = Math.max(10000, Number(process.env.PROXY_PING_MS || 20000));
const MAX_PAYLOAD_BYTES = 256 * 1024;
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const PROTOCOL_VERSION = 2;
const STARTED_AT = Date.now();

/**
 * @type {Map<string, {
 *   code: string,
 *   hostToken: string,
 *   hostWs: WebSocket | null,
 *   hostDisconnectTimer: NodeJS.Timeout | null,
 *   beacon: object,
 *   clients: Map<string, WebSocket>,
 *   createdAt: number
 * }>}
 */
const rooms = new Map();
let isShuttingDown = false;

function generateRoomCode() {
  for (let attempt = 0; attempt < 32; attempt++) {
    let code = '';
    const bytes = crypto.randomBytes(6);
    for (let i = 0; i < 6; i++) {
      code += CODE_ALPHABET[bytes[i] % CODE_ALPHABET.length];
    }
    if (!rooms.has(code)) return code;
  }
  return crypto.randomBytes(3).toString('hex').toUpperCase();
}

function generateToken() {
  return crypto.randomBytes(16).toString('hex');
}

function sendJson(ws, obj) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  try {
    ws.send(JSON.stringify(obj));
  } catch (_) {}
}

function safeParse(raw) {
  try {
    return JSON.parse(typeof raw === 'string' ? raw : raw.toString('utf8'));
  } catch (_) {
    return null;
  }
}

function destroyRoom(code, reasonText, closeCode = 4000) {
  const room = rooms.get(code);
  if (!room) return;

  if (room.hostDisconnectTimer) {
    clearTimeout(room.hostDisconnectTimer);
    room.hostDisconnectTimer = null;
  }

  rooms.delete(code);

  for (const [cid, cws] of room.clients.entries()) {
    if (cws && cws.meta) {
      cws.meta.roomCode = null;
      cws.meta.role = null;
      cws.meta.clientId = null;
    }
    sendJson(cws, { cmd: 'error', roomCode: code, clientId: cid, data: reasonText });
    try { cws.close(closeCode, 'Room closed'); } catch (_) {}
  }
  room.clients.clear();
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, HEAD, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate');
  res.setHeader('Content-Type', 'application/json; charset=utf-8');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  const urlPath = (req.url || '/').split('?')[0];
  const forwardedProto = String(req.headers['x-forwarded-proto'] || '').split(',')[0].trim().toLowerCase();

  if (urlPath === '/health' || urlPath === '/') {
    const statusCode = isShuttingDown ? 503 : 200;
    res.writeHead(statusCode);
    if (req.method === 'HEAD') {
      res.end();
      return;
    }
    res.end(JSON.stringify({
      ok: !isShuttingDown,
      service: 'mafia-nours-relay',
      protocolVersion: PROTOCOL_VERSION,
      rooms: rooms.size,
      clients: wss ? wss.clients.size : 0,
      uptimeSec: Math.floor((Date.now() - STARTED_AT) / 1000),
      proto: forwardedProto || 'http',
      ts: Date.now()
    }));
    return;
  }

  if (urlPath === '/rooms') {
    const publicRooms = [];
    for (const room of rooms.values()) {
      if (!room.hostWs || room.hostWs.readyState !== WebSocket.OPEN) continue;
      if (room.beacon && room.beacon.isPrivate) continue;
      publicRooms.push(Object.assign({}, room.beacon, { roomCode: room.code }));
    }
    res.writeHead(200);
    if (req.method === 'HEAD') {
      res.end();
      return;
    }
    res.end(JSON.stringify({ ok: true, rooms: publicRooms }));
    return;
  }

  res.writeHead(404);
  if (req.method === 'HEAD') {
    res.end();
    return;
  }
  res.end(JSON.stringify({ ok: false, error: 'Not found' }));
});

server.keepAliveTimeout = 65000;
server.headersTimeout = 66000;

const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD_BYTES });

wss.on('connection', (ws) => {
  if (isShuttingDown) {
    try { ws.close(1001, 'Server restarting'); } catch (_) {}
    return;
  }

  ws.meta = { role: null, roomCode: null, clientId: null, lastSeen: Date.now() };

  ws.on('pong', () => {
    if (ws.meta) ws.meta.lastSeen = Date.now();
  });

  ws.on('ping', () => {
    if (ws.meta) ws.meta.lastSeen = Date.now();
  });

  ws.on('message', (raw) => {
    ws.meta.lastSeen = Date.now();
    const pkt = safeParse(raw);
    if (!pkt || typeof pkt.cmd !== 'string') return;

    switch (pkt.cmd) {
      case 'ping': {
        sendJson(ws, { cmd: 'pong', roomCode: ws.meta.roomCode || '', clientId: ws.meta.clientId || '', data: '' });
        break;
      }

      case 'host': {
        cleanupSocket(ws, false);
        const code = generateRoomCode();
        const hostToken = generateToken();
        const beacon = safeParse(pkt.data) || {};
        beacon.roomCode = code;

        const room = {
          code,
          hostToken,
          hostWs: ws,
          hostDisconnectTimer: null,
          beacon,
          clients: new Map(),
          createdAt: Date.now()
        };
        rooms.set(code, room);
        ws.meta.role = 'host';
        ws.meta.roomCode = code;
        ws.meta.clientId = 'host';

        sendJson(ws, {
          cmd: 'hosted',
          roomCode: code,
          clientId: 'host',
          data: JSON.stringify({
            hostToken,
            graceMs: HOST_GRACE_MS,
            protocolVersion: PROTOCOL_VERSION
          })
        });
        break;
      }

      case 'resume_host': {
        cleanupSocket(ws, false);
        const code = String(pkt.roomCode || '').trim().toUpperCase();
        const payload = safeParse(pkt.data) || {};
        const token = String(payload.hostToken || '');
        const room = rooms.get(code);

        if (!room || !token || room.hostToken !== token) {
          sendJson(ws, {
            cmd: 'error',
            roomCode: code,
            clientId: 'host',
            data: 'امکان بازیابی نشست میزبان وجود ندارد.'
          });
          return;
        }

        if (room.hostDisconnectTimer) {
          clearTimeout(room.hostDisconnectTimer);
          room.hostDisconnectTimer = null;
        }

        if (room.hostWs && room.hostWs !== ws) {
          try {
            if (room.hostWs.meta) {
              room.hostWs.meta.roomCode = null;
              room.hostWs.meta.role = null;
            }
            room.hostWs.close(4002, 'Host resumed on new connection');
          } catch (_) {}
        }

        room.hostWs = ws;
        ws.meta.role = 'host';
        ws.meta.roomCode = code;
        ws.meta.clientId = 'host';

        sendJson(ws, {
          cmd: 'hosted',
          roomCode: code,
          clientId: 'host',
          data: JSON.stringify({
            hostToken: room.hostToken,
            graceMs: HOST_GRACE_MS,
            resumed: true,
            protocolVersion: PROTOCOL_VERSION,
            clients: Array.from(room.clients.keys())
          })
        });

        for (const [cid, cws] of room.clients.entries()) {
          sendJson(cws, { cmd: 'host_reconnected', roomCode: code, clientId: cid, data: '' });
        }
        break;
      }

      case 'close_room': {
        if (ws.meta.role !== 'host' || !ws.meta.roomCode) return;
        const code = ws.meta.roomCode;
        ws.meta.roomCode = null;
        ws.meta.role = null;
        ws.meta.clientId = null;
        destroyRoom(code, 'میزبان اتاق را بست.', 4000);
        break;
      }

      case 'update_room': {
        if (ws.meta.role !== 'host' || !ws.meta.roomCode) return;
        const room = rooms.get(ws.meta.roomCode);
        if (!room) return;
        const nextBeacon = safeParse(pkt.data);
        if (nextBeacon) {
          nextBeacon.roomCode = room.code;
          room.beacon = nextBeacon;
        }
        break;
      }

      case 'join': {
        cleanupSocket(ws, false);
        const code = String(pkt.roomCode || '').trim().toUpperCase();
        const room = rooms.get(code);
        if (!room || !room.hostWs || room.hostWs.readyState !== WebSocket.OPEN) {
          sendJson(ws, { cmd: 'error', roomCode: code, clientId: '', data: 'اتاقی با این کد روی سرور پیدا نشد.' });
          return;
        }

        const clientId = 'c_' + crypto.randomBytes(6).toString('hex');
        room.clients.set(clientId, ws);
        ws.meta.role = 'guest';
        ws.meta.roomCode = code;
        ws.meta.clientId = clientId;

        sendJson(ws, { cmd: 'joined', roomCode: code, clientId, data: '' });
        sendJson(room.hostWs, { cmd: 'client_joined', roomCode: code, clientId, data: '' });
        break;
      }

      case 'to_host': {
        if (ws.meta.role !== 'guest' || !ws.meta.roomCode) return;
        const room = rooms.get(ws.meta.roomCode);
        if (!room) {
          sendJson(ws, { cmd: 'error', roomCode: ws.meta.roomCode, clientId: ws.meta.clientId, data: 'اتاق بسته شده است.' });
          return;
        }
        if (!room.hostWs || room.hostWs.readyState !== WebSocket.OPEN) {
          if (room.hostDisconnectTimer) {
            sendJson(ws, { cmd: 'host_reconnecting', roomCode: room.code, clientId: ws.meta.clientId, data: String(HOST_GRACE_MS) });
          } else {
            sendJson(ws, { cmd: 'error', roomCode: room.code, clientId: ws.meta.clientId, data: 'ارتباط با گوشی میزبان قطع شد.' });
          }
          return;
        }
        sendJson(room.hostWs, {
          cmd: 'to_host',
          roomCode: room.code,
          clientId: ws.meta.clientId,
          data: pkt.data || ''
        });
        break;
      }

      case 'to_client': {
        if (ws.meta.role !== 'host' || !ws.meta.roomCode || !pkt.clientId) return;
        const room = rooms.get(ws.meta.roomCode);
        if (!room) return;
        const targetWs = room.clients.get(pkt.clientId);
        if (targetWs && targetWs.readyState === WebSocket.OPEN) {
          sendJson(targetWs, {
            cmd: 'from_host',
            roomCode: room.code,
            clientId: pkt.clientId,
            data: pkt.data || ''
          });
        }
        break;
      }

      case 'broadcast': {
        if (ws.meta.role !== 'host' || !ws.meta.roomCode) return;
        const room = rooms.get(ws.meta.roomCode);
        if (!room) return;
        const payload = JSON.stringify({
          cmd: 'from_host',
          roomCode: room.code,
          clientId: '',
          data: pkt.data || ''
        });
        for (const clientWs of room.clients.values()) {
          if (clientWs.readyState === WebSocket.OPEN) {
            try { clientWs.send(payload); } catch (_) {}
          }
        }
        break;
      }

      case 'signal': {
        if (!ws.meta.roomCode || !ws.meta.clientId) return;
        const room = rooms.get(ws.meta.roomCode);
        if (!room) return;
        const targetId = String(pkt.clientId || '').trim();
        const forwarded = {
          cmd: 'signal',
          roomCode: room.code,
          clientId: ws.meta.clientId,
          data: pkt.data || ''
        };

        if (targetId === 'host') {
          if (room.hostWs && room.hostWs !== ws) sendJson(room.hostWs, forwarded);
        } else if (targetId) {
          const targetWs = room.clients.get(targetId);
          if (targetWs && targetWs !== ws) sendJson(targetWs, forwarded);
        } else {
          if (room.hostWs && room.hostWs !== ws) sendJson(room.hostWs, forwarded);
          for (const cws of room.clients.values()) {
            if (cws !== ws) sendJson(cws, forwarded);
          }
        }
        break;
      }

      case 'kick': {
        if (ws.meta.role !== 'host' || !ws.meta.roomCode || !pkt.clientId) return;
        const room = rooms.get(ws.meta.roomCode);
        if (!room) return;
        const targetWs = room.clients.get(pkt.clientId);
        if (targetWs) {
          room.clients.delete(pkt.clientId);
          if (targetWs.meta) {
            targetWs.meta.roomCode = null;
            targetWs.meta.role = null;
            targetWs.meta.clientId = null;
          }
          try { targetWs.close(4001, 'Kicked'); } catch (_) {}
        }
        break;
      }
    }
  });

  ws.on('close', () => cleanupSocket(ws, !isShuttingDown));
  ws.on('error', () => cleanupSocket(ws, !isShuttingDown));
});

function cleanupSocket(ws, allowHostGrace) {
  if (!ws || !ws.meta || !ws.meta.roomCode) return;
  const code = ws.meta.roomCode;
  const role = ws.meta.role;
  const clientId = ws.meta.clientId;

  ws.meta.roomCode = null;
  ws.meta.role = null;
  ws.meta.clientId = null;

  const room = rooms.get(code);
  if (!room) return;

  if (role === 'host' && room.hostWs === ws) {
    room.hostWs = null;

    if (!allowHostGrace || room.clients.size === 0) {
      destroyRoom(code, 'گوشی میزبان اتاق را بست یا ارتباطش قطع شد.', 4000);
      return;
    }

    for (const [cid, cws] of room.clients.entries()) {
      sendJson(cws, { cmd: 'host_reconnecting', roomCode: code, clientId: cid, data: String(HOST_GRACE_MS) });
    }

    room.hostDisconnectTimer = setTimeout(() => {
      const current = rooms.get(code);
      if (current && (!current.hostWs || current.hostWs.readyState !== WebSocket.OPEN)) {
        destroyRoom(code, 'گوشی میزبان نتوانست دوباره متصل شود و اتاق بسته شد.', 4000);
      }
    }, HOST_GRACE_MS);
  } else if (role === 'guest' && clientId) {
    if (room.clients.delete(clientId) && room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
      sendJson(room.hostWs, { cmd: 'client_left', roomCode: code, clientId, data: '' });
    }
  }
}

const idleSweepTimer = setInterval(() => {
  const cutoff = Date.now() - IDLE_CUTOFF_MS;
  for (const ws of wss.clients) {
    if (ws.meta && ws.meta.lastSeen < cutoff) {
      try { ws.terminate(); } catch (_) {}
    }
  }
}, 15000);
idleSweepTimer.unref();

const proxyKeepAliveTimer = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.readyState === WebSocket.OPEN) {
      try { ws.ping(); } catch (_) {}
    }
  }
}, PROXY_PING_MS);
proxyKeepAliveTimer.unref();

function gracefulShutdown(signal) {
  if (isShuttingDown) return;
  isShuttingDown = true;
  console.log(`[MafiaNours Relay v${PROTOCOL_VERSION}] Shutting down (${signal})...`);

  clearInterval(idleSweepTimer);
  clearInterval(proxyKeepAliveTimer);

  for (const code of Array.from(rooms.keys())) {
    destroyRoom(code, 'سرور رله در حال راه‌اندازی مجدد است.', 1001);
  }

  for (const ws of wss.clients) {
    try { ws.close(1001, 'Server restarting'); } catch (_) {}
  }

  const forceTimer = setTimeout(() => process.exit(0), 2500);
  forceTimer.unref();

  wss.close(() => {
    server.close(() => process.exit(0));
  });
}

process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('SIGINT', () => gracefulShutdown('SIGINT'));

server.listen(PORT, HOST, () => {
  console.log(`[MafiaNours Relay v${PROTOCOL_VERSION}] Listening on ${HOST}:${PORT} (hostGraceMs=${HOST_GRACE_MS})`);
});