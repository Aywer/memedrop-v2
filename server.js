// Serveur relais MemeDrop-like.
// Rôle : faire transiter les "drops" entre les membres d'une session, ET
// arbitrer la file d'attente pour qu'un seul média soit affiché à la fois,
// avec la même temporisation pour tout le monde (rien n'est stocké sur disque).

const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
// Taille max d'un message (fichier encodé en base64 inclus).
// 24 Mo ~= une vidéo brute d'environ 15-17 Mo une fois encodée en base64.
// Au-delà, la connexion est coupée par le protocole WebSocket lui-même
// (comportement standard, impossible à intercepter proprement côté
// serveur) : c'est pour ça que le client doit refuser d'envoyer un fichier
// trop gros AVANT de tenter l'envoi (voir MAX_FILE_MB dans control.js).
const MAX_PAYLOAD_BYTES = 24 * 1024 * 1024;

const DEFAULT_DURATION = 5; // secondes, si le client n'en précise pas (images/liens)
const MAX_DURATION_IMAGE = 30;
const MAX_DURATION_VIDEO = 180;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('memedrop-relay: ok');
});

const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD_BYTES });

// room (string) -> { members: Set<ws>, queue: [item], current: item|null,
//                     currentStartedAt: number|null, timer: Timeout|null }
const rooms = new Map();

function getRoom(room) {
  if (!rooms.has(room)) {
    rooms.set(room, { members: new Set(), queue: [], current: null, currentStartedAt: null, timer: null });
  }
  return rooms.get(room);
}

function broadcast(roomName, message, excludeWs = null) {
  const r = rooms.get(roomName);
  if (!r) return;
  const raw = JSON.stringify(message);
  for (const client of r.members) {
    if (client !== excludeWs && client.readyState === client.OPEN) client.send(raw);
  }
}

function broadcastPresence(roomName) {
  const r = rooms.get(roomName);
  if (!r) return;
  const names = [...r.members].map((c) => c.userName).filter(Boolean);
  broadcast(roomName, { type: 'presence', members: names });
}

// Calcule, pour chaque élément en attente, le temps estimé avant son affichage.
function broadcastQueueUpdate(roomName) {
  const r = rooms.get(roomName);
  if (!r) return;

  let waitSeconds = 0;
  if (r.current) {
    const elapsed = (Date.now() - r.currentStartedAt) / 1000;
    waitSeconds = Math.max(0, r.current.duration - elapsed);
  }

  const queueView = r.queue.map((item) => {
    const estimated = Math.round(waitSeconds);
    waitSeconds += item.duration;
    return { from: item.from, kind: item.payload.kind, estimatedWait: estimated };
  });

  broadcast(roomName, {
    type: 'queue-update',
    playing: r.current ? { from: r.current.from, kind: r.current.payload.kind } : null,
    queue: queueView,
  });
}

function activateNext(roomName) {
  const r = rooms.get(roomName);
  if (!r) return;

  if (r.timer) {
    clearTimeout(r.timer);
    r.timer = null;
  }

  if (r.queue.length === 0) {
    r.current = null;
    r.currentStartedAt = null;
    broadcastQueueUpdate(roomName);
    return;
  }

  const item = r.queue.shift();
  r.current = item;
  r.currentStartedAt = Date.now();

  broadcast(roomName, { type: 'show', from: item.from, payload: item.payload });
  broadcastQueueUpdate(roomName);

  // Filet de sécurité : même pour une vidéo (qui se termine normalement
  // toute seule via son évènement "ended" côté client), on force le
  // passage au média suivant si jamais elle ne se termine pas comme prévu.
  r.timer = setTimeout(() => activateNext(roomName), item.duration * 1000);
}

function stopCurrent(roomName) {
  const r = rooms.get(roomName);
  if (!r) return;
  if (r.timer) {
    clearTimeout(r.timer);
    r.timer = null;
  }
  r.current = null;
  r.currentStartedAt = null;
  broadcast(roomName, { type: 'stop' });
  activateNext(roomName);
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.clientId = crypto.randomUUID();
  ws.on('pong', () => (ws.isAlive = true));

  ws.on('message', (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch {
      return; // message mal formé, on ignore
    }

    if (msg.type === 'join') {
      ws.room = String(msg.room || '').trim().toUpperCase();
      ws.userName = String(msg.name || 'Anonyme').slice(0, 32);
      if (!ws.room) return;
      const r = getRoom(ws.room);
      r.members.add(ws);

      // Identité de cette connexion : sert à autoriser uniquement l'auteur
      // d'un média à l'arrêter pour tout le monde.
      ws.send(JSON.stringify({ type: 'welcome', clientId: ws.clientId }));

      broadcastPresence(ws.room);
      broadcastQueueUpdate(ws.room); // pour que le nouvel arrivant voie l'état actuel

      // Si un média est déjà en cours d'affichage, on le pousse aussi à ce
      // nouvel arrivant seul, avec le temps restant, pour qu'il le voie lui aussi.
      if (r.current) {
        const remaining = Math.max(0.5, r.current.duration - (Date.now() - r.currentStartedAt) / 1000);
        ws.send(JSON.stringify({
          type: 'show',
          from: r.current.from,
          payload: { ...r.current.payload, duration: remaining },
        }));
      }
      return;
    }

    if (msg.type === 'drop' && ws.room) {
      const r = getRoom(ws.room);
      const isVideo = msg.payload?.kind === 'video';
      const cap = isVideo ? MAX_DURATION_VIDEO : MAX_DURATION_IMAGE;
      const duration = Math.min(Math.max(Number(msg.payload?.duration) || DEFAULT_DURATION, 1), cap);
      const item = {
        from: ws.userName || 'Anonyme',
        senderId: ws.clientId,
        payload: { ...msg.payload, duration },
        duration,
      };

      r.queue.push(item);
      if (!r.current) {
        activateNext(ws.room);
      } else {
        broadcastQueueUpdate(ws.room);
      }
      return;
    }

    if (msg.type === 'stop' && ws.room) {
      const r = rooms.get(ws.room);
      if (!r || !r.current) return;

      const senderStillConnected = [...r.members].some((m) => m.clientId === r.current.senderId);
      const isOwner = msg.clientId === r.current.senderId;

      if (isOwner || !senderStillConnected) {
        stopCurrent(ws.room);
      } else {
        // Refus silencieux pour tout le monde sauf pour celui qui a essayé,
        // histoire de lui expliquer pourquoi rien ne s'est passé.
        ws.send(JSON.stringify({ type: 'stop-denied', owner: r.current.from }));
      }
    }
  });

  ws.on('close', () => {
    if (!ws.room) return;
    const r = rooms.get(ws.room);
    if (!r) return;
    r.members.delete(ws);
    if (r.members.size === 0) {
      if (r.timer) clearTimeout(r.timer);
      rooms.delete(ws.room);
    } else {
      broadcastPresence(ws.room);
    }
  });

  ws.on('error', () => ws.close());
});

// Ping périodique pour couper les connexions mortes
const interval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on('close', () => clearInterval(interval));

server.listen(PORT, () => {
  console.log(`MemeDrop relay listening on :${PORT}`);
});
