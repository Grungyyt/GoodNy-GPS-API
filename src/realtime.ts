import type { Shard } from './db.js';
import {
  deletePresenceRecord,
  findNearbyPresences,
  NEARBY_DEFAULT_RADIUS_METERS,
  NEARBY_MAX_RADIUS_METERS,
  PRESENCE_TTL_SECONDS,
  roundCoord,
  upsertPresence,
} from './presences.js';
import { isValidPresenceId, parsePresenceInput } from './validation.js';

/** Adaptateur minimal commun aux WebSockets Cloudflare Workers et Node (`ws`). */
export interface PresenceSocket {
  send(data: string): void;
  close(code?: number, reason?: string): void;
  onMessage(handler: (data: string) => void): void;
  onClose(handler: () => void): void;
}

/** Un message client fait au maximum 512 octets (identifiant, humeur, position, rayon). */
const MAX_CLIENT_MESSAGE_BYTES = 512;
/** Si la position ne change pas, la présence est réécrite au moins toutes les 25 s. */
const PRESENCE_REFRESH_MS = 25_000;
/** Limite par connexion : 12 messages en réserve, 1,5 message par seconde en continu. */
const RATE_LIMIT_CAPACITY = 12;
const RATE_LIMIT_PER_SECOND = 1.5;

function sendJson(socket: PresenceSocket, value: unknown): void {
  try {
    socket.send(JSON.stringify(value));
  } catch {
    // Socket déjà fermé : rien à faire.
  }
}

/**
 * Boucle serveur d'une connexion `/ws/presence`.
 *
 * Le client envoie { type: "update", id, mood, lat, lng, radius? } à chaque
 * position ou toutes les 2 s. Le serveur enregistre la présence dans Neon
 * (position précise à 6 décimales, TTL 5 min) et répond aussitôt avec la liste des
 * personnes autour : { type: "nearby", count, radius, presences }.
 * { type: "leave", id } retire la présence ; la fermeture du socket aussi.
 */
export function attachPresenceSocket(
  socket: PresenceSocket,
  shards: Shard[],
  options: { waitUntil?: (promise: Promise<unknown>) => void } = {},
): void {
  let closed = false;
  let hasPresence = false;
  let presenceId: string | null = null;
  let lastWriteAt = 0;
  let lastWriteKey = '';
  let tokens = RATE_LIMIT_CAPACITY;
  let lastTokenAt = Date.now();
  let chain: Promise<void> = Promise.resolve();

  const handleUpdate = async (message: Record<string, unknown>) => {
    const parsed = parsePresenceInput({
      id: message.id,
      mood: message.mood,
      lat: message.lat,
      lng: message.lng,
    });
    if (!parsed.ok) {
      sendJson(socket, { type: 'error', error: parsed.error });
      return;
    }

    let radius = NEARBY_DEFAULT_RADIUS_METERS;
    if (message.radius !== undefined) {
      const raw = message.radius;
      if (
        typeof raw !== 'number' ||
        !Number.isFinite(raw) ||
        raw < 100 ||
        raw > NEARBY_MAX_RADIUS_METERS
      ) {
        sendJson(socket, {
          type: 'error',
          error: `« radius » doit être un nombre entre 100 et ${NEARBY_MAX_RADIUS_METERS} mètres.`,
        });
        return;
      }
      radius = Math.round(raw);
    }

    const { id, mood, lat, lng } = parsed.value;
    const now = Date.now();
    const key = `${mood}:${roundCoord(lat)}:${roundCoord(lng)}`;
    const shouldWrite =
      !hasPresence ||
      id !== presenceId ||
      key !== lastWriteKey ||
      now - lastWriteAt >= PRESENCE_REFRESH_MS;

    if (shouldWrite) {
      await upsertPresence(shards, { id, mood, lat, lng });
      hasPresence = true;
      presenceId = id;
      lastWriteAt = now;
      lastWriteKey = key;
    }

    const presences = await findNearbyPresences(shards, {
      lat,
      lng,
      radius,
      exclude: id,
    });
    sendJson(socket, {
      type: 'nearby',
      count: presences.length,
      radius,
      ttlSeconds: PRESENCE_TTL_SECONDS,
      at: new Date().toISOString(),
      presences,
    });
  };

  const handleLeave = async (message: Record<string, unknown>) => {
    if (typeof message.id !== 'string' || !isValidPresenceId(message.id)) {
      sendJson(socket, { type: 'error', error: 'Identifiant de présence invalide.' });
      return;
    }
    await deletePresenceRecord(shards, message.id);
    if (message.id === presenceId) {
      hasPresence = false;
      presenceId = null;
      lastWriteKey = '';
    }
    sendJson(socket, { type: 'left', id: message.id });
  };

  const handleMessage = async (raw: string) => {
    if (closed) return;
    if (new TextEncoder().encode(raw).byteLength > MAX_CLIENT_MESSAGE_BYTES) {
      sendJson(socket, { type: 'error', error: 'Message trop volumineux.' });
      socket.close(1009, 'Message too large');
      return;
    }

    let message: unknown;
    try {
      message = JSON.parse(raw);
    } catch {
      sendJson(socket, { type: 'error', error: 'Message JSON invalide.' });
      return;
    }
    if (!message || typeof message !== 'object' || Array.isArray(message)) {
      sendJson(socket, { type: 'error', error: 'Le message doit être un objet JSON.' });
      return;
    }

    const object = message as Record<string, unknown>;
    if (object.type === 'update') {
      await handleUpdate(object);
    } else if (object.type === 'leave') {
      await handleLeave(object);
    } else {
      sendJson(socket, { type: 'error', error: 'Type de message inconnu.' });
    }
  };

  socket.onMessage((raw) => {
    if (closed) return;
    const now = Date.now();
    tokens = Math.min(
      RATE_LIMIT_CAPACITY,
      tokens + ((now - lastTokenAt) / 1000) * RATE_LIMIT_PER_SECOND,
    );
    lastTokenAt = now;
    if (tokens < 1) {
      socket.close(1008, 'Rate limited');
      return;
    }
    tokens -= 1;
    chain = chain.then(() => handleMessage(raw)).catch((error) => {
      console.error('Présence WebSocket :', error);
      sendJson(socket, { type: 'error', error: 'Erreur interne du serveur.' });
    });
  });

  socket.onClose(() => {
    if (closed) return;
    closed = true;
    const id = presenceId;
    if (hasPresence && id) {
      const cleanup = deletePresenceRecord(shards, id).catch(() => undefined);
      if (options.waitUntil) options.waitUntil(cleanup);
      else void cleanup;
    }
  });
}
