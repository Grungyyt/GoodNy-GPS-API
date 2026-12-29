import { Hono, type Context } from 'hono';
import { cors } from 'hono/cors';
import type { Shard } from './db.js';
import { createRateLimitMiddleware } from './rateLimit.js';
import { shardIndexForKey } from './sharding.js';
import {
  isValidPresenceId,
  isValidRecordId,
  isValidReportId,
  MAX_PRESENCE_BODY_BYTES,
  MAX_RECORD_BODY_BYTES,
  MAX_REPORT_BODY_BYTES,
  parsePresenceInput,
  parseRecordInput,
  parseReportInput,
  readValidatedJson,
} from './validation.js';

interface RecordRow {
  id: string;
  kind: string;
  payload: unknown;
  created_at: Date | string;
  updated_at: Date | string;
}

interface ReportRow {
  id: string;
  type: string;
  lat: number;
  lng: number;
  area: string;
  confirmations: number;
  created_at: Date | string;
  updated_at: Date | string;
  expires_at: Date | string;
}

interface ShardMeta {
  name: string;
  projectId: string;
}

interface PresenceRow {
  id: string;
  mood: string;
  lat: number;
  lng: number;
  created_at: Date | string;
  updated_at: Date | string;
  expires_at: Date | string;
}

interface ApiPresence {
  id: string;
  mood: string;
  lat: number;
  lng: number;
  updatedAt: string;
  expiresAt: string;
}

interface NearbyPresence extends ApiPresence {
  distanceMeters: number;
}

interface ApiRecord {
  id: string;
  kind: string;
  payload: unknown;
  createdAt: string;
  updatedAt: string;
  shard: ShardMeta;
}

interface ApiReport {
  id: string;
  type: string;
  lat: number;
  lng: number;
  area: string;
  confirmations: number;
  createdAt: string;
  updatedAt: string;
  expiresAt: string;
  shard: ShardMeta;
}

/** Origines navigateur autorisées : site GitHub Pages, aperçus Freebuff et développement local. */
const ALLOWED_ORIGIN_PATTERNS = [
  /^https:\/\/goodny\.vth-mc\.fr$/,
  /^https:\/\/grungyyt\.github\.io$/,
  /^https:\/\/goodny-gps-[a-z0-9-]+\.freebuff\.site$/,
  /^https?:\/\/localhost(?::\d+)?$/,
  /^https?:\/\/127\.0\.0\.1(?::\d+)?$/,
];

function isAllowedOrigin(origin: string): boolean {
  return ALLOWED_ORIGIN_PATTERNS.some((pattern) => pattern.test(origin));
}

export interface AppOptions {
  /** Résolveur d'adresse client fourni par l'adaptateur (Worker ou Node). */
  getClientIp?: (c: Context) => string;
}

/** Durée de vie d'un signalement : 24 heures après sa création. */
export const REPORT_TTL_HOURS = 24;

/** Durée de vie d'une présence : 5 minutes sans battement de cœur. */
export const PRESENCE_TTL_SECONDS = 300;
export const NEARBY_DEFAULT_RADIUS_METERS = 3000;
export const NEARBY_MAX_RADIUS_METERS = 10000;
const NEARBY_RESULT_LIMIT = 50;
const NEARBY_QUERY_LIMIT = 200;

const PRESENCE_COLUMNS = 'id, mood, lat, lng, created_at, updated_at, expires_at';

const REPORT_COLUMNS =
  'id, type, lat, lng, area, confirmations, created_at, updated_at, expires_at';

function isoDate(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function toApiRecord(shard: ShardMeta, row: RecordRow): ApiRecord {
  return {
    id: row.id,
    kind: row.kind,
    payload: row.payload,
    createdAt: isoDate(row.created_at),
    updatedAt: isoDate(row.updated_at),
    shard,
  };
}

function toApiReport(shard: ShardMeta, row: ReportRow): ApiReport {
  return {
    id: row.id,
    type: row.type,
    lat: Number(row.lat),
    lng: Number(row.lng),
    area: row.area,
    confirmations: Number(row.confirmations),
    createdAt: isoDate(row.created_at),
    updatedAt: isoDate(row.updated_at),
    expiresAt: isoDate(row.expires_at),
    shard,
  };
}

function shardMeta(shard: Shard): ShardMeta {
  return { name: shard.name, projectId: shard.projectId };
}

/** Arrondit une coordonnée à 3 décimales (environ 110 m) pour protéger la vie privée. */
function roundCoord(value: number): number {
  return Math.round(value * 1000) / 1000;
}

function haversineMeters(aLat: number, aLng: number, bLat: number, bLng: number): number {
  const toRad = (degrees: number) => (degrees * Math.PI) / 180;
  const dLat = toRad(bLat - aLat);
  const dLng = toRad(bLng - aLng);
  const lat1 = toRad(aLat);
  const lat2 = toRad(bLat);
  const h =
    Math.sin(dLat / 2) ** 2 + Math.cos(lat1) * Math.cos(lat2) * Math.sin(dLng / 2) ** 2;
  return 2 * 6_371_000 * Math.asin(Math.min(1, Math.sqrt(h)));
}

function toApiPresence(row: PresenceRow): ApiPresence {
  return {
    id: row.id,
    mood: row.mood,
    lat: Number(row.lat),
    lng: Number(row.lng),
    updatedAt: isoDate(row.updated_at),
    expiresAt: isoDate(row.expires_at),
  };
}

/** Supprime les présences expirées (plus de 5 minutes sans battement de cœur). */
export async function cleanupExpiredPresences(shards: Shard[]): Promise<void> {
  await Promise.allSettled(
    shards.map((shard) => shard.pool.query('DELETE FROM presences WHERE expires_at <= now()')),
  );
}

/** Supprime les signalements expirés sur tous les serveurs. */
export async function cleanupExpiredReports(shards: Shard[]): Promise<void> {
  await Promise.allSettled(
    shards.map((shard) => shard.pool.query('DELETE FROM reports WHERE expires_at <= now()')),
  );
}

async function probeShard(shard: Shard) {
  const startedAt = performance.now();
  try {
    const result = await shard.pool.query<{ total: string }>(
      'SELECT count(*)::text AS total FROM records',
    );
    const reports = await shard.pool.query<{ total: string }>(
      'SELECT count(*)::text AS total FROM reports WHERE expires_at > now()',
    );
    return {
      ...shardMeta(shard),
      status: 'ok' as const,
      latencyMs: Math.round(performance.now() - startedAt),
      records: Number(result.rows[0]?.total ?? 0),
      reports: Number(reports.rows[0]?.total ?? 0),
    };
  } catch (error) {
    return {
      ...shardMeta(shard),
      status: 'error' as const,
      latencyMs: Math.round(performance.now() - startedAt),
      records: null,
      reports: null,
      error: error instanceof Error ? error.message : 'Erreur inconnue',
    };
  }
}

export function createApp(shards: Shard[], options: AppOptions = {}): Hono {
  if (shards.length === 0) {
    throw new Error('Au moins un serveur Neon est requis.');
  }

  const app = new Hono();

  app.use(
    '*',
    cors({
      origin: (origin) => (origin && isAllowedOrigin(origin) ? origin : null),
      allowMethods: ['GET', 'HEAD', 'POST', 'DELETE', 'OPTIONS'],
      allowHeaders: ['Content-Type'],
      exposeHeaders: [
        'RateLimit-Limit',
        'RateLimit-Remaining',
        'RateLimit-Reset',
        'Retry-After',
      ],
    }),
  );
  app.use(
    '*',
    createRateLimitMiddleware(shards, options.getClientIp ?? (() => 'unknown')),
  );

  app.onError((error, c) => {
    console.error(error);
    return c.json({ error: 'Erreur interne du serveur.' }, 500);
  });

  app.get('/', (c) =>
    c.json({
      name: 'GoodNy GPS API',
      description:
        'Répartit les enregistrements et les signalements entre plusieurs serveurs Neon par hachage de leur identifiant. Les signalements expirent après 24 heures.',
      shards: shards.length,
      reportTtlHours: REPORT_TTL_HOURS,
      endpoints: {
        health: 'GET /health',
        shards: 'GET /shards',
        create: 'POST /records',
        get: 'GET /records/:id',
        list: 'GET /records?limit=50',
        delete: 'DELETE /records/:id',
        reports: 'GET /reports',
        createReport: 'POST /reports',
        confirmReport: 'POST /reports/:id/confirm',
        deleteReport: 'DELETE /reports/:id',
        sharePresence: 'POST /presence',
        nearbyPresences: 'GET /presence?lat=&lng=&radius=&exclude=',
        deletePresence: 'DELETE /presence/:id',
      },
    }),
  );

  app.get('/health', async (c) => {
    const probes = await Promise.all(shards.map(probeShard));
    const healthy = probes.every((probe) => probe.status === 'ok');
    return c.json(
      {
        status: healthy ? 'ok' : 'degraded',
        shards: probes,
      },
      healthy ? 200 : 503,
    );
  });

  app.get('/shards', async (c) => {
    const probes = await Promise.all(shards.map(probeShard));
    return c.json({
      strategy: 'hash',
      key: 'record id',
      shards: probes,
    });
  });

  app.post('/records', async (c) => {
    const parsed = await readValidatedJson(c, MAX_RECORD_BODY_BYTES, parseRecordInput);
    if (!parsed.ok) return c.json({ error: parsed.error }, parsed.status);
    const { kind, payload } = parsed.value;
    const id = parsed.value.id ?? crypto.randomUUID();
    const shard = shards[shardIndexForKey(id, shards.length)]!;
    try {
      const result = await shard.pool.query<RecordRow>(
        `INSERT INTO records (id, kind, payload)
         VALUES ($1, $2, $3::jsonb)
         RETURNING id, kind, payload, created_at, updated_at`,
        [id, kind, JSON.stringify(payload)],
      );
      return c.json(toApiRecord(shardMeta(shard), result.rows[0]!), 201);
    } catch (error) {
      if (
        typeof error === 'object' &&
        error !== null &&
        'code' in error &&
        error.code === '23505'
      ) {
        return c.json({ error: 'Un enregistrement avec cet identifiant existe déjà.' }, 409);
      }
      throw error;
    }
  });

  app.get('/records', async (c) => {
    const rawLimit = c.req.query('limit');
    let limit = 50;
    if (rawLimit !== undefined) {
      const parsed = Number(rawLimit);
      if (!Number.isInteger(parsed) || parsed < 1 || parsed > 200) {
        return c.json({ error: '« limit » doit être un entier entre 1 et 200.' }, 400);
      }
      limit = parsed;
    }

    const perShard = await Promise.all(
      shards.map(async (shard) => {
        const result = await shard.pool.query<RecordRow>(
          `SELECT id, kind, payload, created_at, updated_at
           FROM records
           ORDER BY created_at DESC, id DESC
           LIMIT $1`,
          [limit],
        );
        return result.rows.map((row) => toApiRecord(shardMeta(shard), row));
      }),
    );

    const records = perShard
      .flat()
      .sort((a, b) => b.createdAt.localeCompare(a.createdAt) || b.id.localeCompare(a.id))
      .slice(0, limit);

    return c.json({ count: records.length, limit, records });
  });

  app.get('/records/:id', async (c) => {
    const id = c.req.param('id');
    if (!id || !isValidRecordId(id)) {
      return c.json({ error: 'Identifiant invalide.' }, 400);
    }
    const shard = shards[shardIndexForKey(id, shards.length)]!;
    const result = await shard.pool.query<RecordRow>(
      `SELECT id, kind, payload, created_at, updated_at
       FROM records
       WHERE id = $1`,
      [id],
    );
    const row = result.rows[0];
    if (!row) {
      return c.json(
        { error: 'Enregistrement introuvable sur le serveur assigné.', shard: shard.name },
        404,
      );
    }
    return c.json(toApiRecord(shardMeta(shard), row));
  });

  app.delete('/records/:id', async (c) => {
    const id = c.req.param('id');
    if (!id || !isValidRecordId(id)) {
      return c.json({ error: 'Identifiant invalide.' }, 400);
    }
    const shard = shards[shardIndexForKey(id, shards.length)]!;
    const result = await shard.pool.query<{ id: string }>(
      'DELETE FROM records WHERE id = $1 RETURNING id',
      [id],
    );
    if (result.rowCount === 0) {
      return c.json(
        { error: 'Enregistrement introuvable sur le serveur assigné.', shard: shard.name },
        404,
      );
    }
    return c.json({ deleted: true, id, shard: shardMeta(shard) });
  });

  // --- Signalements communautaires (expiration automatique après 24 h) ---

  app.get('/reports', async (c) => {
    const rawLimit = c.req.query('limit');
    let limit = 100;
    if (rawLimit !== undefined) {
      const parsed = Number(rawLimit);
      if (!Number.isInteger(parsed) || parsed < 1 || parsed > 200) {
        return c.json({ error: '« limit » doit être un entier entre 1 et 200.' }, 400);
      }
      limit = parsed;
    }

    // Purge opportuniste : les signalements de plus de 24 h sont supprimés.
    await cleanupExpiredReports(shards);

    const perShard = await Promise.all(
      shards.map(async (shard) => {
        const result = await shard.pool.query<ReportRow>(
          `SELECT ${REPORT_COLUMNS}
           FROM reports
           WHERE expires_at > now()
           ORDER BY created_at DESC, id DESC
           LIMIT $1`,
          [limit],
        );
        return result.rows.map((row) => toApiReport(shardMeta(shard), row));
      }),
    );

    const reports = perShard
      .flat()
      .sort((a, b) => b.createdAt.localeCompare(a.createdAt) || b.id.localeCompare(a.id))
      .slice(0, limit);

    return c.json({ count: reports.length, limit, ttlHours: REPORT_TTL_HOURS, reports });
  });

  app.post('/reports', async (c) => {
    const parsed = await readValidatedJson(c, MAX_REPORT_BODY_BYTES, parseReportInput);
    if (!parsed.ok) return c.json({ error: parsed.error }, parsed.status);
    const { type, lat, lng, area } = parsed.value;

    const id = `report-${crypto.randomUUID()}`;
    const shard = shards[shardIndexForKey(id, shards.length)]!;
    await cleanupExpiredReports(shards);
    const result = await shard.pool.query<ReportRow>(
      `INSERT INTO reports (id, type, lat, lng, area, confirmations, expires_at)
       VALUES ($1, $2, $3, $4, $5, 1, now() + ($6 * interval '1 hour'))
       RETURNING ${REPORT_COLUMNS}`,
      [id, type, lat, lng, area, REPORT_TTL_HOURS],
    );
    return c.json({ report: toApiReport(shardMeta(shard), result.rows[0]!) }, 201);
  });

  app.post('/reports/:id/confirm', async (c) => {
    const id = c.req.param('id');
    if (!id || !isValidReportId(id)) {
      return c.json({ error: 'Identifiant de signalement invalide.' }, 400);
    }
    const shard = shards[shardIndexForKey(id, shards.length)]!;
    const result = await shard.pool.query<ReportRow>(
      `UPDATE reports
       SET confirmations = confirmations + 1, updated_at = now()
       WHERE id = $1 AND expires_at > now()
       RETURNING ${REPORT_COLUMNS}`,
      [id],
    );
    const row = result.rows[0];
    if (!row) {
      await shard.pool.query('DELETE FROM reports WHERE id = $1 AND expires_at <= now()', [id]);
      return c.json({ error: 'Signalement expiré ou introuvable.' }, 404);
    }
    return c.json({ report: toApiReport(shardMeta(shard), row) });
  });

  app.delete('/reports/:id', async (c) => {
    const id = c.req.param('id');
    if (!id || !isValidReportId(id)) {
      return c.json({ error: 'Identifiant de signalement invalide.' }, 400);
    }
    const shard = shards[shardIndexForKey(id, shards.length)]!;
    const result = await shard.pool.query<{ id: string }>(
      'DELETE FROM reports WHERE id = $1 RETURNING id',
      [id],
    );
    if (result.rowCount === 0) {
      return c.json(
        { error: 'Signalement introuvable sur le serveur assigné.', shard: shard.name },
        404,
      );
    }
    return c.json({ deleted: true, id, shard: shardMeta(shard) });
  });

  // --- Personnes à proximité : présence éphémère, position arrondie ---

  app.post('/presence', async (c) => {
    const parsed = await readValidatedJson(c, MAX_PRESENCE_BODY_BYTES, parsePresenceInput);
    if (!parsed.ok) return c.json({ error: parsed.error }, parsed.status);
    const { id, mood, lat, lng } = parsed.value;
    const shard = shards[shardIndexForKey(id, shards.length)]!;
    const result = await shard.pool.query<PresenceRow>(
      `INSERT INTO presences (id, mood, lat, lng, expires_at)
       VALUES ($1, $2, $3, $4, now() + ($5 * interval '1 second'))
       ON CONFLICT (id) DO UPDATE SET
         mood = EXCLUDED.mood,
         lat = EXCLUDED.lat,
         lng = EXCLUDED.lng,
         updated_at = now(),
         expires_at = EXCLUDED.expires_at
       RETURNING ${PRESENCE_COLUMNS}`,
      [id, mood, roundCoord(lat), roundCoord(lng), PRESENCE_TTL_SECONDS],
    );
    return c.json({
      presence: toApiPresence(result.rows[0]!),
      ttlSeconds: PRESENCE_TTL_SECONDS,
    });
  });

  app.get('/presence', async (c) => {
    const rawLat = c.req.query('lat');
    const rawLng = c.req.query('lng');
    const lat = rawLat !== undefined ? Number(rawLat) : Number.NaN;
    const lng = rawLng !== undefined ? Number(rawLng) : Number.NaN;
    if (
      !Number.isFinite(lat) ||
      lat < -90 ||
      lat > 90 ||
      !Number.isFinite(lng) ||
      lng < -180 ||
      lng > 180
    ) {
      return c.json({ error: '« lat » et « lng » doivent être des coordonnées valides.' }, 400);
    }

    const rawRadius = c.req.query('radius');
    let radius = NEARBY_DEFAULT_RADIUS_METERS;
    if (rawRadius !== undefined) {
      const parsedRadius = Number(rawRadius);
      if (
        !Number.isFinite(parsedRadius) ||
        parsedRadius < 100 ||
        parsedRadius > NEARBY_MAX_RADIUS_METERS
      ) {
        return c.json(
          {
            error: `« radius » doit être un nombre entre 100 et ${NEARBY_MAX_RADIUS_METERS} mètres.`,
          },
          400,
        );
      }
      radius = Math.round(parsedRadius);
    }

    const exclude = c.req.query('exclude');
    if (exclude !== undefined && !isValidPresenceId(exclude)) {
      return c.json({ error: '« exclude » doit être un identifiant de présence valide.' }, 400);
    }

    // Purge opportuniste : une présence sans battement de cœur depuis 5 min disparaît.
    await cleanupExpiredPresences(shards);

    const centerLat = roundCoord(lat);
    const centerLng = roundCoord(lng);
    const latDelta = radius / 111_320 + 0.001;
    const lngDelta =
      radius / (111_320 * Math.max(0.01, Math.cos((centerLat * Math.PI) / 180))) + 0.001;

    const perShard = await Promise.all(
      shards.map(async (shard) => {
        const result = await shard.pool.query<PresenceRow>(
          `SELECT ${PRESENCE_COLUMNS}
           FROM presences
           WHERE expires_at > now()
             AND lat BETWEEN $1 AND $2
             AND lng BETWEEN $3 AND $4
           ORDER BY updated_at DESC
           LIMIT $5`,
          [
            centerLat - latDelta,
            centerLat + latDelta,
            centerLng - lngDelta,
            centerLng + lngDelta,
            NEARBY_QUERY_LIMIT,
          ],
        );
        return result.rows;
      }),
    );

    const presences: NearbyPresence[] = perShard
      .flat()
      .filter((row) => row.id !== exclude)
      .map((row) => {
        const presence = toApiPresence(row);
        return {
          ...presence,
          distanceMeters: Math.round(
            haversineMeters(centerLat, centerLng, presence.lat, presence.lng),
          ),
        };
      })
      .filter((presence) => presence.distanceMeters <= radius)
      .sort((a, b) => a.distanceMeters - b.distanceMeters || a.id.localeCompare(b.id))
      .slice(0, NEARBY_RESULT_LIMIT);

    return c.json({
      count: presences.length,
      radius,
      ttlSeconds: PRESENCE_TTL_SECONDS,
      presences,
    });
  });

  app.delete('/presence/:id', async (c) => {
    const id = c.req.param('id');
    if (!id || !isValidPresenceId(id)) {
      return c.json({ error: 'Identifiant de présence invalide.' }, 400);
    }
    const shard = shards[shardIndexForKey(id, shards.length)]!;
    const result = await shard.pool.query<{ id: string }>(
      'DELETE FROM presences WHERE id = $1 RETURNING id',
      [id],
    );
    if (result.rowCount === 0) {
      return c.json(
        { error: 'Présence introuvable sur le serveur assigné.', shard: shard.name },
        404,
      );
    }
    return c.json({ deleted: true, id, shard: shardMeta(shard) });
  });

  app.notFound((c) => c.json({ error: 'Route introuvable.' }, 404));

  return app;
}
