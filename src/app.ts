import { Hono } from 'hono';
import { cors } from 'hono/cors';
import type { Shard } from './db.js';
import { createRateLimitMiddleware } from './rateLimit.js';
import { shardIndexForKey } from './sharding.js';
import {
  findUnknownField,
  hasControlCharacters,
  isValidReportId,
  MAX_RECORD_BODY_BYTES,
  MAX_REPORT_AREA_LENGTH,
  MAX_REPORT_BODY_BYTES,
  readJsonObject,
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

const REPORT_TYPES = new Set([
  'jam',
  'police',
  'accident',
  'hazard',
  'construction',
  'fuel',
  'pothole',
  'closure',
]);

/** Durée de vie d'un signalement : 24 heures après sa création. */
export const REPORT_TTL_HOURS = 24;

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

export function createApp(shards: Shard[]): Hono {
  if (shards.length === 0) {
    throw new Error('Au moins un serveur Neon est requis.');
  }

  const app = new Hono();

  app.use(
    '*',
    cors({
      origin: '*',
      allowMethods: ['GET', 'POST', 'DELETE', 'OPTIONS'],
      allowHeaders: ['Content-Type'],
    }),
  );
  app.use('*', createRateLimitMiddleware(shards));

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
    const parsed = await readJsonObject(c, MAX_RECORD_BODY_BYTES);
    if (!parsed.ok) return c.json({ error: parsed.error }, parsed.status);
    const input = parsed.value;

    const unknownField = findUnknownField(input, ['id', 'kind', 'payload']);
    if (unknownField) {
      return c.json({ error: `Champ inconnu : « ${unknownField} ».` }, 400);
    }

    let id: string;
    if (input.id === undefined) {
      id = crypto.randomUUID();
    } else if (typeof input.id === 'string') {
      const trimmedId = input.id.trim();
      if (
        hasControlCharacters(input.id) ||
        trimmedId.length === 0 ||
        trimmedId.length > 128
      ) {
        return c.json(
          {
            error:
              '« id » doit être une chaîne de 1 à 128 caractères sans caractères de contrôle.',
          },
          400,
        );
      }
      id = trimmedId;
    } else {
      return c.json({ error: '« id » doit être une chaîne de 1 à 128 caractères.' }, 400);
    }

    let kind = 'generic';
    if (input.kind !== undefined) {
      if (typeof input.kind !== 'string') {
        return c.json({ error: '« kind » doit être une chaîne de 1 à 64 caractères.' }, 400);
      }
      const trimmedKind = input.kind.trim();
      if (
        hasControlCharacters(input.kind) ||
        trimmedKind.length === 0 ||
        trimmedKind.length > 64
      ) {
        return c.json(
          {
            error:
              '« kind » doit être une chaîne de 1 à 64 caractères sans caractères de contrôle.',
          },
          400,
        );
      }
      kind = trimmedKind;
    }

    const payload = input.payload === undefined ? {} : input.payload;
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
    if (!id || id.length > 128 || hasControlCharacters(id)) {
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
    if (!id || id.length > 128 || hasControlCharacters(id)) {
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
    const parsed = await readJsonObject(c, MAX_REPORT_BODY_BYTES);
    if (!parsed.ok) return c.json({ error: parsed.error }, parsed.status);
    const input = parsed.value;

    const unknownField = findUnknownField(input, ['type', 'lat', 'lng', 'area']);
    if (unknownField) {
      return c.json({ error: `Champ inconnu : « ${unknownField} ».` }, 400);
    }

    if (typeof input.type !== 'string' || !REPORT_TYPES.has(input.type)) {
      return c.json({ error: 'Type de signalement inconnu.' }, 400);
    }
    const lat = input.lat;
    const lng = input.lng;
    if (typeof lat !== 'number' || !Number.isFinite(lat) || lat < -90 || lat > 90) {
      return c.json({ error: '« lat » doit être une latitude valide entre -90 et 90.' }, 400);
    }
    if (typeof lng !== 'number' || !Number.isFinite(lng) || lng < -180 || lng > 180) {
      return c.json({ error: '« lng » doit être une longitude valide entre -180 et 180.' }, 400);
    }

    let area = 'Près de vous';
    if (input.area !== undefined) {
      if (typeof input.area !== 'string') {
        return c.json({ error: '« area » doit être une chaîne non vide.' }, 400);
      }
      if (hasControlCharacters(input.area)) {
        return c.json({ error: '« area » contient des caractères interdits.' }, 400);
      }
      const cleanedArea = input.area.trim().replace(/\s+/g, ' ');
      if (cleanedArea.length === 0) {
        return c.json({ error: '« area » doit être une chaîne non vide.' }, 400);
      }
      if (cleanedArea.length > MAX_REPORT_AREA_LENGTH) {
        return c.json(
          { error: `« area » doit contenir au maximum ${MAX_REPORT_AREA_LENGTH} caractères.` },
          400,
        );
      }
      area = cleanedArea;
    }

    const id = `report-${crypto.randomUUID()}`;
    const shard = shards[shardIndexForKey(id, shards.length)]!;
    await cleanupExpiredReports(shards);
    const result = await shard.pool.query<ReportRow>(
      `INSERT INTO reports (id, type, lat, lng, area, confirmations, expires_at)
       VALUES ($1, $2, $3, $4, $5, 1, now() + ($6 * interval '1 hour'))
       RETURNING ${REPORT_COLUMNS}`,
      [id, input.type, lat, lng, area, REPORT_TTL_HOURS],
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

  app.notFound((c) => c.json({ error: 'Route introuvable.' }, 404));

  return app;
}
