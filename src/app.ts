import { randomUUID } from 'node:crypto';
import { Hono } from 'hono';
import { cors } from 'hono/cors';
import type { Shard } from './db.js';
import { shardIndexForKey } from './sharding.js';

interface RecordRow {
  id: string;
  kind: string;
  payload: unknown;
  created_at: Date | string;
  updated_at: Date | string;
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

function shardMeta(shard: Shard): ShardMeta {
  return { name: shard.name, projectId: shard.projectId };
}

async function probeShard(shard: Shard) {
  const startedAt = performance.now();
  try {
    const result = await shard.pool.query<{ total: string }>(
      'SELECT count(*)::text AS total FROM records',
    );
    return {
      ...shardMeta(shard),
      status: 'ok' as const,
      latencyMs: Math.round(performance.now() - startedAt),
      records: Number(result.rows[0]?.total ?? 0),
    };
  } catch (error) {
    return {
      ...shardMeta(shard),
      status: 'error' as const,
      latencyMs: Math.round(performance.now() - startedAt),
      records: null,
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

  app.onError((error, c) => {
    console.error(error);
    return c.json({ error: 'Erreur interne du serveur.' }, 500);
  });

  app.get('/', (c) =>
    c.json({
      name: 'GoodNy GPS API',
      description:
        'Répartit les enregistrements entre plusieurs serveurs Neon par hachage de leur identifiant.',
      shards: shards.length,
      endpoints: {
        health: 'GET /health',
        shards: 'GET /shards',
        create: 'POST /records',
        get: 'GET /records/:id',
        list: 'GET /records?limit=50',
        delete: 'DELETE /records/:id',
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
    let body: unknown;
    try {
      body = await c.req.json();
    } catch {
      return c.json({ error: 'Corps JSON invalide.' }, 400);
    }
    if (!body || typeof body !== 'object' || Array.isArray(body)) {
      return c.json({ error: 'Le corps doit être un objet JSON.' }, 400);
    }
    const input = body as Record<string, unknown>;

    let id: string;
    if (input.id === undefined) {
      id = randomUUID();
    } else if (
      typeof input.id === 'string' &&
      input.id.trim().length > 0 &&
      input.id.trim().length <= 128
    ) {
      id = input.id.trim();
    } else {
      return c.json({ error: '« id » doit être une chaîne de 1 à 128 caractères.' }, 400);
    }

    let kind = 'generic';
    if (input.kind !== undefined) {
      if (typeof input.kind !== 'string' || input.kind.trim().length === 0 || input.kind.trim().length > 64) {
        return c.json({ error: '« kind » doit être une chaîne de 1 à 64 caractères.' }, 400);
      }
      kind = input.kind.trim();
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
      .sort(
        (a, b) =>
          b.createdAt.localeCompare(a.createdAt) || b.id.localeCompare(a.id),
      )
      .slice(0, limit);

    return c.json({ count: records.length, limit, records });
  });

  app.get('/records/:id', async (c) => {
    const id = c.req.param('id');
    if (!id) return c.json({ error: 'Identifiant manquant.' }, 400);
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
    if (!id) return c.json({ error: 'Identifiant manquant.' }, 400);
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

  app.notFound((c) => c.json({ error: 'Route introuvable.' }, 404));

  return app;
}
