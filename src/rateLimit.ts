import type { Context, MiddlewareHandler } from 'hono';
import type { Shard } from './db.js';
import { shardIndexForKey } from './sharding.js';

export type RateLimitKind = 'read' | 'create' | 'modify';
export type RateLimitRule = { limit: number; windowMs: number };

/** Limites par adresse IP : lecture, création et modification. */
export const RATE_LIMIT_RULES: Record<RateLimitKind, RateLimitRule> = {
  read: { limit: 120, windowMs: 60_000 },
  create: { limit: 15, windowMs: 5 * 60_000 },
  modify: { limit: 60, windowMs: 60_000 },
};

interface RateLimitRow {
  count: number | string;
  window_start: Date | string;
}

const CLEANUP_INTERVAL_MS = 60_000;
const lastCleanupByShard = new Map<string, number>();

function classifyRequest(method: string, path: string): RateLimitKind | null {
  const upper = method.toUpperCase();
  if (upper === 'OPTIONS') return null;
  if (upper === 'POST' && (path === '/reports' || path === '/records')) {
    return 'create';
  }
  // Le battement de cœur de présence est une mise à jour périodique (30 s).
  if (upper === 'POST' && path === '/presence') return 'modify';
  if (
    (upper === 'POST' || upper === 'DELETE') &&
    (path.startsWith('/reports/') ||
      path.startsWith('/records/') ||
      path.startsWith('/presence/'))
  ) {
    return 'modify';
  }
  return 'read';
}

/**
 * Normalise une adresse IP : IPv4 canonique, IPv6 regroupé par préfixe /64
 * pour éviter de contourner la limite en changeant d'adresse dans un même réseau.
 */
export function normalizeClientIp(raw: string): string {
  let ip = raw.trim().toLowerCase();
  if (ip.startsWith('[')) {
    const end = ip.indexOf(']');
    if (end > 1) ip = ip.slice(1, end);
  }
  ip = ip.split('%')[0]!;
  if (ip.startsWith('::ffff:') && ip.includes('.')) ip = ip.slice(7);

  const ipv4 = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(ip);
  if (ipv4) {
    const parts = ipv4.slice(1).map(Number);
    return parts.every((part) => part <= 255) ? parts.join('.') : 'unknown';
  }

  if (!ip.includes(':')) return 'unknown';
  const halves = ip.split('::');
  if (halves.length > 2) return 'unknown';
  const head = halves[0] ? halves[0].split(':') : [];
  const tail = halves.length === 2 && halves[1] ? halves[1].split(':') : [];
  const compressed = halves.length === 2;
  const missing = 8 - head.length - tail.length;
  if (
    missing < 0 ||
    (!compressed && missing !== 0) ||
    (compressed && missing === 0) ||
    ![...head, ...tail].every((group) => /^[0-9a-f]{1,4}$/.test(group))
  ) {
    return 'unknown';
  }
  const prefix = [
    ...head,
    ...Array.from({ length: compressed ? missing : 0 }, () => '0'),
    ...tail,
  ]
    .slice(0, 4)
    .map((group) => group.replace(/^0+(?=[0-9a-f])/, ''))
    .join(':');
  return `${prefix}::/64`;
}

async function bucketKey(kind: RateLimitKind, ip: string): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(ip));
  const hex = Array.from(new Uint8Array(digest), (byte) =>
    byte.toString(16).padStart(2, '0'),
  ).join('');
  return `ratelimit:${kind}:${hex.slice(0, 32)}`;
}

async function maybeCleanup(shard: Shard): Promise<void> {
  const now = Date.now();
  if (now - (lastCleanupByShard.get(shard.name) ?? 0) < CLEANUP_INTERVAL_MS) return;
  lastCleanupByShard.set(shard.name, now);
  try {
    await shard.pool.query("DELETE FROM rate_limits WHERE updated_at < now() - interval '1 hour'");
  } catch {
    // Le nettoyage est opportuniste : une erreur ne bloque pas la requête.
  }
}

/**
 * Limite de débit partagée via les bases Neon (une ligne par IP hachée et par
 * type d'action). L'adresse client est fournie par l'adaptateur (Cloudflare ou Node).
 */
export function createRateLimitMiddleware(
  shards: Shard[],
  getClientIp: (c: Context) => string,
): MiddlewareHandler {
  if (shards.length === 0) {
    throw new Error('Au moins un serveur Neon est requis pour la limite de débit.');
  }

  return async (c, next) => {
    const kind = classifyRequest(c.req.method, c.req.path);
    if (!kind) return next();
    const rule = RATE_LIMIT_RULES[kind];

    const bucket = await bucketKey(kind, normalizeClientIp(getClientIp(c)));
    const shard = shards[shardIndexForKey(bucket, shards.length)]!;
    const windowSeconds = Math.ceil(rule.windowMs / 1000);
    let result: { rows: RateLimitRow[] };
    try {
      result = await shard.pool.query<RateLimitRow>(
        `INSERT INTO rate_limits (bucket, window_start, count, updated_at)
         VALUES ($1, now(), 1, now())
         ON CONFLICT (bucket) DO UPDATE SET
           count = CASE
             WHEN rate_limits.window_start <= now() - ($2::int * interval '1 second')
             THEN 1
             ELSE rate_limits.count + 1
           END,
           window_start = CASE
             WHEN rate_limits.window_start <= now() - ($2::int * interval '1 second')
             THEN now()
             ELSE rate_limits.window_start
           END,
           updated_at = now()
         RETURNING count, window_start`,
        [bucket, windowSeconds],
      );
    } catch (error) {
      console.error('Limite de débit indisponible :', error);
      c.header('Retry-After', '5');
      return c.json({ error: 'Service temporairement indisponible. Réessayez bientôt.' }, 503);
    }

    const row = result.rows[0];
    const now = Date.now();
    const parsedStart = row ? new Date(row.window_start).getTime() : now;
    const windowStart = Number.isFinite(parsedStart) ? parsedStart : now;
    const resetAt = windowStart + rule.windowMs;
    const count = row ? Number(row.count) : 0;
    const remaining = Math.max(0, rule.limit - count);

    c.header('RateLimit-Limit', String(rule.limit));
    c.header('RateLimit-Remaining', String(remaining));
    c.header('RateLimit-Reset', String(Math.max(0, Math.ceil((resetAt - now) / 1000))));

    if (count > rule.limit) {
      const retryAfter = Math.max(1, Math.ceil((resetAt - now) / 1000));
      c.header('Retry-After', String(retryAfter));
      return c.json({ error: 'Trop de requêtes. Réessayez dans quelques instants.' }, 429);
    }

    await maybeCleanup(shard);
    await next();
  };
}
