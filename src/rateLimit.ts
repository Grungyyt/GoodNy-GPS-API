import type { Context, MiddlewareHandler } from 'hono';
import type { Shard } from './db.js';
import { shardIndexForKey } from './sharding.js';

export type RateLimitKind = 'read' | 'create' | 'modify';

interface RateLimitRule {
  kind: RateLimitKind;
  limit: number;
  windowMs: number;
}

/** Limites par adresse IP : lecture, création et modification. */
export const RATE_LIMIT_RULES: Record<RateLimitKind, RateLimitRule> = {
  read: { kind: 'read', limit: 120, windowMs: 60_000 },
  create: { kind: 'create', limit: 15, windowMs: 5 * 60_000 },
  modify: { kind: 'modify', limit: 60, windowMs: 60_000 },
};

interface RateLimitRow {
  count: number | string;
  window_start: Date | string;
}

const CLEANUP_INTERVAL_MS = 60_000;
const lastCleanupByShard = new Map<string, number>();

function classifyRequest(method: string, path: string): RateLimitRule | null {
  const upper = method.toUpperCase();
  if (upper === 'OPTIONS' || upper === 'HEAD') return null;
  if (upper === 'POST' && (path === '/reports' || path === '/records')) {
    return RATE_LIMIT_RULES.create;
  }
  if (
    (upper === 'POST' || upper === 'DELETE') &&
    (path.startsWith('/reports/') || path.startsWith('/records/'))
  ) {
    return RATE_LIMIT_RULES.modify;
  }
  return RATE_LIMIT_RULES.read;
}

/** Adresse réelle du client : Cloudflare en priorité, puis les en-têtes de proxy. */
export function getClientIp(c: Context): string {
  const cf = c.req.header('cf-connecting-ip')?.trim();
  if (cf) return cf;
  const real = c.req.header('x-real-ip')?.trim();
  if (real) return real;
  const forwarded = c.req.header('x-forwarded-for');
  if (forwarded) {
    const parts = forwarded
      .split(',')
      .map((part) => part.trim())
      .filter(Boolean);
    if (parts.length > 0) return parts[parts.length - 1]!;
  }
  return 'unknown';
}

/**
 * Normalise une adresse IP : IPv4 canonique, IPv6 regroupé par préfixe /64
 * pour éviter de contourner la limite en changeant d'adresse dans un même réseau.
 */
export function normalizeClientIp(raw: string): string {
  let ip = raw.trim().toLowerCase();
  if (!ip) return 'unknown';
  if (ip.startsWith('[')) {
    const end = ip.indexOf(']');
    if (end > 1) ip = ip.slice(1, end);
  }
  const zone = ip.indexOf('%');
  if (zone !== -1) ip = ip.slice(0, zone);
  if (ip.startsWith('::ffff:') && ip.slice(7).includes('.')) ip = ip.slice(7);

  if (ip.includes(':')) {
    const halves = ip.split('::');
    if (halves.length > 2) return 'unknown';
    const head = halves[0] ? halves[0].split(':') : [];
    const tail = halves.length === 2 && halves[1] ? halves[1].split(':') : [];
    if (halves.length === 1 && head.length !== 8) return 'unknown';
    const missing = 8 - head.length - tail.length;
    if (missing < 0 || (halves.length === 2 && missing === 0)) return 'unknown';
    const groups = [
      ...head,
      ...Array.from({ length: halves.length === 2 ? missing : 0 }, () => '0'),
      ...tail,
    ];
    if (groups.length !== 8) return 'unknown';
    const prefix = groups
      .slice(0, 4)
      .map((group) => group.replace(/^0+(?=[0-9a-f])/, ''))
      .join(':');
    return `${prefix}::/64`;
  }

  const ipv4 = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(ip);
  if (ipv4 && ipv4.slice(1).every((part) => Number(part) <= 255)) {
    return ipv4
      .slice(1)
      .map((part) => String(Number(part)))
      .join('.');
  }
  return 'unknown';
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
 * type d'action). Le compteur résiste donc aux redémarrages du Worker.
 */
export function createRateLimitMiddleware(shards: Shard[]): MiddlewareHandler {
  if (shards.length === 0) {
    throw new Error('Au moins un serveur Neon est requis pour la limite de débit.');
  }

  return async (c, next) => {
    const rule = classifyRequest(c.req.method, c.req.path);
    if (!rule) return next();

    const bucket = await bucketKey(rule.kind, normalizeClientIp(getClientIp(c)));
    const shard = shards[shardIndexForKey(bucket, shards.length)]!;
    const windowSeconds = Math.ceil(rule.windowMs / 1000);
    let result;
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
      // Si le compteur est indisponible, les routes gardent leur propre gestion d'erreur.
      console.error('Limite de débit indisponible :', error);
      return next();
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
