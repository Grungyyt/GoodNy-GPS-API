import type { Shard } from './db.js';
import type { PresenceInput } from './validation.js';
import { shardIndexForKey } from './sharding.js';

export interface PresenceRow {
  id: string;
  mood: string;
  lat: number;
  lng: number;
  created_at: Date | string;
  updated_at: Date | string;
  expires_at: Date | string;
}

export interface ApiPresence {
  id: string;
  mood: string;
  lat: number;
  lng: number;
  updatedAt: string;
  expiresAt: string;
}

export interface NearbyPresence extends ApiPresence {
  distanceMeters: number;
}

/** Durée de vie d'une présence : 5 minutes sans battement de cœur. */
export const PRESENCE_TTL_SECONDS = 300;
export const NEARBY_DEFAULT_RADIUS_METERS = 3000;
export const NEARBY_MAX_RADIUS_METERS = 10000;
const NEARBY_RESULT_LIMIT = 50;
const NEARBY_QUERY_LIMIT = 200;

const PRESENCE_COLUMNS = 'id, mood, lat, lng, created_at, updated_at, expires_at';

function isoDate(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

/** Arrondit une coordonnée à 6 décimales (environ 10 cm) pour garder une position très précise. */
export function roundCoord(value: number): number {
  return Math.round(value * 1_000_000) / 1_000_000;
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

/** Crée ou renouvelle une présence (position précise, 6 décimales). */
export async function upsertPresence(
  shards: Shard[],
  input: PresenceInput,
): Promise<ApiPresence> {
  const shard = shards[shardIndexForKey(input.id, shards.length)]!;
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
    [
      input.id,
      input.mood,
      roundCoord(input.lat),
      roundCoord(input.lng),
      PRESENCE_TTL_SECONDS,
    ],
  );
  return toApiPresence(result.rows[0]!);
}

/** Liste les présences actives dans un rayon, triées par distance, sans la personne exclue. */
export async function findNearbyPresences(
  shards: Shard[],
  params: { lat: number; lng: number; radius: number; exclude?: string },
): Promise<NearbyPresence[]> {
  const centerLat = roundCoord(params.lat);
  const centerLng = roundCoord(params.lng);
  const latDelta = params.radius / 111_320 + 0.001;
  const lngDelta =
    params.radius / (111_320 * Math.max(0.01, Math.cos((centerLat * Math.PI) / 180))) + 0.001;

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

  return perShard
    .flat()
    .filter((row) => row.id !== params.exclude)
    .map((row) => {
      const presence = toApiPresence(row);
      return {
        ...presence,
        distanceMeters: Math.round(
          haversineMeters(centerLat, centerLng, presence.lat, presence.lng),
        ),
      };
    })
    .filter((presence) => presence.distanceMeters <= params.radius)
    .sort((a, b) => a.distanceMeters - b.distanceMeters || a.id.localeCompare(b.id))
    .slice(0, NEARBY_RESULT_LIMIT);
}

/** Retire une présence ; renvoie false si elle n'existe pas (ou plus). */
export async function deletePresenceRecord(shards: Shard[], id: string): Promise<boolean> {
  const shard = shards[shardIndexForKey(id, shards.length)]!;
  const result = await shard.pool.query<{ id: string }>(
    'DELETE FROM presences WHERE id = $1 RETURNING id',
    [id],
  );
  return (result.rowCount ?? 0) > 0;
}
