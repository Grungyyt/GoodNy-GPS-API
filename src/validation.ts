import type { Context } from 'hono';

/** Taille maximale d'un corps JSON de signalement (les signalements sont très petits). */
export const MAX_REPORT_BODY_BYTES = 4 * 1024;
/** Taille maximale d'un corps JSON de présence (identifiant, humeur, position). */
export const MAX_PRESENCE_BODY_BYTES = 1024;
/** Taille maximale d'un corps JSON d'enregistrement générique. */
export const MAX_RECORD_BODY_BYTES = 64 * 1024;
/** Longueur maximale du lieu associé à un signalement. */
export const MAX_REPORT_AREA_LENGTH = 160;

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
const REPORT_ID_PATTERN =
  /^report-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const MOODS = new Set(['happy', 'chill', 'speedy', 'star']);
const PRESENCE_ID_PATTERN =
  /^presence-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

export type ValidationResult<T> =
  | { ok: true; value: T }
  | { ok: false; status: 400 | 413 | 415; error: string };

export interface RecordInput {
  id?: string;
  kind: string;
  payload: unknown;
}

export interface ReportInput {
  type: string;
  lat: number;
  lng: number;
  area: string;
}

export interface PresenceInput {
  id: string;
  mood: string;
  lat: number;
  lng: number;
}

function fail<T>(error: string, status: 400 | 413 | 415 = 400): ValidationResult<T> {
  return { ok: false, status, error };
}

function hasControlCharacters(value: string): boolean {
  return /[\u0000-\u001F\u007F]/.test(value);
}

function boundedText(value: unknown, maxLength: number): string | null {
  if (typeof value !== 'string' || hasControlCharacters(value)) return null;
  const trimmed = value.trim();
  return trimmed.length > 0 && trimmed.length <= maxLength ? trimmed : null;
}

function cleanArea(value: unknown): string | null {
  if (typeof value !== 'string' || hasControlCharacters(value)) return null;
  const cleaned = value.trim().replace(/\s+/g, ' ');
  return cleaned ? cleaned.slice(0, MAX_REPORT_AREA_LENGTH) : null;
}

function findUnknownField(
  input: Record<string, unknown>,
  allowed: readonly string[],
): string | null {
  const allowedSet = new Set(allowed);
  for (const key of Object.keys(input)) {
    if (!allowedSet.has(key)) return key;
  }
  return null;
}

async function readBodyText(c: Context, maxBytes: number): Promise<string> {
  const body = c.req.raw.body;
  if (!body) {
    const text = await c.req.text();
    if (new TextEncoder().encode(text).byteLength > maxBytes) {
      throw new RangeError('Corps de requête trop volumineux.');
    }
    return text;
  }

  const reader = body.getReader();
  const decoder = new TextDecoder();
  let total = 0;
  let text = '';
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => undefined);
        throw new RangeError('Corps de requête trop volumineux.');
      }
      text += decoder.decode(value, { stream: true });
    }
    text += decoder.decode();
    return text;
  } finally {
    reader.releaseLock();
  }
}

async function readJsonObject(
  c: Context,
  maxBytes: number,
): Promise<ValidationResult<Record<string, unknown>>> {
  const contentType = (c.req.header('content-type') ?? '').trim();
  if (!/^application\/json(?:\s*;|$)/i.test(contentType)) {
    return fail('Le type de contenu doit être application/json.', 415);
  }

  const rawLength = c.req.header('content-length');
  if (rawLength !== undefined) {
    const declared = Number(rawLength);
    if (!Number.isFinite(declared) || declared < 0) {
      return fail('Longueur du corps invalide.');
    }
    if (declared > maxBytes) return fail('Corps de requête trop volumineux.', 413);
  }

  let text: string;
  try {
    text = await readBodyText(c, maxBytes);
  } catch (error) {
    if (error instanceof RangeError) return fail('Corps de requête trop volumineux.', 413);
    return fail('Corps JSON invalide.');
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return fail('Corps JSON invalide.');
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return fail('Le corps doit être un objet JSON.');
  }
  return { ok: true, value: parsed as Record<string, unknown> };
}

/** Lit et valide un corps JSON en une seule étape. */
export async function readValidatedJson<T>(
  c: Context,
  maxBytes: number,
  validate: (input: Record<string, unknown>) => ValidationResult<T>,
): Promise<ValidationResult<T>> {
  const parsed = await readJsonObject(c, maxBytes);
  if (!parsed.ok) return parsed;
  return validate(parsed.value);
}

export function parseRecordInput(input: Record<string, unknown>): ValidationResult<RecordInput> {
  const unknownField = findUnknownField(input, ['id', 'kind', 'payload']);
  if (unknownField) return fail(`Champ inconnu : « ${unknownField} ».`);

  let id: string | undefined;
  if (input.id !== undefined) {
    const parsedId = boundedText(input.id, 128);
    if (!parsedId) {
      return fail('« id » doit être une chaîne de 1 à 128 caractères sans caractères de contrôle.');
    }
    id = parsedId;
  }

  let kind = 'generic';
  if (input.kind !== undefined) {
    const parsedKind = boundedText(input.kind, 64);
    if (!parsedKind) {
      return fail('« kind » doit être une chaîne de 1 à 64 caractères sans caractères de contrôle.');
    }
    kind = parsedKind;
  }

  const payload = input.payload === undefined ? {} : input.payload;
  return { ok: true, value: { id, kind, payload } };
}

export function parseReportInput(input: Record<string, unknown>): ValidationResult<ReportInput> {
  const unknownField = findUnknownField(input, ['type', 'lat', 'lng', 'area']);
  if (unknownField) return fail(`Champ inconnu : « ${unknownField} ».`);

  const type = input.type;
  if (typeof type !== 'string' || !REPORT_TYPES.has(type)) {
    return fail('Type de signalement inconnu.');
  }
  const lat = input.lat;
  const lng = input.lng;
  if (typeof lat !== 'number' || !Number.isFinite(lat) || lat < -90 || lat > 90) {
    return fail('« lat » doit être une latitude valide entre -90 et 90.');
  }
  if (typeof lng !== 'number' || !Number.isFinite(lng) || lng < -180 || lng > 180) {
    return fail('« lng » doit être une longitude valide entre -180 et 180.');
  }

  let area = 'Près de vous';
  if (input.area !== undefined) {
    const parsedArea = cleanArea(input.area);
    if (!parsedArea) {
      return fail('« area » doit être une chaîne non vide sans caractères interdits.');
    }
    area = parsedArea;
  }

  return { ok: true, value: { type, lat, lng, area } };
}

/** Vrai si l'identifiant correspond au format généré par l'API. */
export function isValidReportId(id: string): boolean {
  return REPORT_ID_PATTERN.test(id);
}

export function parsePresenceInput(input: Record<string, unknown>): ValidationResult<PresenceInput> {
  const unknownField = findUnknownField(input, ['id', 'mood', 'lat', 'lng']);
  if (unknownField) return fail(`Champ inconnu : « ${unknownField} ».`);

  const id = input.id;
  if (typeof id !== 'string' || !isValidPresenceId(id)) {
    return fail('« id » doit être un identifiant de présence valide (presence-<uuid>).');
  }
  const mood = input.mood;
  if (typeof mood !== 'string' || !MOODS.has(mood)) {
    return fail('Humeur inconnue.');
  }
  const lat = input.lat;
  const lng = input.lng;
  if (typeof lat !== 'number' || !Number.isFinite(lat) || lat < -90 || lat > 90) {
    return fail('« lat » doit être une latitude valide entre -90 et 90.');
  }
  if (typeof lng !== 'number' || !Number.isFinite(lng) || lng < -180 || lng > 180) {
    return fail('« lng » doit être une longitude valide entre -180 et 180.');
  }
  return { ok: true, value: { id, mood, lat, lng } };
}

/** Vrai si l'identifiant correspond au format d'une présence. */
export function isValidPresenceId(id: string): boolean {
  return PRESENCE_ID_PATTERN.test(id);
}

/** Vrai si un identifiant d'enregistrement générique est acceptable. */
export function isValidRecordId(id: string): boolean {
  return id.length > 0 && id.length <= 128 && !hasControlCharacters(id);
}
