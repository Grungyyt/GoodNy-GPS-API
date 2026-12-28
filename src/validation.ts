import type { Context } from 'hono';

/** Taille maximale d'un corps JSON de signalement (les signalements sont très petits). */
export const MAX_REPORT_BODY_BYTES = 4 * 1024;
/** Taille maximale d'un corps JSON d'enregistrement générique. */
export const MAX_RECORD_BODY_BYTES = 64 * 1024;
/** Longueur maximale du lieu associé à un signalement. */
export const MAX_REPORT_AREA_LENGTH = 160;

const REPORT_ID_PATTERN =
  /^report-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

export type ValidationResult<T> =
  | { ok: true; value: T }
  | { ok: false; status: 400 | 413 | 415; error: string };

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

/**
 * Lit un corps JSON de taille limitée. Refuse un type de contenu incorrect,
 * un corps trop gros, un JSON invalide et tout ce qui n'est pas un objet simple.
 */
export async function readJsonObject(
  c: Context,
  maxBytes: number,
): Promise<ValidationResult<Record<string, unknown>>> {
  const contentType = (c.req.header('content-type') ?? '').trim();
  if (!/^application\/json(?:\s*;|$)/i.test(contentType)) {
    return {
      ok: false,
      status: 415,
      error: 'Le type de contenu doit être application/json.',
    };
  }

  const rawLength = c.req.header('content-length');
  if (rawLength !== undefined) {
    const declared = Number(rawLength);
    if (!Number.isFinite(declared) || declared < 0) {
      return { ok: false, status: 400, error: 'Longueur du corps invalide.' };
    }
    if (declared > maxBytes) {
      return { ok: false, status: 413, error: 'Corps de requête trop volumineux.' };
    }
  }

  let text: string;
  try {
    text = await readBodyText(c, maxBytes);
  } catch (error) {
    if (error instanceof RangeError) {
      return { ok: false, status: 413, error: 'Corps de requête trop volumineux.' };
    }
    return { ok: false, status: 400, error: 'Corps JSON invalide.' };
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return { ok: false, status: 400, error: 'Corps JSON invalide.' };
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return { ok: false, status: 400, error: 'Le corps doit être un objet JSON.' };
  }
  return { ok: true, value: parsed as Record<string, unknown> };
}

/** Renvoie le premier champ non autorisé, ou null si tous les champs sont connus. */
export function findUnknownField(
  input: Record<string, unknown>,
  allowed: readonly string[],
): string | null {
  const allowedSet = new Set(allowed);
  for (const key of Object.keys(input)) {
    if (!allowedSet.has(key)) return key;
  }
  return null;
}

/** Vrai si la chaîne contient un caractère de contrôle (invisible ou dangereux). */
export function hasControlCharacters(value: string): boolean {
  return /[\u0000-\u001F\u007F]/.test(value);
}

/** Vrai si l'identifiant correspond au format généré par l'API. */
export function isValidReportId(id: string): boolean {
  return REPORT_ID_PATTERN.test(id);
}
