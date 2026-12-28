import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';

export interface ShardConfig {
  name: string;
  projectId: string;
  /** Connexion poolée pour les requêtes de l'API. */
  databaseUrl: string;
  /** Connexion directe pour les migrations. */
  migrationUrl: string;
}

export interface AppConfig {
  port: number;
  shards: ShardConfig[];
}

type EnvFile = Record<string, string>;

export function parseEnvFile(content: string): EnvFile {
  const values: EnvFile = {};
  for (const rawLine of content.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) continue;
    const separator = line.indexOf('=');
    if (separator === -1) continue;
    const key = line.slice(0, separator).replace(/^export\s+/, '').trim();
    let value = line.slice(separator + 1).trim();
    if (
      value.length >= 2 &&
      ((value.startsWith('"') && value.endsWith('"')) ||
        (value.startsWith("'") && value.endsWith("'")))
    ) {
      value = value.slice(1, -1);
    }
    if (key) values[key] = value;
  }
  return values;
}

function readEnvFile(file: string): EnvFile {
  const fullPath = resolve(process.cwd(), file);
  if (!existsSync(fullPath)) return {};
  return parseEnvFile(readFileSync(fullPath, 'utf8'));
}

function buildConfig(): AppConfig {
  // Chaque projet Neon est tiré dans son propre fichier pour ne pas écraser
  // DATABASE_URL de l'autre serveur.
  const shard1File = readEnvFile(process.env.SHARD_1_ENV_FILE || '.env.local');
  const shard2File = readEnvFile(process.env.SHARD_2_ENV_FILE || '.env.shard2.local');

  const shard1Url =
    process.env.SHARD_1_DATABASE_URL || process.env.DATABASE_URL || shard1File.DATABASE_URL;
  const shard2Url = process.env.SHARD_2_DATABASE_URL || shard2File.DATABASE_URL;

  const missing: string[] = [];
  if (!shard1Url) {
    missing.push('shard 1 : DATABASE_URL dans .env.local (ou SHARD_1_DATABASE_URL)');
  }
  if (!shard2Url) {
    missing.push('shard 2 : DATABASE_URL dans .env.shard2.local (ou SHARD_2_DATABASE_URL)');
  }
  if (missing.length > 0) {
    throw new Error(
      `Connexions Neon manquantes pour l'API :\n- ${missing.join('\n- ')}\n` +
        'Lancez « npx neon deploy » et « npx neon env pull » pour chaque projet, ' +
        'ou définissez SHARD_1_DATABASE_URL et SHARD_2_DATABASE_URL.',
    );
  }

  const shard1MigrationUrl =
    process.env.SHARD_1_DATABASE_URL_UNPOOLED ||
    process.env.DATABASE_URL_UNPOOLED ||
    shard1File.DATABASE_URL_UNPOOLED ||
    shard1Url!;
  const shard2MigrationUrl =
    process.env.SHARD_2_DATABASE_URL_UNPOOLED ||
    shard2File.DATABASE_URL_UNPOOLED ||
    shard2Url!;

  const portValue = Number(process.env.PORT || 8787);
  return {
    port: Number.isInteger(portValue) && portValue > 0 ? portValue : 8787,
    shards: [
      {
        name: 'shard-1',
        projectId: process.env.SHARD_1_PROJECT_ID || 'muddy-silence-08456421',
        databaseUrl: shard1Url!,
        migrationUrl: shard1MigrationUrl,
      },
      {
        name: 'shard-2',
        projectId: process.env.SHARD_2_PROJECT_ID || 'green-wildflower-79069269',
        databaseUrl: shard2Url!,
        migrationUrl: shard2MigrationUrl,
      },
    ],
  };
}

export const config = buildConfig();
