import { neon } from '@neondatabase/serverless';
import { createApp } from './app.js';
import type { Shard } from './db.js';

export interface WorkerEnv {
  SHARD_1_DATABASE_URL?: string;
  SHARD_2_DATABASE_URL?: string;
  SHARD_1_PROJECT_ID?: string;
  SHARD_2_PROJECT_ID?: string;
}

interface NeonQueryResult<T> {
  rows: T[];
  rowCount: number;
}

function createNeonShard(name: string, projectId: string, databaseUrl: string): Shard {
  const sql = neon(databaseUrl);
  // Adaptateur minimal pour réutiliser les mêmes routes que le serveur Node :
  // le pilote HTTP de Neon fonctionne dans Cloudflare Workers.
  const pool = {
    query: async <T>(text: string, params: unknown[] = []): Promise<NeonQueryResult<T>> => {
      const rows = (await sql.query(text, params)) as T[];
      return { rows, rowCount: rows.length };
    },
  };
  return {
    name,
    projectId,
    databaseUrl,
    migrationUrl: databaseUrl,
    pool: pool as unknown as Shard['pool'],
  };
}

export function createWorkerApp(env: WorkerEnv) {
  const missing: string[] = [];
  if (!env.SHARD_1_DATABASE_URL) missing.push('SHARD_1_DATABASE_URL');
  if (!env.SHARD_2_DATABASE_URL) missing.push('SHARD_2_DATABASE_URL');
  if (missing.length > 0) {
    throw new Error(`Variables manquantes pour l'API : ${missing.join(', ')}`);
  }

  const shards = [
    createNeonShard(
      'shard-1',
      env.SHARD_1_PROJECT_ID || 'muddy-silence-08456421',
      env.SHARD_1_DATABASE_URL!,
    ),
    createNeonShard(
      'shard-2',
      env.SHARD_2_PROJECT_ID || 'green-wildflower-79069269',
      env.SHARD_2_DATABASE_URL!,
    ),
  ];
  return createApp(shards, {
    getClientIp: (c) => c.req.header('cf-connecting-ip')?.trim() || 'unknown',
  });
}

export default {
  async fetch(request: Request, env: WorkerEnv): Promise<Response> {
    try {
      return await createWorkerApp(env).fetch(request);
    } catch (error) {
      console.error(error);
      return new Response(JSON.stringify({ error: 'Erreur interne du serveur.' }), {
        status: 500,
        headers: { 'Content-Type': 'application/json; charset=UTF-8' },
      });
    }
  },
};
