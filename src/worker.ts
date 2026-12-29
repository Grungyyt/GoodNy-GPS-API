import { neon } from '@neondatabase/serverless';
import { createApp, isAllowedOrigin } from './app.js';
import type { Shard } from './db.js';
import { attachPresenceSocket, type PresenceSocket } from './realtime.js';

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

/** Sous-ensemble de l'API WebSocket Cloudflare Workers utilisé par la présence. */
interface CfWebSocket {
  accept(): void;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: 'message', listener: (event: { data: unknown }) => void): void;
  addEventListener(type: 'close' | 'error', listener: () => void): void;
}

interface CfWebSocketPair {
  0: CfWebSocket;
  1: CfWebSocket;
}

interface WorkerExecutionContext {
  waitUntil(promise: Promise<unknown>): void;
}

declare const WebSocketPair: new () => CfWebSocketPair;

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

function buildShards(env: WorkerEnv): Shard[] {
  const missing: string[] = [];
  if (!env.SHARD_1_DATABASE_URL) missing.push('SHARD_1_DATABASE_URL');
  if (!env.SHARD_2_DATABASE_URL) missing.push('SHARD_2_DATABASE_URL');
  if (missing.length > 0) {
    throw new Error(`Variables manquantes pour l'API : ${missing.join(', ')}`);
  }

  return [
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
}

export function createWorkerApp(env: WorkerEnv) {
  return createApp(buildShards(env), {
    getClientIp: (c) => c.req.header('cf-connecting-ip')?.trim() || 'unknown',
  });
}

function jsonError(error: string, status: number): Response {
  return new Response(JSON.stringify({ error }), {
    status,
    headers: { 'Content-Type': 'application/json; charset=UTF-8' },
  });
}

/** Accepte la connexion WebSocket `/ws/presence` et la relie aux présences Neon. */
function handlePresenceUpgrade(
  request: Request,
  env: WorkerEnv,
  ctx?: WorkerExecutionContext,
): Response {
  const origin = request.headers.get('origin');
  if (origin && !isAllowedOrigin(origin)) {
    return jsonError('Origine non autorisée.', 403);
  }

  const pair = new WebSocketPair();
  const client = pair[0];
  const server = pair[1];
  server.accept();

  const socket: PresenceSocket = {
    send: (data) => server.send(data),
    close: (code, reason) => {
      try {
        server.close(code, reason);
      } catch {
        // Socket déjà fermé.
      }
    },
    onMessage: (handler) => {
      server.addEventListener('message', (event) => {
        if (typeof event.data === 'string') handler(event.data);
      });
    },
    onClose: (handler) => {
      server.addEventListener('close', handler);
      server.addEventListener('error', handler);
    },
  };
  attachPresenceSocket(socket, buildShards(env), {
    waitUntil: (promise) => ctx?.waitUntil(promise),
  });

  return new Response(null, {
    status: 101,
    webSocket: client,
  } as unknown as ResponseInit);
}

export default {
  async fetch(request: Request, env: WorkerEnv, ctx?: WorkerExecutionContext): Promise<Response> {
    try {
      const url = new URL(request.url);
      if (url.pathname === '/ws/presence') {
        if (request.headers.get('Upgrade')?.toLowerCase() !== 'websocket') {
          return jsonError('Connexion WebSocket requise.', 426);
        }
        return handlePresenceUpgrade(request, env, ctx);
      }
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
