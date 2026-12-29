import { serve } from '@hono/node-server';
import { getConnInfo } from '@hono/node-server/conninfo';
import type { IncomingMessage } from 'node:http';
import type { Duplex } from 'node:stream';
import { WebSocketServer } from 'ws';
import { cleanupExpiredReports, createApp, isAllowedOrigin } from './app.js';
import { config } from './config.js';
import { createShards } from './db.js';
import { cleanupExpiredPresences } from './presences.js';
import { attachPresenceSocket, type PresenceSocket } from './realtime.js';

const shards = createShards();
const app = createApp(shards, {
  getClientIp: (c) => getConnInfo(c).remote.address ?? 'unknown',
});

// Purge régulière des signalements de plus de 24 h et des présences expirées.
void cleanupExpiredPresences(shards);
void cleanupExpiredReports(shards);
const cleanupTimer = setInterval(() => {
  void Promise.all([
    cleanupExpiredReports(shards),
    cleanupExpiredPresences(shards),
  ]).catch((error) => {
    console.error('Purge des données expirées impossible :', error);
  });
}, 5 * 60 * 1000);
cleanupTimer.unref();

const server = serve(
  {
    fetch: app.fetch,
    port: config.port,
    hostname: '0.0.0.0',
  },
  (info) => {
    console.log(
      `GoodNy GPS API prête sur http://localhost:${info.port} — ${shards.length} serveurs Neon : ` +
        shards.map((shard) => `${shard.name} (${shard.projectId})`).join(', ') +
        ` — WebSocket : ws://localhost:${info.port}/ws/presence`,
    );
  },
);

// WebSocket de présence en direct (même port que l'API HTTP).
const presenceWss = new WebSocketServer({ noServer: true });

server.on('upgrade', (request: IncomingMessage, socket: Duplex, head: Buffer) => {
  const url = new URL(request.url ?? '/', 'http://localhost');
  if (url.pathname !== '/ws/presence') {
    socket.destroy();
    return;
  }
  const origin = request.headers.origin;
  if (origin && !isAllowedOrigin(origin)) {
    socket.write('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }
  presenceWss.handleUpgrade(request, socket, head, (ws) => {
    const adapter: PresenceSocket = {
      send: (data) => {
        if (ws.readyState === ws.OPEN) ws.send(data);
      },
      close: (code, reason) => ws.close(code, reason),
      onMessage: (handler) => {
        ws.on('message', (data) => {
          handler(typeof data === 'string' ? data : data.toString());
        });
      },
      onClose: (handler) => {
        ws.on('close', handler);
        ws.on('error', handler);
      },
    };
    attachPresenceSocket(adapter, shards);
  });
});

let stopping = false;
function shutdown(signal: string): void {
  if (stopping) return;
  stopping = true;
  console.log(`Arrêt de l'API (${signal})…`);
  for (const client of presenceWss.clients) client.terminate();
  presenceWss.close();
  server.close(() => {
    void Promise.allSettled(shards.map((shard) => shard.pool.end())).then(() => {
      process.exit(0);
    });
  });
  setTimeout(() => process.exit(1), 5000).unref();
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
