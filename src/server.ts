import { serve } from '@hono/node-server';
import { getConnInfo } from '@hono/node-server/conninfo';
import { cleanupExpiredReports, cleanupExpiredPresences, createApp } from './app.js';
import { config } from './config.js';
import { createShards } from './db.js';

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
        shards.map((shard) => `${shard.name} (${shard.projectId})`).join(', '),
    );
  },
);

let stopping = false;
function shutdown(signal: string): void {
  if (stopping) return;
  stopping = true;
  console.log(`Arrêt de l'API (${signal})…`);
  server.close(() => {
    void Promise.allSettled(shards.map((shard) => shard.pool.end())).then(() => {
      process.exit(0);
    });
  });
  setTimeout(() => process.exit(1), 5000).unref();
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
