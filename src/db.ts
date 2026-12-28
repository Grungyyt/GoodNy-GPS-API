import { Pool } from 'pg';
import { config, type ShardConfig } from './config.js';

export interface Shard extends ShardConfig {
  pool: Pool;
}

/**
 * Un pool node-postgres par serveur Neon, créé une fois au démarrage.
 * Le pool est réutilisé par toutes les requêtes HTTP.
 */
export function createShards(shardConfigs: ShardConfig[] = config.shards): Shard[] {
  return shardConfigs.map((shard) => {
    const pool = new Pool({
      connectionString: shard.databaseUrl,
      max: 5,
      idleTimeoutMillis: 30_000,
      connectionTimeoutMillis: 10_000,
      application_name: 'goodny-gps-api',
    });
    pool.on('error', (error) => {
      console.error(`[neon:${shard.name}] erreur de connexion inactive : ${error.message}`);
    });
    return { ...shard, pool };
  });
}
