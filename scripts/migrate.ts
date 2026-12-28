import { readdirSync, readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Pool } from 'pg';
import { config } from '../src/config.js';

const here = dirname(fileURLToPath(import.meta.url));
const migrationsDir = resolve(here, '../migrations');
const migrationFiles = readdirSync(migrationsDir)
  .filter((file) => file.endsWith('.sql'))
  .sort();

if (migrationFiles.length === 0) {
  throw new Error('Aucune migration SQL trouvée dans migrations/.');
}

for (const shard of config.shards) {
  // Les migrations passent par la connexion directe (non poolée), comme recommandé par Neon.
  const pool = new Pool({
    connectionString: shard.migrationUrl,
    max: 1,
    connectionTimeoutMillis: 15_000,
    application_name: 'goodny-gps-api-migrate',
  });
  pool.on('error', (error) => {
    console.error(`[migration:${shard.name}] ${error.message}`);
  });

  try {
    await pool.query(
      `CREATE TABLE IF NOT EXISTS schema_migrations (
         name TEXT PRIMARY KEY,
         applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
       )`,
    );
    for (const file of migrationFiles) {
      const already = await pool.query('SELECT 1 FROM schema_migrations WHERE name = $1', [file]);
      if ((already.rowCount ?? 0) > 0) {
        console.log(`[${shard.name}] ${file} déjà appliqué`);
        continue;
      }
      const sql = readFileSync(join(migrationsDir, file), 'utf8');
      const client = await pool.connect();
      try {
        await client.query('BEGIN');
        await client.query(sql);
        await client.query('INSERT INTO schema_migrations (name) VALUES ($1)', [file]);
        await client.query('COMMIT');
        console.log(`[${shard.name}] ${file} appliqué`);
      } catch (error) {
        await client.query('ROLLBACK');
        throw error;
      } finally {
        client.release();
      }
    }
  } finally {
    await pool.end();
  }
}

console.log(`Migrations terminées sur ${config.shards.length} serveurs Neon.`);
