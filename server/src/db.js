import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import pg from 'pg';
import { newDb } from 'pg-mem';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const SCHEMA_PATH = path.resolve(__dirname, '../db/schema.sql');

export function loadSchemaSql() {
  return fs.readFileSync(SCHEMA_PATH, 'utf8');
}

export async function createDbPool(config) {
  const schemaSql = loadSchemaSql();

  if (config.storageMode === 'postgres') {
    if (!config.databaseUrl) {
      throw new Error('DATABASE_URL is required when STORAGE_MODE=postgres');
    }
    const pool = new pg.Pool({ connectionString: config.databaseUrl });
    await pool.query(schemaSql);
    return { pool, mode: 'postgres' };
  }

  const memDb = newDb({ autoCreateForeignKeyIndices: true });
  const { Pool: MemPool } = memDb.adapters.createPg();
  const pool = new MemPool();
  await pool.query(schemaSql);
  return { pool, mode: 'memory' };
}
