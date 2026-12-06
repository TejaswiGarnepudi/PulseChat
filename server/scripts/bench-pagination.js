/**
 * Benchmarks OFFSET vs Keyset Cursor pagination against PostgreSQL.
 * Usage (with Postgres running via Docker):
 *   DATABASE_URL=postgresql://chatapp:chatapp_dev_password@localhost:5432/realtime_chat \
 *   node server/scripts/bench-pagination.js --rows 100000
 */
import crypto from 'node:crypto';
import { getConfig } from '../src/config.js';
import { createDbPool } from '../src/db.js';

const rowsArgIdx = process.argv.indexOf('--rows');
const totalRows = rowsArgIdx >= 0 ? Number(process.argv[rowsArgIdx + 1]) : 10000;

const config = getConfig();
const { pool, mode } = await createDbPool(config);

console.log(`Pagination benchmark (storage: ${mode}, rows: ${totalRows})`);

const u1 = await pool.query(
  `INSERT INTO users (username, password_hash)
   VALUES ($1, 'bench') RETURNING id`,
  [`bench_u1_${Date.now()}`]
);
const conv = await pool.query(
  'INSERT INTO conversations (created_at) VALUES (now()) RETURNING id'
);
const userId = Number(u1.rows[0].id);
const convId = Number(conv.rows[0].id);

await pool.query(
  'INSERT INTO conversation_members (conversation_id, user_id) VALUES ($1, $2)',
  [convId, userId]
);

const batchSize = 500;
for (let offset = 0; offset < totalRows; offset += batchSize) {
  const count = Math.min(batchSize, totalRows - offset);
  const values = [];
  const params = [];
  for (let i = 0; i < count; i += 1) {
    const p = i * 4;
    values.push(`($${p + 1}, $${p + 2}, $${p + 3}, $${p + 4})`);
    params.push(convId, userId, `msg-${offset + i}`, crypto.randomUUID());
  }
  await pool.query(
    `INSERT INTO messages (conversation_id, sender_id, content, client_msg_id) VALUES ${values.join(',')}`,
    params
  );
}

const maxRes = await pool.query(
  'SELECT MAX(id) AS max_id FROM messages WHERE conversation_id = $1',
  [convId]
);
const maxId = Number(maxRes.rows[0].max_id);
const deepOffset = Math.floor(totalRows * 0.8);
const deepCursor = Math.max(1, maxId - deepOffset);

const tOffset0 = performance.now();
await pool.query(
  'SELECT id, content FROM messages WHERE conversation_id = $1 ORDER BY id DESC LIMIT 30 OFFSET $2',
  [convId, deepOffset]
);
const offsetMs = performance.now() - tOffset0;

const tCursor0 = performance.now();
await pool.query(
  'SELECT id, content FROM messages WHERE conversation_id = $1 AND id < $2 ORDER BY id DESC LIMIT 30',
  [convId, deepCursor]
);
const cursorMs = performance.now() - tCursor0;

console.log(`Deep OFFSET (${deepOffset}): ${offsetMs.toFixed(2)} ms`);
console.log(`Keyset Cursor (id < ${deepCursor}): ${cursorMs.toFixed(2)} ms`);

await pool.end();
