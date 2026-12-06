import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import WebSocket from 'ws';
import { createChatServer } from '../src/app.js';
import { createCacheService } from '../src/cache.js';
import { createDbPool } from '../src/db.js';
import {
  DLQ_STREAM_KEY,
  STREAM_KEY,
  createMessageWorker,
  enqueueChatMessage,
} from '../src/queue.js';
import { MemoryRedis, MemoryRedisBus } from '../src/redis.js';

function connectWs(wsUrl, token) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`${wsUrl}?token=${encodeURIComponent(token)}`);
    const messages = [];
    ws.on('message', (data) => messages.push(JSON.parse(data.toString())));
    ws.once('open', () => resolve({ ws, messages }));
    ws.once('error', reject);
  });
}

async function waitForEvent(messages, predicate, timeoutMs = 3000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const match = messages.find(predicate);
    if (match) return match;
    await new Promise((r) => setTimeout(r, 15));
  }
  throw new Error(`Timed out waiting for event. Received: ${JSON.stringify(messages)}`);
}

async function registerUser(baseUrl, username) {
  const res = await fetch(`${baseUrl}/register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ username, password: 'password123' }),
  });
  assert.equal(res.status, 201);
  return res.json();
}

test('Phase 3: multi-instance pub/sub, Redis Streams worker, cache, cursor pagination, and rate limiting', async (t) => {
  const { pool } = await createDbPool({ storageMode: 'memory' });
  const bus = new MemoryRedisBus();

  const srvA = await createChatServer({
    port: 0,
    instanceId: 'instance-A',
    storageMode: 'memory',
    redisMode: 'memory',
    sharedPool: pool,
    memoryRedisBus: bus,
    externalWorker: true,
    queueMode: 'streams',
    rateLimitCapacity: 5,
    rateLimitWindowSeconds: 10,
    jwtSecret: 'phase3-secret',
  });

  const srvB = await createChatServer({
    port: 0,
    instanceId: 'instance-B',
    storageMode: 'memory',
    redisMode: 'memory',
    sharedPool: pool,
    memoryRedisBus: bus,
    externalWorker: true,
    queueMode: 'streams',
    rateLimitCapacity: 5,
    rateLimitWindowSeconds: 10,
    jwtSecret: 'phase3-secret',
  });

  const workerRedis = new MemoryRedis(bus);
  const workerCache = createCacheService({ redis: workerRedis, enabled: true });
  const worker = createMessageWorker({
    pool,
    redis: workerRedis,
    cache: workerCache,
    consumerName: 'worker-1',
    blockMs: 50,
  });
  worker.start();

  await new Promise((r) => srvA.httpServer.listen(0, r));
  await new Promise((r) => srvB.httpServer.listen(0, r));

  const urlA = `http://127.0.0.1:${srvA.httpServer.address().port}`;
  const wsUrlA = `ws://127.0.0.1:${srvA.httpServer.address().port}`;
  const urlB = `http://127.0.0.1:${srvB.httpServer.address().port}`;
  const wsUrlB = `ws://127.0.0.1:${srvB.httpServer.address().port}`;

  t.after(async () => {
    await worker.stop();
    await workerRedis.quit();
    await srvA.close();
    await srvB.close();
    await pool.end();
  });

  const alice = await registerUser(urlA, 'p3_alice');
  const bob = await registerUser(urlB, 'p3_bob');

  const convRes = await fetch(`${urlA}/conversations`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${alice.token}`,
    },
    body: JSON.stringify({ recipientId: bob.user.id }),
  });
  assert.equal(convRes.status, 201);
  const { conversation } = await convRes.json();

  // Alice connects to Server A; Bob connects to Server B
  const aliceWs = await connectWs(wsUrlA, alice.token);
  const bobWs = await connectWs(wsUrlB, bob.token);
  t.after(() => {
    aliceWs.ws.close();
    bobWs.ws.close();
  });

  const readyA = await waitForEvent(aliceWs.messages, (m) => m.type === 'connection.ready');
  const readyB = await waitForEvent(bobWs.messages, (m) => m.type === 'connection.ready');
  assert.equal(readyA.instanceId, 'instance-A');
  assert.equal(readyB.instanceId, 'instance-B');

  // 1. Alice sends 5 messages through Instance A -> Stream -> Worker -> Pub/Sub -> Bob on Instance B
  const sentIds = [];
  for (let i = 1; i <= 5; i += 1) {
    const clientMsgId = crypto.randomUUID();
    aliceWs.ws.send(
      JSON.stringify({
        type: 'message.send',
        conversationId: conversation.id,
        content: `Msg ${i}`,
        clientMsgId,
      })
    );
    await waitForEvent(
      aliceWs.messages,
      (m) => m.type === 'message.queued' && m.clientMsgId === clientMsgId
    );
    const ack = await waitForEvent(
      aliceWs.messages,
      (m) => m.type === 'message.ack' && m.clientMsgId === clientMsgId
    );
    sentIds.push(ack.message.id);
  }

  // Bob on Instance B received all 5 messages via Redis pub/sub
  for (let i = 1; i <= 5; i += 1) {
    await waitForEvent(
      bobWs.messages,
      (m) => m.type === 'message.new' && m.message.content === `Msg ${i}`
    );
  }

  // Alice on Instance A received delivery.update from Instance B
  await waitForEvent(
    aliceWs.messages,
    (m) => m.type === 'delivery.update' && m.lastDeliveredMessageId >= sentIds[4]
  );

  // 2. Rate limit triggers on 6th rapid message (capacity = 5)
  const rateLimitedId = crypto.randomUUID();
  aliceWs.ws.send(
    JSON.stringify({
      type: 'message.send',
      conversationId: conversation.id,
      content: 'Should be rate limited',
      clientMsgId: rateLimitedId,
    })
  );
  const rlErr = await waitForEvent(
    aliceWs.messages,
    (m) => m.type === 'error' && m.code === 'RATE_LIMITED' && m.clientMsgId === rateLimitedId
  );
  assert.ok(rlErr.retryAfterMs > 0);

  // 3. Redis Cache: first fetch misses & warms cache; second fetch hits cache
  const missRes = await fetch(`${urlB}/conversations/${conversation.id}/messages?limit=3`, {
    headers: { Authorization: `Bearer ${bob.token}` },
  });
  const missData = await missRes.json();
  assert.equal(missData.cached, false);
  assert.equal(missData.hasMore, true);
  assert.deepEqual(
    missData.messages.map((m) => m.content),
    ['Msg 3', 'Msg 4', 'Msg 5']
  );

  const hitRes = await fetch(`${urlB}/conversations/${conversation.id}/messages?limit=3`, {
    headers: { Authorization: `Bearer ${bob.token}` },
  });
  const hitData = await hitRes.json();
  assert.equal(hitData.cached, true);
  assert.equal(hitData.hasMore, true);
  assert.deepEqual(
    hitData.messages.map((m) => m.content),
    ['Msg 3', 'Msg 4', 'Msg 5']
  );

  // 4. Cursor pagination: fetch older messages using ?before=<nextCursor>&limit=3
  const olderRes = await fetch(
    `${urlB}/messages?conversationId=${conversation.id}&before=${hitData.nextCursor}&limit=3`,
    {
      headers: { Authorization: `Bearer ${bob.token}` },
    }
  );
  assert.equal(olderRes.status, 200);
  const olderData = await olderRes.json();
  assert.equal(olderData.hasMore, false);
  assert.deepEqual(
    olderData.messages.map((m) => m.content),
    ['Msg 1', 'Msg 2']
  );
});

test('Phase 3: worker DLQ on repeated failure and XAUTOCLAIM recovery after crash', async (t) => {
  const { pool } = await createDbPool({ storageMode: 'memory' });
  const bus = new MemoryRedisBus();
  const redis = new MemoryRedis(bus);

  t.after(async () => {
    await redis.quit();
    await pool.end();
  });

  // Seed 2 users + 1 conversation
  const u1 = await pool.query(
    "INSERT INTO users (username, password_hash) VALUES ('dlq_u1', 'hash') RETURNING id"
  );
  const u2 = await pool.query(
    "INSERT INTO users (username, password_hash) VALUES ('dlq_u2', 'hash') RETURNING id"
  );
  const conv = await pool.query(
    'INSERT INTO conversations (created_at) VALUES (now()) RETURNING id'
  );
  const convId = Number(conv.rows[0].id);
  const u1Id = Number(u1.rows[0].id);
  const u2Id = Number(u2.rows[0].id);
  await pool.query(
    'INSERT INTO conversation_members (conversation_id, user_id) VALUES ($1, $2), ($1, $3)',
    [convId, u1Id, u2Id]
  );

  // 1. Failing job moves to DLQ after maxRetries = 2
  const poisonedMsgId = crypto.randomUUID();
  await enqueueChatMessage(redis, {
    conversationId: convId,
    senderId: u1Id,
    senderUsername: 'dlq_u1',
    content: 'poison',
    clientMsgId: poisonedMsgId,
  });

  const failingWorker = createMessageWorker({
    pool,
    redis,
    consumerName: 'worker-fail',
    blockMs: 10,
    claimIdleMs: 10,
    maxRetries: 2,
    onInsertHook: async () => {
      throw new Error('Simulated DB outage');
    },
  });

  await failingWorker.drainOnce(); // attempt 1 -> fails, remains pending
  assert.equal(await redis.xlen(DLQ_STREAM_KEY), 0);
  await new Promise((r) => setTimeout(r, 20));
  await failingWorker.drainOnce(); // attempt 2 -> reclaimed and moved to DLQ
  assert.equal(await redis.xlen(DLQ_STREAM_KEY), 1);

  // 2. Simulated crashed worker leaves pending entry, recovered by healthy worker via XAUTOCLAIM
  const recoveryMsgId = crypto.randomUUID();
  await enqueueChatMessage(redis, {
    conversationId: convId,
    senderId: u1Id,
    senderUsername: 'dlq_u1',
    content: 'survived crash',
    clientMsgId: recoveryMsgId,
  });

  // Read with consumer-1 without acking (simulating crash before DB insert)
  await redis.xreadgroup('GROUP', 'chat-workers', 'crashed-worker', 'COUNT', 1, 'STREAMS', STREAM_KEY, '>');
  await new Promise((r) => setTimeout(r, 25));

  const healthyWorker = createMessageWorker({
    pool,
    redis,
    consumerName: 'healthy-worker',
    blockMs: 10,
    claimIdleMs: 15,
  });
  await healthyWorker.drainOnce();

  const saved = await pool.query('SELECT content FROM messages WHERE client_msg_id = $1', [
    recoveryMsgId,
  ]);
  assert.equal(saved.rows.length, 1);
  assert.equal(saved.rows[0].content, 'survived crash');
});
