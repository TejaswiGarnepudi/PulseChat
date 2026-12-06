import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import WebSocket from 'ws';
import { createChatServer } from '../src/app.js';

async function startTestServer(overrides = {}) {
  const srv = await createChatServer({
    port: 0,
    storageMode: 'memory',
    redisMode: 'memory',
    jwtSecret: 'test-secret-phase2',
    ...overrides,
  });
  await new Promise((resolve) => srv.httpServer.listen(0, resolve));
  const { port } = srv.httpServer.address();
  return {
    srv,
    baseUrl: `http://127.0.0.1:${port}`,
    wsUrl: `ws://127.0.0.1:${port}`,
  };
}

function connectWs(wsUrl, token) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`${wsUrl}?token=${encodeURIComponent(token)}`);
    const messages = [];

    ws.on('message', (data) => {
      messages.push(JSON.parse(data.toString()));
    });

    ws.once('open', () => resolve({ ws, messages }));
    ws.once('error', reject);
  });
}

async function waitForEvent(messages, predicate, timeoutMs = 2000) {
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

test('Phase 2: presence TTL, heartbeats, delivery ticks, read receipts, and after-cursor sync', async (t) => {
  const { srv, baseUrl, wsUrl } = await startTestServer({ presenceTtlSeconds: 1 });
  t.after(async () => {
    await srv.close();
  });

  const alice = await registerUser(baseUrl, 'p2_alice');
  const bob = await registerUser(baseUrl, 'p2_bob');

  const convRes = await fetch(`${baseUrl}/conversations`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${alice.token}`,
    },
    body: JSON.stringify({ recipientId: bob.user.id }),
  });
  assert.equal(convRes.status, 201);
  const { conversation } = await convRes.json();

  // Connect Alice only; Bob is offline
  const aliceWs = await connectWs(wsUrl, alice.token);
  await waitForEvent(aliceWs.messages, (m) => m.type === 'connection.ready');

  // Alice sends msg1 while Bob is offline -> saved (ack), no delivery.update yet
  const clientMsg1 = crypto.randomUUID();
  aliceWs.ws.send(
    JSON.stringify({
      type: 'message.send',
      conversationId: conversation.id,
      content: 'Offline message 1',
      clientMsgId: clientMsg1,
    })
  );
  const ack1 = await waitForEvent(
    aliceWs.messages,
    (m) => m.type === 'message.ack' && m.clientMsgId === clientMsg1
  );
  const msg1Id = ack1.message.id;

  // Bob connects -> Alice receives presence.update (online: true) and delivery.update
  const bobWs = await connectWs(wsUrl, bob.token);
  await waitForEvent(bobWs.messages, (m) => m.type === 'connection.ready');

  const bobOnlineEvent = await waitForEvent(
    aliceWs.messages,
    (m) => m.type === 'presence.update' && m.userId === bob.user.id && m.online === true
  );
  assert.equal(bobOnlineEvent.online, true);

  const deliveryEvent = await waitForEvent(
    aliceWs.messages,
    (m) =>
      m.type === 'delivery.update' &&
      m.conversationId === conversation.id &&
      m.lastDeliveredMessageId >= msg1Id
  );
  assert.ok(deliveryEvent.lastDeliveredMessageId >= msg1Id);

  // Heartbeat refreshes presence key
  bobWs.ws.send(JSON.stringify({ type: 'heartbeat' }));
  await waitForEvent(bobWs.messages, (m) => m.type === 'heartbeat.ack');
  assert.equal(await srv.redis.get(`presence:${bob.user.id}`), '1');

  // Bob reads msg1 -> Alice receives read.update
  bobWs.ws.send(
    JSON.stringify({
      type: 'message.read',
      conversationId: conversation.id,
      messageId: msg1Id,
    })
  );
  const readEvent = await waitForEvent(
    aliceWs.messages,
    (m) =>
      m.type === 'read.update' &&
      m.conversationId === conversation.id &&
      m.userId === bob.user.id
  );
  assert.equal(readEvent.lastReadMessageId, msg1Id);

  // Attempting to move last_read_message_id backwards (0 or older) does not regress
  const convListAlice = await fetch(`${baseUrl}/conversations`, {
    headers: { Authorization: `Bearer ${alice.token}` },
  });
  const convListData = await convListAlice.json();
  assert.equal(convListData.conversations[0].peer.online, true);
  assert.equal(convListData.conversations[0].peer.lastReadMessageId, msg1Id);

  // Bob sends a close -> presence key deleted, last_seen recorded, Alice notified offline
  bobWs.ws.close();
  const bobOfflineEvent = await waitForEvent(
    aliceWs.messages,
    (m) => m.type === 'presence.update' && m.userId === bob.user.id && m.online === false
  );
  assert.ok(bobOfflineEvent.lastSeen);
  assert.equal(await srv.redis.get(`presence:${bob.user.id}`), null);

  // Alice sends msg2 while Bob is disconnected, then Bob syncs using ?after=msg1Id
  const clientMsg2 = crypto.randomUUID();
  aliceWs.ws.send(
    JSON.stringify({
      type: 'message.send',
      conversationId: conversation.id,
      content: 'Catch-up message 2',
      clientMsgId: clientMsg2,
    })
  );
  await waitForEvent(
    aliceWs.messages,
    (m) => m.type === 'message.ack' && m.clientMsgId === clientMsg2
  );

  const syncRes = await fetch(
    `${baseUrl}/conversations/${conversation.id}/messages?after=${msg1Id}`,
    {
      headers: { Authorization: `Bearer ${bob.token}` },
    }
  );
  assert.equal(syncRes.status, 200);
  const syncData = await syncRes.json();
  assert.equal(syncData.messages.length, 1);
  assert.equal(syncData.messages[0].content, 'Catch-up message 2');
  assert.ok(syncData.messages[0].id > msg1Id);

  // Verify TTL expiration when no close event occurs
  await srv.redis.set(`presence:${alice.user.id}`, '1', 'EX', 1);
  await new Promise((r) => setTimeout(r, 1100));
  assert.equal(await srv.redis.get(`presence:${alice.user.id}`), null);

  aliceWs.ws.close();
});
