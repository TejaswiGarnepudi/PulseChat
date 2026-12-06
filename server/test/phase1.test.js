import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import WebSocket from 'ws';
import { createChatServer } from '../src/app.js';

async function startTestServer() {
  const srv = await createChatServer({
    port: 0,
    storageMode: 'memory',
    jwtSecret: 'test-secret-key',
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
    const url = token ? `${wsUrl}?token=${encodeURIComponent(token)}` : wsUrl;
    const ws = new WebSocket(url);
    const messages = [];

    ws.on('message', (data) => {
      const parsed = JSON.parse(data.toString());
      messages.push(parsed);
    });

    ws.once('open', () => resolve({ ws, messages }));
    ws.once('close', (code, reason) => {
      if (ws.readyState !== WebSocket.OPEN) {
        reject(new Error(`Closed before open: ${code} ${reason.toString()}`));
      }
    });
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

test('Phase 1 MVP: auth, conversation creation, WS auth, real-time messaging, history, and idempotency', async (t) => {
  const { srv, baseUrl, wsUrl } = await startTestServer();
  t.after(async () => {
    await srv.close();
  });

  // 1. Register two users
  const regAlice = await fetch(`${baseUrl}/register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ username: 'alice_1', password: 'password123' }),
  });
  assert.equal(regAlice.status, 201);
  const aliceData = await regAlice.json();
  assert.ok(aliceData.token);
  assert.equal(aliceData.user.username, 'alice_1');

  const regBob = await fetch(`${baseUrl}/register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ username: 'bob_2', password: 'password456' }),
  });
  assert.equal(regBob.status, 201);
  const bobData = await regBob.json();

  // Duplicate username rejected
  const dupRes = await fetch(`${baseUrl}/register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ username: 'alice_1', password: 'password123' }),
  });
  assert.equal(dupRes.status, 409);

  // Login works
  const loginAlice = await fetch(`${baseUrl}/login`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ username: 'alice_1', password: 'password123' }),
  });
  assert.equal(loginAlice.status, 200);
  const loginData = await loginAlice.json();
  assert.ok(loginData.token);

  // 2. Reject invalid WebSocket handshakes
  await assert.rejects(() => connectWs(wsUrl, null));
  await assert.rejects(() => connectWs(wsUrl, 'invalid.jwt.token'));

  // 3. Create 1-to-1 conversation
  const convRes = await fetch(`${baseUrl}/conversations`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${aliceData.token}`,
    },
    body: JSON.stringify({ username: 'bob_2' }),
  });
  assert.equal(convRes.status, 201);
  const { conversation } = await convRes.json();
  assert.equal(conversation.peer.username, 'bob_2');

  // Calling POST /conversations again returns existing conversation (200)
  const convResAgain = await fetch(`${baseUrl}/conversations`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${bobData.token}`,
    },
    body: JSON.stringify({ recipientId: aliceData.user.id }),
  });
  assert.equal(convResAgain.status, 200);
  const againJson = await convResAgain.json();
  assert.equal(againJson.conversation.id, conversation.id);

  // 4. Connect both users over WebSocket
  const aliceWs = await connectWs(wsUrl, aliceData.token);
  const bobWs = await connectWs(wsUrl, bobData.token);
  t.after(() => {
    aliceWs.ws.close();
    bobWs.ws.close();
  });

  await waitForEvent(aliceWs.messages, (m) => m.type === 'connection.ready');
  await waitForEvent(bobWs.messages, (m) => m.type === 'connection.ready');

  // 5. Alice sends a message to Bob
  const clientMsgId = crypto.randomUUID();
  aliceWs.ws.send(
    JSON.stringify({
      type: 'message.send',
      conversationId: conversation.id,
      content: 'Hello Bob from Phase 1!',
      clientMsgId,
    })
  );

  const ack = await waitForEvent(
    aliceWs.messages,
    (m) => m.type === 'message.ack' && m.clientMsgId === clientMsgId
  );
  assert.equal(ack.message.content, 'Hello Bob from Phase 1!');
  assert.ok(ack.message.id > 0);

  const bobMsg = await waitForEvent(
    bobWs.messages,
    (m) => m.type === 'message.new' && m.message.clientMsgId === clientMsgId
  );
  assert.equal(bobMsg.message.senderId, aliceData.user.id);
  assert.equal(bobMsg.message.content, 'Hello Bob from Phase 1!');

  // 6. Resending same clientMsgId is idempotent (no duplicate row)
  aliceWs.ws.send(
    JSON.stringify({
      type: 'message.send',
      conversationId: conversation.id,
      content: 'Hello Bob from Phase 1!',
      clientMsgId,
    })
  );
  await new Promise((r) => setTimeout(r, 100));

  // 7. History endpoint returns exactly 1 message
  const histRes = await fetch(
    `${baseUrl}/conversations/${conversation.id}/messages?limit=30`,
    {
      headers: { Authorization: `Bearer ${bobData.token}` },
    }
  );
  assert.equal(histRes.status, 200);
  const histData = await histRes.json();
  assert.equal(histData.messages.length, 1);
  assert.equal(histData.messages[0].content, 'Hello Bob from Phase 1!');
  assert.equal(histData.hasMore, false);

  // 8. Conversations list reflects latest message & unread count for Bob
  const listRes = await fetch(`${baseUrl}/conversations`, {
    headers: { Authorization: `Bearer ${bobData.token}` },
  });
  assert.equal(listRes.status, 200);
  const listData = await listRes.json();
  assert.equal(listData.conversations.length, 1);
  assert.equal(listData.conversations[0].lastMessage.content, 'Hello Bob from Phase 1!');
  assert.equal(listData.conversations[0].unreadCount, 1);
});
