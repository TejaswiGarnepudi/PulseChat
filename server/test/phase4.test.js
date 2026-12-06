import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import WebSocket from 'ws';
import {
  DeleteMessageCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
} from '@aws-sdk/client-sqs';
import { createChatServer } from '../src/app.js';

function createInMemorySqsClient() {
  const queue = [];
  let seq = 0;

  return {
    queue,
    deletedReceipts: [],
    async send(cmd) {
      if (cmd instanceof SendMessageCommand) {
        seq += 1;
        const msg = {
          MessageId: `sqs-${seq}`,
          ReceiptHandle: `rh-${seq}`,
          Body: cmd.input.MessageBody,
        };
        queue.push(msg);
        return { MessageId: msg.MessageId };
      }
      if (cmd instanceof ReceiveMessageCommand) {
        const max = cmd.input.MaxNumberOfMessages ?? 10;
        const batch = queue.splice(0, max);
        return { Messages: batch };
      }
      if (cmd instanceof DeleteMessageCommand) {
        this.deletedReceipts.push(cmd.input.ReceiptHandle);
        return {};
      }
      throw new Error(`Unexpected SQS command: ${cmd.constructor?.name}`);
    },
  };
}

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

test('Phase 4: QUEUE_MODE=sqs producer/worker flow and /api prefix routing', async (t) => {
  const mockSqs = createInMemorySqsClient();
  const srv = await createChatServer({
    port: 0,
    storageMode: 'memory',
    redisMode: 'memory',
    queueMode: 'sqs',
    sqsQueueUrl: 'https://sqs.us-east-1.amazonaws.com/123456789012/realtime-chat-messages',
    sqsClient: mockSqs,
    startEmbeddedWorker: true,
    jwtSecret: 'phase4-secret',
  });

  await new Promise((r) => srv.httpServer.listen(0, r));
  const port = srv.httpServer.address().port;
  const baseUrl = `http://127.0.0.1:${port}`;
  const wsUrl = `ws://127.0.0.1:${port}`;

  t.after(async () => {
    await srv.close();
  });

  // Register via /api/register (matching CloudFront -> ALB behavior)
  const regAlice = await fetch(`${baseUrl}/api/register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ username: 'sqs_alice', password: 'password123' }),
  });
  assert.equal(regAlice.status, 201);
  const alice = await regAlice.json();

  const regBob = await fetch(`${baseUrl}/api/register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ username: 'sqs_bob', password: 'password123' }),
  });
  assert.equal(regBob.status, 201);
  const bob = await regBob.json();

  const convRes = await fetch(`${baseUrl}/api/conversations`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${alice.token}`,
    },
    body: JSON.stringify({ recipientId: bob.user.id }),
  });
  assert.equal(convRes.status, 201);
  const { conversation } = await convRes.json();

  const aliceWs = await connectWs(wsUrl, alice.token);
  const bobWs = await connectWs(wsUrl, bob.token);
  t.after(() => {
    aliceWs.ws.close();
    bobWs.ws.close();
  });

  await waitForEvent(aliceWs.messages, (m) => m.type === 'connection.ready');
  await waitForEvent(bobWs.messages, (m) => m.type === 'connection.ready');

  const clientMsgId = crypto.randomUUID();
  aliceWs.ws.send(
    JSON.stringify({
      type: 'message.send',
      conversationId: conversation.id,
      content: 'Hello via SQS!',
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
  assert.equal(ack.message.content, 'Hello via SQS!');

  const bobMsg = await waitForEvent(
    bobWs.messages,
    (m) => m.type === 'message.new' && m.message.clientMsgId === clientMsgId
  );
  assert.equal(bobMsg.message.content, 'Hello via SQS!');

  assert.equal(mockSqs.deletedReceipts.length, 1);
  assert.equal(mockSqs.queue.length, 0);
});
