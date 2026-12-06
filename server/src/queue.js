import {
  DeleteMessageCommand,
  ReceiveMessageCommand,
  SQSClient,
  SendMessageCommand,
} from '@aws-sdk/client-sqs';

export const STREAM_KEY = 'chat:messages';
export const DLQ_STREAM_KEY = 'chat:messages:dlq';
export const CONSUMER_GROUP = 'chat-workers';
export const PUBSUB_CHANNEL = 'chat:events';

function fieldsArrayToObject(fields) {
  const obj = {};
  for (let i = 0; i < fields.length; i += 2) {
    obj[fields[i]] = fields[i + 1];
  }
  return obj;
}

export async function enqueueChatMessage(redis, payload) {
  return redis.xadd(
    STREAM_KEY,
    '*',
    'conversationId',
    String(payload.conversationId),
    'senderId',
    String(payload.senderId),
    'clientMsgId',
    String(payload.clientMsgId),
    'payload',
    JSON.stringify(payload)
  );
}

export function createSqsProducer({ region = 'us-east-1', queueUrl, client }) {
  if (!queueUrl) {
    throw new Error('SQS_QUEUE_URL is required when QUEUE_MODE=sqs');
  }
  const sqs = client ?? new SQSClient({ region });
  const isFifo = queueUrl.endsWith('.fifo');

  async function enqueue(payload) {
    const params = {
      QueueUrl: queueUrl,
      MessageBody: JSON.stringify(payload),
    };
    if (isFifo) {
      params.MessageGroupId = `conv-${payload.conversationId}`;
      params.MessageDeduplicationId = `${payload.senderId}-${payload.clientMsgId}`;
    }
    return sqs.send(new SendMessageCommand(params));
  }

  return { enqueue, client: sqs, queueUrl };
}

/**
 * Shared persistence + cache + pub/sub fan-out used by both Redis Streams and SQS workers.
 */
export async function persistChatMessageJob({ pool, redis, cache, job }) {
  const insertRes = await pool.query(
    `INSERT INTO messages (conversation_id, sender_id, content, client_msg_id)
     VALUES ($1, $2, $3, $4)
     ON CONFLICT (sender_id, client_msg_id) DO NOTHING
     RETURNING id, conversation_id, sender_id, content, client_msg_id, created_at`,
    [job.conversationId, job.senderId, job.content, job.clientMsgId]
  );

  let row = insertRes.rows[0];
  const insertedNew = Boolean(row);

  if (!row) {
    const existingRes = await pool.query(
      `SELECT id, conversation_id, sender_id, content, client_msg_id, created_at
       FROM messages
       WHERE sender_id = $1 AND client_msg_id = $2`,
      [job.senderId, job.clientMsgId]
    );
    row = existingRes.rows[0];
  }

  const message = {
    id: Number(row.id),
    conversationId: Number(row.conversation_id),
    senderId: Number(row.sender_id),
    senderUsername: job.senderUsername,
    content: row.content,
    clientMsgId: row.client_msg_id,
    createdAt: row.created_at instanceof Date ? row.created_at.toISOString() : row.created_at,
  };

  const membersRes = await pool.query(
    'SELECT user_id FROM conversation_members WHERE conversation_id = $1',
    [message.conversationId]
  );
  const memberIds = membersRes.rows.map((r) => Number(r.user_id));

  if (insertedNew && cache) {
    await cache.appendMessageToCache(message.conversationId, message);
    for (const memberId of memberIds) {
      if (memberId !== message.senderId) {
        await cache.incrementUnread(memberId, message.conversationId);
      }
    }
  }

  if (redis) {
    await redis.publish(
      PUBSUB_CHANNEL,
      JSON.stringify({
        type: 'message.saved',
        insertedNew,
        memberIds,
        message,
      })
    );
  }

  return { insertedNew, memberIds, message };
}

export function createMessageWorker({
  pool,
  redis,
  cache,
  consumerName = `worker-${process.pid}`,
  batchSize = 25,
  blockMs = 400,
  claimIdleMs = 5000,
  maxRetries = 3,
  onInsertHook,
}) {
  let running = false;
  let loopPromise = null;

  async function ensureGroup() {
    try {
      await redis.xgroup('CREATE', STREAM_KEY, CONSUMER_GROUP, '0', 'MKSTREAM');
    } catch (err) {
      if (!String(err?.message).includes('BUSYGROUP')) {
        throw err;
      }
    }
  }

  async function persistEntry(entryId, fields) {
    const data = fieldsArrayToObject(fields);
    const job = JSON.parse(data.payload);

    if (onInsertHook) {
      await onInsertHook(job, entryId);
    }

    await persistChatMessageJob({ pool, redis, cache, job });
    await redis.xack(STREAM_KEY, CONSUMER_GROUP, entryId);
  }

  async function handleEntryFailure(entryId, fields, err) {
    const retryKey = `stream:retries:${entryId}`;
    const current = Number((await redis.get(retryKey)) ?? 0) + 1;
    await redis.set(retryKey, String(current), 'EX', 3600);

    if (current >= maxRetries) {
      const data = fieldsArrayToObject(fields);
      await redis.xadd(
        DLQ_STREAM_KEY,
        '*',
        'originalId',
        String(entryId),
        'error',
        String(err?.message ?? err),
        'attempts',
        String(current),
        'payload',
        data.payload ?? '{}'
      );
      await redis.xack(STREAM_KEY, CONSUMER_GROUP, entryId);
      await redis.del(retryKey);
    }
  }

  async function processBatch(entries) {
    for (const [entryId, fields] of entries) {
      try {
        await persistEntry(entryId, fields);
      } catch (err) {
        console.error(`Worker failed on stream entry ${entryId}:`, err.message);
        await handleEntryFailure(entryId, fields, err);
      }
    }
  }

  async function drainOnce() {
    await ensureGroup();

    const claimed = await redis.xautoclaim(
      STREAM_KEY,
      CONSUMER_GROUP,
      consumerName,
      claimIdleMs,
      '0-0',
      'COUNT',
      batchSize
    );
    const reclaimedEntries = claimed?.[1] ?? [];
    if (reclaimedEntries.length > 0) {
      await processBatch(reclaimedEntries);
    }

    const response = await redis.xreadgroup(
      'GROUP',
      CONSUMER_GROUP,
      consumerName,
      'COUNT',
      batchSize,
      'BLOCK',
      blockMs,
      'STREAMS',
      STREAM_KEY,
      '>'
    );

    if (response && response.length > 0) {
      for (const [, entries] of response) {
        if (entries.length > 0) {
          await processBatch(entries);
        }
      }
    }
  }

  async function runLoop() {
    await ensureGroup();
    while (running) {
      try {
        await drainOnce();
      } catch (err) {
        if (!running) break;
        console.error('Worker loop error:', err);
        await new Promise((r) => setTimeout(r, 250));
      }
    }
  }

  function start() {
    if (running) return;
    running = true;
    loopPromise = runLoop();
  }

  async function stop() {
    running = false;
    if (loopPromise) {
      await loopPromise;
      loopPromise = null;
    }
  }

  return {
    start,
    stop,
    drainOnce,
    ensureGroup,
  };
}

export function createSqsWorker({
  pool,
  redis,
  cache,
  region = 'us-east-1',
  queueUrl,
  sqsClient,
  maxMessages = 10,
  waitTimeSeconds = 10,
}) {
  if (!queueUrl) {
    throw new Error('SQS_QUEUE_URL is required for SQS worker');
  }
  const sqs = sqsClient ?? new SQSClient({ region });
  let running = false;
  let loopPromise = null;

  async function drainOnce() {
    const res = await sqs.send(
      new ReceiveMessageCommand({
        QueueUrl: queueUrl,
        MaxNumberOfMessages: maxMessages,
        WaitTimeSeconds: waitTimeSeconds,
      })
    );

    const messages = res?.Messages ?? [];
    for (const msg of messages) {
      try {
        const job = JSON.parse(msg.Body);
        await persistChatMessageJob({ pool, redis, cache, job });
        await sqs.send(
          new DeleteMessageCommand({
            QueueUrl: queueUrl,
            ReceiptHandle: msg.ReceiptHandle,
          })
        );
      } catch (err) {
        // Leave un-deleted so SQS VisibilityTimeout retries & routes to DLQ after maxReceiveCount
        console.error(`SQS worker failed on message ${msg.MessageId}:`, err.message);
      }
    }
    return messages.length;
  }

  async function runLoop() {
    while (running) {
      try {
        const count = await drainOnce();
        if (count === 0 && running) {
          await new Promise((r) => setTimeout(r, 50));
        }
      } catch (err) {
        if (!running) break;
        console.error('SQS worker loop error:', err);
        await new Promise((r) => setTimeout(r, 500));
      }
    }
  }

  function start() {
    if (running) return;
    running = true;
    loopPromise = runLoop();
  }

  async function stop() {
    running = false;
    if (loopPromise) {
      await loopPromise;
      loopPromise = null;
    }
  }

  return { start, stop, drainOnce };
}
