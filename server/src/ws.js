import { WebSocketServer, WebSocket } from 'ws';
import { verifyToken } from './auth.js';
import { PUBSUB_CHANNEL, enqueueChatMessage } from './queue.js';
import { serializeMessage } from './routes/conversations.js';

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const MAX_CONTENT_LENGTH = 4000;

function sendJson(ws, payload) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

export function attachWebSocketServer(
  httpServer,
  { pool, redis, redisSub, config, presence, cache, rateLimiter, sqsProducer }
) {
  const wss = new WebSocketServer({ noServer: true });
  const socketsByUser = new Map();

  function addUserSocket(userId, ws) {
    let set = socketsByUser.get(userId);
    if (!set) {
      set = new Set();
      socketsByUser.set(userId, set);
    }
    set.add(ws);
  }

  function removeUserSocket(userId, ws) {
    const set = socketsByUser.get(userId);
    if (!set) return 0;
    set.delete(ws);
    if (set.size === 0) {
      socketsByUser.delete(userId);
      return 0;
    }
    return set.size;
  }

  function broadcastToLocalUser(userId, payload) {
    const set = socketsByUser.get(userId);
    if (!set) return false;
    let sent = false;
    for (const client of set) {
      if (client.readyState === WebSocket.OPEN) {
        sendJson(client, payload);
        sent = true;
      }
    }
    return sent;
  }

  async function publishEvent(event) {
    if (redis) {
      await redis.publish(PUBSUB_CHANNEL, JSON.stringify(event));
      return;
    }
    await handlePubSubEvent(event);
  }

  async function handlePubSubEvent(event) {
    if (!event?.type) return;

    if (event.type === 'message.saved') {
      const { insertedNew, memberIds, message } = event;
      if (!message) return;

      broadcastToLocalUser(message.senderId, {
        type: 'message.ack',
        clientMsgId: message.clientMsgId,
        message,
      });

      if (insertedNew) {
        for (const memberId of memberIds ?? []) {
          const pushed = broadcastToLocalUser(memberId, {
            type: 'message.new',
            message,
          });
          if (pushed && memberId !== message.senderId) {
            await notifyDelivered(message.conversationId, memberId, message.id);
          }
        }
      }
    } else if (event.type === 'presence.update') {
      for (const targetId of event.targetUserIds ?? []) {
        broadcastToLocalUser(targetId, {
          type: 'presence.update',
          userId: event.userId,
          online: event.online,
          lastSeen: event.lastSeen,
        });
      }
    } else if (event.type === 'delivery.update') {
      for (const targetId of event.targetUserIds ?? []) {
        broadcastToLocalUser(targetId, {
          type: 'delivery.update',
          conversationId: event.conversationId,
          userId: event.userId,
          lastDeliveredMessageId: event.lastDeliveredMessageId,
        });
      }
    } else if (event.type === 'read.update') {
      for (const targetId of event.targetUserIds ?? []) {
        broadcastToLocalUser(targetId, {
          type: 'read.update',
          conversationId: event.conversationId,
          userId: event.userId,
          lastReadMessageId: event.lastReadMessageId,
        });
      }
    }
  }

  if (redisSub) {
    redisSub.on('message', (_channel, raw) => {
      try {
        const event = JSON.parse(raw);
        handlePubSubEvent(event).catch((err) => {
          console.error('Error handling pub/sub event:', err);
        });
      } catch (err) {
        console.error('Invalid pub/sub JSON:', err);
      }
    });
  }

  async function initPubSub() {
    if (redisSub) {
      await redisSub.subscribe(PUBSUB_CHANNEL);
    }
  }

  async function broadcastPresence(userId, online, lastSeen) {
    if (!presence) return;
    const contactIds = await presence.getContactIds(userId);
    if (contactIds.length === 0) return;
    await publishEvent({
      type: 'presence.update',
      targetUserIds: contactIds,
      userId,
      online,
      lastSeen,
    });
  }

  async function notifyDelivered(conversationId, recipientId, messageId) {
    if (!presence) return;
    const prev = await presence.getLastDelivered(conversationId, recipientId);
    if (messageId <= prev) return;
    const lastDeliveredMessageId = await presence.markDelivered(
      conversationId,
      recipientId,
      messageId
    );
    const membersRes = await pool.query(
      'SELECT user_id FROM conversation_members WHERE conversation_id = $1 AND user_id <> $2',
      [conversationId, recipientId]
    );
    const targetUserIds = membersRes.rows.map((row) => Number(row.user_id));
    if (targetUserIds.length > 0) {
      await publishEvent({
        type: 'delivery.update',
        targetUserIds,
        conversationId,
        userId: recipientId,
        lastDeliveredMessageId,
      });
    }
  }

  async function markPendingMessagesDeliveredForUser(userId) {
    if (!presence) return;
    const convsRes = await pool.query(
      `SELECT m.conversation_id, MAX(m.id) AS max_id
       FROM conversation_members cm
       JOIN messages m ON m.conversation_id = cm.conversation_id
       WHERE cm.user_id = $1 AND m.sender_id <> $1
       GROUP BY m.conversation_id`,
      [userId]
    );

    for (const row of convsRes.rows) {
      await notifyDelivered(
        Number(row.conversation_id),
        userId,
        Number(row.max_id)
      );
    }
  }

  httpServer.on('upgrade', (req, socket, head) => {
    let user;
    try {
      const url = new URL(req.url ?? '/', 'http://localhost');
      const token = url.searchParams.get('token');
      if (!token) {
        socket.write('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n');
        socket.destroy();
        return;
      }
      const decoded = verifyToken(token, config);
      user = {
        userId: Number(decoded.userId),
        username: decoded.username,
      };
    } catch {
      socket.write('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n');
      socket.destroy();
      return;
    }

    wss.handleUpgrade(req, socket, head, (ws) => {
      wss.emit('connection', ws, req, user);
    });
  });

  wss.on('connection', (ws, _req, user) => {
    ws.user = user;
    addUserSocket(user.userId, ws);

    ws.on('message', async (rawData) => {
      let frame;
      try {
        frame = JSON.parse(rawData.toString());
      } catch {
        sendJson(ws, {
          type: 'error',
          code: 'INVALID_JSON',
          message: 'Message payload must be valid JSON',
        });
        return;
      }

      if (frame?.type === 'message.send') {
        await handleMessageSend(ws, frame);
      } else if (frame?.type === 'heartbeat') {
        await handleHeartbeat(ws);
      } else if (frame?.type === 'message.read') {
        await handleMessageRead(ws, frame);
      } else {
        sendJson(ws, {
          type: 'error',
          code: 'UNKNOWN_EVENT',
          message: `Unsupported event type: ${String(frame?.type ?? '')}`,
        });
      }
    });

    ws.on('close', async () => {
      const remaining = removeUserSocket(user.userId, ws);
      if (remaining === 0 && presence) {
        try {
          const lastSeen = await presence.setOffline(user.userId);
          await broadcastPresence(user.userId, false, lastSeen);
        } catch (err) {
          console.error('Error handling presence offline:', err);
        }
      }
    });

    sendJson(ws, {
      type: 'connection.ready',
      userId: user.userId,
      username: user.username,
      instanceId: config.instanceId,
    });

    if (presence) {
      (async () => {
        try {
          const { becameOnline } = await presence.setOnline(user.userId);
          if (becameOnline) {
            await broadcastPresence(user.userId, true, null);
          }
          await markPendingMessagesDeliveredForUser(user.userId);
        } catch (err) {
          console.error('Error initializing connection presence/delivery:', err);
        }
      })();
    }
  });

  async function handleHeartbeat(ws) {
    if (!presence) return;
    try {
      const { becameOnline } = await presence.setOnline(ws.user.userId);
      if (becameOnline) {
        await broadcastPresence(ws.user.userId, true, null);
      }
      sendJson(ws, { type: 'heartbeat.ack', ts: Date.now() });
    } catch (err) {
      console.error('Failed to process heartbeat:', err);
    }
  }

  async function handleMessageRead(ws, frame) {
    const readerId = ws.user.userId;
    const conversationId = Number(frame.conversationId);
    const messageId = Number(frame.messageId);

    if (!Number.isInteger(conversationId) || conversationId <= 0) {
      sendJson(ws, {
        type: 'error',
        code: 'INVALID_CONVERSATION',
        message: 'Valid conversationId is required',
      });
      return;
    }

    if (!Number.isInteger(messageId) || messageId <= 0) {
      return;
    }

    try {
      const membersRes = await pool.query(
        'SELECT user_id FROM conversation_members WHERE conversation_id = $1',
        [conversationId]
      );
      const memberIds = membersRes.rows.map((row) => Number(row.user_id));

      if (!memberIds.includes(readerId)) {
        sendJson(ws, {
          type: 'error',
          code: 'FORBIDDEN',
          message: 'You are not a member of this conversation',
        });
        return;
      }

      const updateRes = await pool.query(
        `UPDATE conversation_members
         SET last_read_message_id = CASE
           WHEN last_read_message_id < $1 THEN $1
           ELSE last_read_message_id
         END
         WHERE conversation_id = $2 AND user_id = $3
         RETURNING last_read_message_id`,
        [messageId, conversationId, readerId]
      );

      const lastReadMessageId = Number(updateRes.rows[0]?.last_read_message_id ?? messageId);
      if (presence) {
        await presence.markDelivered(conversationId, readerId, lastReadMessageId);
      }
      if (cache) {
        await cache.clearUnread(readerId, conversationId);
      }

      await publishEvent({
        type: 'read.update',
        targetUserIds: memberIds,
        conversationId,
        userId: readerId,
        lastReadMessageId,
      });
    } catch (err) {
      console.error('Failed to process message.read:', err);
    }
  }

  async function handleMessageSend(ws, frame) {
    const senderId = ws.user.userId;
    const conversationId = Number(frame.conversationId);
    const content = typeof frame.content === 'string' ? frame.content.trim() : '';
    const clientMsgId = typeof frame.clientMsgId === 'string' ? frame.clientMsgId.trim() : '';

    if (!Number.isInteger(conversationId) || conversationId <= 0) {
      sendJson(ws, {
        type: 'error',
        code: 'INVALID_CONVERSATION',
        message: 'Valid conversationId is required',
        clientMsgId,
      });
      return;
    }

    if (!content || content.length > MAX_CONTENT_LENGTH) {
      sendJson(ws, {
        type: 'error',
        code: 'INVALID_CONTENT',
        message: `Message content must be 1-${MAX_CONTENT_LENGTH} characters`,
        clientMsgId,
      });
      return;
    }

    if (!UUID_RE.test(clientMsgId)) {
      sendJson(ws, {
        type: 'error',
        code: 'INVALID_CLIENT_MSG_ID',
        message: 'Valid UUID clientMsgId is required',
        clientMsgId,
      });
      return;
    }

    try {
      if (rateLimiter) {
        const rl = await rateLimiter.consume(senderId);
        if (!rl.allowed) {
          sendJson(ws, {
            type: 'error',
            code: 'RATE_LIMITED',
            message: 'Rate limit exceeded. Please slow down.',
            retryAfterMs: rl.retryAfterMs,
            clientMsgId,
          });
          return;
        }
      }

      const membersRes = await pool.query(
        'SELECT user_id FROM conversation_members WHERE conversation_id = $1',
        [conversationId]
      );
      const memberIds = membersRes.rows.map((row) => Number(row.user_id));

      if (!memberIds.includes(senderId)) {
        sendJson(ws, {
          type: 'error',
          code: 'FORBIDDEN',
          message: 'You are not a member of this conversation',
          clientMsgId,
        });
        return;
      }

      if (config.queueMode === 'sqs' && sqsProducer) {
        await sqsProducer.enqueue({
          conversationId,
          senderId,
          senderUsername: ws.user.username,
          content,
          clientMsgId,
        });
        sendJson(ws, {
          type: 'message.queued',
          conversationId,
          clientMsgId,
        });
        return;
      }

      if (config.queueMode === 'streams' && redis) {
        await enqueueChatMessage(redis, {
          conversationId,
          senderId,
          senderUsername: ws.user.username,
          content,
          clientMsgId,
        });
        sendJson(ws, {
          type: 'message.queued',
          conversationId,
          clientMsgId,
        });
        return;
      }

      // Direct DB fallback when queueMode !== 'streams'
      const insertRes = await pool.query(
        `INSERT INTO messages (conversation_id, sender_id, content, client_msg_id)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (sender_id, client_msg_id) DO NOTHING
         RETURNING id, conversation_id, sender_id, content, client_msg_id, created_at`,
        [conversationId, senderId, content, clientMsgId]
      );

      let row = insertRes.rows[0];
      const insertedNew = Boolean(row);

      if (!row) {
        const existingRes = await pool.query(
          `SELECT id, conversation_id, sender_id, content, client_msg_id, created_at
           FROM messages
           WHERE sender_id = $1 AND client_msg_id = $2`,
          [senderId, clientMsgId]
        );
        row = existingRes.rows[0];
      }

      const message = serializeMessage({
        ...row,
        sender_username: ws.user.username,
      });

      if (insertedNew && cache) {
        await cache.appendMessageToCache(message.conversationId, message);
        for (const memberId of memberIds) {
          if (memberId !== senderId) {
            await cache.incrementUnread(memberId, message.conversationId);
          }
        }
      }

      await publishEvent({
        type: 'message.saved',
        insertedNew,
        memberIds,
        message,
      });
    } catch (err) {
      console.error('Failed to process message.send:', err);
      sendJson(ws, {
        type: 'error',
        code: 'INTERNAL_ERROR',
        message: 'Failed to save message',
        clientMsgId,
      });
    }
  }

  return { wss, socketsByUser, notifyDelivered, initPubSub };
}
