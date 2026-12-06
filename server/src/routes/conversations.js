import express from 'express';

export function serializeMessage(row) {
  return {
    id: Number(row.id),
    conversationId: Number(row.conversation_id),
    senderId: Number(row.sender_id),
    senderUsername: row.sender_username ?? undefined,
    content: row.content,
    clientMsgId: row.client_msg_id,
    createdAt: row.created_at instanceof Date ? row.created_at.toISOString() : row.created_at,
  };
}

export function createConversationsRouter({
  pool,
  requireAuth,
  presence,
  cache,
  notifyDelivered,
}) {
  const router = express.Router();

  router.use(requireAuth);

  // List other registered users so a user can start a 1-to-1 chat
  router.get('/users', async (req, res, next) => {
    try {
      const q = typeof req.query.q === 'string' ? req.query.q.trim() : '';
      const result = q
        ? await pool.query(
            `SELECT id, username, last_seen
             FROM users
             WHERE id <> $1 AND LOWER(username) LIKE LOWER($2)
             ORDER BY username ASC
             LIMIT 25`,
            [req.user.userId, `%${q}%`]
          )
        : await pool.query(
            `SELECT id, username, last_seen
             FROM users
             WHERE id <> $1
             ORDER BY username ASC
             LIMIT 50`,
            [req.user.userId]
          );

      const userIds = result.rows.map((r) => Number(r.id));
      const onlineMap = presence ? await presence.getOnlineMap(userIds) : new Map();

      return res.json({
        users: result.rows.map((row) => {
          const id = Number(row.id);
          return {
            id,
            username: row.username,
            online: onlineMap.get(id) ?? false,
            lastSeen: row.last_seen instanceof Date ? row.last_seen.toISOString() : row.last_seen,
          };
        }),
      });
    } catch (err) {
      return next(err);
    }
  });

  // List conversations for the authenticated user (uses Redis unread hash on cache hit)
  router.get('/conversations', async (req, res, next) => {
    try {
      const myId = req.user.userId;
      const memberships = await pool.query(
        `SELECT cm.conversation_id, cm.last_read_message_id, c.created_at
         FROM conversation_members cm
         JOIN conversations c ON c.id = cm.conversation_id
         WHERE cm.user_id = $1`,
        [myId]
      );

      if (memberships.rows.length === 0) {
        return res.json({ conversations: [] });
      }

      const cachedUnreadMap = cache ? await cache.getCachedUnreadMap(myId) : null;
      const unreadEntriesToWarm = [];

      const rawConversations = await Promise.all(
        memberships.rows.map(async (membership) => {
          const convId = Number(membership.conversation_id);
          const peerRes = await pool.query(
            `SELECT u.id, u.username, u.last_seen, cm.last_read_message_id
             FROM conversation_members cm
             JOIN users u ON u.id = cm.user_id
             WHERE cm.conversation_id = $1 AND cm.user_id <> $2
             LIMIT 1`,
            [convId, myId]
          );

          const lastMsgRes = await pool.query(
            `SELECT m.id, m.conversation_id, m.sender_id, u.username AS sender_username, m.content, m.client_msg_id, m.created_at
             FROM messages m
             JOIN users u ON u.id = m.sender_id
             WHERE m.conversation_id = $1
             ORDER BY m.id DESC
             LIMIT 1`,
            [convId]
          );

          let unreadCount;
          if (cachedUnreadMap && cachedUnreadMap.has(convId)) {
            unreadCount = cachedUnreadMap.get(convId);
          } else {
            const unreadRes = await pool.query(
              `SELECT COUNT(*)::int AS unread_count
               FROM messages
               WHERE conversation_id = $1
                 AND id > $2
                 AND sender_id <> $3`,
              [convId, Number(membership.last_read_message_id ?? 0), myId]
            );
            unreadCount = Number(unreadRes.rows[0]?.unread_count ?? 0);
            unreadEntriesToWarm.push([convId, unreadCount]);
          }

          const peer = peerRes.rows[0] ?? null;
          const peerId = peer ? Number(peer.id) : null;
          const lastDeliveredMessageId =
            peerId && presence ? await presence.getLastDelivered(convId, peerId) : 0;
          const lastMessage = lastMsgRes.rows[0] ? serializeMessage(lastMsgRes.rows[0]) : null;

          return {
            id: convId,
            createdAt:
              membership.created_at instanceof Date
                ? membership.created_at.toISOString()
                : membership.created_at,
            lastReadMessageId: Number(membership.last_read_message_id ?? 0),
            unreadCount,
            peer: peer
              ? {
                  id: peerId,
                  username: peer.username,
                  online: false,
                  lastSeen:
                    peer.last_seen instanceof Date
                      ? peer.last_seen.toISOString()
                      : peer.last_seen,
                  lastReadMessageId: Number(peer.last_read_message_id ?? 0),
                  lastDeliveredMessageId,
                }
              : null,
            lastMessage,
          };
        })
      );

      if (cache && !cachedUnreadMap && unreadEntriesToWarm.length > 0) {
        await cache.warmUnreadMap(myId, unreadEntriesToWarm);
      }

      const peerIds = rawConversations.map((c) => c.peer?.id).filter(Boolean);
      const onlineMap = presence ? await presence.getOnlineMap(peerIds) : new Map();

      const conversations = rawConversations.map((conv) =>
        conv.peer
          ? {
              ...conv,
              peer: {
                ...conv.peer,
                online: onlineMap.get(conv.peer.id) ?? false,
              },
            }
          : conv
      );

      conversations.sort((a, b) => {
        const aTime = new Date(a.lastMessage?.createdAt ?? a.createdAt).getTime();
        const bTime = new Date(b.lastMessage?.createdAt ?? b.createdAt).getTime();
        return bTime - aTime;
      });

      return res.json({ conversations });
    } catch (err) {
      return next(err);
    }
  });

  // Find or create a 1-to-1 conversation with another user
  router.post('/conversations', async (req, res, next) => {
    try {
      const myId = req.user.userId;
      const recipientIdRaw = req.body?.recipientId;
      const usernameRaw = typeof req.body?.username === 'string' ? req.body.username.trim() : '';

      let peerRow = null;
      if (recipientIdRaw !== undefined && recipientIdRaw !== null) {
        const recipientId = Number(recipientIdRaw);
        if (!Number.isInteger(recipientId) || recipientId <= 0) {
          return res.status(400).json({ error: 'Invalid recipientId' });
        }
        const peerRes = await pool.query(
          'SELECT id, username, last_seen FROM users WHERE id = $1',
          [recipientId]
        );
        peerRow = peerRes.rows[0] ?? null;
      } else if (usernameRaw) {
        const peerRes = await pool.query(
          'SELECT id, username, last_seen FROM users WHERE LOWER(username) = LOWER($1)',
          [usernameRaw]
        );
        peerRow = peerRes.rows[0] ?? null;
      } else {
        return res.status(400).json({ error: 'recipientId or username is required' });
      }

      if (!peerRow) {
        return res.status(404).json({ error: 'User not found' });
      }
      const peerId = Number(peerRow.id);
      if (peerId === myId) {
        return res.status(400).json({ error: 'Cannot start a conversation with yourself' });
      }

      const existing = await pool.query(
        `SELECT cm1.conversation_id, c.created_at
         FROM conversation_members cm1
         JOIN conversation_members cm2 ON cm1.conversation_id = cm2.conversation_id
         JOIN conversations c ON c.id = cm1.conversation_id
         WHERE cm1.user_id = $1 AND cm2.user_id = $2
         LIMIT 1`,
        [myId, peerId]
      );

      let conversationId;
      let createdAt;
      let statusCode = 200;

      if (existing.rows.length > 0) {
        conversationId = Number(existing.rows[0].conversation_id);
        createdAt = existing.rows[0].created_at;
      } else {
        const client = await pool.connect();
        try {
          await client.query('BEGIN');
          const convRes = await client.query(
            'INSERT INTO conversations (created_at) VALUES (now()) RETURNING id, created_at'
          );
          conversationId = Number(convRes.rows[0].id);
          createdAt = convRes.rows[0].created_at;

          await client.query(
            'INSERT INTO conversation_members (conversation_id, user_id) VALUES ($1, $2), ($1, $3)',
            [conversationId, myId, peerId]
          );
          await client.query('COMMIT');
          statusCode = 201;
        } catch (txErr) {
          await client.query('ROLLBACK');
          throw txErr;
        } finally {
          client.release();
        }
      }

      const onlineMap = presence ? await presence.getOnlineMap([peerId]) : new Map();
      const lastDeliveredMessageId = presence
        ? await presence.getLastDelivered(conversationId, peerId)
        : 0;

      return res.status(statusCode).json({
        conversation: {
          id: conversationId,
          createdAt: createdAt instanceof Date ? createdAt.toISOString() : createdAt,
          lastReadMessageId: 0,
          unreadCount: 0,
          peer: {
            id: peerId,
            username: peerRow.username,
            online: onlineMap.get(peerId) ?? false,
            lastSeen:
              peerRow.last_seen instanceof Date
                ? peerRow.last_seen.toISOString()
                : peerRow.last_seen,
            lastReadMessageId: 0,
            lastDeliveredMessageId,
          },
          lastMessage: null,
        },
      });
    } catch (err) {
      return next(err);
    }
  });

  async function handleGetMessages(req, res, next) {
    try {
      const conversationId = Number(req.params.id ?? req.query.conversationId);
      if (!Number.isInteger(conversationId) || conversationId <= 0) {
        return res.status(400).json({ error: 'Invalid conversation id' });
      }

      const memberCheck = await pool.query(
        'SELECT 1 FROM conversation_members WHERE conversation_id = $1 AND user_id = $2',
        [conversationId, req.user.userId]
      );
      if (memberCheck.rows.length === 0) {
        return res.status(403).json({ error: 'Not a member of this conversation' });
      }

      const limit = Math.min(Math.max(Number(req.query.limit ?? 30) || 30, 1), 100);
      const afterRaw = req.query.after;
      const beforeRaw = req.query.before;

      // Forward sync after reconnect: ?after=<id>
      if (afterRaw !== undefined) {
        const afterId = Number(afterRaw);
        if (!Number.isInteger(afterId) || afterId < 0) {
          return res.status(400).json({ error: 'Invalid after cursor' });
        }

        const result = await pool.query(
          `SELECT m.id, m.conversation_id, m.sender_id, u.username AS sender_username, m.content, m.client_msg_id, m.created_at
           FROM messages m
           JOIN users u ON u.id = m.sender_id
           WHERE m.conversation_id = $1 AND m.id > $2
           ORDER BY m.id ASC
           LIMIT $3`,
          [conversationId, afterId, limit + 1]
        );

        const hasMore = result.rows.length > limit;
        const messages = result.rows.slice(0, limit).map(serializeMessage);

        const maxReceivedFromOther = messages
          .filter((m) => m.senderId !== req.user.userId)
          .reduce((max, m) => Math.max(max, m.id), 0);

        if (maxReceivedFromOther > 0 && notifyDelivered) {
          await notifyDelivered(conversationId, req.user.userId, maxReceivedFromOther);
        }

        return res.json({ messages, hasMore });
      }

      // Backward cursor pagination: ?before=<id>&limit=30
      if (beforeRaw !== undefined) {
        const beforeId = Number(beforeRaw);
        if (!Number.isInteger(beforeId) || beforeId <= 0) {
          return res.status(400).json({ error: 'Invalid before cursor' });
        }

        const result = await pool.query(
          `SELECT m.id, m.conversation_id, m.sender_id, u.username AS sender_username, m.content, m.client_msg_id, m.created_at
           FROM messages m
           JOIN users u ON u.id = m.sender_id
           WHERE m.conversation_id = $1 AND m.id < $2
           ORDER BY m.id DESC
           LIMIT $3`,
          [conversationId, beforeId, limit + 1]
        );

        const hasMore = result.rows.length > limit;
        const rows = result.rows.slice(0, limit).reverse();
        const messages = rows.map(serializeMessage);
        const nextCursor = messages.length > 0 ? messages[0].id : null;

        return res.json({
          messages,
          hasMore,
          nextCursor,
        });
      }

      // Latest page: check Redis cache first when limit <= 50
      if (cache && limit <= 50) {
        const cached = await cache.getCachedLatestMessages(conversationId, limit);
        if (cached) {
          let hasMore = cached.hasMoreHint;
          if (!hasMore && cached.messages.length === limit && limit === 50) {
            const olderRes = await pool.query(
              'SELECT 1 FROM messages WHERE conversation_id = $1 AND id < $2 LIMIT 1',
              [conversationId, cached.messages[0].id]
            );
            hasMore = olderRes.rows.length > 0;
          }

          const maxReceivedFromOther = cached.messages
            .filter((m) => m.senderId !== req.user.userId)
            .reduce((max, m) => Math.max(max, m.id), 0);
          if (maxReceivedFromOther > 0 && notifyDelivered) {
            await notifyDelivered(conversationId, req.user.userId, maxReceivedFromOther);
          }

          return res.json({
            messages: cached.messages,
            hasMore,
            nextCursor: cached.messages.length > 0 ? cached.messages[0].id : null,
            cached: true,
          });
        }
      }

      // Cache miss or limit > 50: fetch from PostgreSQL and warm cache
      const fetchLimit = Math.max(limit + 1, 50);
      const result = await pool.query(
        `SELECT m.id, m.conversation_id, m.sender_id, u.username AS sender_username, m.content, m.client_msg_id, m.created_at
         FROM messages m
         JOIN users u ON u.id = m.sender_id
         WHERE m.conversation_id = $1
         ORDER BY m.id DESC
         LIMIT $2`,
        [conversationId, fetchLimit]
      );

      const allFetchedChronological = result.rows.slice().reverse().map(serializeMessage);
      if (cache) {
        await cache.warmLatestMessages(conversationId, allFetchedChronological);
      }

      const hasMore = result.rows.length > limit;
      const messages = result.rows.slice(0, limit).reverse().map(serializeMessage);

      const maxReceivedFromOther = messages
        .filter((m) => m.senderId !== req.user.userId)
        .reduce((max, m) => Math.max(max, m.id), 0);

      if (maxReceivedFromOther > 0 && notifyDelivered) {
        await notifyDelivered(conversationId, req.user.userId, maxReceivedFromOther);
      }

      return res.json({
        messages,
        hasMore,
        nextCursor: messages.length > 0 ? messages[0].id : null,
        cached: false,
      });
    } catch (err) {
      return next(err);
    }
  }

  router.get('/conversations/:id/messages', handleGetMessages);
  router.get('/messages', handleGetMessages);

  return router;
}
