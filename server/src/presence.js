export function presenceKey(userId) {
  return `presence:${userId}`;
}

export function deliveredKey(conversationId, userId) {
  return `delivered:${conversationId}:${userId}`;
}

export function createPresenceService({ redis, pool, ttlSeconds = 30 }) {
  async function setOnline(userId) {
    const key = presenceKey(userId);
    const existing = await redis.get(key);
    await redis.set(key, '1', 'EX', ttlSeconds);
    return { becameOnline: existing === null };
  }

  async function setOffline(userId) {
    await redis.del(presenceKey(userId));
    const res = await pool.query(
      'UPDATE users SET last_seen = now() WHERE id = $1 RETURNING last_seen',
      [userId]
    );
    const lastSeen = res.rows[0]?.last_seen;
    return lastSeen instanceof Date ? lastSeen.toISOString() : (lastSeen ?? new Date().toISOString());
  }

  async function getOnlineMap(userIds) {
    const uniqueIds = [...new Set(userIds.map(Number).filter((id) => Number.isInteger(id) && id > 0))];
    if (uniqueIds.length === 0) return new Map();
    const values = await redis.mget(uniqueIds.map(presenceKey));
    const map = new Map();
    uniqueIds.forEach((id, idx) => {
      map.set(id, values[idx] !== null);
    });
    return map;
  }

  async function getContactIds(userId) {
    const res = await pool.query(
      `SELECT DISTINCT cm2.user_id
       FROM conversation_members cm1
       JOIN conversation_members cm2 ON cm1.conversation_id = cm2.conversation_id
       WHERE cm1.user_id = $1 AND cm2.user_id <> $1`,
      [userId]
    );
    return res.rows.map((row) => Number(row.user_id));
  }

  async function getLastDelivered(conversationId, userId) {
    const raw = await redis.get(deliveredKey(conversationId, userId));
    return raw ? Number(raw) : 0;
  }

  async function markDelivered(conversationId, userId, messageId) {
    const msgId = Number(messageId);
    if (!Number.isInteger(msgId) || msgId <= 0) return 0;
    const current = await getLastDelivered(conversationId, userId);
    if (msgId > current) {
      await redis.set(deliveredKey(conversationId, userId), String(msgId));
      return msgId;
    }
    return current;
  }

  return {
    setOnline,
    setOffline,
    getOnlineMap,
    getContactIds,
    getLastDelivered,
    markDelivered,
  };
}
