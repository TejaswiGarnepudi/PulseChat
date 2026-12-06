const MAX_CACHED_MESSAGES = 50;

export function messagesCacheKey(conversationId) {
  return `conv:${conversationId}:messages`;
}

export function messagesWarmedKey(conversationId) {
  return `conv:${conversationId}:warmed`;
}

export function unreadCacheKey(userId) {
  return `unread:${userId}`;
}

export function unreadWarmedKey(userId) {
  return `unread:${userId}:warmed`;
}

export function createCacheService({ redis, enabled = true }) {
  async function getCachedLatestMessages(conversationId, limit) {
    if (!enabled) return null;
    const warmed = await redis.get(messagesWarmedKey(conversationId));
    if (!warmed) return null;

    const raw = await redis.lrange(messagesCacheKey(conversationId), -limit, -1);
    const messages = raw.map((item) => JSON.parse(item));
    const totalCached = await redis.llen(messagesCacheKey(conversationId));
    return {
      messages,
      hasMoreHint: totalCached > limit,
    };
  }

  async function warmLatestMessages(conversationId, messages) {
    if (!enabled) return;
    const key = messagesCacheKey(conversationId);
    await redis.del(key);
    const slice = messages.slice(-MAX_CACHED_MESSAGES);
    if (slice.length > 0) {
      await redis.rpush(key, ...slice.map((m) => JSON.stringify(m)));
    }
    await redis.set(messagesWarmedKey(conversationId), '1', 'EX', 300);
  }

  async function appendMessageToCache(conversationId, message) {
    if (!enabled) return;
    const warmed = await redis.get(messagesWarmedKey(conversationId));
    if (!warmed) return;

    const key = messagesCacheKey(conversationId);
    const tailRaw = await redis.lrange(key, -1, -1);
    if (tailRaw.length > 0) {
      const tail = JSON.parse(tailRaw[0]);
      if (tail.id === message.id || tail.clientMsgId === message.clientMsgId) {
        return;
      }
    }
    await redis.rpush(key, JSON.stringify(message));
    await redis.ltrim(key, -MAX_CACHED_MESSAGES, -1);
    await redis.set(messagesWarmedKey(conversationId), '1', 'EX', 300);
  }

  async function getCachedUnreadMap(userId) {
    if (!enabled) return null;
    const warmed = await redis.get(unreadWarmedKey(userId));
    if (!warmed) return null;

    const raw = await redis.hgetall(unreadCacheKey(userId));
    const map = new Map();
    for (const [convId, count] of Object.entries(raw)) {
      map.set(Number(convId), Number(count));
    }
    return map;
  }

  async function warmUnreadMap(userId, convUnreadEntries) {
    if (!enabled) return;
    const key = unreadCacheKey(userId);
    await redis.del(key);
    if (convUnreadEntries.length > 0) {
      const obj = {};
      for (const [convId, count] of convUnreadEntries) {
        obj[String(convId)] = String(count);
      }
      await redis.hset(key, obj);
    }
    await redis.set(unreadWarmedKey(userId), '1', 'EX', 300);
  }

  async function incrementUnread(userId, conversationId) {
    if (!enabled) return;
    const warmed = await redis.get(unreadWarmedKey(userId));
    if (!warmed) return;
    await redis.hincrby(unreadCacheKey(userId), String(conversationId), 1);
  }

  async function clearUnread(userId, conversationId) {
    if (!enabled) return;
    const warmed = await redis.get(unreadWarmedKey(userId));
    if (!warmed) return;
    await redis.hset(unreadCacheKey(userId), String(conversationId), '0');
  }

  return {
    enabled,
    getCachedLatestMessages,
    warmLatestMessages,
    appendMessageToCache,
    getCachedUnreadMap,
    warmUnreadMap,
    incrementUnread,
    clearUnread,
  };
}
