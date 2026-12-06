import { EventEmitter } from 'node:events';
import Redis from 'ioredis';

/**
 * Shared in-memory Redis backing store so multiple server instances and a worker
 * in local/test mode share keys, lists, hashes, streams, and pub/sub channels.
 */
export class MemoryRedisBus {
  constructor() {
    this.strings = new Map();
    this.lists = new Map();
    this.hashes = new Map();
    this.streams = new Map();
    this.groups = new Map();
    this.pubsub = new EventEmitter();
    this.pubsub.setMaxListeners(100);
  }
}

export class MemoryRedis extends EventEmitter {
  constructor(bus = new MemoryRedisBus()) {
    super();
    this.bus = bus;
    this.subscribedChannels = new Set();
    this.onMessageHandler = null;
  }

  duplicate() {
    return new MemoryRedis(this.bus);
  }

  #getStringEntry(key) {
    const entry = this.bus.strings.get(key);
    if (!entry) return null;
    if (entry.expiresAt !== null && Date.now() >= entry.expiresAt) {
      this.bus.strings.delete(key);
      return null;
    }
    return entry;
  }

  async get(key) {
    const entry = this.#getStringEntry(key);
    return entry ? entry.value : null;
  }

  async mget(...keys) {
    const flatKeys = keys.flat();
    return Promise.all(flatKeys.map((k) => this.get(k)));
  }

  async set(key, value, mode, duration) {
    let expiresAt = null;
    if (mode === 'EX' && Number.isFinite(Number(duration))) {
      expiresAt = Date.now() + Number(duration) * 1000;
    } else if (mode === 'PX' && Number.isFinite(Number(duration))) {
      expiresAt = Date.now() + Number(duration);
    }
    this.bus.strings.set(key, { value: String(value), expiresAt });
    return 'OK';
  }

  async del(...keys) {
    const flatKeys = keys.flat();
    let count = 0;
    for (const key of flatKeys) {
      const deletedStr = this.bus.strings.delete(key);
      const deletedList = this.bus.lists.delete(key);
      const deletedHash = this.bus.hashes.delete(key);
      const deletedStream = this.bus.streams.delete(key);
      if (deletedStr || deletedList || deletedHash || deletedStream) count += 1;
    }
    return count;
  }

  // List operations (for latest-50 message cache)
  async rpush(key, ...values) {
    const list = this.bus.lists.get(key) ?? [];
    for (const v of values.flat()) {
      list.push(String(v));
    }
    this.bus.lists.set(key, list);
    return list.length;
  }

  async lpush(key, ...values) {
    const list = this.bus.lists.get(key) ?? [];
    for (const v of values.flat()) {
      list.unshift(String(v));
    }
    this.bus.lists.set(key, list);
    return list.length;
  }

  async lrange(key, start, stop) {
    const list = this.bus.lists.get(key) ?? [];
    const len = list.length;
    if (len === 0) return [];
    let s = start < 0 ? len + start : start;
    let e = stop < 0 ? len + stop : stop;
    if (s < 0) s = 0;
    if (e >= len) e = len - 1;
    if (s > e || s >= len) return [];
    return list.slice(s, e + 1);
  }

  async ltrim(key, start, stop) {
    const list = this.bus.lists.get(key);
    if (!list) return 'OK';
    const sliced = await this.lrange(key, start, stop);
    this.bus.lists.set(key, sliced);
    return 'OK';
  }

  async llen(key) {
    return (this.bus.lists.get(key) ?? []).length;
  }

  // Hash operations (for unread counts and rate limit buckets)
  async hset(key, fieldOrObj, value) {
    const hash = this.bus.hashes.get(key) ?? new Map();
    let added = 0;
    if (typeof fieldOrObj === 'object' && fieldOrObj !== null) {
      for (const [k, v] of Object.entries(fieldOrObj)) {
        if (!hash.has(k)) added += 1;
        hash.set(k, String(v));
      }
    } else {
      const f = String(fieldOrObj);
      if (!hash.has(f)) added += 1;
      hash.set(f, String(value));
    }
    this.bus.hashes.set(key, hash);
    return added;
  }

  async hget(key, field) {
    const hash = this.bus.hashes.get(key);
    return hash ? (hash.get(String(field)) ?? null) : null;
  }

  async hgetall(key) {
    const hash = this.bus.hashes.get(key);
    if (!hash) return {};
    return Object.fromEntries(hash.entries());
  }

  async hincrby(key, field, increment) {
    const hash = this.bus.hashes.get(key) ?? new Map();
    const f = String(field);
    const current = Number(hash.get(f) ?? 0);
    const next = current + Number(increment);
    hash.set(f, String(next));
    this.bus.hashes.set(key, hash);
    return next;
  }

  // Pub/Sub operations
  async publish(channel, message) {
    const msgStr = typeof message === 'string' ? message : JSON.stringify(message);
    const listeners = this.bus.pubsub.listenerCount(channel);
    this.bus.pubsub.emit(channel, channel, msgStr);
    return listeners;
  }

  async subscribe(...channels) {
    const flat = channels.flat();
    if (!this.onMessageHandler) {
      this.onMessageHandler = (channel, message) => {
        this.emit('message', channel, message);
      };
    }
    for (const ch of flat) {
      if (!this.subscribedChannels.has(ch)) {
        this.subscribedChannels.add(ch);
        this.bus.pubsub.on(ch, this.onMessageHandler);
      }
    }
    return this.subscribedChannels.size;
  }

  // Redis Streams subset (XADD, XGROUP, XREADGROUP, XACK, XAUTOCLAIM, XLEN, XRANGE)
  #getStream(streamKey) {
    let stream = this.bus.streams.get(streamKey);
    if (!stream) {
      stream = { seq: 0, entries: [] };
      this.bus.streams.set(streamKey, stream);
    }
    return stream;
  }

  #getGroupKey(streamKey, groupName) {
    return `${streamKey}::${groupName}`;
  }

  async xadd(streamKey, idSpec, ...fieldValues) {
    const stream = this.#getStream(streamKey);
    const flat = fieldValues.flat();
    const now = Date.now();
    stream.seq += 1;
    const id = idSpec === '*' ? `${now}-${stream.seq}` : String(idSpec);
    stream.entries.push({ id, fields: flat.map(String) });
    return id;
  }

  async xlen(streamKey) {
    return this.#getStream(streamKey).entries.length;
  }

  async xrange(streamKey, start, end) {
    const stream = this.#getStream(streamKey);
    const filtered = stream.entries.filter((entry) => {
      if (start !== '-' && entry.id < start) return false;
      if (end !== '+' && entry.id > end) return false;
      return true;
    });
    return filtered.map((e) => [e.id, e.fields]);
  }

  async xgroup(subcommand, streamKey, groupName, startId = '$', mkstream) {
    if (String(subcommand).toUpperCase() !== 'CREATE') {
      throw new Error(`Unsupported XGROUP subcommand: ${subcommand}`);
    }
    const stream = this.#getStream(streamKey);
    const gKey = this.#getGroupKey(streamKey, groupName);
    if (this.bus.groups.has(gKey)) {
      const err = new Error('BUSYGROUP Consumer Group name already exists');
      err.message = 'BUSYGROUP Consumer Group name already exists';
      throw err;
    }
    if (!mkstream && stream.entries.length === 0) {
      throw new Error('ERR The XGROUP subcommand requires the key to exist');
    }
    const lastDeliveredIdx = startId === '0' || startId === '0-0' ? -1 : stream.entries.length - 1;
    this.bus.groups.set(gKey, {
      lastDeliveredIdx,
      pending: new Map(), // id -> { consumer, deliveredAt, deliveries }
    });
    return 'OK';
  }

  async xreadgroup(...args) {
    // Expected: 'GROUP', group, consumer, ['COUNT', count], ['BLOCK', ms], 'STREAMS', streamKey, id
    const upper = args.map((a) => String(a).toUpperCase());
    const groupIdx = upper.indexOf('GROUP');
    const groupName = args[groupIdx + 1];
    const consumer = args[groupIdx + 2];
    const countIdx = upper.indexOf('COUNT');
    const count = countIdx >= 0 ? Number(args[countIdx + 1]) : 10;
    const blockIdx = upper.indexOf('BLOCK');
    const blockMs = blockIdx >= 0 ? Number(args[blockIdx + 1]) : 0;
    const streamsIdx = upper.indexOf('STREAMS');
    const streamKey = args[streamsIdx + 1];
    const idToken = String(args[streamsIdx + 2]);

    const readAvailable = () => {
      const stream = this.#getStream(streamKey);
      const group = this.bus.groups.get(this.#getGroupKey(streamKey, groupName));
      if (!group) {
        throw new Error(`NOGROUP No such consumer group ${groupName} for key name ${streamKey}`);
      }

      if (idToken === '>') {
        const startIdx = group.lastDeliveredIdx + 1;
        if (startIdx >= stream.entries.length) return null;
        const slice = stream.entries.slice(startIdx, startIdx + count);
        group.lastDeliveredIdx += slice.length;
        const now = Date.now();
        for (const entry of slice) {
          group.pending.set(entry.id, {
            consumer,
            deliveredAt: now,
            deliveries: 1,
          });
        }
        return [[streamKey, slice.map((e) => [e.id, e.fields])]];
      }

      // Reading own pending messages (idToken = '0')
      const pendingSlice = [];
      for (const entry of stream.entries) {
        const p = group.pending.get(entry.id);
        if (p && p.consumer === consumer && entry.id >= idToken) {
          pendingSlice.push([entry.id, entry.fields]);
          if (pendingSlice.length >= count) break;
        }
      }
      return pendingSlice.length > 0 ? [[streamKey, pendingSlice]] : null;
    };

    const immediate = readAvailable();
    if (immediate || blockMs <= 0) return immediate;

    const deadline = Date.now() + Math.min(blockMs, 250);
    while (Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 20));
      const res = readAvailable();
      if (res) return res;
    }
    return null;
  }

  async xack(streamKey, groupName, ...ids) {
    const group = this.bus.groups.get(this.#getGroupKey(streamKey, groupName));
    if (!group) return 0;
    let acked = 0;
    for (const id of ids.flat()) {
      if (group.pending.delete(String(id))) acked += 1;
    }
    return acked;
  }

  async xautoclaim(streamKey, groupName, consumer, minIdleMs, startId = '0-0', ...rest) {
    const stream = this.#getStream(streamKey);
    const group = this.bus.groups.get(this.#getGroupKey(streamKey, groupName));
    if (!group) return ['0-0', [], []];

    let count = 50;
    const countIdx = rest.findIndex((r) => String(r).toUpperCase() === 'COUNT');
    if (countIdx >= 0) count = Number(rest[countIdx + 1]);

    const now = Date.now();
    const claimed = [];
    for (const entry of stream.entries) {
      if (startId !== '0-0' && entry.id < startId) continue;
      const p = group.pending.get(entry.id);
      if (p && now - p.deliveredAt >= minIdleMs) {
        p.consumer = consumer;
        p.deliveredAt = now;
        p.deliveries += 1;
        claimed.push([entry.id, entry.fields]);
        if (claimed.length >= count) break;
      }
    }
    return ['0-0', claimed, []];
  }

  async ping() {
    return 'PONG';
  }

  async quit() {
    if (this.onMessageHandler) {
      for (const ch of this.subscribedChannels) {
        this.bus.pubsub.off(ch, this.onMessageHandler);
      }
    }
    this.subscribedChannels.clear();
    return 'OK';
  }
}

export async function createRedisClient(config) {
  if (config.redisMode === 'redis') {
    const client = new Redis(config.redisUrl);
    await client.ping();
    return { redis: client, mode: 'redis' };
  }
  const bus = config.memoryRedisBus ?? new MemoryRedisBus();
  return { redis: new MemoryRedis(bus), mode: 'memory', bus };
}
