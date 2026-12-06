const TOKEN_BUCKET_LUA = `
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_per_ms = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local ttl_sec = tonumber(ARGV[4])

local data = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(data[1])
local last_ts = tonumber(data[2])

if tokens == nil then
  tokens = capacity
  last_ts = now_ms
else
  local elapsed = math.max(0, now_ms - last_ts)
  tokens = math.min(capacity, tokens + elapsed * refill_per_ms)
  last_ts = now_ms
end

local allowed = 0
local retry_after_ms = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  retry_after_ms = math.ceil((1 - tokens) / refill_per_ms)
end

redis.call("HSET", key, "tokens", tostring(tokens), "ts", tostring(last_ts))
redis.call("EXPIRE", key, ttl_sec)
return { allowed, math.floor(tokens), retry_after_ms }
`;

export function createRateLimiter({ redis, capacity = 20, windowSeconds = 10 }) {
  const refillPerMs = capacity / (windowSeconds * 1000);
  const ttlSec = Math.max(windowSeconds * 2, 30);

  async function consume(userId, nowMs = Date.now()) {
    const key = `ratelimit:${userId}`;

    if (typeof redis.eval === 'function') {
      const [allowed, remaining, retryAfterMs] = await redis.eval(
        TOKEN_BUCKET_LUA,
        1,
        key,
        capacity,
        refillPerMs,
        nowMs,
        ttlSec
      );
      return {
        allowed: Number(allowed) === 1,
        remaining: Number(remaining),
        retryAfterMs: Number(retryAfterMs),
      };
    }

    // MemoryRedis fallback
    const current = await redis.hgetall(key);
    let tokens = current.tokens !== undefined ? Number(current.tokens) : capacity;
    let lastTs = current.ts !== undefined ? Number(current.ts) : nowMs;

    const elapsed = Math.max(0, nowMs - lastTs);
    tokens = Math.min(capacity, tokens + elapsed * refillPerMs);
    lastTs = nowMs;

    let allowed = false;
    let retryAfterMs = 0;
    if (tokens >= 1) {
      tokens -= 1;
      allowed = true;
    } else {
      retryAfterMs = Math.ceil((1 - tokens) / refillPerMs);
    }

    await redis.hset(key, { tokens: String(tokens), ts: String(lastTs) });
    return {
      allowed,
      remaining: Math.floor(tokens),
      retryAfterMs,
    };
  }

  return { consume, capacity, windowSeconds };
}
