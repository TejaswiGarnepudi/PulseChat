export function getConfig(overrides = {}) {
  const port = Number(overrides.port ?? process.env.PORT ?? 3000);
  const jwtSecret =
    overrides.jwtSecret ??
    process.env.JWT_SECRET ??
    'dev-only-change-in-production-secret';
  const jwtExpiresIn =
    overrides.jwtExpiresIn ?? process.env.JWT_EXPIRES_IN ?? '7d';
  const databaseUrl = overrides.databaseUrl ?? process.env.DATABASE_URL ?? '';
  const storageMode =
    overrides.storageMode ??
    process.env.STORAGE_MODE ??
    (databaseUrl ? 'postgres' : 'memory');
  const redisUrl = overrides.redisUrl ?? process.env.REDIS_URL ?? '';
  const redisMode =
    overrides.redisMode ??
    process.env.REDIS_MODE ??
    (redisUrl && storageMode === 'postgres' ? 'redis' : 'memory');
  const presenceTtlSeconds = Number(
    overrides.presenceTtlSeconds ?? process.env.PRESENCE_TTL_SECONDS ?? 30
  );
  const instanceId =
    overrides.instanceId ??
    process.env.INSTANCE_ID ??
    `srv-${process.pid}-${Math.random().toString(16).slice(2, 6)}`;
  const queueMode =
    overrides.queueMode ?? process.env.QUEUE_MODE ?? 'streams';
  const startEmbeddedWorker =
    overrides.startEmbeddedWorker ??
    (process.env.START_EMBEDDED_WORKER !== undefined
      ? process.env.START_EMBEDDED_WORKER === 'true'
      : redisMode === 'memory' && !overrides.externalWorker);
  const cacheEnabled =
    overrides.cacheEnabled ??
    (process.env.CACHE_ENABLED !== undefined
      ? process.env.CACHE_ENABLED !== 'false'
      : true);
  const rateLimitCapacity = Number(
    overrides.rateLimitCapacity ?? process.env.RATE_LIMIT_CAPACITY ?? 20
  );
  const rateLimitWindowSeconds = Number(
    overrides.rateLimitWindowSeconds ?? process.env.RATE_LIMIT_WINDOW_SECONDS ?? 10
  );
  const sqsQueueUrl = overrides.sqsQueueUrl ?? process.env.SQS_QUEUE_URL ?? '';
  const awsRegion = overrides.awsRegion ?? process.env.AWS_REGION ?? 'us-east-1';

  return {
    port,
    jwtSecret,
    jwtExpiresIn,
    databaseUrl,
    storageMode,
    redisUrl,
    redisMode,
    presenceTtlSeconds,
    instanceId,
    queueMode,
    startEmbeddedWorker,
    cacheEnabled,
    rateLimitCapacity,
    rateLimitWindowSeconds,
    sqsQueueUrl,
    awsRegion,
    memoryRedisBus: overrides.memoryRedisBus,
  };
}
