import http from 'node:http';
import cors from 'cors';
import express from 'express';
import { createAuthMiddleware } from './auth.js';
import { createCacheService } from './cache.js';
import { getConfig } from './config.js';
import { createDbPool } from './db.js';
import { createPresenceService } from './presence.js';
import { createMessageWorker, createSqsProducer, createSqsWorker } from './queue.js';
import { createRateLimiter } from './rateLimit.js';
import { createRedisClient } from './redis.js';
import { createAuthRouter } from './routes/auth.js';
import { createConversationsRouter } from './routes/conversations.js';
import { attachWebSocketServer } from './ws.js';

export async function createChatServer(overrides = {}) {
  const config = getConfig(overrides);
  const { pool, mode } = overrides.sharedPool
    ? { pool: overrides.sharedPool, mode: config.storageMode }
    : await createDbPool(config);

  const { redis, mode: redisMode } = await createRedisClient(config);
  const redisSub = redis.duplicate();

  const presence = createPresenceService({
    redis,
    pool,
    ttlSeconds: config.presenceTtlSeconds,
  });
  const cache = createCacheService({
    redis,
    enabled: config.cacheEnabled,
  });
  const rateLimiter = createRateLimiter({
    redis,
    capacity: config.rateLimitCapacity,
    windowSeconds: config.rateLimitWindowSeconds,
  });

  const sqsProducer =
    config.queueMode === 'sqs'
      ? createSqsProducer({
          region: config.awsRegion,
          queueUrl: config.sqsQueueUrl,
          client: overrides.sqsClient,
        })
      : null;

  let embeddedWorker = null;
  if (config.startEmbeddedWorker) {
    if (config.queueMode === 'streams') {
      embeddedWorker = createMessageWorker({
        pool,
        redis: redis.duplicate(),
        cache,
        consumerName: `embedded-${config.instanceId}`,
      });
      embeddedWorker.start();
    } else if (config.queueMode === 'sqs') {
      embeddedWorker = createSqsWorker({
        pool,
        redis: redis.duplicate(),
        cache,
        region: config.awsRegion,
        queueUrl: config.sqsQueueUrl,
        sqsClient: overrides.sqsClient,
        waitTimeSeconds: 0,
      });
      embeddedWorker.start();
    }
  }

  const app = express();
  app.use(cors());
  app.use(express.json({ limit: '64kb' }));

  app.get('/health', async (_req, res) => {
    try {
      await pool.query('SELECT 1');
      await redis.ping();
      res.json({
        status: 'ok',
        instanceId: config.instanceId,
        storageMode: mode,
        redisMode,
        queueMode: config.queueMode,
        cacheEnabled: config.cacheEnabled,
      });
    } catch (err) {
      res.status(503).json({ status: 'error', error: err.message });
    }
  });

  const httpServer = http.createServer(app);
  const wsContext = attachWebSocketServer(httpServer, {
    pool,
    redis,
    redisSub,
    config,
    presence,
    cache,
    rateLimiter,
    sqsProducer,
  });
  await wsContext.initPubSub();

  const requireAuth = createAuthMiddleware(config);
  const authRouter = createAuthRouter({ pool, config, requireAuth });
  const convRouter = createConversationsRouter({
    pool,
    requireAuth,
    presence,
    cache,
    notifyDelivered: wsContext.notifyDelivered,
  });

  app.use(authRouter);
  app.use('/api', authRouter);
  app.use(convRouter);
  app.use('/api', convRouter);

  app.use((err, _req, res, _next) => {
    console.error('Unhandled API error:', err);
    res.status(500).json({ error: 'Internal server error' });
  });

  return {
    app,
    httpServer,
    pool,
    redis,
    redisSub,
    presence,
    cache,
    rateLimiter,
    embeddedWorker,
    config,
    storageMode: mode,
    redisMode,
    ...wsContext,
    async close() {
      if (embeddedWorker) {
        await embeddedWorker.stop();
      }
      for (const client of wsContext.wss.clients) {
        client.terminate();
      }
      await new Promise((resolve) => wsContext.wss.close(() => resolve()));
      httpServer.closeAllConnections?.();
      await new Promise((resolve) => httpServer.close(() => resolve()));
      await redisSub.quit();
      await redis.quit();
      if (!overrides.sharedPool) {
        await pool.end();
      }
    },
  };
}
