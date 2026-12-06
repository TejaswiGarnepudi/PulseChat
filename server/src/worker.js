import { createCacheService } from './cache.js';
import { getConfig } from './config.js';
import { createDbPool } from './db.js';
import { createMessageWorker, createSqsWorker } from './queue.js';
import { createRedisClient } from './redis.js';

const config = getConfig({ startEmbeddedWorker: false });
const { pool, mode: storageMode } = await createDbPool(config);
const { redis, mode: redisMode } = await createRedisClient(config);
const cache = createCacheService({ redis, enabled: config.cacheEnabled });

const worker =
  config.queueMode === 'sqs'
    ? createSqsWorker({
        pool,
        redis,
        cache,
        region: config.awsRegion,
        queueUrl: config.sqsQueueUrl,
      })
    : createMessageWorker({
        pool,
        redis,
        cache,
        consumerName: `worker-${config.instanceId}`,
      });

worker.start();
console.log(
  `Chat worker started (${config.instanceId}, queue: ${config.queueMode}, storage: ${storageMode}, redis: ${redisMode}, cache: ${config.cacheEnabled})`
);

async function shutdown() {
  await worker.stop();
  await redis.quit();
  await pool.end();
  process.exit(0);
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
