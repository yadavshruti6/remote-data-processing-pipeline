const { S3Client } = require('@aws-sdk/client-s3');
const { SQSClient } = require('@aws-sdk/client-sqs');
const Redis = require('ioredis');
const config = require('./config');

// S3 Client configuration (supports both LocalStack and actual AWS S3)
const s3Client = new S3Client({
  region: config.aws.region,
  endpoint: config.aws.endpoint,
  credentials: config.aws.credentials,
  forcePathStyle: config.aws.s3ForcePathStyle,
});

// SQS Client configuration
const sqsClient = new SQSClient({
  region: config.aws.region,
  endpoint: config.aws.endpoint,
  credentials: config.aws.credentials,
});

// Redis client configuration
let redisClient = null;
// Timestamp of the last reconnect warning, to avoid spamming logs on every
// retry (previously 20+ identical lines within seconds).
let lastRedisWarnAt = 0;
const REDIS_WARN_THROTTLE_MS = 30_000;

function getRedisClient() {
  if (!redisClient) {
    redisClient = new Redis({
      host: config.redis.host,
      port: config.redis.port,
      password: config.redis.password,
      retryStrategy(times) {
        if (process.env.NODE_ENV === 'test') {
          return null; // Don't retry continuously in test mode
        }
        const delay = Math.min(times * 200, 2000);
        return delay;
      },
      enableOfflineQueue: false,
      maxRetriesPerRequest: 1,
      lazyConnect: false,
    });

    redisClient.on('error', (err) => {
      const now = Date.now();
      if (now - lastRedisWarnAt >= REDIS_WARN_THROTTLE_MS) {
        lastRedisWarnAt = now;
        console.warn(`[Redis Warning] Could not connect to Redis at ${config.redis.host}:${config.redis.port} - ${err.message}`);
      }
    });

    redisClient.on('connect', () => {
      console.log(`[Redis] Connected successfully to ${config.redis.host}:${config.redis.port}`);
    });
  }
  return redisClient;
}

/**
 * Close the Redis connection and release the singleton. Required so that
 * `npm test` (and graceful shutdown) can drain the event loop and exit
 * instead of hanging on the client's reconnect timer.
 */
async function disconnectRedis() {
  if (redisClient) {
    const client = redisClient;
    redisClient = null;
    try {
      client.disconnect();
    } catch {
      // Already disconnected — nothing to do.
    }
  }
}

/**
 * Test seam: replace the Redis singleton with a fake (e.g. an in-memory
 * stand-in) before requiring modules that use it. Used only by the test
 * suite — production code never calls this.
 */
function __setRedisClient(client) {
  redisClient = client;
}

module.exports = {
  s3Client,
  sqsClient,
  getRedisClient,
  disconnectRedis,
  __setRedisClient,
};
