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
      console.warn(`[Redis Warning] Could not connect to Redis at ${config.redis.host}:${config.redis.port} - ${err.message}`);
    });

    redisClient.on('connect', () => {
      console.log(`[Redis] Connected successfully to ${config.redis.host}:${config.redis.port}`);
    });
  }
  return redisClient;
}

module.exports = {
  s3Client,
  sqsClient,
  getRedisClient,
};

