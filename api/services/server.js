const app = require('./app');
const config = require('../shared/config');
const { disconnectRedis } = require('../shared/awsClients');

const server = app.listen(config.port, () => {
  console.log(`======================================================`);
  console.log(`🚀 RemoteWard Ingestion API running on port ${config.port}`);
  console.log(`📡 Environment: ${config.nodeEnv}`);
  console.log(`📦 S3 Bucket: ${config.s3.bucketName}`);
  console.log(`📬 SQS Queue: ${config.sqs.queueName}`);
  console.log(`⚡ Redis: ${config.redis.host}:${config.redis.port}`);
  console.log(`🛡️ Rate Limiting: ${config.rateLimit.maxRequests} reqs / ${config.rateLimit.windowSeconds}s (fixed window)`);
  console.log(`======================================================`);
});

// Graceful shutdown handling
async function shutdown(signal) {
  console.log(`${signal} signal received: closing HTTP server`);
  server.close(async () => {
    await disconnectRedis();
    console.log('HTTP server closed');
    process.exit(0);
  });
  // Force exit if connections hang.
  setTimeout(() => process.exit(0), 5000).unref();
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
