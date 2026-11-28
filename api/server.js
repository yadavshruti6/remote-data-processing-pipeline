const app = require('./app');
const config = require('../shared/config');

const server = app.listen(config.port, () => {
  console.log(`======================================================`);
  console.log(`🚀 RemoteWard Ingestion API running on port ${config.port}`);
  console.log(`📡 Environment: ${config.nodeEnv}`);
  console.log(`📦 S3 Bucket: ${config.s3.bucketName}`);
  console.log(`📬 SQS Queue: ${config.sqs.queueName}`);
  console.log(`⚡ Redis: ${config.redis.host}:${config.redis.port}`);
  console.log(`🛡️ Rate Limiting: ${config.rateLimit.maxRequests} reqs / ${config.rateLimit.windowSeconds}s`);
  console.log(`======================================================`);
});

// Graceful shutdown handling
process.on('SIGTERM', () => {
  console.log('SIGTERM signal received: closing HTTP server');
  server.close(() => {
    console.log('HTTP server closed');
  });
});

process.on('SIGINT', () => {
  console.log('SIGINT signal received: closing HTTP server');
  server.close(() => {
    console.log('HTTP server closed');
  });
});

