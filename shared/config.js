require('dotenv').config();

module.exports = {
  port: parseInt(process.env.PORT || '3000', 10),
  nodeEnv: process.env.NODE_ENV || 'development',
  aws: {
    region: process.env.AWS_REGION || 'us-east-1',
    endpoint: process.env.AWS_ENDPOINT || (process.env.NODE_ENV === 'production' ? undefined : 'http://localhost:4566'),
    credentials: {
      accessKeyId: process.env.AWS_ACCESS_KEY_ID || 'test',
      secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY || 'test',
    },
    s3ForcePathStyle: process.env.S3_FORCE_PATH_STYLE === 'true' || process.env.NODE_ENV !== 'production',
  },
  s3: {
    bucketName: process.env.S3_BUCKET_NAME || 'remoteward-raw-data',
  },
  sqs: {
    queueUrl: process.env.SQS_QUEUE_URL || 'http://localhost:4566/000000000000/remoteward-events-queue',
    queueName: process.env.SQS_QUEUE_NAME || 'remoteward-events-queue',
  },
  redis: {
    host: process.env.REDIS_HOST || '127.0.0.1',
    port: parseInt(process.env.REDIS_PORT || '6379', 10),
    password: process.env.REDIS_PASSWORD || undefined,
  },
  rateLimit: {
    windowSeconds: parseInt(process.env.RATE_LIMIT_WINDOW_SECONDS || '60', 10),
    maxRequests: parseInt(process.env.RATE_LIMIT_MAX_REQUESTS || '30', 10),
  },
  worker: {
    pollWaitTimeSeconds: parseInt(process.env.WORKER_POLL_WAIT_TIME_SECONDS || '10', 10),
    visibilityTimeoutSeconds: parseInt(process.env.WORKER_VISIBILITY_TIMEOUT_SECONDS || '30', 10),
  }
};

