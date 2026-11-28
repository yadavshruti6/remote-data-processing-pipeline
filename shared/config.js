require('dotenv').config();

/**
 * Parse an env var as a positive integer. Throws a clear error at boot
 * instead of failing obscurely later (e.g. app.listen(NaN)).
 */
function intEnv(name, defaultValue, { min = 1, max = Number.MAX_SAFE_INTEGER } = {}) {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return defaultValue;
  const value = Number(raw);
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new Error(
      `Invalid ${name}="${raw}": expected an integer between ${min} and ${max}.`
    );
  }
  return value;
}

const nodeEnv = process.env.NODE_ENV || 'development';

// In production, refuse to boot with the LocalStack demo credentials when no
// endpoint is configured — a real deployment with missing env vars should
// fail loudly at startup, not confusingly at the first upload. LocalStack
// setups always set AWS_ENDPOINT, so they are unaffected.
if (
  nodeEnv === 'production' &&
  !process.env.AWS_ENDPOINT &&
  !process.env.AWS_ACCESS_KEY_ID &&
  !process.env.AWS_SECRET_ACCESS_KEY
) {
  throw new Error(
    'Production mode requires real AWS credentials: set AWS_ACCESS_KEY_ID and ' +
      'AWS_SECRET_ACCESS_KEY (and unset AWS_ENDPOINT), or set AWS_ENDPOINT to ' +
      'point at LocalStack for local/demo runs.'
  );
}

module.exports = {
  port: intEnv('PORT', 3000, { min: 1, max: 65535 }),
  nodeEnv,
  // Trust the X-Forwarded-For header only when explicitly enabled (e.g.
  // behind a load balancer). When unset, Express uses the socket address,
  // so a client cannot spoof its rate-limit bucket (see rateLimiter).
  trustProxy: process.env.TRUST_PROXY === '1' || process.env.TRUST_PROXY === 'true',
  aws: {
    region: process.env.AWS_REGION || 'us-east-1',
    endpoint: process.env.AWS_ENDPOINT || (nodeEnv === 'production' ? undefined : 'http://localhost:4566'),
    credentials: {
      accessKeyId: process.env.AWS_ACCESS_KEY_ID || 'test',
      secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY || 'test',
    },
    s3ForcePathStyle: process.env.S3_FORCE_PATH_STYLE === 'true' || nodeEnv !== 'production',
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
    port: intEnv('REDIS_PORT', 6379, { min: 1, max: 65535 }),
    password: process.env.REDIS_PASSWORD || undefined,
  },
  rateLimit: {
    windowSeconds: intEnv('RATE_LIMIT_WINDOW_SECONDS', 60, { min: 1 }),
    maxRequests: intEnv('RATE_LIMIT_MAX_REQUESTS', 30, { min: 1 }),
  },
  upload: {
    // Max accepted file size in megabytes (default 100 MB).
    maxFileSizeMB: intEnv('MAX_UPLOAD_MB', 100, { min: 1 }),
    // Comma-separated list of origins allowed to call the API from a
    // browser. Defaults to the local dashboard origin only.
    allowedOrigins: (process.env.ALLOWED_ORIGINS || 'http://localhost:3000')
      .split(',')
      .map((o) => o.trim())
      .filter(Boolean),
  },
  worker: {
    pollWaitTimeSeconds: intEnv('WORKER_POLL_WAIT_TIME_SECONDS', 10, { min: 0, max: 20 }),
    visibilityTimeoutSeconds: intEnv('WORKER_VISIBILITY_TIMEOUT_SECONDS', 120, { min: 30 }),
    // Files larger than this are marked FAILED instead of being buffered
    // into memory (see worker.js). 25 MB keeps worst-case heap well inside
    // the 512 Mi K8s memory limit at 5 concurrent messages.
    maxFileBytes: intEnv('WORKER_MAX_FILE_MB', 25, { min: 1 }) * 1024 * 1024,
  },
};
