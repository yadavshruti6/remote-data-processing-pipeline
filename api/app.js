const express = require('express');
const path = require('path');
const cors = require('cors');
const helmet = require('helmet');
const compression = require('compression');
const { v4: uuidv4 } = require('uuid');
const { HeadBucketCommand, DeleteObjectCommand } = require('@aws-sdk/client-s3');
const { GetQueueAttributesCommand } = require('@aws-sdk/client-sqs');
const config = require('../shared/config');
const { getRedisClient, s3Client, sqsClient } = require('../shared/awsClients');
const { createRateLimiter } = require('./middleware/rateLimiter');
const { uploadToS3 } = require('./middleware/upload');
const { publishUploadEvent } = require('./services/eventPublisher');

const app = express();

// Only honour X-Forwarded-For when explicitly configured (behind a
// trusted load balancer). Otherwise req.ip is the socket address, so a
// client cannot spoof its rate-limit bucket.
if (config.trustProxy) app.set('trust proxy', 1);

// Security headers. Content-Security-Policy is disabled because the
// dashboard (public/index.html) uses inline scripts/styles; all other
// helmet headers still apply.
app.use(helmet({ contentSecurityPolicy: false }));
app.use(compression());
// Restrict cross-origin browser calls to the configured origins
// (default: the local dashboard only). The API is not authenticated,
// which is a documented known limitation for this assignment — see README.
app.use(cors({ origin: config.upload.allowedOrigins }));
app.use(express.json());

// Dashboard UI (see public/index.html) served as static files.
app.use(express.static(path.join(__dirname, '..', 'public'), { maxAge: '1h', etag: true }));

// Rate limiting applies to API routes only. Health/monitoring endpoints
// and the dashboard are exempt — kubelet liveness/readiness probes must
// never receive a 429 (previously probes consumed ~60% of the budget and
// could take the pods out of service under ordinary load).
const rateLimiter = createRateLimiter();
app.use((req, res, next) => {
  if (req.path === '/' || req.path === '/health' || req.path === '/livez') return next();
  return rateLimiter(req, res, next);
});

/** Run a dependency check with a timeout; returns 'healthy' or a reason. */
async function checkDependency(fn, timeoutMs = 2000) {
  let timer;
  try {
    await Promise.race([
      fn(),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error('timeout after 2000ms')), timeoutMs);
      }),
    ]);
    return 'healthy';
  } catch (err) {
    return `unhealthy: ${err.message}`;
  } finally {
    if (timer) clearTimeout(timer);
  }
}

// Health check endpoint — verifies every dependency and reports 503
// with status 'degraded' when any of them is down (previously it always
// returned 200 'ok', even with Redis down, and never checked S3/SQS).
app.get('/health', async (req, res) => {
  const redis = getRedisClient();
  const [redisStatus, s3Status, sqsStatus] = await Promise.all([
    checkDependency(async () => {
      const pong = await redis.ping();
      if (pong !== 'PONG') throw new Error(`unexpected ping response: ${pong}`);
    }),
    checkDependency(() =>
      s3Client.send(new HeadBucketCommand({ Bucket: config.s3.bucketName }))
    ),
    checkDependency(() =>
      sqsClient.send(
        new GetQueueAttributesCommand({
          QueueUrl: config.sqs.queueUrl,
          AttributeNames: ['QueueArn'],
        })
      )
    ),
  ]);

  const dependencies = { redis: redisStatus, s3: s3Status, sqs: sqsStatus };
  const healthy = Object.values(dependencies).every((s) => s === 'healthy');

  return res.status(healthy ? 200 : 503).json({
    status: healthy ? 'ok' : 'degraded',
    service: 'RemoteWard Ingestion API',
    timestamp: new Date().toISOString(),
    environment: config.nodeEnv,
    dependencies,
  });
});

// Cheap liveness probe: no dependency checks, so it answers even when
// Redis/S3/SQS are down. K8s liveness uses this; readiness uses /health.
app.get('/livez', (req, res) => res.status(200).json({ status: 'ok' }));

/**
 * 1. Ingestion Endpoint
 * Accepts file uploads, streams to S3, dispatches a message to SQS, and
 * returns 202 Accepted immediately after ingest — without waiting for
 * processing to finish.
 */
app.post('/api/v1/upload', uploadToS3.single('file'), async (req, res) => {
  try {
    if (!req.file) {
      return res.status(400).json({
        success: false,
        error: 'BadRequest',
        message: 'No file provided in form field "file".',
      });
    }

    const fileId = uuidv4();
    const fileMetadata = {
      fileId,
      originalName: req.file.originalname,
      mimeType: req.file.mimetype,
      size: req.file.size,
      s3Bucket: req.file.bucket || config.s3.bucketName,
      s3Key: req.file.key,
      s3Location: req.file.location,
      uploadedAt: new Date().toISOString(),
    };

    // 2. Event-Driven Workflow: publish a message to AWS SQS. If the
    // queue is down, fail honestly with 503 — never report a fabricated
    // "queued" success for a file the worker can never process.
    let sqsResult;
    try {
      sqsResult = await publishUploadEvent(fileMetadata);
    } catch (queueErr) {
      console.error(`[Upload Error] SQS publish failed for fileId=${fileId}: ${queueErr.message}`);
      // Best-effort cleanup of the orphaned S3 object.
      try {
        await s3Client.send(
          new DeleteObjectCommand({ Bucket: fileMetadata.s3Bucket, Key: fileMetadata.s3Key })
        );
      } catch {
        // An orphaned object is harmless; the FAILED record below explains it.
      }
      try {
        const redis = getRedisClient();
        await redis.set(
          `result:${fileId}`,
          JSON.stringify({
            fileId,
            status: 'FAILED',
            error: 'QueueUnavailable',
            message: 'File was received but could not be queued for processing (SQS unavailable). Please retry.',
            failedAt: new Date().toISOString(),
          }),
          'EX',
          86400
        );
      } catch {
        // Redis is down too — the 503 below still tells the truth.
      }
      return res.status(503).json({
        success: false,
        error: 'QueueUnavailable',
        message: 'File was received but could not be queued for processing (SQS unavailable). Please retry.',
        fileId,
      });
    }

    // Initial cache metadata entry in Redis for fast status tracking
    try {
      const redis = getRedisClient();
      await redis.set(
        `result:${fileId}`,
        JSON.stringify({
          fileId,
          status: 'QUEUED',
          metadata: fileMetadata,
          queuedAt: new Date().toISOString(),
        }),
        'EX',
        86400 // 24 hours retention
      );
    } catch (redisErr) {
      console.warn(`[Redis non-fatal] Failed to write initial status: ${redisErr.message}`);
    }

    // Returns 202 Accepted immediately after ingest, without waiting for processing.
    return res.status(202).json({
      success: true,
      message: 'File ingested successfully and queued for asynchronous processing.',
      data: {
        fileId,
        filename: req.file.originalname,
        size: req.file.size,
        s3Key: req.file.key,
        queueMessageId: sqsResult.messageId,
        status: 'QUEUED',
        trackingUrl: `/api/v1/results/${fileId}`,
      },
    });
  } catch (error) {
    console.error('[Upload Error]', error);
    return res.status(500).json({
      success: false,
      error: 'IngestionFailed',
      message: 'An unexpected error occurred while ingesting the file.',
    });
  }
});

// fileIds are UUIDs — reject anything else before touching Redis.
const FILE_ID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * 4. Fast Retrieval Layer
 * Instant retrieval of processed outputs from Redis cache.
 */
app.get('/api/v1/results/:fileId', async (req, res) => {
  const { fileId } = req.params;
  if (!FILE_ID_PATTERN.test(fileId)) {
    return res.status(400).json({
      success: false,
      error: 'BadRequest',
      message: 'fileId must be a valid UUID.',
    });
  }
  try {
    const redis = getRedisClient();

    const cachedData = await redis.get(`result:${fileId}`);
    if (!cachedData) {
      return res.status(404).json({
        success: false,
        error: 'NotFound',
        message: `No processing record found for fileId: ${fileId}`,
      });
    }

    let parsed;
    try {
      parsed = JSON.parse(cachedData);
    } catch {
      return res.status(500).json({
        success: false,
        error: 'RetrievalFailed',
        message: 'Stored record is corrupt.',
      });
    }
    return res.status(200).json({
      success: true,
      source: 'Redis Fast Retrieval Cache',
      data: parsed,
    });
  } catch (error) {
    console.error('[Results Retrieval Error]', error);
    return res.status(500).json({
      success: false,
      error: 'RetrievalFailed',
      message: 'An unexpected error occurred while retrieving the result.',
    });
  }
});

/**
 * Endpoint to list recent processed results from Redis.
 * Note: this is an unauthenticated demo endpoint that lists the latest
 * 20 processed files' metadata — see README "Known limitations".
 */
app.get('/api/v1/results', async (req, res) => {
  try {
    const redis = getRedisClient();
    const recentKeys = await redis.lrange('recent_processed_files', 0, 19);

    if (!recentKeys || recentKeys.length === 0) {
      return res.status(200).json({
        success: true,
        count: 0,
        results: [],
      });
    }

    const pipeline = redis.pipeline();
    recentKeys.forEach((key) => pipeline.get(`result:${key}`));
    const results = await pipeline.exec();

    const output = results
      .map(([err, val]) => {
        if (err || !val) return null;
        try {
          return JSON.parse(val);
        } catch {
          return null; // Corrupt cache entry — skip instead of failing the list.
        }
      })
      .filter(Boolean);

    return res.status(200).json({
      success: true,
      count: output.length,
      results: output,
    });
  } catch (error) {
    console.error('[List Results Error]', error);
    return res.status(500).json({
      success: false,
      error: 'QueryFailed',
      message: 'An unexpected error occurred while listing results.',
    });
  }
});

// Central error handler: the API always answers JSON, never Express's
// default HTML error pages (which broke clients calling response.json()).
app.use((err, req, res, next) => {
  if (err && err.code === 'LIMIT_FILE_SIZE') {
    return res.status(413).json({
      success: false,
      error: 'PayloadTooLarge',
      message: `File exceeds the ${config.upload.maxFileSizeMB} MB limit.`,
    });
  }
  if (err && err.code === 'UNSUPPORTED_FILE_TYPE') {
    return res.status(400).json({
      success: false,
      error: 'UnsupportedFileType',
      message: err.message,
    });
  }
  if (err && err.name === 'MulterError') {
    return res.status(400).json({
      success: false,
      error: 'UploadFailed',
      message: err.message,
    });
  }
  console.error('[Unhandled Error]', err);
  return res.status(500).json({
    success: false,
    error: 'InternalError',
    message: 'An unexpected error occurred.',
  });
});

// JSON 404 for unknown routes (instead of Express's default HTML 404).
app.use((req, res) =>
  res.status(404).json({ success: false, error: 'NotFound', message: 'Route not found.' })
);

module.exports = app;
