const {
  ReceiveMessageCommand,
  DeleteMessageCommand,
} = require('@aws-sdk/client-sqs');
const { GetObjectCommand } = require('@aws-sdk/client-s3');
const { sqsClient, s3Client, getRedisClient, disconnectRedis } = require('../shared/awsClients');
const config = require('../shared/config');
const { analyzeAndTransform } = require('./transformer');

let isRunning = true;

const RESULT_TTL_SECONDS = 86400; // 24 hours retention

/**
 * Convert an S3 object stream to a Buffer, enforcing the worker's max
 * file size. Without the cap, a 100 MB file costs ~200–300 MB of heap
 * (buffer + string copy) and five concurrent messages can OOM-kill the
 * pod under its 512 Mi K8s limit.
 */
async function streamToBuffer(stream, maxBytes = config.worker.maxFileBytes) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    let rejected = false;
    stream.on('data', (chunk) => {
      if (rejected) return;
      total += chunk.length;
      if (total > maxBytes) {
        rejected = true;
        const err = new Error(
          `File size exceeds the worker processing limit of ${maxBytes} bytes (${(maxBytes / 1024 / 1024).toFixed(0)} MB).`
        );
        err.code = 'FILE_TOO_LARGE';
        stream.destroy();
        reject(err);
        return;
      }
      chunks.push(chunk);
    });
    stream.on('error', reject);
    stream.on('end', () => {
      if (!rejected) resolve(Buffer.concat(chunks));
    });
  });
}

/** Delete a message from SQS (best effort — logs but never throws). */
async function deleteMessage(message) {
  try {
    await sqsClient.send(
      new DeleteMessageCommand({
        QueueUrl: config.sqs.queueUrl,
        ReceiptHandle: message.ReceiptHandle,
      })
    );
  } catch (err) {
    console.error(`[Worker] Failed to delete message ${message.MessageId}: ${err.message}`);
  }
}

/**
 * Write a result record, preserving the TTL set by the API's initial
 * QUEUED write. A plain `SET ... EX 86400` on every transition would
 * reset the 24 h clock each time, so a stuck record could outlive its
 * usefulness; KEEPTTL keeps the original expiry.
 */
async function setResult(redis, fileId, record) {
  const key = `result:${fileId}`;
  const value = JSON.stringify(record);
  let ttl = -2;
  try {
    ttl = await redis.ttl(key);
  } catch {
    ttl = -2;
  }
  if (ttl > 0) {
    await redis.set(key, value, 'KEEPTTL');
  } else {
    await redis.set(key, value, 'EX', RESULT_TTL_SECONDS);
  }
}

/** S3 "not found" errors are unrecoverable — retrying will never succeed. */
function isNotFoundError(err) {
  return (
    err.name === 'NoSuchKey' ||
    err.name === 'NoSuchBucket' ||
    err.$metadata?.httpStatusCode === 404
  );
}

/**
 * Unrecoverable errors: the message can never be processed, so it is
 * marked FAILED and deleted instead of looping forever. Transient
 * errors (network, Redis, throttling) are NOT unrecoverable — the
 * message is left in the queue and the DLQ redrive policy moves it to
 * remoteward-events-dlq after 3 receives.
 */
function isUnrecoverable(err) {
  return err.code === 'FILE_TOO_LARGE' || err.__unrecoverable === true || isNotFoundError(err);
}

/**
 * Main worker processing routine for an individual SQS message
 */
async function processMessage(message) {
  const redis = getRedisClient();
  const startTime = Date.now();

  // 1. An unparseable body is poison: no fileId can ever be recovered.
  let body;
  try {
    body = JSON.parse(message.Body);
  } catch (parseErr) {
    console.error(`[Worker] Dropping unparseable message ${message.MessageId}: ${parseErr.message}`);
    await deleteMessage(message);
    return;
  }

  const fileData = body.data || {};
  const { fileId, s3Bucket, s3Key, originalName } = fileData;

  // 2. Missing routing info is unrecoverable — the file cannot be located.
  if (!fileId || !s3Bucket || !s3Key) {
    console.warn(`[Worker] Dropping message ${message.MessageId}: missing fileId/s3Bucket/s3Key.`);
    if (fileId) {
      await setResult(redis, fileId, {
        fileId,
        status: 'FAILED',
        error: 'Message is missing the S3 bucket or key; the file cannot be located.',
        failedAt: new Date().toISOString(),
      }).catch(() => {});
    }
    await deleteMessage(message);
    return;
  }

  try {
    // 3. Idempotency: a duplicate delivery of an already-completed file
    // (e.g. the visibility timeout fired mid-processing) is acknowledged
    // instead of processed a second time.
    const existingRaw = await redis.get(`result:${fileId}`).catch(() => null);
    if (existingRaw) {
      try {
        if (JSON.parse(existingRaw).status === 'COMPLETED') {
          console.log(`[Worker] fileId=${fileId} already COMPLETED — acknowledging duplicate delivery.`);
          await deleteMessage(message);
          return;
        }
      } catch {
        // Corrupt cache entry — fall through and reprocess.
      }
    }

    // Update status in Redis to PROCESSING (preserving the original TTL)
    await setResult(redis, fileId, {
      fileId,
      status: 'PROCESSING',
      startedAt: new Date().toISOString(),
    });

    // 3b. Fetch corresponding file from S3
    console.log(`[Worker] Downloading s3://${s3Bucket}/${s3Key}...`);
    const s3Response = await s3Client.send(
      new GetObjectCommand({
        Bucket: s3Bucket,
        Key: s3Key,
      })
    );

    const fileBuffer = await streamToBuffer(s3Response.Body);

    // 3b. Perform basic transformation or analysis
    console.log(`[Worker] Performing transformation & analysis for file: ${originalName} (${fileBuffer.length} bytes)`);
    let analysisResult;
    try {
      analysisResult = analyzeAndTransform(fileBuffer, fileData);
    } catch (transformErr) {
      // Content that cannot be analysed will not become analysable on retry.
      transformErr.__unrecoverable = true;
      throw transformErr;
    }
    const durationMs = Date.now() - startTime;

    const finalOutput = {
      fileId,
      status: 'COMPLETED',
      processingDurationMs: durationMs,
      processedAt: new Date().toISOString(),
      metadata: fileData,
      analysis: analysisResult,
    };

    // 4a. Use Redis to store recently processed outputs for instant access
    await setResult(redis, fileId, finalOutput);

    // Maintain a list of recently processed files for instant overview & feeds
    await redis.lpush('recent_processed_files', fileId);
    await redis.ltrim('recent_processed_files', 0, 99); // Retain top 100 recent entries

    console.log(`[Worker ✅] Finished processing fileId=${fileId} in ${durationMs}ms. Output cached in Redis.`);

    // Remove message from SQS to avoid reprocessing
    await deleteMessage(message);
  } catch (err) {
    if (isUnrecoverable(err)) {
      console.error(`[Worker] Unrecoverable failure for fileId=${fileId}: ${err.message}. Marking FAILED and deleting the message.`);
      await setResult(redis, fileId, {
        fileId,
        status: 'FAILED',
        error: err.message,
        failedAt: new Date().toISOString(),
      }).catch(() => {});
      await deleteMessage(message);
      return;
    }
    // Transient failure (network, Redis, throttling): leave the message
    // in the queue for retry. After 3 receives the DLQ redrive policy
    // moves it to remoteward-events-dlq.
    console.error(`[Worker] Transient failure for fileId=${fileId}, leaving message for retry: ${err.message}`);
  }
}

/**
 * 3a. Continuously listen to SQS with long-polling
 */
async function startWorkerLoop() {
  console.log(`======================================================`);
  console.log(`⚙️ RemoteWard Worker Microservice Active`);
  console.log(`📬 Listening to SQS Queue: ${config.sqs.queueUrl}`);
  console.log(`📦 S3 Bucket: ${config.s3.bucketName}`);
  console.log(`⚡ Redis: ${config.redis.host}:${config.redis.port}`);
  console.log(`======================================================`);

  while (isRunning) {
    try {
      const receiveCommand = new ReceiveMessageCommand({
        QueueUrl: config.sqs.queueUrl,
        MaxNumberOfMessages: 5,
        WaitTimeSeconds: config.worker.pollWaitTimeSeconds,
        VisibilityTimeout: config.worker.visibilityTimeoutSeconds,
      });

      const response = await sqsClient.send(receiveCommand);

      if (response.Messages && response.Messages.length > 0) {
        console.log(`[Worker] Polled ${response.Messages.length} message(s) from SQS.`);
        // Process messages concurrently
        await Promise.all(response.Messages.map((msg) => processMessage(msg)));
      }
    } catch (pollError) {
      console.warn(`[Worker SQS Polling Error] ${pollError.message}. Retrying in 5 seconds...`);
      await new Promise((resolve) => setTimeout(resolve, 5000));
    }
  }
}

// Graceful shutdown handling
process.on('SIGTERM', async () => {
  console.log('Worker received SIGTERM: Stopping polling loop...');
  isRunning = false;
  await disconnectRedis();
  setTimeout(() => process.exit(0), 1000);
});

process.on('SIGINT', async () => {
  console.log('Worker received SIGINT: Stopping polling loop...');
  isRunning = false;
  await disconnectRedis();
  setTimeout(() => process.exit(0), 1000);
});

if (require.main === module) {
  startWorkerLoop();
}

module.exports = {
  processMessage,
  startWorkerLoop,
  streamToBuffer,
};
