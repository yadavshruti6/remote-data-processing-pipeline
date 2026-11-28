const {
  ReceiveMessageCommand,
  DeleteMessageCommand
} = require('@aws-sdk/client-sqs');
const { GetObjectCommand } = require('@aws-sdk/client-s3');
const { sqsClient, s3Client, getRedisClient } = require('../shared/awsClients');
const config = require('../shared/config');
const { analyzeAndTransform } = require('./transformer');

let isRunning = true;

/**
 * Utility helper to convert S3 stream to Buffer
 */
async function streamToBuffer(stream) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    stream.on('data', (chunk) => chunks.push(chunk));
    stream.on('error', reject);
    stream.on('end', () => resolve(Buffer.concat(chunks)));
  });
}

/**
 * Main worker processing routine for an individual SQS message
 */
async function processMessage(message) {
  const redis = getRedisClient();
  const startTime = Date.now();

  try {
    const body = JSON.parse(message.Body);
    console.log(`[Worker] Received message ID: ${message.MessageId}, Event: ${body.eventType}`);

    const fileData = body.data || {};
    const { fileId, s3Bucket, s3Key, originalName } = fileData;

    if (!s3Bucket || !s3Key) {
      console.warn(`[Worker Warning] Missing S3 bucket or key in message:`, body);
      return;
    }

    // Update status in Redis to PROCESSING
    await redis.set(
      `result:${fileId}`,
      JSON.stringify({
        fileId,
        status: 'PROCESSING',
        startedAt: new Date().toISOString()
      }),
      'EX',
      86400
    );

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
    const analysisResult = analyzeAndTransform(fileBuffer, fileData);
    const durationMs = Date.now() - startTime;

    const finalOutput = {
      fileId,
      status: 'COMPLETED',
      processingDurationMs: durationMs,
      processedAt: new Date().toISOString(),
      metadata: fileData,
      analysis: analysisResult
    };

    // 4a. Use Redis to store recently processed outputs for instant access
    // Store processed record with 24h expiration
    await redis.set(`result:${fileId}`, JSON.stringify(finalOutput), 'EX', 86400);

    // Maintain a list of recently processed files for instant overview & feeds
    await redis.lpush('recent_processed_files', fileId);
    await redis.ltrim('recent_processed_files', 0, 99); // Retain top 100 recent entries

    console.log(`[Worker ✅] Finished processing fileId=${fileId} in ${durationMs}ms. Output cached in Redis.`);

    // Remove message from SQS to avoid reprocessing
    await sqsClient.send(
      new DeleteMessageCommand({
        QueueUrl: config.sqs.queueUrl,
        ReceiptHandle: message.ReceiptHandle,
      })
    );
  } catch (err) {
    console.error(`[Worker ❌ Error] Failed to process message ${message.MessageId}:`, err);
    try {
      const body = JSON.parse(message.Body);
      if (body?.data?.fileId) {
        await redis.set(
          `result:${body.data.fileId}`,
          JSON.stringify({
            fileId: body.data.fileId,
            status: 'FAILED',
            error: err.message,
            failedAt: new Date().toISOString()
          }),
          'EX',
          86400
        );
      }
    } catch {
      // Ignore fallback serialization error
    }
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
        await Promise.all(response.Messages.map(msg => processMessage(msg)));
      }
    } catch (pollError) {
      console.warn(`[Worker SQS Polling Error] ${pollError.message}. Retrying in 5 seconds...`);
      await new Promise(resolve => setTimeout(resolve, 5000));
    }
  }
}

// Graceful shutdown handling
process.on('SIGTERM', () => {
  console.log('Worker received SIGTERM: Stopping polling loop...');
  isRunning = false;
  setTimeout(() => process.exit(0), 1000);
});

process.on('SIGINT', () => {
  console.log('Worker received SIGINT: Stopping polling loop...');
  isRunning = false;
  setTimeout(() => process.exit(0), 1000);
});

if (require.main === module) {
  startWorkerLoop();
}

module.exports = {
  processMessage,
  startWorkerLoop,
  streamToBuffer
};

