const { SendMessageCommand } = require('@aws-sdk/client-sqs');
const { sqsClient } = require('../../shared/awsClients');
const config = require('../../shared/config');

/**
 * Publishes an event message to SQS containing the uploaded file metadata.
 *
 * On failure this THROWS — the caller must return a 503 to the client.
 * It must never return a fabricated `messageId` (previously
 * `simulated-<timestamp>-<id>`), which made the API report "queued
 * successfully" for a message that was never queued and a file the
 * worker could never process.
 */
async function publishUploadEvent(fileMetadata) {
  const payload = {
    eventType: 'FILE_UPLOADED',
    timestamp: new Date().toISOString(),
    data: {
      fileId: fileMetadata.fileId,
      s3Bucket: fileMetadata.s3Bucket,
      s3Key: fileMetadata.s3Key,
      s3Location: fileMetadata.s3Location,
      originalName: fileMetadata.originalName,
      mimeType: fileMetadata.mimeType,
      size: fileMetadata.size,
    },
  };

  const command = new SendMessageCommand({
    QueueUrl: config.sqs.queueUrl,
    MessageBody: JSON.stringify(payload),
    MessageAttributes: {
      EventType: {
        DataType: 'String',
        StringValue: 'FILE_UPLOADED',
      },
      FileId: {
        DataType: 'String',
        StringValue: fileMetadata.fileId,
      },
    },
  });

  const response = await sqsClient.send(command);
  return {
    messageId: response.MessageId,
    payload,
    queueStatus: 'DELIVERED_TO_SQS',
  };
}

module.exports = {
  publishUploadEvent,
};
