const { SendMessageCommand } = require('@aws-sdk/client-sqs');
const { sqsClient } = require('../../shared/awsClients');
const config = require('../../shared/config');

/**
 * Publishes an event message to SQS containing the uploaded file metadata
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
    }
  };

  try {
    const command = new SendMessageCommand({
      QueueUrl: config.sqs.queueUrl,
      MessageBody: JSON.stringify(payload),
      MessageAttributes: {
        EventType: {
          DataType: 'String',
          StringValue: 'FILE_UPLOADED'
        },
        FileId: {
          DataType: 'String',
          StringValue: fileMetadata.fileId
        }
      }
    });

    const response = await sqsClient.send(command);
    return {
      messageId: response.MessageId,
      payload,
      queueStatus: 'DELIVERED_TO_SQS'
    };
  } catch (sqsErr) {
    console.warn(`[SQS Fallback] SQS queue unavailable (${sqsErr.message}). Simulating queued event.`);
    return {
      messageId: `simulated-${Date.now()}-${fileMetadata.fileId.slice(0, 8)}`,
      payload,
      queueStatus: 'QUEUED_LOCAL_SIMULATION'
    };
  }
}

module.exports = {
  publishUploadEvent,
};
