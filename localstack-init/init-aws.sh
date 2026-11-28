#!/usr/bin/env bash
# AWS LocalStack initialization script
# Creates the S3 bucket and SQS queues on container launch.
# The main queue is wired to the dead-letter queue via a redrive policy:
# after 3 failed receives a message is moved to remoteward-events-dlq
# instead of being retried forever. The visibility timeout (120 s) gives
# the worker enough time to download and process large files.

set -e
echo "Initializing LocalStack resources for RemoteWard Pipeline..."

# 1. Create S3 Bucket
awslocal s3 mb s3://remoteward-raw-data || true
echo "✅ S3 Bucket 'remoteward-raw-data' created."

# 2. Create the Dead Letter Queue FIRST (its ARN is needed below)
DLQ_URL=$(awslocal sqs create-queue --queue-name remoteward-events-dlq --query QueueUrl --output text)
DLQ_ARN=$(awslocal sqs get-queue-attributes --queue-url "$DLQ_URL" --attribute-names QueueArn --query Attributes.QueueArn --output text)
echo "✅ SQS Dead Letter Queue 'remoteward-events-dlq' created ($DLQ_ARN)."

# 3. Create the main queue with the redrive policy + 120 s visibility timeout
# NOTE: printf interprets backslash escapes in its format string, so '\"'
# in a printf format would emit a bare '"' and produce invalid JSON — the
# inner quotes are escaped with bash string replacement instead.
INNER_POLICY=$(printf '{"deadLetterTargetArn": "%s", "maxReceiveCount": 3}' "$DLQ_ARN")
ESCAPED_POLICY=${INNER_POLICY//\"/\\\"}
ATTRIBUTES="{\"RedrivePolicy\": \"$ESCAPED_POLICY\", \"VisibilityTimeout\": \"120\"}"
awslocal sqs create-queue --queue-name remoteward-events-queue --attributes "$ATTRIBUTES" || true
echo "✅ SQS Queue 'remoteward-events-queue' created (DLQ redrive after 3 receives, visibility timeout 120 s)."

echo "LocalStack bootstrap complete!"
