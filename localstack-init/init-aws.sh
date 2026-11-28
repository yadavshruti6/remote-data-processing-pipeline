#!/usr/bin/env bash
# AWS LocalStack initialization script
# Creates the S3 bucket and SQS queue on container launch

echo "Initializing LocalStack resources for RemoteWard Pipeline..."

# 1. Create S3 Bucket
awslocal s3 mb s3://remoteward-raw-data || true
echo "✅ S3 Bucket 'remoteward-raw-data' created."

# 2. Create SQS Dead Letter Queue & Main Queue
awslocal sqs create-queue --queue-name remoteward-events-dlq || true
awslocal sqs create-queue --queue-name remoteward-events-queue || true
echo "✅ SQS Queues 'remoteward-events-queue' and 'remoteward-events-dlq' created."

echo "LocalStack bootstrap complete!"

