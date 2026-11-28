// These env vars must be set BEFORE requiring the app (config is read
// once, at import time).
process.env.RATE_LIMIT_MAX_REQUESTS = '5';
process.env.MAX_UPLOAD_MB = '1';

const { describe, it, before, after, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const request = require('supertest');

const { __setRedisClient, s3Client, sqsClient, disconnectRedis } = require('../shared/awsClients');
const { FakeRedis } = require('./fakeRedis');

const fakeRedis = new FakeRedis();
__setRedisClient(fakeRedis);

// --- Mock S3/SQS transport -------------------------------------------------
// The AWS SDK clients are singletons; stub `send` so tests run with no
// LocalStack. Behaviour is keyed off the command class name. multer-s3
// uploads via @aws-sdk/lib-storage's Upload, which issues multipart
// commands (CreateMultipartUpload / UploadPart / CompleteMultipartUpload).
const s3Behaviour = { failHeadBucket: false, failPutObject: false };
const sqsBehaviour = { failGetQueueAttributes: false, failSendMessage: false };

s3Client.send = async (command, cb) => {
  const name = command.constructor.name;
  let result;
  if (name === 'HeadBucketCommand') {
    if (s3Behaviour.failHeadBucket) throw new Error('HeadBucket failed (mock)');
    result = {};
  } else if (name === 'CreateMultipartUploadCommand') {
    result = { UploadId: 'mock-upload-id' };
  } else if (name === 'UploadPartCommand') {
    result = { ETag: '"mock-part-etag"' };
  } else if (name === 'CompleteMultipartUploadCommand') {
    result = { Location: 'http://localhost:4566/mock-bucket/mock-key', ETag: '"mock-etag"' };
  } else if (name === 'AbortMultipartUploadCommand') {
    result = {};
  } else if (name === 'PutObjectCommand') {
    if (s3Behaviour.failPutObject) throw new Error('PutObject failed (mock)');
    result = { ETag: '"mock-etag"' };
  } else if (name === 'DeleteObjectCommand') {
    result = {};
  } else {
    throw new Error(`Unexpected S3 command in test: ${name}`);
  }
  // multer-s3 calls send(command, cb) in callback style for deletes —
  // the real SDK invokes the callback, so the mock must too.
  if (typeof cb === 'function') cb(null, result);
  return result;
};

sqsClient.send = async (command, cb) => {
  const name = command.constructor.name;
  let result;
  if (name === 'GetQueueAttributesCommand') {
    if (sqsBehaviour.failGetQueueAttributes) throw new Error('GetQueueAttributes failed (mock)');
    result = { Attributes: { QueueArn: 'arn:aws:sqs:us-east-1:000000000000:remoteward-events-queue' } };
  } else if (name === 'SendMessageCommand') {
    if (sqsBehaviour.failSendMessage) throw new Error('SendMessage failed (mock)');
    result = { MessageId: 'mock-message-id-123' };
  } else if (name === 'DeleteMessageCommand') {
    result = {};
  } else {
    throw new Error(`Unexpected SQS command in test: ${name}`);
  }
  if (typeof cb === 'function') cb(null, result);
  return result;
};

const app = require('../api/app');

let server;
before(() => {
  server = app.listen(0);
});

after(async () => {
  await new Promise((resolve) => server.close(resolve));
  await disconnectRedis();
});

beforeEach(() => {
  fakeRedis.reset();
  s3Behaviour.failHeadBucket = false;
  s3Behaviour.failPutObject = false;
  sqsBehaviour.failGetQueueAttributes = false;
  sqsBehaviour.failSendMessage = false;
});

describe('Ingestion API Endpoints', () => {
  it('GET / serves the dashboard HTML', async () => {
    const res = await request(server).get('/');
    assert.equal(res.status, 200);
    assert.match(res.text, /RemoteWard Scalable Pipeline/);
  });

  it('GET /health returns 200 with all dependencies healthy', async () => {
    const res = await request(server).get('/health');
    assert.equal(res.status, 200);
    assert.equal(res.body.status, 'ok');
    assert.equal(res.body.service, 'RemoteWard Ingestion API');
    assert.deepEqual(res.body.dependencies, {
      redis: 'healthy',
      s3: 'healthy',
      sqs: 'healthy',
    });
  });

  it('GET /health returns 503 with status degraded when Redis is down', async () => {
    fakeRedis.setDown(true);
    const res = await request(server).get('/health');
    assert.equal(res.status, 503);
    assert.equal(res.body.status, 'degraded');
    assert.match(res.body.dependencies.redis, /^unhealthy:/);
    assert.equal(res.body.dependencies.s3, 'healthy');
    assert.equal(res.body.dependencies.sqs, 'healthy');
  });

  it('GET /livez returns 200 even when Redis is down', async () => {
    fakeRedis.setDown(true);
    const res = await request(server).get('/livez');
    assert.equal(res.status, 200);
    assert.equal(res.body.status, 'ok');
  });

  it('POST /api/v1/upload without a file returns 400 Bad Request', async () => {
    const res = await request(server)
      .post('/api/v1/upload')
      .field('note', 'no file attached');
    assert.equal(res.status, 400);
    assert.equal(res.body.success, false);
    assert.equal(res.body.error, 'BadRequest');
  });

  it('POST /api/v1/upload with an unsupported file type returns 400', async () => {
    const res = await request(server)
      .post('/api/v1/upload')
      .attach('file', Buffer.from('MZ fake executable'), 'evil.exe');
    assert.equal(res.status, 400);
    assert.equal(res.body.error, 'UnsupportedFileType');
  });

  it('POST /api/v1/upload with an oversize file returns 413', async () => {
    // MAX_UPLOAD_MB is 1 in this test file (see top).
    const big = Buffer.alloc(2 * 1024 * 1024, 'a');
    const res = await request(server)
      .post('/api/v1/upload')
      .attach('file', big, 'big.json');
    assert.equal(res.status, 413);
    assert.equal(res.body.error, 'PayloadTooLarge');
  });

  it('POST /api/v1/upload with a valid JSON file returns 202 and the result is retrievable', async () => {
    const res = await request(server)
      .post('/api/v1/upload')
      .attach('file', Buffer.from(JSON.stringify({ a: 1 })), 'sample.json');
    assert.equal(res.status, 202);
    assert.equal(res.body.success, true);
    assert.equal(res.body.data.status, 'QUEUED');
    assert.equal(res.body.data.queueMessageId, 'mock-message-id-123');
    assert.match(res.body.data.fileId, /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i);

    const lookup = await request(server).get(`/api/v1/results/${res.body.data.fileId}`);
    assert.equal(lookup.status, 200);
    assert.equal(lookup.body.data.status, 'QUEUED');
  });

  it('POST /api/v1/upload returns 503 (not a fake 202) when SQS is down', async () => {
    sqsBehaviour.failSendMessage = true;
    const res = await request(server)
      .post('/api/v1/upload')
      .attach('file', Buffer.from(JSON.stringify({ a: 1 })), 'sample.json');
    assert.equal(res.status, 503);
    assert.equal(res.body.error, 'QueueUnavailable');
    assert.ok(res.body.fileId);

    // The failure is recorded honestly, so the tracking URL shows FAILED.
    const lookup = await request(server).get(`/api/v1/results/${res.body.fileId}`);
    assert.equal(lookup.status, 200);
    assert.equal(lookup.body.data.status, 'FAILED');
  });

  it('GET /api/v1/results/:fileId with a malformed id returns 400', async () => {
    const res = await request(server).get('/api/v1/results/not-a-uuid');
    assert.equal(res.status, 400);
    assert.equal(res.body.error, 'BadRequest');
  });

  it('GET /api/v1/results/:fileId for an unknown id returns 404', async () => {
    const res = await request(server).get('/api/v1/results/11111111-2222-3333-4444-555555555555');
    assert.equal(res.status, 404);
    assert.equal(res.body.error, 'NotFound');
  });

  it('GET /api/v1/results returns an empty list initially', async () => {
    const res = await request(server).get('/api/v1/results');
    assert.equal(res.status, 200);
    assert.equal(res.body.count, 0);
    assert.deepEqual(res.body.results, []);
  });

  it('Rate limiter returns 429 after the limit is exceeded', async () => {
    // RATE_LIMIT_MAX_REQUESTS is 5 in this test file (see top).
    // /health and /livez are exempt, so use a limited route.
    for (let i = 0; i < 5; i++) {
      const res = await request(server).get('/api/v1/results');
      assert.equal(res.status, 200);
    }
    const limited = await request(server).get('/api/v1/results');
    assert.equal(limited.status, 429);
    assert.equal(limited.body.error, 'TooManyRequests');
  });

  it('GET /unknown-route returns a JSON 404', async () => {
    const res = await request(server).get('/no-such-route');
    assert.equal(res.status, 404);
    assert.equal(res.body.error, 'NotFound');
  });
});
