// Worker tests run in their own process (node --test spawns one per
// file), so these env vars do not leak into the API tests.
process.env.WORKER_MAX_FILE_MB = '1';
process.env.WORKER_VISIBILITY_TIMEOUT_SECONDS = '120';

const { describe, it, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const { Readable } = require('node:stream');

const { __setRedisClient, s3Client, sqsClient } = require('../shared/awsClients');
const { FakeRedis } = require('./fakeRedis');

const fakeRedis = new FakeRedis();
__setRedisClient(fakeRedis);

// Track SQS deletes and S3 fetches so tests can assert on them.
const deletedMessages = [];
let s3Calls = 0;
let s3Behaviour = 'ok'; // 'ok' | 'not-found' | 'big-file'

s3Client.send = async (command) => {
  const name = command.constructor.name;
  if (name === 'GetObjectCommand') {
    s3Calls++;
    if (s3Behaviour === 'not-found') {
      const err = new Error('The specified key does not exist.');
      err.name = 'NoSuchKey';
      throw err;
    }
    const body =
      s3Behaviour === 'big-file'
        ? Buffer.alloc(2 * 1024 * 1024, 'x')
        : Buffer.from(JSON.stringify({ a: 1 }));
    return { Body: Readable.from([body]) };
  }
  throw new Error(`Unexpected S3 command in test: ${name}`);
};

sqsClient.send = async (command) => {
  const name = command.constructor.name;
  if (name === 'DeleteMessageCommand') {
    deletedMessages.push(command.input.ReceiptHandle);
    return {};
  }
  throw new Error(`Unexpected SQS command in test: ${name}`);
};

const { processMessage } = require('../worker/worker');

function makeMessage(body, receiptHandle = 'rh-1') {
  return {
    MessageId: 'msg-1',
    ReceiptHandle: receiptHandle,
    Body: typeof body === 'string' ? body : JSON.stringify(body),
  };
}

function fileMessage(overrides = {}) {
  return makeMessage({
    eventType: 'FILE_UPLOADED',
    timestamp: new Date().toISOString(),
    data: {
      fileId: '11111111-2222-3333-4444-555555555555',
      s3Bucket: 'remoteward-raw-data',
      s3Key: 'uploads/sample.json',
      s3Location: 'http://localhost:4566/remoteward-raw-data/uploads/sample.json',
      originalName: 'sample.json',
      mimeType: 'application/json',
      size: 7,
      ...overrides,
    },
  });
}

beforeEach(() => {
  fakeRedis.reset();
  deletedMessages.length = 0;
  s3Calls = 0;
  s3Behaviour = 'ok';
});

describe('Worker processMessage', () => {
  it('processes a valid message end-to-end: COMPLETED, cached, deleted', async () => {
    await processMessage(fileMessage());

    const raw = await fakeRedis.get('result:11111111-2222-3333-4444-555555555555');
    const record = JSON.parse(raw);
    assert.equal(record.status, 'COMPLETED');
    assert.equal(record.analysis.transformationSummary.detectedFormat, 'json');
    assert.ok(record.analysis.metrics.sha256Hash.length === 64);
    assert.deepEqual(deletedMessages, ['rh-1']);
    assert.equal(s3Calls, 1);

    const recent = await fakeRedis.lrange('recent_processed_files', 0, 19);
    assert.deepEqual(recent, ['11111111-2222-3333-4444-555555555555']);
  });

  it('deletes an unparseable (poison) message instead of retrying forever', async () => {
    await processMessage(makeMessage('this is not json{'));
    assert.deepEqual(deletedMessages, ['rh-1']);
    assert.equal(s3Calls, 0);
  });

  it('marks FAILED and deletes a message missing the S3 location', async () => {
    await processMessage(fileMessage({ s3Bucket: undefined, s3Key: undefined }));
    const record = JSON.parse(
      await fakeRedis.get('result:11111111-2222-3333-4444-555555555555')
    );
    assert.equal(record.status, 'FAILED');
    assert.deepEqual(deletedMessages, ['rh-1']);
    assert.equal(s3Calls, 0);
  });

  it('marks FAILED and deletes a message whose S3 object does not exist', async () => {
    s3Behaviour = 'not-found';
    await processMessage(fileMessage());
    const record = JSON.parse(
      await fakeRedis.get('result:11111111-2222-3333-4444-555555555555')
    );
    assert.equal(record.status, 'FAILED');
    assert.match(record.error, /does not exist/);
    assert.deepEqual(deletedMessages, ['rh-1']);
  });

  it('marks FAILED and deletes an oversize file instead of OOMing', async () => {
    s3Behaviour = 'big-file'; // 2 MB body, 1 MB worker limit in this file
    await processMessage(fileMessage());
    const record = JSON.parse(
      await fakeRedis.get('result:11111111-2222-3333-4444-555555555555')
    );
    assert.equal(record.status, 'FAILED');
    assert.match(record.error, /exceeds the worker processing limit/);
    assert.deepEqual(deletedMessages, ['rh-1']);
  });

  it('acknowledges a duplicate delivery of an already-COMPLETED file without reprocessing', async () => {
    await fakeRedis.set(
      'result:11111111-2222-3333-4444-555555555555',
      JSON.stringify({ fileId: '11111111-2222-3333-4444-555555555555', status: 'COMPLETED' }),
      'EX',
      86400
    );
    await processMessage(fileMessage());
    assert.deepEqual(deletedMessages, ['rh-1']);
    assert.equal(s3Calls, 0); // never downloaded the file again
  });
});
