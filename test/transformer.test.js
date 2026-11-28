const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { analyzeAndTransform } = require('../worker/transformer');

describe('Worker Transformer Unit Tests', () => {
  it('should accurately analyze and extract metrics from plain text', () => {
    const textBuffer = Buffer.from('RemoteWard scalable data pipeline automated processing');
    const result = analyzeAndTransform(textBuffer, {
      fileId: 'test-uuid-1',
      originalName: 'sample.txt',
      s3Key: 'uploads/sample.txt'
    });

    assert.equal(result.transformationSummary.fileId, 'test-uuid-1');
    assert.equal(result.metrics.wordCount, 6);
    assert.equal(result.metrics.lineCount, 1);
    assert.ok(result.metrics.sha256Hash.length === 64);
  });

  it('should parse and generate structured metrics for JSON files', () => {
    const jsonPayload = JSON.stringify({
      patientId: 'PT-9982',
      vitals: { hr: 72, bp: '120/80', spo2: 99 },
      ward: 'ICU-North'
    });
    const jsonBuffer = Buffer.from(jsonPayload);

    const result = analyzeAndTransform(jsonBuffer, {
      fileId: 'json-uuid-2',
      originalName: 'vitals.json',
      s3Key: 'uploads/vitals.json'
    });

    assert.equal(result.transformationSummary.detectedFormat, 'json');
    assert.equal(result.transformationSummary.isJson, true);
    assert.equal(result.transformationSummary.keyCount, 3);
    assert.deepEqual(result.transformationSummary.topLevelKeys, ['patientId', 'vitals', 'ward']);
  });

  it('should parse and identify CSV files and columns', () => {
    const csvData = 'id,device,reading,status\n1,sensor-A,98.6,NORMAL\n2,sensor-B,102.1,ALERT';
    const csvBuffer = Buffer.from(csvData);

    const result = analyzeAndTransform(csvBuffer, {
      fileId: 'csv-uuid-3',
      originalName: 'readings.csv',
      s3Key: 'uploads/readings.csv'
    });

    assert.equal(result.transformationSummary.detectedFormat, 'csv');
    assert.equal(result.transformationSummary.columnCount, 4);
    assert.equal(result.transformationSummary.rowCount, 2);
    assert.deepEqual(result.transformationSummary.columns, ['id', 'device', 'reading', 'status']);
  });

  it('should report 0 lines and 0 words for an empty file', () => {
    const result = analyzeAndTransform(Buffer.from(''), {
      fileId: 'empty-uuid-4',
      originalName: 'empty.txt',
      s3Key: 'uploads/empty.txt'
    });

    assert.equal(result.metrics.lineCount, 0);
    assert.equal(result.metrics.wordCount, 0);
    assert.equal(result.metrics.sizeBytes, 0);
  });

  it('should not misclassify ordinary prose with a comma as CSV', () => {
    const prose = Buffer.from('Hello, world\nThis is just a plain text note.');
    const result = analyzeAndTransform(prose, {
      fileId: 'prose-uuid-5',
      originalName: 'note.txt',
      s3Key: 'uploads/note.txt'
    });

    assert.equal(result.transformationSummary.detectedFormat, 'raw_binary_or_text');
  });

  it('should not treat rows with inconsistent column counts as CSV', () => {
    const bad = Buffer.from('a,b,c\n1,2\n3,4,5,6');
    const result = analyzeAndTransform(bad, {
      fileId: 'badcsv-uuid-6',
      originalName: 'messy.csv',
      s3Key: 'uploads/messy.csv'
    });

    assert.equal(result.transformationSummary.detectedFormat, 'raw_binary_or_text');
  });

  it('should not count a trailing empty line as a CSV row', () => {
    const csvData = 'id,name\n1,alpha\n2,beta\n';
    const result = analyzeAndTransform(Buffer.from(csvData), {
      fileId: 'csv-uuid-7',
      originalName: 'two-rows.csv',
      s3Key: 'uploads/two-rows.csv'
    });

    assert.equal(result.transformationSummary.detectedFormat, 'csv');
    assert.equal(result.transformationSummary.rowCount, 2);
    assert.equal(result.metrics.lineCount, 3);
  });

  it('should handle a JSON array explicitly', () => {
    const arr = Buffer.from(JSON.stringify([{ id: 1 }, { id: 2 }, { id: 3 }]));
    const result = analyzeAndTransform(arr, {
      fileId: 'arr-uuid-8',
      originalName: 'items.json',
      s3Key: 'uploads/items.json'
    });

    assert.equal(result.transformationSummary.detectedFormat, 'json-array');
    assert.equal(result.transformationSummary.isJson, true);
    assert.equal(result.transformationSummary.itemCount, 3);
  });

  it('should handle a JSON primitive without inventing keys', () => {
    const prim = Buffer.from('42');
    const result = analyzeAndTransform(prim, {
      fileId: 'prim-uuid-9',
      originalName: 'answer.json',
      s3Key: 'uploads/answer.json'
    });

    assert.equal(result.transformationSummary.detectedFormat, 'json');
    assert.equal(result.transformationSummary.isJson, true);
    assert.equal(result.transformationSummary.valueType, 'number');
    assert.equal(result.transformationSummary.keyCount, undefined);
  });

  it('should redact sensitive keys from the stored sample', () => {
    const payload = Buffer.from(JSON.stringify({
      username: 'shruti',
      password: 'hunter2',
      apiKey: 'AKIA-SECRET',
      nested: { token: 'abc123' }
    }));
    const result = analyzeAndTransform(payload, {
      fileId: 'redact-uuid-10',
      originalName: 'creds.json',
      s3Key: 'uploads/creds.json'
    });

    const sample = result.transformationSummary.sample;
    assert.ok(!sample.includes('hunter2'), 'password must not appear in sample');
    assert.ok(!sample.includes('AKIA-SECRET'), 'api key must not appear in sample');
    assert.ok(!sample.includes('abc123'), 'token must not appear in sample');
    assert.ok(sample.includes('shruti'), 'non-sensitive values are kept');
    assert.ok(sample.length <= 200, 'sample is truncated');
  });
});

