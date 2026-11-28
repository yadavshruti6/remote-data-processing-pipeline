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
});

