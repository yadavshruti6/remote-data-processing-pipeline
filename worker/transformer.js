const crypto = require('crypto');

/**
 * Basic transformation and analysis module:
 * Performs content inspection, text statistics, word counts, hash integrity,
 * and JSON/CSV summary statistics.
 */
function analyzeAndTransform(buffer, metadata = {}) {
  const content = buffer.toString('utf-8');
  const sizeBytes = buffer.length;

  // SHA256 checksum for data integrity
  const sha256 = crypto.createHash('sha256').update(buffer).digest('hex');

  const lines = content.split(/\r\n|\r|\n/);
  const words = content.trim().split(/\s+/).filter(Boolean);

  let structuredAnalysis = {
    detectedFormat: 'raw_binary_or_text'
  };

  // Try parsing as JSON
  try {
    const json = JSON.parse(content);
    structuredAnalysis = {
      detectedFormat: 'json',
      isJson: true,
      topLevelKeys: Object.keys(json),
      keyCount: Object.keys(json).length,
      sample: typeof json === 'object' && json !== null ? JSON.stringify(json).slice(0, 300) : null
    };
  } catch {
    // If not JSON, check if it's CSV
    if (lines.length > 1 && lines[0].includes(',')) {
      const headers = lines[0].split(',').map(h => h.trim());
      structuredAnalysis = {
        detectedFormat: 'csv',
        columnCount: headers.length,
        columns: headers,
        rowCount: lines.length - 1
      };
    }
  }

  return {
    analysisTimestamp: new Date().toISOString(),
    metrics: {
      sizeBytes,
      sizeKb: Number((sizeBytes / 1024).toFixed(2)),
      lineCount: lines.length,
      wordCount: words.length,
      sha256Hash: sha256,
      encoding: 'utf-8'
    },
    transformationSummary: {
      originalName: metadata.originalName,
      fileId: metadata.fileId,
      s3Key: metadata.s3Key,
      ...structuredAnalysis
    }
  };
}

module.exports = {
  analyzeAndTransform,
};

