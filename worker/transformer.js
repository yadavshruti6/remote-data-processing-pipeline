const crypto = require('crypto');

// Keys whose values must never appear in the stored `sample`: results are
// retrievable without authentication, so anything credential-like is
// redacted before the sample is built.
const SENSITIVE_KEY_PATTERN = /pass(word|wd)|secret|token|api[-_]?key|ssn|private[-_]?key/i;
const SAMPLE_MAX_CHARS = 200;

/** Deep-clone a JSON value, replacing sensitive-key values with "[REDACTED]". */
function redactSensitive(value) {
  if (Array.isArray(value)) return value.map(redactSensitive);
  if (value !== null && typeof value === 'object') {
    const out = {};
    for (const [key, val] of Object.entries(value)) {
      out[key] = SENSITIVE_KEY_PATTERN.test(key) ? '[REDACTED]' : redactSensitive(val);
    }
    return out;
  }
  return value;
}

function buildSample(json) {
  if (json === null || typeof json !== 'object') {
    return String(json).slice(0, SAMPLE_MAX_CHARS);
  }
  return JSON.stringify(redactSensitive(json)).slice(0, SAMPLE_MAX_CHARS);
}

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

  // An empty file has 0 lines (''.split() would wrongly report 1). A
  // trailing newline does not create an extra empty line.
  const lines = content === '' ? [] : content.split(/\r\n|\r|\n/);
  if (lines.length > 0 && lines[lines.length - 1] === '' && content !== '') {
    lines.pop();
  }
  const words = content.trim().split(/\s+/).filter(Boolean);

  let structuredAnalysis = {
    detectedFormat: 'raw_binary_or_text',
  };

  // Try parsing as JSON
  try {
    const json = JSON.parse(content);
    if (Array.isArray(json)) {
      structuredAnalysis = {
        detectedFormat: 'json-array',
        isJson: true,
        itemCount: json.length,
        sample: buildSample(json),
      };
    } else if (json !== null && typeof json === 'object') {
      structuredAnalysis = {
        detectedFormat: 'json',
        isJson: true,
        topLevelKeys: Object.keys(json),
        keyCount: Object.keys(json).length,
        sample: buildSample(json),
      };
    } else {
      // JSON primitive (number, string, boolean, null) — not an object,
      // so there are no keys to count.
      structuredAnalysis = {
        detectedFormat: 'json',
        isJson: true,
        valueType: json === null ? 'null' : typeof json,
        sample: buildSample(json),
      };
    }
  } catch {
    // If not JSON, check if it's CSV: needs a header plus at least one
    // data row, and every non-empty row must have the same number of
    // columns as the header — otherwise ordinary prose that happens to
    // contain a comma ("Hello, world") would be mislabelled as CSV.
    const nonEmptyLines = lines.filter((line) => line.trim() !== '');
    if (nonEmptyLines.length >= 2 && nonEmptyLines[0].includes(',')) {
      const headers = nonEmptyLines[0].split(',').map((h) => h.trim());
      const dataRows = nonEmptyLines.slice(1);
      const consistent = dataRows.every(
        (row) => row.split(',').length === headers.length
      );
      if (consistent) {
        structuredAnalysis = {
          detectedFormat: 'csv',
          columnCount: headers.length,
          columns: headers,
          rowCount: dataRows.length,
        };
      }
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
      encoding: 'utf-8',
    },
    transformationSummary: {
      originalName: metadata.originalName,
      fileId: metadata.fileId,
      s3Key: metadata.s3Key,
      ...structuredAnalysis,
    },
  };
}

module.exports = {
  analyzeAndTransform,
};
