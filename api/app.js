const express = require('express');
const cors = require('cors');
const { v4: uuidv4 } = require('uuid');
const config = require('../shared/config');
const { getRedisClient } = require('../shared/awsClients');
const { createRateLimiter } = require('./middleware/rateLimiter');
const { uploadToS3 } = require('./middleware/upload');
const { publishUploadEvent } = require('./services/eventPublisher');

const app = express();

app.use(cors());
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

// Apply Redis Rate Limiter across all API endpoints
const rateLimiter = createRateLimiter();
app.use(rateLimiter);

// Interactive UI Landing Page & Health Dashboard
app.get('/', (req, res) => {
  res.send(`<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>RemoteWard - Scalable Data Processing Pipeline</title>
  <style>
    :root {
      --bg: #0f172a;
      --card-bg: #1e293b;
      --accent: #3b82f6;
      --accent-hover: #2563eb;
      --text: #f8fafc;
      --text-muted: #94a3b8;
      --border: #334155;
      --success: #10b981;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      background-color: var(--bg);
      color: var(--text);
      line-height: 1.6;
      padding: 2rem 1rem;
    }
    .container { max-width: 900px; margin: 0 auto; }
    header { margin-bottom: 2rem; border-bottom: 1px solid var(--border); padding-bottom: 1rem; }
    h1 { font-size: 1.8rem; font-weight: 700; color: #60a5fa; display: flex; align-items: center; gap: 0.5rem; }
    p.subtitle { color: var(--text-muted); font-size: 0.95rem; margin-top: 0.25rem; }
    .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 1.5rem; }
    @media (max-width: 768px) { .grid { grid-template-columns: 1fr; } }
    .card {
      background: var(--card-bg);
      border: 1px solid var(--border);
      border-radius: 0.75rem;
      padding: 1.5rem;
      box-shadow: 0 4px 6px -1px rgba(0, 0, 0, 0.1);
    }
    .card h2 { font-size: 1.2rem; margin-bottom: 1rem; color: #e2e8f0; display: flex; align-items: center; gap: 0.5rem; }
    .badge {
      display: inline-block;
      font-size: 0.75rem;
      padding: 0.2rem 0.6rem;
      border-radius: 9999px;
      background: rgba(16, 185, 129, 0.2);
      color: #34d399;
      font-weight: 600;
    }
    .status-list { list-style: none; margin-top: 0.5rem; font-size: 0.9rem; }
    .status-list li { display: flex; justify-content: space-between; padding: 0.4rem 0; border-bottom: 1px solid rgba(255,255,255,0.05); }
    .status-list li span.label { color: var(--text-muted); }
    .dropzone {
      border: 2px dashed #475569;
      border-radius: 0.5rem;
      padding: 2rem 1rem;
      text-align: center;
      cursor: pointer;
      background: rgba(15, 23, 42, 0.4);
      transition: all 0.2s;
    }
    .dropzone:hover { border-color: var(--accent); background: rgba(59, 130, 246, 0.05); }
    input[type="file"] { display: none; }
    button.btn {
      display: inline-block;
      background: var(--accent);
      color: white;
      border: none;
      border-radius: 0.375rem;
      padding: 0.6rem 1.2rem;
      font-weight: 600;
      cursor: pointer;
      margin-top: 1rem;
      width: 100%;
      transition: background 0.2s;
    }
    button.btn:hover { background: var(--accent-hover); }
    pre {
      background: #020617;
      border: 1px solid var(--border);
      border-radius: 0.5rem;
      padding: 1rem;
      color: #38bdf8;
      font-size: 0.825rem;
      overflow-x: auto;
      max-height: 250px;
    }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <h1>⚡ RemoteWard Scalable Pipeline</h1>
      <p class="subtitle">Event-Driven Ingestion, S3 Storage, SQS Decoupling, Worker Microservice & Redis Layer</p>
    </header>

    <div class="grid">
      <!-- Card 1: System Status -->
      <div class="card">
        <h2>📊 Pipeline Architecture <span class="badge">ONLINE</span></h2>
        <ul class="status-list">
          <li><span class="label">Ingestion API:</span> <span>Express.js (Port 3000)</span></li>
          <li><span class="label">Storage Layer:</span> <span>Amazon S3 (Direct Streaming)</span></li>
          <li><span class="label">Event Queue:</span> <span>AWS SQS (Decoupled Worker)</span></li>
          <li><span class="label">Processing Worker:</span> <span>Microservice (Docker / K8s HPA)</span></li>
          <li><span class="label">Fast Retrieval / Cache:</span> <span>Redis (Distributed Cache)</span></li>
          <li><span class="label">Reliability & Limits:</span> <span>30 reqs / 60s Rate Limiter</span></li>
        </ul>
        <div style="margin-top: 1.2rem;">
          <a href="/health" target="_blank" style="color: #60a5fa; text-decoration: none; font-size: 0.85rem;">Inspect JSON /health Endpoint &rarr;</a>
        </div>
      </div>

      <!-- Card 2: Interactive Ingestion Tester -->
      <div class="card">
        <h2>📤 Ingest File / Test Pipeline</h2>
        <div class="dropzone" id="dropArea" onclick="document.getElementById('fileInput').click()">
          <p id="fileLabel">📁 Click or drop file here to upload</p>
          <span style="font-size: 0.75rem; color: #64748b;">Supports JSON, CSV, logs, documents, etc.</span>
        </div>
        <input type="file" id="fileInput" onchange="updateFileLabel()">
        <button class="btn" onclick="uploadSelectedFile()">Ingest to Pipeline (S3 &rarr; SQS)</button>
      </div>
    </div>

    <!-- Live Execution Logs -->
    <div class="card" style="margin-top: 1.5rem;">
      <h2>📜 Live Execution Response</h2>
      <pre id="outputConsole">// Pipeline is active. Submit a file above or query endpoints.</pre>
    </div>
  </div>

  <script>
    function updateFileLabel() {
      const fileInput = document.getElementById('fileInput');
      if (fileInput.files.length > 0) {
        document.getElementById('fileLabel').innerText = 'Selected: ' + fileInput.files[0].name;
      }
    }

    async function uploadSelectedFile() {
      const fileInput = document.getElementById('fileInput');
      const consoleEl = document.getElementById('outputConsole');
      if (!fileInput.files.length) {
        alert('Please choose a file to upload first.');
        return;
      }

      const formData = new FormData();
      formData.append('file', fileInput.files[0]);

      consoleEl.innerText = '// Uploading file to Ingestion API...\\n';

      try {
        const response = await fetch('/api/v1/upload', {
          method: 'POST',
          body: formData
        });
        const result = await response.json();
        consoleEl.innerText = JSON.stringify(result, null, 2);
      } catch (err) {
        consoleEl.innerText = '// Upload error: ' + err.message;
      }
    }
  </script>
</body>
</html>`);
});

// Health check endpoint
app.get('/health', async (req, res) => {
  let redisStatus = 'disconnected';
  try {
    const redis = getRedisClient();
    const pong = await redis.ping();
    if (pong === 'PONG') redisStatus = 'healthy';
  } catch (err) {
    redisStatus = `unhealthy: ${err.message}`;
  }

  res.status(200).json({
    status: 'ok',
    service: 'RemoteWard Ingestion API',
    timestamp: new Date().toISOString(),
    environment: config.nodeEnv,
    dependencies: {
      redis: redisStatus,
      s3Bucket: config.s3.bucketName,
      sqsQueue: config.sqs.queueName
    }
  });
});

/**
 * 1. Ingestion Endpoint
 * Accepts file/data uploads, streams to S3, dispatches message to SQS, and responds immediately.
 */
app.post('/api/v1/upload', uploadToS3.single('file'), async (req, res) => {
  try {
    if (!req.file) {
      return res.status(400).json({
        success: false,
        error: 'BadRequest',
        message: 'No file provided in form field "file".'
      });
    }

    const fileId = uuidv4();
    const fileMetadata = {
      fileId,
      originalName: req.file.originalname,
      mimeType: req.file.mimetype,
      size: req.file.size,
      s3Bucket: req.file.bucket || config.s3.bucketName,
      s3Key: req.file.key,
      s3Location: req.file.location,
      uploadedAt: new Date().toISOString()
    };

    // 2. Event-Driven Workflow: Publish message to AWS SQS
    const sqsResult = await publishUploadEvent(fileMetadata);

    // Initial cache metadata entry in Redis for fast status tracking
    try {
      const redis = getRedisClient();
      await redis.set(
        `result:${fileId}`,
        JSON.stringify({
          fileId,
          status: 'QUEUED',
          metadata: fileMetadata,
          queuedAt: new Date().toISOString()
        }),
        'EX',
        86400 // 24 hours retention
      );
    } catch (redisErr) {
      console.warn(`[Redis non-fatal] Failed to write initial status: ${redisErr.message}`);
    }

    // Immediate response to client (sub-100ms lightweight completion)
    return res.status(202).json({
      success: true,
      message: 'File ingested successfully and queued for asynchronous processing.',
      data: {
        fileId,
        filename: req.file.originalname,
        size: req.file.size,
        s3Key: req.file.key,
        queueMessageId: sqsResult.messageId,
        status: 'QUEUED',
        trackingUrl: `/api/v1/results/${fileId}`
      }
    });
  } catch (error) {
    console.error('[Upload Error]', error);
    return res.status(500).json({
      success: false,
      error: 'IngestionFailed',
      message: error.message
    });
  }
});

/**
 * 4. Fast Retrieval Layer
 * Instant retrieval of processed outputs from Redis cache.
 */
app.get('/api/v1/results/:fileId', async (req, res) => {
  try {
    const { fileId } = req.params;
    const redis = getRedisClient();

    const cachedData = await redis.get(`result:${fileId}`);
    if (!cachedData) {
      return res.status(404).json({
        success: false,
        error: 'NotFound',
        message: `No processing record found for fileId: ${fileId}`
      });
    }

    const parsed = JSON.parse(cachedData);
    return res.status(200).json({
      success: true,
      source: 'Redis Fast Retrieval Cache',
      data: parsed
    });
  } catch (error) {
    console.error('[Results Retrieval Error]', error);
    return res.status(500).json({
      success: false,
      error: 'RetrievalFailed',
      message: error.message
    });
  }
});

/**
 * Endpoint to list recent processed results from Redis
 */
app.get('/api/v1/results', async (req, res) => {
  try {
    const redis = getRedisClient();
    const recentKeys = await redis.lrange('recent_processed_files', 0, 19);

    if (!recentKeys || recentKeys.length === 0) {
      return res.status(200).json({
        success: true,
        count: 0,
        results: []
      });
    }

    const pipeline = redis.pipeline();
    recentKeys.forEach(key => pipeline.get(`result:${key}`));
    const results = await pipeline.exec();

    const output = results
      .map(([err, val]) => (err || !val ? null : JSON.parse(val)))
      .filter(Boolean);

    return res.status(200).json({
      success: true,
      count: output.length,
      results: output
    });
  } catch (error) {
    console.error('[List Results Error]', error);
    return res.status(500).json({
      success: false,
      error: 'QueryFailed',
      message: error.message
    });
  }
});

module.exports = app;

