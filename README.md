# 🚀 Scalable, Event-Driven Data Processing Pipeline

A distributed, assignment-grade, containerised event-driven pipeline designed for high-volume file ingestion and asynchronous background processing, built according to RemoteWard's technical specifications.

---

## 🏗️ Architecture Overview

```
                                  +-------------------+
                                  |   Client/Producer |
                                  +---------+---------+
                                            | (POST /api/v1/upload)
                                            v
                     +---------------------------------------------+
                     |    Ingestion API (Express.js Microservice)   |
                     |  - Rate Limiter (Redis fixed window)        |
                     |  - Streaming direct-to-S3 (Multer-S3)       |
                     +-------+-----------------------------+-------+
                             |                             |
             Stream Data (b) |                             | Publish Event (a)
                             v                             v
                     +---------------+             +---------------+
                     |   Amazon S3   |             |   AWS SQS     |
                     |  (Raw Storage)|             | (Event Queue) |
                     +-------+-------+             +-------+-------+
                             |                             |
                             | Pull payload                | Long poll trigger
                             |                             |
                             +--------------+--------------+
                                            |
                                            v
                     +---------------------------------------------+
                     |     Worker Microservice (Processing Layer)  |
                     |  - Continuous SQS polling & consumption     |
                     |  - S3 file retrieval & data stream buffer   |
                     |  - Data transformation, analytics & hashing |
                     |  - Kubernetes horizontal auto-scaling (HPA) |
                     +----------------------+----------------------+
                                            |
                                            | Cache output (4a)
                                            v
                     +---------------------------------------------+
                     |       Redis Fast Retrieval & Cache Layer    |
                     |  - Instant access (GET /api/v1/results/:id) |
                     |  - Recent processed files buffer (max 100)  |
                     +---------------------------------------------+
```

---

## 📋 Features Aligned with RemoteWard Requirements

1. **Ingestion & Storage Layer**:
   - **Express.js API**: High-throughput file and data streaming.
   - **Direct S3 Upload**: Integrated with `multer-s3` without buffering entire files in memory on the API side.
   - **Immediate Response**: Returns HTTP `202 Accepted` immediately after ingest, without waiting for processing to finish, with a tracking `fileId`.

2. **Event-Driven Processing Workflow**:
   - Publishes structured metadata payload to **AWS SQS** (`FILE_UPLOADED` event).
   - Fully decoupled architecture allowing independent scaling of ingestion and compute.
   - If SQS is unavailable the API returns `503 QueueUnavailable` — it never reports a fake "queued" success.

3. **Worker Microservice (Processing Layer)**:
   - Continuously listens and long-polls AWS SQS.
   - Downloads source files from S3 and performs transformation, cryptographic SHA-256 verification, line/word counting, and structured JSON/CSV schema analysis.
   - Poison messages (unparseable body, missing S3 location, file not found) are marked `FAILED` and deleted instead of looping forever; transient failures are retried, and after 3 receives the SQS redrive policy moves the message to the dead-letter queue.
   - Fully containerized with **Docker** and orchestrated with **Kubernetes** manifests including **Horizontal Pod Autoscalers (HPA)**.

4. **Fast Retrieval & Reliability Layer**:
   - **Redis Output Caching**: Workers persist analyzed results into Redis for O(1) instant query access via `GET /api/v1/results/:fileId` (24 h TTL).
   - **Redis Rate Limiter**: Distributed fixed-window rate limiter (30 requests / 60 s) protecting the ingestion endpoints against burst overloads. Health endpoints are exempt so probes can never 429.

---

## 🛠️ Tech Stack
- **Runtime**: Node.js v22 (LTS); Node >= 18 required (`engines` field in `package.json`)
- **Framework**: Express.js
- **Cloud/Distributed Services**: AWS S3, AWS SQS (Simulated via LocalStack for local development & CI)
- **Cache & Rate Limiting**: Redis 7
- **Containers & Orchestration**: Docker, Docker Compose, Kubernetes (Minikube / Kind)

---

## 🚀 Quickstart & Local Setup

### 1. Prerequisites
- Docker & Docker Compose (v2: `docker compose`)
- Node.js >= 18 (for running locally without Docker)

### 2. Run Entire Stack with Docker Compose
To launch LocalStack (S3 & SQS), Redis, Ingestion API, and Worker microservices:

```bash
# Clone the repository
git clone https://github.com/yadavshruti6/remote-data-processing-pipeline.git
cd remote-data-processing-pipeline

# Launch all services
docker compose up --build
```

Local services will be available at:
- **Ingestion API & Dashboard**: `http://localhost:3000`
- **LocalStack Gateway**: `http://localhost:4566`
- **Redis**: `localhost:6379`

The LocalStack container runs `localstack-init/init-aws.sh` on startup, which creates the S3 bucket `remoteward-raw-data` and the SQS queues (`remoteward-events-queue`, wired to `remoteward-events-dlq` via a redrive policy).

### 3. Run Locally Without Docker
Requires Redis and LocalStack running (e.g. `docker compose up localstack redis`), then:

```bash
cp .env.example .env   # defaults target LocalStack on localhost
npm install
npm run start:api      # terminal 1 — Ingestion API on :3000
npm run start:worker   # terminal 2 — Worker microservice
```

---

## 📡 API Reference

### 1. Ingest Data / Upload File
**Endpoint**: `POST /api/v1/upload`
**Content-Type**: `multipart/form-data`
**Body**: Form field `file` containing the file.
**Accepted types**: JSON, CSV, TXT, LOG, PDF only (validated by MIME type and extension). **Max size**: 100 MB (configurable via `MAX_UPLOAD_MB`).

**Example cURL**:
```bash
curl -X POST http://localhost:3000/api/v1/upload \
  -F "file=@sample.csv"
```

**Response (HTTP 202 Accepted)**:
```json
{
  "success": true,
  "message": "File ingested successfully and queued for asynchronous processing.",
  "data": {
    "fileId": "6c2b1898-1092-491f-b52b-c8ffea6bce7a",
    "filename": "sample.csv",
    "size": 1042,
    "s3Key": "uploads/1700000000000-9f2c4a1e-7b3d-4e5f-8a6b-1c2d3e4f5a6b.csv",
    "queueMessageId": "8f8b89e7-4950-4824-...",
    "status": "QUEUED",
    "trackingUrl": "/api/v1/results/6c2b1898-1092-491f-b52b-c8ffea6bce7a"
  }
}
```

**Error responses** (all JSON):
| Status | Meaning |
|---|---|
| `400 BadRequest` | No file in form field `file` |
| `400 UnsupportedFileType` | File type not in the allowlist |
| `413 PayloadTooLarge` | File exceeds the size limit |
| `429 TooManyRequests` | Rate limit (30 requests / 60 s) exceeded |
| `503 QueueUnavailable` | SQS is down — the file was received but could not be queued; retry |

### 2. Instant Retrieval of Processed Output (Redis Cache)
**Endpoint**: `GET /api/v1/results/:fileId`

**Response (HTTP 200 OK)**:
```json
{
  "success": true,
  "source": "Redis Fast Retrieval Cache",
  "data": {
    "fileId": "6c2b1898-1092-491f-b52b-c8ffea6bce7a",
    "status": "COMPLETED",
    "processingDurationMs": 42,
    "processedAt": "2026-11-24T01:15:30.123Z",
    "analysis": {
      "metrics": {
        "sizeBytes": 1042,
        "lineCount": 45,
        "wordCount": 310,
        "sha256Hash": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
      },
      "transformationSummary": {
        "detectedFormat": "csv",
        "columnCount": 4,
        "columns": ["id", "device", "reading", "status"]
      }
    }
  }
}
```

`GET /api/v1/results/:fileId` returns `400` for a malformed fileId and `404` when no record exists. Statuses: `QUEUED` → `PROCESSING` → `COMPLETED` (or `FAILED` with an error message).

### 3. List Recent Processed Items
**Endpoint**: `GET /api/v1/results` — latest 20 processed files (newest first).

### 4. Health & Liveness
- `GET /health` — checks Redis, S3 (`HeadBucket`) and SQS (`GetQueueAttributes`). Returns `200 { "status": "ok", ... }` when all are healthy, otherwise `503 { "status": "degraded", "dependencies": { "redis": "healthy", "s3": "unhealthy: ...", "sqs": "healthy" } }`.
- `GET /livez` — cheap liveness probe with no dependency checks (always `200` while the process is up). Kubernetes liveness uses this; readiness uses `/health`.

### 5. Dashboard
`GET /` serves an interactive dashboard (`public/index.html`): live dependency status from `/health`, file upload (click or drag-and-drop), and result polling — after an upload it polls the tracking URL every 2 s until the file is `COMPLETED` or `FAILED`, plus a recent-files list.

---

## ☸️ Kubernetes Deployment (Minikube / Kind)

Build the images and load them into the cluster first (the manifests reference `remoteward-api:latest` / `remoteward-worker:latest` with `imagePullPolicy: IfNotPresent`, so the images must exist locally in the cluster):

```bash
docker build -t remoteward-api:latest -f Dockerfile.api .
docker build -t remoteward-worker:latest -f Dockerfile.worker .

# Minikube:
minikube image load remoteward-api:latest
minikube image load remoteward-worker:latest
# Kind:
# kind load docker-image remoteward-api:latest
# kind load docker-image remoteward-worker:latest
```

Deploy the entire cluster configuration:

```bash
# Apply namespace, configmaps, secrets, Redis, LocalStack, and apps
kubectl apply -f k8s/00-namespace-config.yaml
kubectl apply -f k8s/10-redis.yaml
kubectl apply -f k8s/20-localstack.yaml
kubectl apply -f k8s/30-ingestion-api.yaml
kubectl apply -f k8s/40-worker-microservice.yaml

# Check running pods and services
kubectl get pods -n remoteward-pipeline
kubectl get hpa -n remoteward-pipeline
```

The LocalStack manifest mounts the bootstrap script (`k8s/20-localstack.yaml`, ConfigMap `localstack-init` — keep it in sync with `localstack-init/init-aws.sh`), so the bucket and queues are created in-cluster. The API is exposed on NodePort `30080`.

---

## 🧪 Automated Testing

Execute the unit and integration tests:

```bash
npm install   # required first — node_modules is not committed
npm test      # NODE_ENV=test node --test test/
```

Tests use `supertest` against a real ephemeral-port server with an in-memory Redis stand-in and mocked S3/SQS clients, so no LocalStack or Redis is needed. They cover: health (ok + degraded), liveness, upload success, upload without a file, unsupported file type, oversize file, rate limiting (429), result lookup (found / invalid id / not found), and the transformer (JSON, JSON array, JSON primitive, CSV, empty file, prose misclassification).

---

## ⚠️ Known Limitations

- **No authentication.** Any client that can reach the API can upload files and list recent results. This is acceptable for the assignment's local/demo scope; do not expose the API publicly without adding auth. CORS is restricted to `ALLOWED_ORIGINS` (default `http://localhost:3000`) and security headers are set via `helmet`.
- **Rate limiter fails open.** If Redis is down, requests are allowed through (availability over strict limiting) and the failure is logged at error level and surfaced by `/health`.
- **Worker file-size cap.** Files larger than `WORKER_MAX_FILE_MB` (default 25 MB) are marked `FAILED` instead of being buffered into worker memory; the upload limit is 100 MB. Large-file streaming transformation is future work.
- **Worker scaling signal.** The worker HPA scales on CPU; the worker is I/O-bound, so queue-depth scaling (KEDA on SQS `ApproximateNumberOfMessagesVisible`) is the intended production evolution.
- **Demo credentials.** LocalStack uses `test`/`test` credentials and Redis runs without a password in the local/demo setup. For real AWS, create the `pipeline-secrets` Secret via `kubectl create secret` (see `k8s/00-namespace-config.yaml`) and never commit real credentials.

---
## Author

Built by **Shruti Yadav** — B.Tech ECE, IIIT Kota (Class of 2027). [GitHub](https://github.com/yadavshruti6) · [LinkedIn](https://www.linkedin.com/in/shruti-yadav-57108a2a3/)


