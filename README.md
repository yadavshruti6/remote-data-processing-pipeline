# 🚀 Scalable, Event-Driven Data Processing Pipeline

A distributed, assignment-grade, containerised event-driven pipeline designed for high-volume file ingestion and asynchronous background processing, built according to RemoteWard's technical specifications.

## Status

**Working locally — not a public web app, nothing to deploy.** The whole stack runs locally with Docker Compose: the AWS services (S3, SQS) are **emulated with LocalStack**, Redis runs locally, and Kubernetes manifests target local Minikube/Kind clusters. There is no production AWS deployment and no live demo. See [Honest stack note](#honest-stack-note) below.

Verified 30 Nov 2026: **30/30 tests passing**.

## Honest stack note

The repo's diagrams and code name Amazon S3, AWS SQS, Kubernetes, and Redis — but in this project those are **local/emulated**: S3 and SQS run as LocalStack containers on `localhost`, Redis runs as a local container, and the Kubernetes manifests are for local Minikube/Kind clusters. This is a local demo of a cloud-style architecture, **not** production AWS/Kubernetes/Redis experience, and it should not be presented as such.

## Architecture overview

```text
Client/Producer
  │ POST /api/v1/upload
  ▼
Ingestion API (Express.js) — Redis rate limiter, streaming direct-to-S3 upload
  │                │
  │ stream         │ publish FILE_UPLOADED event
  ▼                ▼
Amazon S3        AWS SQS          (both LocalStack, local)
(LocalStack)     (LocalStack)
  │                │ long-poll
  └───────┬────────┘
          ▼
Worker microservice — SQS polling, S3 retrieval, transformation,
  SHA-256 verification, line/word counting, JSON/CSV schema analysis
  │ Kubernetes HPA manifests (Minikube / Kind)
  ▼
Redis fast-retrieval cache — GET /api/v1/results/:fileId (24 h TTL)
```

## Features

1. **Ingestion & storage layer**
   - Express.js API: high-throughput file and data streaming.
   - Direct S3 upload via `multer-s3` without buffering entire files in memory on the API side.
   - Immediate response: HTTP `202 Accepted` after ingest, with a tracking `fileId` — no waiting for processing.

2. **Event-driven processing workflow**
   - Publishes a structured metadata payload to SQS (`FILE_UPLOADED` event).
   - Fully decoupled architecture allowing independent scaling of ingestion and compute.
   - If SQS is unavailable the API returns `503 QueueUnavailable` — it never reports a fake "queued" success.

3. **Worker microservice (processing layer)**
   - Continuously listens and long-polls SQS.
   - Downloads source files from S3 and performs transformation, cryptographic SHA-256 verification, line/word counting, and structured JSON/CSV schema analysis.
   - Poison messages (unparseable body, missing S3 location, file not found) are marked `FAILED` and deleted instead of looping forever; transient failures are retried, and after 3 receives the SQS redrive policy moves the message to the dead-letter queue.
   - Fully containerised with Docker, with Kubernetes manifests including Horizontal Pod Autoscalers (HPA) for local clusters.

4. **Fast retrieval & reliability layer**
   - Redis output caching: workers persist analysed results into Redis for instant query access via `GET /api/v1/results/:fileId` (24 h TTL).
   - Redis rate limiter: distributed fixed-window rate limiter (30 requests / 60 s) protecting the ingestion endpoints. Health endpoints are exempt so probes can never 429.

## Tech stack

- **Runtime**: Node.js v22 (LTS); Node >= 18 required (`engines` field in `package.json`)
- **Framework**: Express.js
- **Cloud/distributed services (emulated locally)**: S3, SQS via LocalStack — not real AWS
- **Cache & rate limiting**: Redis 7 (local container)
- **Containers & orchestration**: Docker, Docker Compose, Kubernetes manifests (Minikube / Kind, local only)

## Quickstart & local setup

### 1. Prerequisites

- Docker & Docker Compose (v2: `docker compose`)
- Node.js >= 18 (for running locally without Docker)

### 2. Run entire stack with Docker Compose

To launch LocalStack (S3 & SQS), Redis, Ingestion API, and Worker microservices:

```bash
git clone https://github.com/yadavshruti6/remote-data-processing-pipeline.git
cd remote-data-processing-pipeline

docker compose up --build
```

Local services will be available at:

- **Ingestion API & Dashboard**: `http://localhost:3000`
- **LocalStack Gateway**: `http://localhost:4566`
- **Redis**: `localhost:6379`

The LocalStack container runs `localstack-init/init-aws.sh` on startup, which creates the S3 bucket `remoteward-raw-data` and the SQS queues (`remoteward-events-queue`, wired to `remoteward-events-dlq` via a redrive policy).

### 3. Run locally without Docker

Requires Redis and LocalStack running (e.g. `docker compose up localstack redis`), then:

```bash
cp .env.example .env   # defaults target LocalStack on localhost
npm install
npm run start:api      # terminal 1 — Ingestion API on :3000
npm run start:worker   # terminal 2 — Worker microservice
```

## API reference

### 1. Ingest data / upload file

**Endpoint**: `POST /api/v1/upload` — `multipart/form-data`, form field `file`.
**Accepted types**: JSON, CSV, TXT, LOG, PDF only (validated by MIME type and extension). **Max size**: 100 MB (configurable via `MAX_UPLOAD_MB`).

```bash
curl -F "file=@data.csv" http://localhost:3000/api/v1/upload
# → 202 Accepted with a tracking fileId
```

| Status | Meaning |
|---|---|
| `202 Accepted` | File received and queued for processing |
| `503 QueueUnavailable` | SQS is down — the file was received but could not be queued; retry |

### 2. Instant retrieval of processed output (Redis cache)

`GET /api/v1/results/:fileId` — returns the analysed result from the Redis cache, with `"source": "Redis Fast Retrieval Cache"`.

### 3. List recent processed items

`GET /api/v1/results` — latest 20 processed files (newest first).

### 4. Health & liveness

- `GET /health` — checks Redis, S3 (`HeadBucket`) and SQS (`GetQueueAttributes`). Returns `200 { "status": "ok", ... }` when all are healthy, otherwise `503 { "status": "degraded", "dependencies": {...} }`.
- `GET /livez` — cheap liveness probe with no dependency checks (always `200` while the process is up). Kubernetes liveness uses this; readiness uses `/health`.

### 5. Dashboard

`GET /` serves an interactive dashboard (`public/index.html`): live dependency status from `/health`, file upload (click or drag-and-drop), and result polling — after an upload it polls the tracking URL every 2 s until the file is `COMPLETED` or `FAILED`, plus a recent-files list.

## Kubernetes deployment (Minikube / Kind — local only)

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

## Testing

Verified 30 Nov 2026: **30/30 passing**.

```bash
npm install   # required first — node_modules is not committed
npm test      # NODE_ENV=test node --test test/
```

Tests use `supertest` against a real ephemeral-port server with an in-memory Redis stand-in and mocked S3/SQS clients, so no LocalStack or Redis is needed. They cover: health (ok + degraded), liveness, upload success, upload without a file, unsupported file type, oversize file, rate limiting (429), result lookup (found / invalid id / not found), and the transformer (JSON, JSON array, JSON primitive, CSV, empty file, prose misclassification).

## Known limitations

- **No authentication.** Any client that can reach the API can upload files and list recent results. This is acceptable for the assignment's local/demo scope; do not expose the API publicly without adding auth. CORS is restricted to `ALLOWED_ORIGINS` (default `http://localhost:3000`) and security headers are set via `helmet`.
- **Rate limiter fails open.** If Redis is down, requests are allowed through (availability over strict limiting) and the failure is logged at error level and surfaced by `/health`.
- **Worker file-size cap.** Files larger than `WORKER_MAX_FILE_MB` (default 25 MB) are marked `FAILED` instead of being buffered into worker memory; the upload limit is 100 MB. Large-file streaming transformation is future work.
- **Worker scaling signal.** The worker HPA scales on CPU; the worker is I/O-bound, so queue-depth scaling (KEDA on SQS `ApproximateNumberOfMessagesVisible`) is the intended production evolution.
- **Demo credentials.** LocalStack uses `test`/`test` credentials and Redis runs without a password in the local/demo setup. For real AWS, create the `pipeline-secrets` Secret via `kubectl create secret` (see `k8s/00-namespace-config.yaml`) and never commit real credentials.

---

## Author

Built by **Shruti Yadav** — B.Tech ECE, IIIT Kota (Class of 2027). [GitHub](https://github.com/yadavshruti6) · [LinkedIn](https://www.linkedin.com/in/shruti-yadav-57108a2a3/)
