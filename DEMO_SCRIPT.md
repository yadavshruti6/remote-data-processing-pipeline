# RemoteWard Assignment Submission - Demo Video Script

**Target Video Duration:** 2 to 3 minutes
**Submission Email:** info@remoteward.com

---

### Step 1: System Overview (0:00 - 0:35)
- Briefly show the repository structure:
  - `api/`: Express.js Ingestion API with Multer-S3 streaming & Redis Rate Limiting.
  - `worker/`: Microservice continuously listening to SQS and executing transformation & Redis caching.
  - `k8s/`: Kubernetes manifests with HPA auto-scaling.
  - `docker-compose.yml`: Full stack containerization with LocalStack and Redis.
  - `public/index.html`: Interactive dashboard with live health status and result polling.

### Step 2: Starting Services & Health Check (0:35 - 1:10)
- Run `docker compose up --build` or start local services.
- Call `GET http://localhost:3000/health`:
  - Show JSON response with `status: "ok"` and per-dependency health for Redis, S3, and SQS (the endpoint returns `503` with `status: "degraded"` if any dependency is down).
  - `GET /livez` is the cheap liveness check used by Kubernetes probes.

### Step 3: High-Volume File Ingestion & SQS Queue Trigger (1:10 - 1:45)
- Send a sample file via Postman, cURL, or the dashboard to `POST http://localhost:3000/api/v1/upload`.
- Highlight:
  - Response is `HTTP 202 Accepted` immediately after ingest, without waiting for processing.
  - Returns `fileId` and `status: QUEUED`.
  - File is streamed directly to S3 without blocking the server.
  - Accepted types are JSON, CSV, TXT, LOG, PDF (max 100 MB).

### Step 4: Worker Microservice Processing & Redis Fast Cache (1:45 - 2:20)
- Show worker logs in terminal:
  - Worker picks up the message from SQS via long-polling.
  - Downloads file from S3, analyzes data format, computes SHA-256 and text metrics.
  - Stores output in Redis cache.
- Call `GET http://localhost:3000/api/v1/results/:fileId`:
  - Instant retrieval from Redis showing `COMPLETED` status and full analytics.
  - The dashboard polls this URL automatically and renders the result.

### Step 5: Rate Limiting & Kubernetes Deployment (2:20 - 2:50)
- Rapidly fire requests to demonstrate `HTTP 429 Too Many Requests` when exceeding 30 requests / 60 s (health endpoints are exempt, so probes are never rate-limited).
- Show `kubectl get pods -n remoteward-pipeline` to display orchestrated pods and HPA.
- If SQS is stopped, show that an upload now returns an honest `503 QueueUnavailable` instead of a fake success.
