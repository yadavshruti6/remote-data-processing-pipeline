# 🚀 Scalable, Event-Driven Data Processing Pipeline

A distributed, production-grade event-driven pipeline designed for high-volume file ingestion and asynchronous background processing, built according to RemoteWard's technical specifications.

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
                     |  - Rate Limiter (Redis sliding/fixed window)|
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
                     |  - Recent processed files LRU buffer        |
                     +---------------------------------------------+
```

---

## 📋 Features Aligned with RemoteWard Requirements

1. **Ingestion & Storage Layer**:
   - **Express.js API**: High-throughput file and data streaming.
   - **Direct S3 Upload**: Integrated with `multer-s3` without buffering entire files in memory.
   - **Instant Response (<100ms)**: Returns HTTP `202 Accepted` immediately upon S3 dispatch with tracking `fileId`.

2. **Event-Driven Processing Workflow**:
   - Publishes structured metadata payload to **AWS SQS** (`FILE_UPLOADED` event).
   - Fully decoupled architecture allowing independent scaling of ingestion and compute.

3. **Worker Microservice (Processing Layer)**:
   - Continuously listens and long-polls AWS SQS.
   - Downloads source files from S3 and performs transformation, cryptographic SHA-256 verification, line/word counting, and structured JSON/CSV schema analysis.
   - Fully containerized with **Docker** and orchestrated with **Kubernetes** manifests including **Horizontal Pod Autoscalers (HPA)**.

4. **Fast Retrieval & Reliability Layer**:
   - **Redis Output Caching**: Workers persist analyzed results into Redis for $O(1)$ instant query access via `GET /api/v1/results/:fileId`.
   - **Redis Rate Limiter**: Distributed rate limiter protecting the ingestion endpoints against burst overloads.

---

## 🛠️ Tech Stack
- **Runtime**: Node.js v22 (LTS)
- **Framework**: Express.js
- **Cloud/Distributed Services**: AWS S3, AWS SQS (Simulated via LocalStack for local development & CI)
- **Cache & Rate Limiting**: Redis 7
- **Containers & Orchestration**: Docker, Docker Compose, Kubernetes (Minikube / Kind)

---

## 🚀 Quickstart & Local Setup

### 1. Prerequisites
- Docker & Docker Compose
- Node.js >= 18 (for running locally without Docker)

### 2. Run Entire Stack with Docker Compose
To launch LocalStack (S3 & SQS), Redis, Ingestion API, and Worker microservices:

```bash
# Clone the repository
git clone <repo-url>
cd assig

# Launch all services
docker-compose up --build
```

Local services will be available at:
- **Ingestion API**: `http://localhost:3000`
- **LocalStack Gateway**: `http://localhost:4566`
- **Redis**: `localhost:6379`

---

## 📡 API Reference

### 1. Ingest Data / Upload File
**Endpoint**: `POST /api/v1/upload`  
**Content-Type**: `multipart/form-data`  
**Body**: Form field `file` containing document/binary/CSV/JSON.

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
    "s3Key": "uploads/1700000000000-sample.csv",
    "queueMessageId": "8f8b89e7-4950-4824-...",
    "status": "QUEUED",
    "trackingUrl": "/api/v1/results/6c2b1898-1092-491f-b52b-c8ffea6bce7a"
  }
}
```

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

### 3. List Recent Processed Items
**Endpoint**: `GET /api/v1/results`

---

## ☸️ Kubernetes Deployment (Minikube / Kind)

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

---

## 🧪 Automated Testing

Execute the unit and integration tests:

```bash
npm test
```

