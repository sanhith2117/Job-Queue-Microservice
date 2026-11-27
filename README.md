# Distributed Job Queue Microservice

[![CI/CD Pipeline](https://github.com/sanhith2117/Job-Queue-Microservice/actions/workflows/ci.yml/badge.svg)](https://github.com/sanhith2117/Job-Queue-Microservice/actions/workflows/ci.yml)

A high-throughput, concurrency-safe asynchronous background task execution service written in Go. Designed as a foundational building block for game backend infrastructure (e.g. matchmaking dispatch, telemetry ingestion, reward distribution, leaderboard recalculations), this microservice demonstrates concurrent programming patterns, data structures, RESTful API design, multi-stage containerization, and Kubernetes deployment.

---

## Architecture Overview

```mermaid
flowchart TD
    Client["Client / Game Client"] -- "POST /jobs" --> API["HTTP Router (Go 1.22+ net/http)"]
    Client -- "GET /jobs/{id}" --> API
    Client -- "GET /metrics" --> API

    subgraph Service["Job Queue Service"]
        API --> MemoryStore[("Job Store (Thread-safe MemoryStore)")]
        API -- "Push(job)" --> PQ["Priority Queue (container/heap Max-Heap + FIFO)"]
        
        PQ -- "Pop(ctx)" --> WP["Worker Pool (Goroutines)"]
        WP -- "Executes Handler" --> Handlers["Handler Interface (echo, sleep, custom)"]
        WP -- "Status Updates & Results" --> MemoryStore
        WP -- "Retry on Failure (Exponential Backoff)" --> PQ
        WP -- "Increments Metrics" --> Metrics["Prometheus Telemetry"]
    end

    Metrics -- "Exposition" --> Prometheus["Prometheus Scraper"]
```

---

## Key Features

- **Standard Library Routing (Go 1.22+)**: Zero external web framework dependencies, using native method matching and path value extraction.
- **Priority Max-Heap with FIFO Tie-Breaking**: Backed by Go's `container/heap`. High-priority tasks execute first; identical-priority tasks maintain strict insertion order.
- **Worker Pool with Context Cancellation**: Fixed pool of concurrent worker goroutines consuming jobs over Go channels and condition notifications.
- **Exponential Backoff & Retries**: Transient failures automatically reschedule with geometric backoff delay (`base * 2^(attempt-1)`).
- **Per-Job Execution Timeout**: Context deadline prevents hanging tasks from starving worker routines.
- **Graceful Teardown**: Intercepts `SIGTERM`/`SIGINT`, ceases accepting HTTP traffic, and allows in-flight jobs to finish before process termination.
- **Prometheus Telemetry**: Native text exposition (`/metrics`) tracking submissions, completions, failures, and queue backlog.
- **Containerization & Orchestration**: Hardened multi-stage unprivileged Docker image and Kubernetes manifests with probes and resource constraints.

---

## Tech Stack

- **Language**: Go 1.22+
- **Concurrency**: Goroutines, channels, `sync.Mutex`, `sync.RWMutex`, `sync.WaitGroup`, `sync/atomic`
- **Data Structures**: Binary Heap (`container/heap`)
- **Logging**: Structured JSON with `log/slog`
- **Packaging & CI/CD**: Docker, Docker Compose, GitHub Actions, GHCR
- **Orchestration**: Kubernetes (Deployment, Service, ConfigMap)

---

## API Reference & Usage

### 1. Submit a Job
`POST /jobs`

```bash
curl -X POST http://localhost:8080/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "type": "echo",
    "payload": {"player_id": "player-9842", "event": "match_complete"},
    "priority": 10
  }'
```

Response (`201 Created`):
```json
{
  "id": "e4b2d184-7a31-419b-891a-b31c9a128e45",
  "status": "queued",
  "created_at": "2026-11-27T11:42:01.124Z"
}
```

### 2. Check Job Status
`GET /jobs/{id}`

```bash
curl http://localhost:8080/jobs/e4b2d184-7a31-419b-891a-b31c9a128e45
```

Response (`200 OK`):
```json
{
  "id": "e4b2d184-7a31-419b-891a-b31c9a128e45",
  "type": "echo",
  "payload": {"player_id": "player-9842", "event": "match_complete"},
  "priority": 10,
  "status": "succeeded",
  "attempts": 1,
  "max_retries": 3,
  "result": {
    "echo": {"player_id": "player-9842", "event": "match_complete"}
  },
  "created_at": "2026-11-27T11:42:01.124Z",
  "updated_at": "2026-11-27T11:42:01.135Z",
  "started_at": "2026-11-27T11:42:01.125Z",
  "completed_at": "2026-11-27T11:42:01.135Z"
}
```

### 3. List Jobs (with optional filter)
`GET /jobs` or `GET /jobs?status=failed`

```bash
curl http://localhost:8080/jobs?status=succeeded
```

### 4. Health & Readiness Probes
- `GET /healthz` -> `{"status":"ok"}`
- `GET /readyz` -> `{"status":"ready"}`

### 5. Prometheus Telemetry
`GET /metrics`

```bash
curl http://localhost:8080/metrics
```

Output:
```text
# HELP jobqueue_jobs_submitted_total Total number of background jobs submitted.
# TYPE jobqueue_jobs_submitted_total counter
jobqueue_jobs_submitted_total 128

# HELP jobqueue_jobs_succeeded_total Total number of background jobs processed successfully.
# TYPE jobqueue_jobs_succeeded_total counter
jobqueue_jobs_succeeded_total 125

# HELP jobqueue_jobs_failed_total Total number of background jobs that failed after max retries.
# TYPE jobqueue_jobs_failed_total counter
jobqueue_jobs_failed_total 3

# HELP jobqueue_queue_depth Current number of jobs waiting in the priority queue.
# TYPE jobqueue_queue_depth gauge
jobqueue_queue_depth 0
```

---

## Local Development & Testing

### Running Tests with Race Detection & Coverage
```bash
# Run all unit tests with Go race detector
go test -v -race -coverprofile=coverage.out ./...

# View detailed coverage breakdown
go tool cover -func=coverage.out
```

### Running Locally
```bash
go run ./cmd/server
```

---

## Running with Docker & Kubernetes

### Docker Compose
```bash
docker compose up --build
```

### Kubernetes (Minikube / Kind)
```bash
# 1. Apply Kubernetes manifests
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/deployment.yaml
kubectl apply -f k8s/service.yaml

# 2. Check rollout status
kubectl rollout status deployment/jobqueue-deployment

# 3. Port-forward service to local machine
kubectl port-forward service/jobqueue-service 8080:8080
```

---

## Architectural Decisions & Trade-offs

1. **Standard Library `net/http` vs Third-Party Frameworks (Gin/Echo)**:
   - *Decision*: Adopted native Go 1.22+ routing.
   - *Trade-off*: Eliminates external dependencies and binary bloat while gaining full URL path parameter routing natively.
2. **Binary Heap (`container/heap`) with Sequence Counter**:
   - *Decision*: Augmented priority heap entries with a monotonically increasing `uint64` sequence number.
   - *Trade-off*: Guarantees $O(\log N)$ priority operations while ensuring strict FIFO fairness for jobs submitted with equal priority.
3. **In-Memory Store vs External Database**:
   - *Decision*: Decoupled storage behind a `JobStore` interface; implemented thread-safe `MemoryStore` using `sync.RWMutex`.
   - *Trade-off*: Zero external infrastructure for local execution and sub-millisecond lookups; state is process-bound and not durable across hard node restarts.

---

## Roadmap & Production Enhancements

- **Redis-Backed JobStore**: Implement the `JobStore` interface using Redis Hashes for horizontal clustering.
- **Dead-Letter Queue (DLQ)**: Route jobs that exhaust max retries to a persistent DLQ for inspection.
- **JWT / Mutual TLS Authentication**: Secure API endpoints for inter-service communication.
- **Distributed Leader Election**: Coordinate worker distribution across multiple pod replicas when scheduling partition-sensitive workloads.
