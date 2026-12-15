# Forge Scheduler

<p align="center">
  <strong>A distributed background-job scheduler built with Rust, Tokio, Axum, and PostgreSQL.</strong>
  <br />
  Durable job submission | Concurrent workers | Lease-based recovery | Scheduling | Observability
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Rust-1.100%2B-orange" alt="Rust" />
  <img src="https://img.shields.io/badge/Tokio-Async%20Runtime-333333" alt="Tokio" />
  <img src="https://img.shields.io/badge/Axum-REST%20API-6B4FBB" alt="Axum" />
  <img src="https://img.shields.io/badge/PostgreSQL-17-4169E1" alt="PostgreSQL" />
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED" alt="Docker" />
  <img src="https://img.shields.io/badge/Monitoring-Prometheus%20%2B%20Grafana-E6522C" alt="Prometheus and Grafana" />
</p>

Forge Scheduler is a backend infrastructure project for submitting, scheduling, distributing, and executing background jobs across independent worker processes. It uses PostgreSQL as both the durable job store and the coordination layer, allowing multiple workers to claim work safely without introducing a separate message broker.

The project focuses on the engineering problems behind reliable distributed execution: atomic job claiming, concurrent processing, retries, worker crashes, lease expiry, stale-worker protection, cancellation, graceful shutdown, and operational visibility.

---

## Contents

- [Why Forge Scheduler->](#why-forge-scheduler)
- [Highlights](#highlights)
- [Architecture](#architecture)
- [Job lifecycle](#job-lifecycle)
- [Reliability and distributed coordination](#reliability-and-distributed-coordination)
- [Technology stack](#technology-stack)
- [Project structure](#project-structure)
- [Getting started](#getting-started)
- [Using the API](#using-the-api)
- [Scheduling and cancellation](#scheduling-and-cancellation)
- [Workers and scaling](#workers-and-scaling)
- [Monitoring and observability](#monitoring-and-observability)
- [Load-test utility](#load-test-utility)
- [Production-oriented deployment](#production-oriented-deployment)
- [Configuration and limits](#configuration-and-limits)
- [Development and quality checks](#development-and-quality-checks)
- [Delivery guarantees and trade-offs](#delivery-guarantees-and-trade-offs)
- [Security considerations](#security-considerations)
- [Documentation](#documentation)

## Why Forge Scheduler->

Applications often need to perform work that should not happen inside the request-response cycle: sending notifications, generating reports, processing uploaded files, running data transformations, or calling external services.

Running such work directly in an API request can increase response times and make failures harder to manage. A background-job system separates accepting work from executing it.

Forge Scheduler provides that separation:

1. A client submits a job through the HTTP API.
2. The API validates the request and persists the job in PostgreSQL.
3. Independent workers claim eligible jobs from the shared database.
4. Workers execute asynchronous handlers and periodically renew their leases.
5. The final result, error, and lifecycle state are persisted.
6. Failed or abandoned work can be retried and recovered.

The result is a small, self-contained distributed execution system that can be run locally with Docker Compose.

## Highlights

### Job management
- REST API for submitting, listing, retrieving, and cancelling jobs.
- Persistent job payloads, lifecycle state, attempts, results, and errors.
- Job validation before persistence.
- Built-in `echo` and `delay` handlers, with support for registering custom asynchronous handlers.

### Scheduling and execution
- Priority-based selection of eligible pending jobs.
- Delayed execution through an optional UTC `run_at` timestamp.
- Concurrent asynchronous execution by multiple workers.
- Independent worker processes coordinate through PostgreSQL.

### Reliability
- Atomic job claiming with PostgreSQL `FOR UPDATE SKIP LOCKED`.
- Renewable 30-second job leases, refreshed every 2 seconds during execution.
- Unique lease/fencing tokens to reject stale worker updates.
- Recovery of jobs abandoned by crashed workers.
- Automatic retries with exponential backoff, capped at 300 seconds.
- Configurable `max_attempts`.
- Graceful worker shutdown that stops new claims and lets in-flight handlers finish.

### Cancellation
- Pending jobs can be cancelled immediately.
- Running jobs receive a durable cancellation request.
- The owning worker observes cancellation and stops the handler future.
- Recovery preserves cancellation if a worker crashes before acknowledging it.

### Operations and observability
- Prometheus-compatible metrics.
- JSON queue statistics and worker inspection endpoints.
- Worker heartbeats, liveness status, and active-job information.
- Structured JSON logs with request IDs and tracing spans.
- API request-rate and payload-size limits.
- Optional Prometheus and Grafana stack with a provisioned dashboard.
- Docker Compose development and production-oriented configurations.
- Dependency-free Python API smoke/load-test utility.

---

## Architecture

PostgreSQL is the shared source of truth. The API and workers are separate processes and can be scaled independently.

```mermaid
flowchart TD
    C[Client Application] -->|HTTP request| API[Axum REST API]
    API --> CORE[forge-core<br/>Validation and job model]
    CORE --> DB[(PostgreSQL<br/>Durable job queue)]
    DB -->|Atomic claim + lease| W1[Worker process 1]
    DB -->|Atomic claim + lease| W2[Worker process 2]
    DB -->|Atomic claim + lease| WN[Worker process N]
    W1 --> H1[Async handler registry]
    W2 --> H2[Async handler registry]
    WN --> HN[Async handler registry]
    H1 -->|Success / failure / cancellation| DB
    H2 -->|Success / failure / cancellation| DB
    HN -->|Success / failure / cancellation| DB
    API -->|Metrics and worker status| OBS[Prometheus]
    OBS --> G[Grafana dashboard]
```

### Workspace responsibilities

| Crate | Responsibility |
|---|---|
| `forge-core` | Job domain model, lifecycle states, input validation, and shared types. |
| `forge-storage` | PostgreSQL repository, migrations, atomic claiming, leases, retries, recovery, worker registry, and metrics. |
| `forge-api` | Axum HTTP endpoints, request correlation, JSON logging, rate limiting, and request/payload limits. |
| `forge-worker` | Database polling, job execution, lease renewal, cancellation handling, and graceful shutdown. |

### Why PostgreSQL is also the queue->

The scheduler needs durable state, transactional coordination, inspectable job lifecycles, and safe concurrent claiming. PostgreSQL provides these capabilities in one component.

Workers claim jobs in a short transaction using row locks and `SKIP LOCKED`. The transaction commits before the handler runs, so a worker does not hold a database row lock for the duration of a job.

This keeps the initial architecture focused while leaving room to introduce a dedicated broker if throughput or workload requirements eventually justify it.

## Job lifecycle

A job moves through the following states:

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Running: Claimed by worker
    Pending --> Cancelled: Cancel requested
    Running --> Succeeded: Handler succeeds
    Running --> Pending: Retry scheduled
    Running --> Failed: Attempts exhausted
    Running --> Cancelled: Cancellation acknowledged
    Running --> Pending: Lease expires and retry is allowed
    Running --> Failed: Lease expires and attempts exhausted
```

A job submission contains:

| Field | Description |
|---|---|
| `job_type` | Name of the handler to execute. |
| `payload` | JSON data passed to the handler. |
| `priority` | Relative priority used when selecting eligible pending jobs. |
| `max_attempts` | Maximum number of execution attempts. |
| `run_at` | Optional UTC timestamp before which the job must not execute. |

The persisted job also tracks its generated ID, state, attempt count, result, last error, scheduled time, and cancellation flag.

## Reliability and distributed coordination

Distributed execution is not just about running several workers. Workers can crash, pause, lose database connectivity, or resume after another worker has already recovered their work. Forge Scheduler addresses these cases with a combination of database transactions, leases, and fencing tokens.

### Atomic claiming with `SKIP LOCKED`

Each worker claims an eligible pending job inside a database transaction. PostgreSQL row locks prevent concurrent claimers from selecting the same row, while `FOR UPDATE SKIP LOCKED` allows workers to skip rows already claimed by another transaction.

Eligible jobs are ordered by priority (higher first), then creation time (older first).

### Renewable leases and heartbeats

A successful claim assigns a 30-second lease. The worker renews that lease every 2 seconds while executing the handler.

If a worker crashes or cannot renew its lease, the lease eventually expires. The recovery process can then make the job available for another attempt, subject to its retry limit.

### Fencing tokens

Every claim receives a fresh unique lease token. Heartbeats and terminal updates must present the current token.

If a job is recovered and claimed by another worker, the new attempt receives a different token. An old worker that later resumes cannot overwrite the newer attempt's state.

### Retries and backoff

Failed jobs are rescheduled using exponential backoff:

| Retry delay | Wait |
|---|---:|
| First retry | 1 second |
| Second retry | 2 seconds |
| Third retry | 4 seconds |
| Later retries | Continues doubling, capped at 300 seconds |

The job becomes permanently failed when `max_attempts` is exhausted.

### Graceful shutdown

On a shutdown signal, a worker stops claiming new jobs and allows in-flight handlers to finish while continuing to renew their leases. Docker Compose configures a 35-second stop grace period for workers.

A forced termination is handled through lease expiry and recovery.

## Technology stack

| Technology | Usage |
|---|---|
| Rust | Core implementation and service binaries |
| Tokio | Asynchronous runtime and concurrent task execution |
| Axum | HTTP API and routing |
| SQLx | Asynchronous PostgreSQL access and migrations |
| PostgreSQL 17 | Durable job state and worker coordination |
| Serde / Serde JSON | Request, response, and payload serialization |
| Tracing | Structured logs and execution spans |
| Docker | Container images |
| Docker Compose | Local multi-service orchestration |
| Prometheus | Metrics collection |
| Grafana | Operational dashboards |
| Python | Dependency-free API load-test script |
| GitHub Actions | Continuous integration checks |

## Project structure

```text
forge-scheduler/
|-- .github/workflows/ci.yml
|-- crates/
|   |-- forge-api/src/main.rs
|   |-- forge-core/src/{job.rs,lib.rs}
|   |-- forge-storage/
|   |   |-- migrations/
|   |   `-- src/lib.rs
|   `-- forge-worker/src/{lib.rs,main.rs}
|-- docs/
|   |-- architecture.md
|   |-- development-setup.md
|   |-- interview-guide.md
|   `-- operations-runbook.md
|-- monitoring/
|   |-- prometheus.yml
|   `-- grafana/
|       |-- dashboards/
|       `-- provisioning/
|-- scripts/
|   |-- load_test.py
|   `-- benchmark_workers.py
|-- benchmark-results/
|-- Dockerfile
|-- docker-compose.yml
|-- docker-compose.monitoring.yml
|-- docker-compose.prod.yml
|-- Cargo.toml
|-- Cargo.lock
|-- rust-toolchain.toml
`-- README.md
```

---

## Getting started

### Prerequisites

For the recommended Docker-based setup:

- Git
- Docker Desktop (or Docker Engine)
- Docker Compose

For native Rust development:

- Rust toolchain specified in `rust-toolchain.toml`
- PostgreSQL 17, or a running PostgreSQL instance
- On Windows, the MSVC Rust target requires Visual Studio Build Tools with the Desktop development with C++ workload.

### 1. Clone the repository

```bash
git clone https://github.com/mukutarmanekka/forge-scheduler.git
cd forge-scheduler
```

### 2. Configure environment variables

PowerShell:

```powershell
Copy-Item .env.example .env
```

The example file contains local development defaults. Change credentials before using the stack beyond local development.

### 3. Start the services

```bash
docker compose up --build -d
```

Check service status:

```bash
docker compose ps
```

Follow application logs:

```bash
docker compose logs -f api worker
```

The development stack starts PostgreSQL, the API, and the worker service. The API is available at:

- API: http://localhost:8080
- PostgreSQL: localhost:5434

The API runs database migrations during startup. Wait for the API readiness check to pass before submitting jobs.

### 4. Verify readiness

```bash
curl http://localhost:8080/health
curl http://localhost:8080/ready
```

- `/health` checks API liveness.
- `/ready` checks whether the API can reach PostgreSQL.

---

## Using the API

### Submit a job

The following PowerShell example submits an `echo` job:

```powershell
$body = @{
  job_type = "echo"
  payload = @{ message = "hello from Forge" }
  priority = 5
  max_attempts = 3
} | ConvertTo-Json -Depth 5

$job = Invoke-RestMethod `
  -Method Post `
  -Uri http://localhost:8080/jobs `
  -ContentType "application/json" `
  -Body $body

$job
```

The API responds with HTTP `202 Accepted` and the persisted job representation, including its generated ID.

### Retrieve a job

```powershell
Invoke-RestMethod -Uri "http://localhost:8080/jobs/$($job.id)"
```

### List jobs

```powershell
Invoke-RestMethod -Uri http://localhost:8080/jobs
```

### Example request body

```json
{
  "job_type": "echo",
  "payload": {
    "message": "hello from Forge"
  },
  "priority": 5,
  "max_attempts": 3,
  "run_at": null
}
```

### API endpoint reference

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/jobs` | Validate and submit a job |
| `GET` | `/jobs` | List persisted jobs |
| `GET` | `/jobs/{id}` | Retrieve a job by ID |
| `POST` | `/jobs/{id}/cancel` | Request job cancellation |
| `GET` | `/health` | API liveness check |
| `GET` | `/ready` | Database readiness check |
| `GET` | `/metrics` | Prometheus text metrics |
| `GET` | `/metrics/json` | JSON queue metrics |
| `GET` | `/stats` | JSON queue statistics alias |
| `GET` | `/workers` | Registered worker status |

Every API response includes an `x-request-id` header. A valid UUID provided by the caller is preserved; otherwise, the API generates one. The request ID is included in structured logs to help correlate requests.

## Scheduling and cancellation

### Schedule a future job

Set `run_at` to an ISO-8601 UTC timestamp. The job remains pending and is not eligible for claiming until that time.

```powershell
$body = @{
  job_type = "echo"
  payload = @{ message = "run this later" }
  priority = 5
  max_attempts = 3
  run_at = (Get-Date).ToUniversalTime().AddMinutes(10).ToString("o")
} | ConvertTo-Json -Depth 5

$job = Invoke-RestMethod `
  -Method Post `
  -Uri http://localhost:8080/jobs `
  -ContentType "application/json" `
  -Body $body
```

The scheduler uses the job's availability time for both delayed execution and retry backoff.

### Cancel a job

```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/jobs/$($job.id)/cancel"
```

Pending jobs transition to `cancelled` immediately. A running job receives a durable cancellation request, which its owning worker observes during lease renewal.

Cancellation is cooperative. It can stop the handler future, but it cannot reverse external side effects that have already happened.

## Workers and scaling

Workers are separate processes that share the PostgreSQL-backed queue. Each worker process can execute multiple asynchronous handlers.

Scale the worker service locally:

```bash
docker compose up -d --scale worker=3
```

Each worker independently claims jobs. PostgreSQL coordinates ownership so that two workers do not simultaneously claim the same pending row.

The default Compose worker service configures `WORKER_COUNT=4` for its internal worker pool. You can scale worker service instances to add more execution capacity, subject to available CPU, memory, database connections, and handler workload.

## Monitoring and observability

Forge Scheduler exposes metrics from PostgreSQL-backed state so that API and worker processes report a consistent view of the queue.

### Prometheus metrics

Prometheus scrapes:

```text
http://localhost:8080/metrics
```

Metrics include:

- Job counts by lifecycle state.
- Age of the oldest eligible pending job.
- Average completed job execution duration.
- Live and stale worker counts.

### JSON statistics and worker registry

```powershell
Invoke-RestMethod http://localhost:8080/metrics/json
Invoke-RestMethod http://localhost:8080/workers
```

Workers register a UUID and hostname and periodically update their last-seen timestamp. They heartbeat every 5 seconds while idle and every 2 seconds while executing. A worker is considered live when its most recent heartbeat is no older than 15 seconds.

Stale worker records remain visible after an ungraceful stop, helping operators distinguish unavailable workers from cleanly stopped workers.

### Start Prometheus and Grafana

Set `GRAFANA_ADMIN_PASSWORD` in `.env`, then run:

```bash
docker compose \
  -f docker-compose.yml \
  -f docker-compose.monitoring.yml \
  --profile monitoring up --build -d
```

Open:

| Service | URL |
|---|---|
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 |

The Grafana dashboard and Prometheus data source are provisioned automatically. The default Grafana username is `admin`; configure the password through `GRAFANA_ADMIN_PASSWORD`.

## Load-test utility

The repository includes a dependency-free Python script that exercises the running API.

```bash
python scripts/load_test.py --jobs 20 --concurrency 4
```

Options:

| Argument | Description |
|---|---|
| `--url` | API base URL (defaults to IPv4 loopback at port 8080) |
| `--jobs` | Number of echo jobs to submit |
| `--concurrency` | Number of concurrent client submissions |
| `--timeout` | Timeout for the job polling phase |

The script submits echo jobs concurrently, polls until they reach a terminal state, and reports submission throughput, p50/p95 request latency, elapsed time, and success/failure totals.

The default workload is deliberately small to stay within the demonstration API's rate limit. Results depend on host resources and are a local smoke-test snapshot, not a production capacity benchmark.

### Worker-concurrency benchmark

To compare actual execution capacity rather than client submission concurrency, run the worker benchmark while the development Compose stack is available:

```bash
python scripts/benchmark_workers.py --jobs 20 --delay-ms 500 --levels 1,2,4,8
```

The benchmark scales independent Compose worker replicas, sets one async worker loop per replica, submits the same fixed-duration `delay` workload at every level, and measures elapsed processing time and completed jobs per second. It writes the full machine-readable report (including host metadata and workload parameters) to `benchmark-results/worker-concurrency.json` by default. Change `--output` to retain separate runs.

#### Measured local run (16 December 2026)

20 delay jobs per configuration, 500 ms requested handler delay, one worker loop per Compose replica. All 80 jobs completed successfully.

| Worker concurrency | Processing time | Throughput | Completed |
|---:|---:|---:|---:|
| 1 | 16.39 s | 1.22 jobs/s | 20/20 |
| 2 | 8.23 s | 2.43 jobs/s | 20/20 |
| 4 | 4.13 s | 4.85 jobs/s | 20/20 |
| 8 | 2.07 s | 9.67 jobs/s | 20/20 |

The 8-worker run delivered approximately 7.9x the throughput of the 1-worker run for this workload. The full raw report, including run IDs and host metadata, is committed at [benchmark-results/worker-concurrency-2026-12-16.json](benchmark-results/worker-concurrency-2026-12-16.json).

These are local comparative measurements, not a production capacity claim. Compare runs on the same host with the same workload; database, container, CPU, and host contention affect the result.

## Production-oriented deployment

A separate `docker-compose.prod.yml` provides a more restrictive deployment baseline:

- Uses prebuilt API and worker images.
- Keeps PostgreSQL on a private Docker network without publishing its port.
- Binds the API to loopback by default.
- Adds container health checks and restart policies.
- Uses read-only container filesystems and temporary filesystems where appropriate.
- Supports configurable image tags and API port.

Build the service images:

```bash
docker build --target api -t your-registry/forge-api:VERSION .
docker build --target worker -t your-registry/forge-worker:VERSION .
```

Push them to your registry:

```bash
docker push your-registry/forge-api:VERSION
docker push your-registry/forge-worker:VERSION
```

Create a deployment `.env` file:

```dotenv
FORGE_DB_PASSWORD=replace-with-a-long-random-url-safe-secret
FORGE_API_IMAGE=your-registry/forge-api:VERSION
FORGE_WORKER_IMAGE=your-registry/forge-worker:VERSION
FORGE_API_PORT=8080
WORKER_COUNT=4
RUST_LOG=info
```

Validate and start:

```bash
docker compose -f docker-compose.prod.yml config
docker compose -f docker-compose.prod.yml up -d
docker compose -f docker-compose.prod.yml ps
```

This file is a deployment baseline, not a complete internet-facing security solution. See [Security considerations](#security-considerations) and the operations runbook before deploying.

## Configuration and limits

| Setting | Default / limit | Purpose |
|---|---:|---|
| `DATABASE_URL` | Required by API and worker | PostgreSQL connection string |
| `FORGE_DB_PASSWORD` | Local example value only | PostgreSQL password used by Compose |
| `WORKER_COUNT` | `4` in Compose | Async worker pool size per worker service |
| `RUST_LOG` | `info` | Application log filter |
| `GRAFANA_ADMIN_USER` | `admin` | Grafana login |
| `GRAFANA_ADMIN_PASSWORD` | Set in `.env` for monitoring | Grafana login password |
| API rate limit | 120 requests / 60 seconds / client IP / API process | Basic request protection |
| Maximum request body | 1 MiB | HTTP request body limit |
| Maximum serialized job payload | 256 KiB | Job payload limit |
| Maximum job type length | 128 bytes | Job type validation |
| Job lease | 30 seconds | Worker ownership expiry |
| Execution heartbeat | Every 2 seconds | Lease renewal while executing |
| Worker liveness threshold | 15 seconds | Worker status classification |
| Retry backoff cap | 300 seconds | Maximum delay between retries |

The API rate limiter is process-local. If multiple API replicas are deployed, each replica enforces its own in-memory request budget.

## Development and quality checks

Run the Rust workspace checks:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
```

The PostgreSQL-backed integration test runs when `TEST_DATABASE_URL` is set. It verifies expired-lease recovery, retry exhaustion, stale fencing-token rejection, cancellation recovery, and contention between eight worker loops claiming 64 jobs. It asserts every job is claimed exactly once and reaches the succeeded state.

GitHub Actions provisions PostgreSQL and runs formatting, Clippy, the full workspace test suite, Python utility compilation, and Docker Compose configuration validation on pushes and pull requests targeting `chore/bootstrap`.

For Windows users, Docker is the recommended end-to-end environment if the native MSVC linker toolchain is not installed.

## Delivery guarantees and trade-offs

Forge Scheduler provides **at-least-once execution after recovery**, not exactly-once external side effects.

For example, a handler might successfully call an external payment or notification service and then crash before recording job success in PostgreSQL. After lease expiry, the job may be executed again.

Handlers that interact with external systems should therefore be idempotent or use downstream idempotency keys.

Other deliberate trade-offs:

- PostgreSQL is both the durable queue and coordination layer, reducing infrastructure complexity for this workload.
- Polling and database-backed metrics are straightforward to operate, but very large queues may require additional indexing, batching, partitioning, or a dedicated broker.
- Worker heartbeats indicate liveness, not necessarily useful progress inside a handler.
- Cancellation stops local handler execution cooperatively; it does not roll back completed external operations.
- Rate limiting is per API process rather than globally coordinated across replicas.

## Security considerations

- The API does not currently implement built-in authentication or authorization.
- The API does not terminate TLS.
- Do not expose the development API directly to the public internet.
- Put the API behind an authenticated HTTPS reverse proxy or trusted gateway before exposing it to untrusted clients.
- Restrict access to metrics and worker-inspection endpoints.
- Replace development credentials with strong unique secrets and never commit deployment `.env` files.
- Back up PostgreSQL data and test restore procedures before production upgrades.

## Documentation

Additional project documentation:

- [Architecture](docs/architecture.md) - components, execution flow, leases, recovery, and delivery semantics.
- [Development setup](docs/development-setup.md) - local development environment.
- [Operations runbook](docs/operations-runbook.md) - deployment, monitoring, troubleshooting, and safe shutdown.
- [Interview guide](docs/interview-guide.md) - design decisions, failure scenarios, trade-offs, and demo walkthrough.
- [CI workflow](.github/workflows/ci.yml) - automated quality checks.

---

<p align="center">
  <strong>Forge Scheduler</strong>
  <br />
  Built to explore reliable background execution and distributed coordination with Rust.
</p>
