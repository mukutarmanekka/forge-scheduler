# Forge Scheduler

A Rust-based distributed job scheduler demonstrating asynchronous job execution, PostgreSQL-backed coordination, and concurrent workers.

## Current capabilities

- Submit jobs through an Axum REST API.
- Persist job payloads, status, attempts, results, and failures in PostgreSQL.
- Claim jobs atomically using PostgreSQL row locks and `FOR UPDATE SKIP LOCKED`.
- Run multiple worker processes against the same database.
- Execute registered async handlers concurrently.
- Schedule higher-priority pending jobs before lower-priority jobs.
- Protect running jobs with renewable leases and unique fencing tokens.
- Recover jobs abandoned by crashed workers after lease expiry.
- Retry failed jobs with exponential backoff and enforce `max_attempts`.
- Shut down workers gracefully: stop claiming new jobs and finish in-flight handlers.
- Schedule jobs for a future UTC time using the optional `run_at` field.
- Cancel pending jobs immediately or request cooperative cancellation of running jobs.
- Export Prometheus-compatible queue and worker metrics through `GET /metrics`; retain JSON statistics at `GET /metrics/json` and `GET /stats`.
- Inspect registered workers, last-seen timestamps, and active jobs through `GET /workers`.
- Emit structured JSON logs with request IDs and worker/job execution spans.
- Apply a per-client fixed-window API limit (120 requests per 60 seconds), a 1 MiB request-body cap, and a 256 KiB job-payload cap.
- Built-in `echo` and `delay` handlers; custom handlers can be registered in the worker service.

## Architecture

- **forge-core:** job domain model and validation.
- **forge-storage:** PostgreSQL repository and schema migrations.
- **forge-api:** HTTP submission and inspection API.
- **forge-worker:** database polling, atomic claiming, and async job execution.

PostgreSQL is the shared source of truth. The API and workers are separate processes and can be scaled independently.

## Run with Docker Compose

```powershell
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
docker compose logs -f api worker
```

The API listens on `http://localhost:8080`; PostgreSQL is exposed on port `5434` for local inspection. `GET /health` checks API liveness, while `GET /ready` checks database readiness. Each response includes an `x-request-id` header; a valid UUID supplied in that header is preserved and included in the API's structured logs.

### Submit a job

```powershell
$body = @{
  job_type = "echo"
  payload = @{ message = "hello from Forge" }
  priority = 5
  max_attempts = 3
} | ConvertTo-Json -Depth 5

$job = Invoke-RestMethod -Method Post -Uri http://localhost:8080/jobs -ContentType "application/json" -Body $body
$job
```

Check status:

```powershell
Invoke-RestMethod -Uri "http://localhost:8080/jobs/$($job.id)"
```

List recent jobs:

```powershell
Invoke-RestMethod -Uri http://localhost:8080/jobs
```

### Schedule a job

Set `run_at` to an ISO-8601 UTC timestamp. The job remains pending and cannot be claimed until that time.

```powershell
$body = @{
  job_type = "echo"
  payload = @{ message = "run later" }
  priority = 5
  max_attempts = 3
  run_at = (Get-Date).ToUniversalTime().AddMinutes(10).ToString("o")
} | ConvertTo-Json -Depth 5

$job = Invoke-RestMethod -Method Post -Uri http://localhost:8080/jobs -ContentType "application/json" -Body $body
```

### Cancel a job

```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/jobs/$($job.id)/cancel"
```

Pending jobs are cancelled immediately. Running jobs receive a durable cancellation request; the worker observes it during its heartbeat and drops the handler future. If the worker crashes before acknowledging the request, lease recovery still finalizes the job as cancelled rather than retrying it. Cancellation is cooperative and cannot undo external side effects that already occurred.

### Inspect scheduler metrics and workers

Prometheus can scrape `http://localhost:8080/metrics`. It exports job-state gauges, oldest eligible pending-job age, average execution duration, and live/stale worker counts.

For a human-readable JSON snapshot:

```powershell
Invoke-RestMethod -Uri http://localhost:8080/metrics/json
Invoke-RestMethod -Uri http://localhost:8080/workers
```

Workers heartbeat every five seconds while idle and every two seconds while executing a job. A worker is considered live when its last heartbeat is no older than 15 seconds. Stale records remain visible after a crash so operators can distinguish unavailable workers from cleanly stopped workers.

The API applies a per-process limit of 120 requests per client IP per 60-second window. Request bodies are capped at 1 MiB and serialized job payloads at 256 KiB. If multiple API replicas are deployed, each replica enforces its own in-memory rate limit.

### Scale workers

```powershell
docker compose up -d --scale worker=3
```

Each worker claims rows independently. PostgreSQL row locks prevent two workers from claiming the same pending job at the same time.

### Stop services

```powershell
docker compose down
```

Use `docker compose down -v` only when you intentionally want to delete the local PostgreSQL data volume.

## Quality checks

```powershell
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
```

On Windows, the MSVC Rust target requires Visual Studio Build Tools with the Desktop development with C++ workload. Docker Compose is the recommended end-to-end environment.

## Monitoring stack

Start the optional local Prometheus and Grafana stack with `docker compose -f docker-compose.yml -f docker-compose.monitoring.yml --profile monitoring up --build -d`. Set `GRAFANA_ADMIN_PASSWORD` in `.env` first. Prometheus is available at `http://localhost:9090` and Grafana at `http://localhost:3000`; the Forge Scheduler dashboard is provisioned automatically.

## Deployment and interview guide

- Production-oriented Compose configuration: `docker-compose.prod.yml` (uses prebuilt images, keeps PostgreSQL private, binds the API to loopback, and enables container readiness checks).
- Operational procedures and troubleshooting: `docs/operations-runbook.md`.
- Architecture trade-offs, failure scenarios, and interview walkthrough: `docs/interview-guide.md`.
- Repeatable API smoke/load test: `python scripts/load_test.py --jobs 20 --concurrency 4`.

The production-oriented configuration is a deployment baseline, not a complete internet-facing security solution: the API has no built-in authentication or TLS. Put it behind an authenticated HTTPS gateway before exposing it to untrusted networks.

## Reliability semantics

Workers claim jobs with a 30-second lease and renew it every 2 seconds. Each claim receives a unique lease token; completion, failure, and heartbeat updates must present the current token, preventing a worker with stale ownership from overwriting a recovered job. Expired leases are periodically recovered. Failed attempts are rescheduled with exponential backoff (1, 2, 4 seconds, increasing to a 300-second cap) until `max_attempts` is reached.

Worker shutdown stops new claims and allows current handlers to finish. If a process is forcibly terminated, its lease eventually expires and the job can be retried. This provides at-least-once execution after recovery, not exactly-once side effects: handlers that call external services should use idempotency keys or otherwise be safe to repeat.
