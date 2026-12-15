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
- Inspect queue depth, job-state counts, oldest pending age, and average execution duration through `GET /metrics`.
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

The API listens on `http://localhost:8080`; PostgreSQL is exposed on port `5434` for local inspection. `GET /health` checks API liveness, while `GET /ready` checks database readiness.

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

### Inspect scheduler metrics

```powershell
Invoke-RestMethod -Uri http://localhost:8080/metrics
```

The metrics endpoint reports pending, running, succeeded, failed, and cancelled counts, the age of the oldest eligible pending job, and average execution duration.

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

## Reliability semantics

Workers claim jobs with a 30-second lease and renew it every 10 seconds. Each claim receives a unique lease token; completion, failure, and heartbeat updates must present the current token, preventing a worker with stale ownership from overwriting a recovered job. Expired leases are periodically recovered. Failed attempts are rescheduled with exponential backoff (1, 2, 4 seconds, increasing to a 300-second cap) until `max_attempts` is reached.

Worker shutdown stops new claims and allows current handlers to finish. If a process is forcibly terminated, its lease eventually expires and the job can be retried. This provides at-least-once execution after recovery, not exactly-once side effects: handlers that call external services should use idempotency keys or otherwise be safe to repeat.
