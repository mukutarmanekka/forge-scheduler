# Forge Scheduler

A Rust-based distributed job scheduler demonstrating asynchronous job execution, PostgreSQL-backed coordination, and concurrent workers.

## Current capabilities

- Submit jobs through an Axum REST API.
- Persist job payloads, status, attempts, results, and failures in PostgreSQL.
- Claim jobs atomically using PostgreSQL row locks and `FOR UPDATE SKIP LOCKED`.
- Run multiple worker processes against the same database.
- Execute registered async handlers concurrently.
- Schedule higher-priority pending jobs before lower-priority jobs.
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

## Current reliability boundary

Job data survives API and worker restarts. A worker crash after claiming a job can leave it in `running`; lease expiry, recovery, bounded retries, and graceful shutdown are the next reliability milestone.
