# Forge Scheduler

A Rust-based distributed job scheduler built to explore reliable asynchronous execution, worker coordination, persistence, and operational observability.

## Current capabilities

- Submit jobs through an Axum REST API.
- Inspect one job or list all in-memory jobs.
- Dispatch jobs through a bounded Tokio channel.
- Execute jobs concurrently with a configurable worker pool.
- Track pending, running, succeeded, and failed states.
- Register typed async job handlers; built-in handlers are `echo` and `delay`.

## Architecture

- **forge-core:** job domain model and validation.
- **forge-worker:** in-memory job store, bounded queue, handler registry, and concurrent worker pool.
- **forge-api:** HTTP API and worker-pool bootstrap.

The current queue and store are intentionally in-memory. The next reliability milestone will replace them with PostgreSQL-backed persistence and atomic claiming/leases.

## Run locally

```powershell
cargo run -p forge-api
```

The API listens on `http://localhost:8080`.

### Submit a job

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8080/jobs -ContentType 'application/json' -Body '{"job_type":"echo","payload":{"message":"hello"},"priority":5,"max_attempts":3}'
```

Use the returned job ID with `GET /jobs/{id}`, or list jobs with `GET /jobs`.

### Built-in delay job

```json
{"job_type":"delay","payload":{"delay_ms":500},"priority":1,"max_attempts":1}
```

## Quality checks

```powershell
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
```

On Windows, the MSVC Rust target requires Visual Studio Build Tools with the Desktop development with C++ workload. Alternatively, run checks using Docker with a Rust Linux image.

## Engineering workflow

All changes are developed on short-lived branches and submitted as pull requests. Direct commits and pushes to the default branch are not part of the workflow.
