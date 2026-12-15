# Architecture

## PostgreSQL-backed execution path

```text
Client
  |
  v
Axum API (forge-api)
  | POST /jobs
  v
Job validation (forge-core)
  |
  v
PostgreSQL (forge-storage)
  | pending jobs
  v
Atomic claim: SELECT ... FOR UPDATE SKIP LOCKED
  |
  +----> Worker process A ----> Handler Registry
  +----> Worker process B ----> Handler Registry
  +----> Worker process N ----> Handler Registry
  |
  v
PostgreSQL status/result update
  |
  v
GET /jobs/{id}
```

## Crate responsibilities

- `forge-core` owns job types, lifecycle states, and input validation.
- `forge-storage` owns PostgreSQL connectivity, migrations, and job persistence.
- `forge-api` exposes job submission and inspection endpoints.
- `forge-worker` claims jobs and executes registered async handlers.

## Atomic claiming

Each worker starts a database transaction and selects one pending row with `FOR UPDATE SKIP LOCKED`. It then changes the row to `running`, increments the attempt counter, and commits. The row lock prevents concurrent claimers from selecting the same row; `SKIP LOCKED` lets other workers continue to different jobs instead of waiting.

The queue is now represented by durable database rows rather than process-local memory. Multiple API and worker processes can share the same PostgreSQL database.

## Scheduling

Pending jobs are ordered by descending priority and then creation time. A partial index supports the pending-job claim query. Priority is evaluated at claim time; it does not preempt jobs that are already running.

## Current reliability boundary

Job submissions and execution state survive process restarts. A worker that crashes after claiming a job can leave it in `running`. This milestone deliberately does not reclaim such jobs yet.

The next milestone adds leases and heartbeats, recovery of expired claims, bounded retry scheduling with backoff, and graceful shutdown. Execution is at-least-once once recovery is enabled, so handlers must be idempotent when they cause external side effects.
