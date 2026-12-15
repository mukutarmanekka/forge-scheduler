# Architecture

## Current in-memory execution path

```text
Client
  |
  v
Axum API (forge-api)
  |  POST /jobs
  v
Job validation (forge-core)
  |
  +----> In-memory JobStore (Tokio RwLock)
  |
  v
Bounded Tokio mpsc queue
  |
  +----> Worker 1 ----> Handler Registry
  +----> Worker 2 ----> Handler Registry
  +----> Worker N ----> Handler Registry
  |
  v
JobStore status/result update
```

## Crate responsibilities

- `forge-core` owns job types, lifecycle states, and input validation.
- `forge-worker` owns the in-memory store, bounded queue, handler registry, and worker pool.
- `forge-api` exposes job submission and inspection endpoints and starts the worker pool.

## Concurrency model

The queue is a bounded Tokio MPSC channel. Worker tasks share the receiver behind a short-lived async mutex: each worker holds the lock only while waiting to receive the next job, then releases it before executing the handler. This lets multiple handlers run concurrently without holding the queue lock during work.

## Current limitations

The in-memory store and queue are lost on process restart. A single API process owns the worker pool. Job priorities and retry limits are captured in the domain model but are not yet enforced by the in-memory dispatcher.

## Reliability model (next milestone)

PostgreSQL will become the source of truth. Workers will claim jobs atomically using time-bounded leases and renew those leases while executing. Expired leases can be reclaimed after worker failure. This provides at-least-once execution, not exactly-once external side effects; handlers must be idempotent.

Retries will be bounded and delayed with exponential backoff. Exhausted jobs will transition to a terminal failure state and become inspectable.
