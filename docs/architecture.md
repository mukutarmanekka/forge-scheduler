# Architecture

## Initial service boundaries

```text
Client
  |
  v
Axum API (forge-api) ----> Domain model (forge-core)
  |
  v
Persistent job store (planned: PostgreSQL)
  |
  v
Scheduler / lease manager (planned)
  |
  v
Worker processes (forge-worker)
```

## Domain model

A job has a stable UUID, a registered job type, JSON payload, priority, lifecycle state, attempt count, and retry limit. The domain crate has no network or database dependency so its rules remain straightforward to test.

## Reliability model (planned)

Workers will claim jobs using time-bounded leases. A worker must renew its lease while executing. If it disappears, the scheduler can make the expired job available again. This provides at-least-once execution, not magical exactly-once side effects; handlers must be idempotent.

Retries will be bounded and delayed with exponential backoff. Exhausted jobs will transition to a terminal failure state and become inspectable.

## Delivery milestones

1. Workspace, domain primitives, API health endpoint, worker executable, CI.
2. Job submission and in-memory queue with bounded worker concurrency.
3. PostgreSQL persistence and atomic job claiming.
4. Lease renewal, crash recovery, retry scheduling, and graceful shutdown.
5. Metrics, integration tests, load tests, and operational documentation.
