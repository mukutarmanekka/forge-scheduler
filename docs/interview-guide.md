# Forge Scheduler — Interview Guide

## 60–90 second project pitch

Forge Scheduler is a distributed background-job scheduler built in Rust. Clients submit jobs through an Axum API, and PostgreSQL acts as the durable coordination layer shared by independent worker processes. Workers claim jobs atomically with `FOR UPDATE SKIP LOCKED`, execute asynchronous handlers, and renew time-limited leases while they work.

The system supports priority ordering, delayed scheduling, retries with exponential backoff, cooperative cancellation, graceful shutdown, and recovery after worker crashes. Lease tokens fence off stale workers so an old attempt cannot overwrite a newer attempt after recovery. Prometheus metrics, worker heartbeats, request-correlated JSON logs, and Docker deployment make it observable and demonstrable.

The key design choice was to use PostgreSQL as both the durable queue and coordination mechanism rather than introducing Kafka or Redis before the workload required them.

## Architecture walkthrough

1. The API validates a job and persists it in PostgreSQL.
2. Independent workers poll and claim eligible jobs in a short transaction.
3. `FOR UPDATE SKIP LOCKED` lets concurrent workers claim different rows without waiting on each other.
4. A claim increments the attempt count and assigns a lease expiry and unique fencing token.
5. The worker periodically renews its lease while executing the handler.
6. Success, failure, and cancellation updates are conditional on the current lease token.
7. Expired leases are recovered and retried while attempts remain.
8. Metrics and worker heartbeats are read from PostgreSQL, not process-local counters.

## Important engineering trade-offs

### Why PostgreSQL instead of Kafka or Redis?

The initial product needs durable job state, transactional claims, retries, and inspectable lifecycle transitions. PostgreSQL provides these with fewer moving parts. A broker could be introduced later if throughput, fan-out, or queue isolation outgrows database polling.

### Why `SKIP LOCKED`?

Workers should not block behind another worker that has already selected a pending row. `SKIP LOCKED` lets each transaction claim a different available row. The transaction is short; the handler runs after the claim commits.

### Why leases and fencing tokens?

A worker can pause, lose database connectivity, or crash. Once its lease expires, another worker may recover the job. The original worker might later resume. A fresh token per claim ensures writes from the old owner are rejected.

### Is execution exactly once?

No. The delivery model is at-least-once. A handler can perform an external side effect and crash before recording success. Retried handlers must be idempotent or use downstream idempotency keys.

### Why is cancellation cooperative?

The API records a durable cancellation request. The owning worker sees it on its next heartbeat and drops the handler future. This cannot reverse an external side effect that already happened.

### Why use PostgreSQL for metrics?

The database is the shared source of truth across API and worker processes. Aggregating there avoids inconsistent process-local counters, though frequent aggregation can become expensive at much higher scale.

## Failure scenarios to explain

| Failure | System response |
|---|---|
| Worker process crashes | Lease expires; another worker recovers the job |
| Old worker resumes after recovery | Fencing token prevents stale state updates |
| Handler returns an error | Retry with exponential backoff until max attempts |
| API restarts | Job state remains in PostgreSQL |
| Worker receives graceful shutdown | Stops claiming and finishes active handlers |
| Running job is cancelled | Durable cancellation request is observed by its worker |
| Database becomes unavailable | API readiness fails; workers cannot renew leases |

## Live demo sequence

1. Start the stack: `docker compose up --build -d --scale worker=3`.
2. Verify `GET /ready`.
3. Submit an echo job and retrieve its result.
4. Submit a delayed job using `run_at`.
5. Submit a delay job and cancel it while running.
6. Inspect `GET /metrics` and `GET /workers`.
7. Run `python scripts/load_test.py --jobs 20 --concurrency 4`.
8. Show the architecture and operations runbook.

## Honest limitations and next scaling steps

- The API currently has no built-in authentication or TLS; production exposure requires a trusted HTTPS gateway.
- Rate limiting is in-memory per API process, not shared across replicas.
- PostgreSQL polling and aggregate metrics are suitable for a focused scheduler, but very large queues may need partitioning, tuned indexes, batching, or a broker.
- A worker heartbeat is a liveness signal, not proof that a handler is making progress.
- The system offers at-least-once execution, not exactly-once external effects.
- Built-in handlers are examples; production handlers need domain-specific validation, idempotency, timeouts, and resource limits.
