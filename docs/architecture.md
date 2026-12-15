# Architecture

## PostgreSQL-backed execution path

```text
Client
  |
  v
Axum API (forge-api)
  | POST /jobs, POST /jobs/{id}/cancel, GET /metrics, GET /workers
  v
Job validation (forge-core)
  |
  v
PostgreSQL (forge-storage)
  | scheduled / pending jobs
  v
Atomic claim + lease token
  |
  +----> Worker process A ----> Handler Registry
  +----> Worker process B ----> Handler Registry
  +----> Worker process N ----> Handler Registry
              | heartbeat + cancellation check
              v
        PostgreSQL lease renewal
              |
              v
        Fenced completion / retry / cancellation
              |
              v
        GET /jobs/{id}
```

## Crate responsibilities

- `forge-core` owns job types, lifecycle states, scheduling input, and validation.
- `forge-storage` owns PostgreSQL connectivity, migrations, atomic claims, leases, recovery, cancellation, worker registration/heartbeats, metrics, and persistence.
- `forge-api` adds request correlation IDs, JSON logs, body/payload limits, and a per-client fixed-window rate limit.
- `forge-api` exposes job submission, cancellation, inspection, and operational metrics.
- `forge-worker` claims jobs, renews leases, observes cancellation requests, executes registered async handlers, and handles graceful shutdown.

## Scheduling

Clients may provide an optional ISO-8601 UTC `run_at` timestamp. PostgreSQL stores it as `scheduled_at` and uses `available_at` to prevent workers from claiming the job before its scheduled time. The same availability field continues to enforce retry backoff after a failed attempt.

## Atomic claiming and leases

Each worker starts a transaction and selects one available pending row with `FOR UPDATE SKIP LOCKED`. It changes the row to `running`, increments the attempt counter, assigns a fresh UUID lease token, and sets a lease expiry. PostgreSQL row locks prevent concurrent claimers from selecting the same pending row.

Workers renew their 30-second lease every 2 seconds. If a worker crashes or loses database connectivity long enough for its lease to expire, another worker can recover the job. Recovery requeues it when attempts remain; otherwise it marks the job failed.

## Cancellation

Pending jobs can be cancelled immediately. A running job is not forcefully modified by the API: it receives a durable `cancel_requested` flag. Its owning worker observes the flag during lease renewal, drops the handler future, and finalizes the job as `cancelled` using its lease token. If that worker crashes before acknowledging cancellation, lease recovery preserves the cancellation instead of retrying the job. This keeps cancellation fenced to the current owner. Cancellation is cooperative; side effects already performed by a handler cannot be rolled back.

## Fencing and retries

Every heartbeat and terminal update must match the job ID and current lease token, and must arrive before lease expiry. A reclaimed job receives a new token, so a stale worker cannot overwrite the newer attempt's state.

Handler failures are retried with exponential backoff: 1, 2, 4 seconds, and so on, capped at 300 seconds. The job becomes permanently failed when `max_attempts` is exhausted.

## Observability

`GET /metrics` exposes Prometheus text metrics for job-state counts, oldest eligible pending-job age, average execution duration, and live/stale worker counts. `GET /metrics/json` and `GET /stats` retain the JSON queue-statistics view. All job metrics are calculated from PostgreSQL, the shared source of truth.

Workers register a UUID and hostname at startup, update `last_seen_at` every five seconds while idle and every two seconds while executing, and remove their record on graceful shutdown. `GET /workers` exposes their last-seen time, liveness (15-second threshold), and active job ID. Crashed workers remain visible as stale after their heartbeat exceeds the 15-second threshold, allowing operators to distinguish unavailable workers from cleanly stopped workers.

Every API response carries an `x-request-id`. A valid UUID supplied by a caller is preserved; otherwise the API generates one. The ID is attached to a tracing span and appears in structured JSON logs. Worker and job execution logs use nested tracing spans with worker/job identifiers.

The API enforces a 120-request-per-client-IP fixed window per 60 seconds, a 1 MiB request body limit, and a 256 KiB serialized payload limit. The rate limiter is process-local, so deployments with multiple API replicas have independent budgets per replica.

## Delivery guarantees

The scheduler provides at-least-once execution when recovering expired leases. A worker can complete an external side effect and crash before persisting success, causing a later retry. Exactly-once side effects cannot be guaranteed by this queue alone; handlers that call external systems should use idempotency keys.

## Graceful shutdown

On Ctrl+C or container termination, the worker service stops claiming new jobs. Workers already executing a handler continue heartbeating and finish that handler before the process exits. A forced termination is handled by lease expiry and recovery.
