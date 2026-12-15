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
Atomic claim + lease token
  |
  +----> Worker process A ----> Handler Registry
  +----> Worker process B ----> Handler Registry
  +----> Worker process N ----> Handler Registry
              | heartbeat
              v
        PostgreSQL lease renewal
              |
              v
        Fenced completion / retry
              |
              v
        GET /jobs/{id}
```

## Crate responsibilities

- `forge-core` owns job types, lifecycle states, and input validation.
- `forge-storage` owns PostgreSQL connectivity, migrations, atomic claims, leases, recovery, and persistence.
- `forge-api` exposes job submission and inspection endpoints.
- `forge-worker` claims jobs, renews leases, executes registered async handlers, and handles graceful shutdown.

## Atomic claiming and leases

Each worker starts a transaction and selects one available pending row with `FOR UPDATE SKIP LOCKED`. It changes the row to `running`, increments the attempt counter, assigns a fresh UUID lease token, and sets a lease expiry. PostgreSQL row locks prevent concurrent claimers from selecting the same pending row.

Workers renew their 30-second lease every 10 seconds. If a worker crashes or loses database connectivity long enough for its lease to expire, another worker can recover the job. Recovery requeues it when attempts remain; otherwise it marks the job failed.

## Fencing and retries

Every heartbeat and terminal update must match the job ID and current lease token, and must arrive before lease expiry. A reclaimed job receives a new token, so a stale worker cannot overwrite the newer attempt's state.

Handler failures are retried with exponential backoff: 1, 2, 4 seconds, and so on, capped at 300 seconds. The job becomes permanently failed when `max_attempts` is exhausted.

## Delivery guarantees

The scheduler provides at-least-once execution when recovering expired leases. A worker can complete an external side effect and crash before persisting success, causing a later retry. Exactly-once side effects cannot be guaranteed by this queue alone; handlers that call external systems should use idempotency keys.

## Graceful shutdown

On Ctrl+C, the worker service stops claiming new jobs. Workers already executing a handler continue heartbeating and finish that handler before the process exits. A forced termination is handled by lease expiry and recovery.
