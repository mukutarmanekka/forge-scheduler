# Operations Runbook

## Deployment modes

- **Local development:** `docker compose up --build -d` using `docker-compose.yml`.
- **Local monitoring:** add `-f docker-compose.monitoring.yml --profile monitoring` to the Compose command.
- **Production-oriented Compose:** use `docker-compose.prod.yml` with prebuilt API and worker images. The API binds to loopback and PostgreSQL stays private.

The API currently has no authentication or TLS termination. Do not expose port 8080 directly to the public internet. Put an authenticated HTTPS reverse proxy or trusted gateway in front of it, and restrict access to metrics and worker endpoints.

## Production-oriented deployment

1. Build and publish the API and worker targets:

   ```powershell
   docker build --target api -t your-registry/forge-api:VERSION .
   docker build --target worker -t your-registry/forge-worker:VERSION .
   docker push your-registry/forge-api:VERSION
   docker push your-registry/forge-worker:VERSION
   ```

2. Create a deployment `.env` file with a strong unique, URL-safe database password and never commit it (the password is embedded in the PostgreSQL connection URL):

   ```dotenv
   FORGE_DB_PASSWORD=replace-with-a-long-random-secret
   FORGE_API_IMAGE=your-registry/forge-api:VERSION
   FORGE_WORKER_IMAGE=your-registry/forge-worker:VERSION
   FORGE_API_PORT=8080
   WORKER_COUNT=4
   RUST_LOG=info
   ```

3. Validate and start:

   ```powershell
   docker compose -f docker-compose.prod.yml config
   docker compose -f docker-compose.prod.yml up -d
   docker compose -f docker-compose.prod.yml ps
   ```

4. Verify readiness:

   ```powershell
   Invoke-RestMethod http://127.0.0.1:8080/ready
   Invoke-RestMethod http://127.0.0.1:8080/workers
   Invoke-WebRequest http://127.0.0.1:8080/metrics
   ```

The production-oriented file does not publish PostgreSQL's port. State persists in `forge-postgres-prod-data`. Back it up before upgrades and test restore procedures. Deployment hosts need no Rust toolchain because the file uses prebuilt images.

## Local Prometheus and Grafana

Set `GRAFANA_ADMIN_PASSWORD` in `.env`, then run:

```powershell
docker compose -f docker-compose.yml -f docker-compose.monitoring.yml --profile monitoring up --build -d
```

- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000
- Default Grafana username: `admin` (override with `GRAFANA_ADMIN_USER`)

Prometheus scrapes the API every 15 seconds. Grafana provisions its data source and Forge Scheduler dashboard automatically. Both ports bind to localhost.

## Health and troubleshooting

| Check | Command | Meaning |
|---|---|---|
| Liveness | `GET /health` | API process responds |
| Readiness | `GET /ready` | API can reach PostgreSQL |
| Queue metrics | `GET /metrics` | Prometheus-format job and worker gauges |
| JSON stats | `GET /metrics/json` | Human-readable queue metrics |
| Worker registry | `GET /workers` | Worker last-seen time and active job |
| Container status | `docker compose ps` | Container health and restart state |
| Service logs | `docker compose logs --tail 100 api worker` | Structured application logs |

### No workers are alive

- Inspect worker logs and PostgreSQL readiness.
- Confirm `DATABASE_URL` uses the Compose database hostname.
- A worker is live only when its last heartbeat is within 15 seconds.
- A stale worker record indicates an ungraceful stop or lost connectivity; inspect the job lease and retry history.

### Jobs remain pending

- Check `forge_jobs{state="pending"}` and `forge_oldest_pending_seconds`.
- Inspect `GET /workers` for live workers.
- Check whether the job has a future `run_at` timestamp.
- Confirm a handler for the submitted `job_type` is registered in the worker.

### Database unavailable

- Check PostgreSQL container health and logs.
- Do not delete the named database volume as a troubleshooting shortcut.
- Restore from a verified backup if the volume is damaged.

### API returns 429

The rate limiter allows 120 requests per client IP per 60-second fixed window, per API process. Slow the client down and retry after the window resets. Multiple API replicas have independent in-memory budgets.

## Load-test smoke run

With the local stack running:

```powershell
python scripts/load_test.py --jobs 20 --concurrency 4
```

The dependency-free script submits echo jobs, polls their states, and reports throughput and p50/p95 request latency. Its default URL uses IPv4 loopback (`127.0.0.1`) to avoid platform-specific IPv6 localhost resolution delays. The default workload is deliberately small to avoid tripping the demonstration API's rate limiter. Results depend on host resources and are not a production capacity benchmark.

## Safe shutdown and data retention

```powershell
docker compose stop api worker
docker compose down
```

A graceful worker stop stops new claims and lets in-flight handlers finish. Avoid `docker compose down -v`: it deletes the local PostgreSQL volume. Use a tested backup and restore plan before schema or image upgrades.
