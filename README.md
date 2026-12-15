# Forge Scheduler

A Rust-based distributed job scheduler built to explore reliable asynchronous execution, worker coordination, persistence, and operational observability.

## Project status

Early development. The initial milestone establishes the service skeleton and engineering workflow.

## Planned architecture

- **API service:** submit, inspect, cancel, and retry jobs over HTTP.
- **Scheduler:** claim eligible jobs and enforce priority, availability, and retry policy.
- **Workers:** execute registered job types concurrently.
- **Persistence:** PostgreSQL stores jobs, attempts, leases, and lifecycle timestamps.
- **Reliability:** lease expiry, bounded retries with exponential backoff, and idempotent handlers.
- **Operations:** structured logs, health checks, metrics, Docker Compose, and CI.

## Development

The project targets stable Rust and uses Cargo.

```powershell
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
```

## Engineering workflow

All changes are developed on short-lived branches and submitted as pull requests into `main`. Direct commits and pushes to `main` are not part of the project workflow.

See [docs/architecture.md](docs/architecture.md) and [CONTRIBUTING.md](CONTRIBUTING.md).
