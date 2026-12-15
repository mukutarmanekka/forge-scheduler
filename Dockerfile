FROM rust:1.100 AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release -p forge-api -p forge-worker

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /app/target/release/forge-api /usr/local/bin/forge-api
COPY --from=builder /app/target/release/forge-worker /usr/local/bin/forge-worker

FROM runtime AS api
CMD ["forge-api"]

FROM runtime AS worker
CMD ["forge-worker"]
