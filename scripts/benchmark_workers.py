#!/usr/bin/env python3
"""Compare Forge Scheduler throughput across Docker worker replica counts.

Run with the development Compose stack already running:
    python scripts/benchmark_workers.py --jobs 20 --delay-ms 500 --levels 1,2,4,8
The script changes only the worker replica count and WORKER_COUNT (set to one),
submits the same delay workload at each level, and writes machine-readable results.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path

HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def request_json(base_url: str, path: str, method: str = "GET", body: dict | None = None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        f"{base_url.rstrip('/')}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data is not None else {},
    )
    try:
        with HTTP.open(request, timeout=10) as response:
            payload = response.read()
            return response.status, json.loads(payload) if payload else None
    except urllib.error.HTTPError as error:
        detail = error.read().decode(errors="replace")
        raise RuntimeError(f"HTTP {error.code}: {detail}") from error


def run_level(args, replicas: int) -> dict:
    environment = os.environ.copy()
    environment["WORKER_COUNT"] = "1"
    command = [
        "docker", "compose", "-f", args.compose_file,
        "up", "-d", "--no-deps", "--scale", f"worker={replicas}", "worker",
    ]
    print(f"\n== Benchmarking {replicas} worker replica(s) ==")
    subprocess.run(command, check=True, env=environment)
    # Allow the new worker replicas to register without spending API rate-limit budget.
    time.sleep(3)

    run_id = str(uuid.uuid4())
    job_ids: set[str] = set()
    for index in range(args.jobs):
        status, job = request_json(args.url, "/jobs", "POST", {
            "job_type": "delay",
            "payload": {
                "delay_ms": args.delay_ms,
                "benchmark_run": run_id,
                "sequence": index,
            },
            "priority": 0,
            "max_attempts": 1,
        })
        if status != 202:
            raise RuntimeError(f"job submission returned HTTP {status}")
        job_ids.add(job["id"])

    started = time.perf_counter()
    deadline = time.perf_counter() + args.timeout
    terminal: dict[str, int] = {}
    while time.perf_counter() < deadline:
        _, jobs = request_json(args.url, "/jobs")
        observed = {
            job["id"]: job["state"]
            for job in jobs
            if job.get("id") in job_ids
        }
        terminal = {}
        for state in observed.values():
            terminal[state] = terminal.get(state, 0) + 1
        if len(observed) == args.jobs and all(
            state in {"succeeded", "failed", "cancelled"}
            for state in observed.values()
        ):
            break
        time.sleep(1.0)

    elapsed = time.perf_counter() - started
    succeeded = terminal.get("succeeded", 0)
    result = {
        "worker_replicas": replicas,
        "workers_per_replica": 1,
        "effective_worker_concurrency": replicas,
        "jobs_submitted": args.jobs,
        "delay_ms_per_job": args.delay_ms,
        "processing_seconds": round(elapsed, 4),
        "throughput_jobs_per_second": round(succeeded / elapsed, 3) if elapsed else 0,
        "succeeded": succeeded,
        "failed": terminal.get("failed", 0),
        "cancelled": terminal.get("cancelled", 0),
        "incomplete": args.jobs - sum(terminal.values()),
        "run_id": run_id,
    }
    print(
        f"{replicas:>2} workers | {succeeded:>3}/{args.jobs} succeeded | "
        f"{elapsed:>7.2f}s | {result['throughput_jobs_per_second']:>7.2f} jobs/s"
    )
    if succeeded != args.jobs:
        raise RuntimeError(f"benchmark at {replicas} workers did not complete successfully: {result}")
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8080")
    parser.add_argument("--compose-file", default="docker-compose.yml")
    parser.add_argument("--jobs", type=int, default=20)
    parser.add_argument("--delay-ms", type=int, default=500)
    parser.add_argument("--levels", default="1,2,4,8")
    parser.add_argument("--timeout", type=float, default=90)
    parser.add_argument("--output", default="benchmark-results/worker-concurrency.json")
    args = parser.parse_args()
    levels = [int(value) for value in args.levels.split(",")]
    if not levels or any(value < 1 or value > 16 for value in levels):
        parser.error("--levels must contain worker counts between 1 and 16")
    if not 1 <= args.jobs <= 20:
        parser.error("--jobs must be between 1 and 20 for the four default levels and demo API rate limit")
    if not 1 <= args.delay_ms <= 30_000:
        parser.error("--delay-ms must be between 1 and 30000")

    _, health = request_json(args.url, "/ready")
    if health.get("status") != "ready":
        raise SystemExit(f"API is not ready: {health}")

    results = [run_level(args, replicas) for replicas in levels]
    report = {
        "benchmark": "Forge Scheduler worker concurrency",
        "captured_at_utc": datetime.now(timezone.utc).isoformat(),
        "host": platform.platform(),
        "processor": platform.processor() or "not reported",
        "jobs_per_level": args.jobs,
        "delay_ms_per_job": args.delay_ms,
        "worker_count_per_replica": 1,
        "methodology": (
            "Same delay workload at each worker replica count; processing time starts "
            "after submission and ends when all submitted jobs reach terminal state. "
            "One worker loop per Compose replica."
        ),
        "results": results,
    }
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"\nSaved benchmark evidence to {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
