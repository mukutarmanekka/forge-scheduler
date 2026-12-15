#!/usr/bin/env python3
"""Dependency-free smoke/load test for a running Forge Scheduler API."""
from __future__ import annotations
import argparse
import json
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

# Avoid machine-level HTTP proxies for local Docker API requests.
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))

def request_json(base_url: str, path: str, method: str = "GET", body: dict | None = None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        f"{base_url.rstrip('/')}{path}", data=data, method=method,
        headers={"Content-Type": "application/json"} if data is not None else {},
    )
    started = time.perf_counter()
    try:
        with HTTP.open(request, timeout=10) as response:
            payload = response.read()
            return response.status, json.loads(payload) if payload else None, time.perf_counter() - started
    except urllib.error.HTTPError as error:
        detail = error.read().decode(errors="replace")
        if error.code == 429:
            raise RuntimeError("API rate limit reached; lower --jobs or wait for the window to reset") from error
        raise RuntimeError(f"HTTP {error.code}: {detail}") from error

def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    if not ordered:
        return 0.0
    return ordered[min(len(ordered)-1, round((len(ordered)-1)*fraction))] * 1000

def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8080")
    parser.add_argument("--jobs", type=int, default=20)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--timeout", type=float, default=45)
    args = parser.parse_args()
    if not 1 <= args.jobs <= 80:
        parser.error("--jobs must be between 1 and 80 to stay within the demo API rate limit")
    if args.concurrency < 1:
        parser.error("--concurrency must be positive")
    _, health, _ = request_json(args.url, "/ready")
    if health.get("status") != "ready":
        raise SystemExit(f"API is not ready: {health}")
    latencies: list[float] = []
    jobs: list[dict] = []
    started = time.perf_counter()

    def submit(index: int):
        status, job, elapsed = request_json(args.url, "/jobs", "POST", {
            "job_type": "echo",
            "payload": {"message": f"forge-load-test-{index}"},
            "priority": index % 10,
            "max_attempts": 2,
        })
        if status != 202:
            raise RuntimeError(f"job submission returned HTTP {status}")
        return job, elapsed

    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [pool.submit(submit, i) for i in range(args.jobs)]
        for future in as_completed(futures):
            job, elapsed = future.result()
            jobs.append(job)
            latencies.append(elapsed)
    submit_finished = time.perf_counter()
    poll_deadline = submit_finished + args.timeout
    pending = {job["id"]: job for job in jobs}
    terminal: dict[str, int] = {}
    poll_latencies: list[float] = []
    while pending and time.perf_counter() < poll_deadline:
        for job_id in list(pending):
            _, current, elapsed = request_json(args.url, f"/jobs/{job_id}")
            poll_latencies.append(elapsed)
            state = current["state"]
            if state in ("succeeded", "failed", "cancelled"):
                terminal[state] = terminal.get(state, 0) + 1
                pending.pop(job_id)
        if pending:
            time.sleep(0.5)
    elapsed_total = time.perf_counter() - started
    succeeded = terminal.get("succeeded", 0)
    unsuccessful = terminal.get("failed", 0) + terminal.get("cancelled", 0)
    print("Forge Scheduler load-test summary")
    print(f"API:                    {args.url}")
    print(f"Jobs submitted:         {len(jobs)}")
    print(f"Submission concurrency: {args.concurrency}")
    print(f"Submission throughput:  {len(jobs)/max(submit_finished-started,0.001):.2f} jobs/s")
    print(f"Submission latency p50: {percentile(latencies,0.50):.2f} ms")
    print(f"Submission latency p95: {percentile(latencies,0.95):.2f} ms")
    print(f"Status latency p95:     {percentile(poll_latencies,0.95):.2f} ms")
    print(f"Total elapsed:          {elapsed_total:.2f} s")
    print(f"Succeeded:              {succeeded}")
    print(f"Failed/cancelled:       {unsuccessful}")
    print(f"Still non-terminal:     {len(pending)}")
    print(f"Terminal states:        {terminal}")
    return 0 if not pending and succeeded == args.jobs else 1

if __name__ == "__main__":
    raise SystemExit(main())
