#!/usr/bin/env python3
"""
Load generator for the Sync-vs-Async API.

Fires a configurable burst of requests against both endpoints and
prints a summary with latency percentiles.

Usage examples:
    # 200 requests to each endpoint, 50 concurrent
    python load_generator.py --requests 200 --concurrency 50

    # Only test sync
    python load_generator.py --requests 500 --mode sync

    # Custom server / callback URLs
    python load_generator.py --base-url http://localhost:8000 \
                             --callback-url http://localhost:9000/callback
"""

import argparse
import asyncio
import json
import statistics
import sys
import time
from dataclasses import dataclass, field

import httpx


# ── Result containers ───────────────────────────────────────────────────

from typing import Dict, List, Optional


@dataclass
class SyncResult:
    success: bool
    status_code: int
    latency_ms: float
    request_id: Optional[str] = None
    error: Optional[str] = None


@dataclass
class AsyncResult:
    success: bool
    status_code: int
    ack_latency_ms: float
    request_id: Optional[str] = None
    error: Optional[str] = None


@dataclass
class LoadTestSummary:
    mode: str
    total_sent: int = 0
    successes: int = 0
    failures: int = 0
    latencies_ms: List[float] = field(default_factory=list)
    errors: Dict[str, int] = field(default_factory=dict)


# ── Request senders ─────────────────────────────────────────────────────

async def send_sync_request(
    client: httpx.AsyncClient,
    base_url: str,
    data: str,
    iterations: int,
) -> SyncResult:
    start = time.perf_counter()
    try:
        resp = await client.post(
            f"{base_url}/sync",
            json={"data": data, "iterations": iterations},
        )
        elapsed = (time.perf_counter() - start) * 1000
        if resp.status_code == 200:
            body = resp.json()
            return SyncResult(
                success=True,
                status_code=resp.status_code,
                latency_ms=elapsed,
                request_id=body.get("request_id"),
            )
        return SyncResult(
            success=False,
            status_code=resp.status_code,
            latency_ms=elapsed,
            error=resp.text[:200],
        )
    except Exception as exc:
        elapsed = (time.perf_counter() - start) * 1000
        return SyncResult(
            success=False, status_code=0, latency_ms=elapsed,
            error=str(exc)[:200],
        )


async def send_async_request(
    client: httpx.AsyncClient,
    base_url: str,
    callback_url: str,
    data: str,
    iterations: int,
) -> AsyncResult:
    start = time.perf_counter()
    try:
        resp = await client.post(
            f"{base_url}/async",
            json={
                "data": data,
                "iterations": iterations,
                "callback_url": callback_url,
            },
        )
        elapsed = (time.perf_counter() - start) * 1000
        if resp.status_code == 202:
            body = resp.json()
            return AsyncResult(
                success=True,
                status_code=resp.status_code,
                ack_latency_ms=elapsed,
                request_id=body.get("request_id"),
            )
        return AsyncResult(
            success=False,
            status_code=resp.status_code,
            ack_latency_ms=elapsed,
            error=resp.text[:200],
        )
    except Exception as exc:
        elapsed = (time.perf_counter() - start) * 1000
        return AsyncResult(
            success=False, status_code=0, ack_latency_ms=elapsed,
            error=str(exc)[:200],
        )


# ── Load drivers ────────────────────────────────────────────────────────

async def run_sync_load(
    base_url: str,
    total: int,
    concurrency: int,
    iterations: int,
) -> LoadTestSummary:
    summary = LoadTestSummary(mode="sync")
    sem = asyncio.Semaphore(concurrency)

    async def _task(i: int):
        async with sem:
            data = f"sync-payload-{i}"
            async with httpx.AsyncClient(timeout=60) as client:
                r = await send_sync_request(client, base_url, data, iterations)
            summary.total_sent += 1
            if r.success:
                summary.successes += 1
                summary.latencies_ms.append(r.latency_ms)
            else:
                summary.failures += 1
                err = r.error or f"HTTP {r.status_code}"
                summary.errors[err] = summary.errors.get(err, 0) + 1

    tasks = [asyncio.create_task(_task(i)) for i in range(total)]
    await asyncio.gather(*tasks)
    return summary


async def run_async_load(
    base_url: str,
    callback_url: str,
    total: int,
    concurrency: int,
    iterations: int,
) -> LoadTestSummary:
    summary = LoadTestSummary(mode="async")
    sem = asyncio.Semaphore(concurrency)

    async def _task(i: int):
        async with sem:
            data = f"async-payload-{i}"
            async with httpx.AsyncClient(timeout=60) as client:
                r = await send_async_request(
                    client, base_url, callback_url, data, iterations
                )
            summary.total_sent += 1
            if r.success:
                summary.successes += 1
                summary.latencies_ms.append(r.ack_latency_ms)
            else:
                summary.failures += 1
                err = r.error or f"HTTP {r.status_code}"
                summary.errors[err] = summary.errors.get(err, 0) + 1

    tasks = [asyncio.create_task(_task(i)) for i in range(total)]
    await asyncio.gather(*tasks)
    return summary


# ── Callback timing measurement ────────────────────────────────────────

async def measure_callback_delivery(
    callback_server_url: str,
    expected_count: int,
    timeout: float = 120,
    poll_interval: float = 1.0,
) -> dict:
    """
    Poll the callback server until we see *expected_count* callbacks
    (or we time out).  Then fetch all callbacks and compute timing stats
    by comparing their received_at against the load-test start time.
    """
    start = time.time()
    async with httpx.AsyncClient(timeout=30) as client:
        while time.time() - start < timeout:
            try:
                resp = await client.get(f"{callback_server_url}/callbacks/count")
                count = resp.json().get("count", 0)
                if count >= expected_count:
                    break
            except Exception:
                pass
            await asyncio.sleep(poll_interval)

        # Fetch all callbacks
        try:
            resp = await client.get(
                f"{callback_server_url}/callbacks",
                params={"limit": expected_count + 100},
            )
            data = resp.json()
        except Exception:
            data = {"total": 0, "callbacks": []}

    return {
        "callbacks_received": data.get("total", 0),
        "callbacks_expected": expected_count,
        "wait_time_seconds": round(time.time() - start, 2),
    }


# ── Percentile helpers ──────────────────────────────────────────────────

def percentiles(values: List[float]) -> dict:
    if not values:
        return {"p50": 0, "p95": 0, "p99": 0, "min": 0, "max": 0, "mean": 0}
    s = sorted(values)
    n = len(s)
    return {
        "p50": round(s[int(n * 0.50)], 2),
        "p95": round(s[int(min(n * 0.95, n - 1))], 2),
        "p99": round(s[int(min(n * 0.99, n - 1))], 2),
        "min": round(s[0], 2),
        "max": round(s[-1], 2),
        "mean": round(statistics.mean(s), 2),
    }


def print_summary(summary: LoadTestSummary, label: str):
    print(f"\n{'='*60}")
    print(f"  {label}")
    print(f"{'='*60}")
    print(f"  Total sent:   {summary.total_sent}")
    print(f"  Successes:    {summary.successes}")
    print(f"  Failures:     {summary.failures}")

    if summary.latencies_ms:
        p = percentiles(summary.latencies_ms)
        latency_label = (
            "Ack latency" if summary.mode == "async" else "Response latency"
        )
        print(f"\n  {latency_label} (ms):")
        print(f"    min  = {p['min']}")
        print(f"    p50  = {p['p50']}")
        print(f"    p95  = {p['p95']}")
        print(f"    p99  = {p['p99']}")
        print(f"    max  = {p['max']}")
        print(f"    mean = {p['mean']}")

    if summary.errors:
        print(f"\n  Error breakdown:")
        for err, cnt in sorted(summary.errors.items(), key=lambda x: -x[1]):
            print(f"    [{cnt}x] {err[:80]}")
    print()


# ── Main ────────────────────────────────────────────────────────────────

async def main():
    parser = argparse.ArgumentParser(
        description="Load generator for Sync-vs-Async API"
    )
    parser.add_argument(
        "-n", "--requests", type=int, default=100,
        help="Number of requests per endpoint (default: 100)",
    )
    parser.add_argument(
        "-c", "--concurrency", type=int, default=20,
        help="Max concurrent requests (default: 20)",
    )
    parser.add_argument(
        "--base-url", type=str, default="http://localhost:8000",
        help="API server base URL",
    )
    parser.add_argument(
        "--callback-url", type=str,
        default="http://localhost:9000/callback",
        help="Callback URL for async requests",
    )
    parser.add_argument(
        "--callback-server-url", type=str,
        default="http://localhost:9000",
        help="Callback server base URL (for polling stats)",
    )
    parser.add_argument(
        "--mode", type=str, choices=["sync", "async", "both"],
        default="both",
        help="Which endpoint(s) to test (default: both)",
    )
    parser.add_argument(
        "--iterations", type=int, default=1000,
        help="SHA-256 iterations per request (default: 1000)",
    )
    parser.add_argument(
        "--callback-timeout", type=float, default=120,
        help="Max seconds to wait for all callbacks (default: 120)",
    )
    args = parser.parse_args()

    print(f"\n🚀  Load Generator")
    print(f"    Target:      {args.base_url}")
    print(f"    Requests:    {args.requests} per endpoint")
    print(f"    Concurrency: {args.concurrency}")
    print(f"    Iterations:  {args.iterations}")
    print(f"    Mode:        {args.mode}")
    print()

    # ── Clear callback server before async run ──────────────────────
    if args.mode in ("async", "both"):
        try:
            async with httpx.AsyncClient(timeout=5) as c:
                await c.delete(f"{args.callback_server_url}/callbacks")
            print("  ✓ Cleared callback server store")
        except Exception as exc:
            print(f"  ⚠ Could not clear callback server: {exc}")
            if args.mode == "async":
                print("    Make sure callback_server.py is running!")

    # ── Sync load test ──────────────────────────────────────────────
    if args.mode in ("sync", "both"):
        print(f"\n⏳  Running sync load test ({args.requests} requests)...")
        t0 = time.time()
        sync_summary = await run_sync_load(
            args.base_url, args.requests, args.concurrency, args.iterations,
        )
        wall_time = time.time() - t0
        print_summary(sync_summary, f"SYNC  ({wall_time:.1f}s wall-clock)")

    # ── Async load test ─────────────────────────────────────────────
    if args.mode in ("async", "both"):
        print(f"\n⏳  Running async load test ({args.requests} requests)...")
        t0 = time.time()
        async_summary = await run_async_load(
            args.base_url, args.callback_url,
            args.requests, args.concurrency, args.iterations,
        )
        ack_wall_time = time.time() - t0
        print_summary(
            async_summary,
            f"ASYNC — Ack phase  ({ack_wall_time:.1f}s wall-clock)",
        )

        # Wait for callbacks to arrive
        if async_summary.successes > 0:
            print(f"  ⏳  Waiting for {async_summary.successes} callbacks "
                  f"(timeout {args.callback_timeout}s)...")
            cb_stats = await measure_callback_delivery(
                args.callback_server_url,
                async_summary.successes,
                timeout=args.callback_timeout,
            )
            total_wall = time.time() - t0
            print(f"\n{'='*60}")
            print(f"  ASYNC — Callback delivery")
            print(f"{'='*60}")
            print(f"  Expected:   {cb_stats['callbacks_expected']}")
            print(f"  Received:   {cb_stats['callbacks_received']}")
            print(f"  Wait time:  {cb_stats['wait_time_seconds']}s")
            print(f"  Total wall: {total_wall:.1f}s "
                  f"(ack + work + delivery)")
            print()

    print("✅  Done.\n")


if __name__ == "__main__":
    asyncio.run(main())
