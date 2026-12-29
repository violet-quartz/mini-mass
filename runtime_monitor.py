"""Opt-in per-process CPU and event-loop samples for local experiments."""

import asyncio
from contextlib import asynccontextmanager
import json
import os
from statistics import quantiles
import time


def monitoring_enabled():
    return os.getenv("BENCHMARK_MONITOR") == "1"


async def sample_runtime(service: str):
    loop = asyncio.get_running_loop()
    started = loop.time()
    cpu = time.process_time()
    lags = []
    while True:
        deadline = loop.time() + 0.01
        await asyncio.sleep(0.01)
        now = loop.time()
        lags.append(max(0, now - deadline) * 1000)
        elapsed = now - started
        if elapsed < 1:
            continue
        current = time.process_time()
        p99 = quantiles(lags, n=100, method="inclusive")[-1] if len(lags) > 1 else lags[0]
        print(json.dumps({
            "event": "runtime", "service": service, "pid": os.getpid(),
            "end_ms": time.time_ns() // 1_000_000, "duration_ms": round(elapsed * 1000, 3),
            "cpu_pct": round(100 * (current - cpu) / elapsed, 2),
            "lag_samples": len(lags), "lag_p99_ms": round(p99, 3),
            "lag_max_ms": round(max(lags), 3),
        }), flush=True)
        started, cpu = now, current
        lags.clear()


@asynccontextmanager
async def runtime_monitor(service: str):
    if not monitoring_enabled():
        yield
        return
    task = asyncio.create_task(sample_runtime(service))
    try:
        yield
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
