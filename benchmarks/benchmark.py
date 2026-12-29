import argparse
import asyncio
from collections.abc import Iterator
import json
import os
import time
from dataclasses import dataclass
from statistics import quantiles

import httpx

from gateway.request_record import has_output

MOCK_INPUT = "你好" * 1000

ENGINE_URL = "http://127.0.0.1:8002/v1/chat/completions"
GATEWAY_URL = "http://127.0.0.1:8003/v1/chat/completions"
API_KEY = "sk-6z1tUajXsVssyZauoG9Bh8gf2qf2UdE0NWFFICkwNKg"
MAX_TOKENS = int(os.getenv("OUTPUT_TOKENS", "30"))


def resolve_url(value: str) -> str:
    if value == "engine":
        return ENGINE_URL
    if value == "gateway":
        return GATEWAY_URL
    try:
        url = httpx.URL(value)
    except httpx.InvalidURL as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    if url.scheme not in ("http", "https") or not url.host:
        raise argparse.ArgumentTypeError("expected engine, gateway or a full HTTP(S) URL")
    return value


@dataclass
class Latency:
    ttft_ms: float
    itl_ms: list[float]


async def send_request(
    client: httpx.AsyncClient, client_id: int, request_id: str, url: str = ENGINE_URL
) -> Latency | None:
    headers = {
        "X-Request-ID": f"client{client_id}-{request_id}"
    }
    key = API_KEY if url in (ENGINE_URL, GATEWAY_URL) else os.getenv("BENCHMARK_API_KEY")
    if key:
        headers["Authorization"] = f"Bearer {key}"
    body = {
        "model": "Qwen3-8B",
        "messages": [{"role": "user", "content": MOCK_INPUT}],
        "stream": True,
        "max_tokens": MAX_TOKENS,
        "stream_options": {"include_usage": True, "continuous_usage_stats": True}
    }
    timestamps = []
    done = False
    start = time.monotonic_ns()
    try:
        async with client.stream("POST", url, headers=headers, json=body) as response:
            response.raise_for_status()
            async for line in response.aiter_lines():
                if done or not line.startswith("data:"):
                    continue
                received = time.monotonic_ns()
                content = line[5:].strip()
                if content == "[DONE]":
                    # Consume the HTTP terminator so HTTPX can reuse the connection.
                    done = True
                    continue
                event = json.loads(content)
                if not isinstance(event, dict) or "error" in event:
                    return None
                if has_output(event):
                    timestamps.append(received)
    except (httpx.HTTPError, json.JSONDecodeError):
        return None

    if not done or not timestamps:
        return None
    return Latency(
        ttft_ms=(timestamps[0] - start) / 1_000_000,
        itl_ms=[(b - a) / 1_000_000 for a, b in zip(timestamps, timestamps[1:])],
    )


async def benchmark(
    client_id: int,
    warmup_seconds: float,
    barrier: asyncio.Barrier,
    request_ids: Iterator[int],
    url: str,
) -> tuple[int, int, list[Latency | None]]:
    results = []
    async with httpx.AsyncClient(timeout=httpx.Timeout(5.0, read=60.0)) as client:
        warmup_end = time.monotonic() + warmup_seconds
        while time.monotonic() < warmup_end:
            await send_request(client, client_id, "warmup", url)

        await barrier.wait()
        start_ms = time.time_ns() // 1_000_000
        for request_id in request_ids:
            results.append(await send_request(client, client_id, str(request_id), url))
        end_ms = time.time_ns() // 1_000_000
    return start_ms, end_ms, results


def print_latency(name: str, samples: list[float]):
    if not samples:
        print(f"{name} (n=0)  P50=N/A  P99=N/A")
        return
    if len(samples) == 1:
        p50 = p99 = samples[0]
    else:
        cuts = quantiles(samples, n=100, method="inclusive")
        p50, p99 = cuts[49], cuts[98]
    print(f"{name} (n={len(samples)})  P50={p50:.3f} ms  P99={p99:.3f} ms")


def print_summary(results: list[Latency | None]):
    successes = [result for result in results if result is not None]
    print(f"Requests={len(results)}  Success={len(successes)}  Failed={len(results) - len(successes)}")
    print_latency("TTFT", [result.ttft_ms for result in successes])
    print_latency("ITL", [interval for result in successes for interval in result.itl_ms])


async def main(concurrency: int, num_requests: int = 1000, warmup: float = 10, url: str = ENGINE_URL):
    if concurrency < 1 or num_requests < 1 or warmup < 0:
        raise ValueError("concurrency and num_requests must be positive, warmup must be nonnegative")
    request_ids = iter(range(num_requests))
    barrier = asyncio.Barrier(concurrency)
    async with asyncio.TaskGroup() as tg:
        tasks = [
            tg.create_task(benchmark(i, warmup, barrier, request_ids, url))
            for i in range(concurrency)
        ]
    starts, ends, batches = zip(*(task.result() for task in tasks))
    print(f"WindowMs={min(starts)}..{max(ends)}")
    print_summary([result for batch in batches for result in batch])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--concurrency", type=int, required=True)
    parser.add_argument("--num-requests", type=int, default=1000)
    parser.add_argument("--warmup", type=float, default=10)
    parser.add_argument(
        "--url", type=resolve_url, default="engine",
        help="engine (default), gateway, or a full HTTP(S) endpoint URL",
    )
    args = parser.parse_args()
    asyncio.run(main(args.concurrency, args.num_requests, args.warmup, args.url))
