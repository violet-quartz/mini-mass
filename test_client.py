import argparse
import asyncio
import json
import time
from uuid import uuid4

import httpx


MOCK_ENGINE_URL = "http://127.0.0.1:8002/v1/chat/completions"
GATEWAY_URL = "http://127.0.0.1:8003/v1/chat/completions"
API_KEY = "sk-6z1tUajXsVssyZauoG9Bh8gf2qf2UdE0NWFFICkwNKg"
CASES = {
    "basic": {
        "headers": {"Authorization": f"Bearer {API_KEY}"},
        "body": {"max_tokens": 20},
    },
    "single-token": {
        "headers": {"Authorization": f"Bearer {API_KEY}"},
        "body": {"max_tokens": 1},
    },
    "usage": {
        "headers": {"Authorization": f"Bearer {API_KEY}"},
        "body": {
            "max_tokens": 20,
            "stream_options": {"include_usage": True},
        },
    },
    "continuous-usage": {
        "headers": {"Authorization": f"Bearer {API_KEY}"},
        "body": {
            "max_tokens": 20,
            "stream_options": {"include_usage": True, "continuous_usage_stats": True},
        },
    },
    "disconnect": {
        "headers": {"Authorization": f"Bearer {API_KEY}"},
        "body": {
            "max_tokens": 20,
            "stream_options": {"include_usage": True, "continuous_usage_stats": True},
        },
    },
    # 服务端和客户端的内核 TCP 缓冲区会先吸收大量 chunk。每个 chunk 只有约 200 字节，缓冲区能装下几千个，所以只是稍微读慢一点，根本看不到合并发生。
    "slow-reader": { # 同时设置 MOCK_TPOT_SECONDS=0.001， read_delay=51
        "headers": {"Authorization": f"Bearer {API_KEY}"},
        "body": {
            "max_tokens": 50_000,
            "stream_options": {"include_usage": True, "continuous_usage_stats": True},
        },
    },
    "engine-error": {
        "headers": {
            "Authorization": f"Bearer {API_KEY}",
            "X-Mock-Fault": "ENGINE_ERROR",
        },
        "body": {
            "max_tokens": 20,
            "stream_options": {"include_usage": True, "continuous_usage_stats": True},
        },
    },
    "engine-crash": {
        "headers": {
            "Authorization": f"Bearer {API_KEY}",
            "X-Mock-Fault": "ENGINE_CRASH",
        },
        "body": {
            "max_tokens": 20,
            "stream_options": {"include_usage": True, "continuous_usage_stats": True},
        },
    },
    "missing-api-key": {
        "body": {"max_tokens": 20},
    },
    "invalid-api-key": {
        "headers": {"Authorization": f"Bearer sk-1234567654321"},
        "body": {"max_tokens": 20},
    }
}


async def run_case(client: httpx.AsyncClient, url: str, case: str, read_delay: float):
    body = {
        "model": "Qwen3-8B",
        "messages": [{"role": "user", "content": "你好"}],
        "stream": True,
        **CASES[case]["body"],
    }
    timestamps = []
    contents = []
    chunk_cnt = 0

    headers = {
        "X-Request-ID": f"{case}-{uuid4().hex}",
        **CASES[case].get("headers", {}),
    }
    print(f"[{case}] client_request_id={headers['X-Request-ID']}", flush=True)

    start = time.monotonic_ns()
    try:
        async with client.stream(
            "POST", url, headers=headers, json=body
        ) as response:
            request_id = response.headers.get("X-Request-ID", "-")
            print(f"[{case}] request_id={request_id}", flush=True)
            if case == "engine-crash":
                response.raise_for_status()
            if case == "slow-reader":
                await asyncio.sleep(read_delay)
            async for line in response.aiter_lines():
                if line:
                    timestamps.append(time.monotonic_ns())
                    contents.append(line)
                    chunk_cnt += 1
                if case == "disconnect" and chunk_cnt == 5:
                    break
    except httpx.HTTPError as exc:
        elapsed_ms = (time.monotonic_ns() - start) / 1_000_000
        if case == "engine-crash":
            print(f"time_to_error={elapsed_ms:.3f} ms "
                  f"error={type(exc).__name__}: {exc}", flush=True)
        raise

    for i, c in enumerate(contents):
        if i == 0:
            print(f'timestamp: {timestamps[i]}, ttft = {timestamps[0] - start} ns, content={c}')
        else:
            print(f'timestamp: {timestamps[i]}, tpot = {timestamps[i] - timestamps[i - 1]} ns, content={c}')


async def main(url: str, selected_case: str, read_delay: float):
    cases = CASES if selected_case == "all" else (selected_case,)
    async with httpx.AsyncClient(
        timeout=httpx.Timeout(5.0, read=None)
    ) as client:
        for case in cases:
            await run_case(client, url, case, read_delay)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Mock Engine streaming test cases.")
    parser.add_argument("case", nargs="?", choices=("all", *CASES), default="all")
    parser.add_argument("--url", default=GATEWAY_URL)
    parser.add_argument("--read-delay", type=float, default=15, help="Slow-reader delay before reading.")
    args = parser.parse_args()
    if not 0 <= args.read_delay < float("inf"):
        parser.error("--read-delay must be a finite non-negative number")
    asyncio.run(main(args.url, args.case, args.read_delay))
