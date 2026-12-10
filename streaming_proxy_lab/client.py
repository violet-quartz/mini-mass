import argparse
import asyncio
import json

import httpx
import time

async def main(url):
    async with httpx.AsyncClient() as client:
        start = time.monotonic_ns()
        async with client.stream(
            "GET",
            url
        ) as response:
            recv_timestamps = []
            latencies = []
            indices = []
            async for line in response.aiter_lines():
                if line.startswith("data: "):
                    now = time.monotonic_ns()
                    payload = json.loads(line[len("data: "):])
                    gen_timestamp = payload["timestamp_ns"]                    
                    recv_timestamps.append(now)
                    indices.append(payload["index"])
                    latencies.append(now - gen_timestamp)

            n = len(recv_timestamps)
            print(f"Time to first token: {recv_timestamps[0] - start} ns")
            for i in range(n):
                print(f"index={indices[i]}, event interval={recv_timestamps[i]-recv_timestamps[i-1] if i > 0 else ' --'} ns, generate_to_receive={latencies[i]} ns")
            assert indices == list(range(100))

if __name__ == "__main__":
    urls = {
        "direct": "http://127.0.0.1:8000/stream",
        "pull": "http://127.0.0.1:8001/proxy/pull",
        "queue": "http://127.0.0.1:8001/proxy/queue",
    }
    parser = argparse.ArgumentParser(description="Measure SSE streaming latency.")
    parser.add_argument(
        "mode",
        choices=tuple(urls),
        nargs="?",
        default="pull",
        help="streaming route to use (default: pull)",
    )
    args = parser.parse_args()
    asyncio.run(main(urls[args.mode]))
