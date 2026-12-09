import asyncio
import json

import httpx
import time

async def main():
    async with httpx.AsyncClient() as client:
        async with client.stream(
            "GET",
            "http://127.0.0.1:8000/stream"
        ) as response:
            recv_timestamps = []
            latencies = []
            start = time.monotonic_ns()
            async for line in response.aiter_lines():
                if line.startswith("data: "):
                    now = time.monotonic_ns()
                    payload = json.loads(line[len("data: "):])
                    gen_timestamp = payload["timestamp_ns"]                    
                    recv_timestamps.append(now)
                    latencies.append(now - gen_timestamp)

            n = len(recv_timestamps)
            print(f"Time to first token: {recv_timestamps[0] - start} ns")
            for i in range(n):
                print(f"index={i}, event interval={recv_timestamps[i]-recv_timestamps[i-1] if i > 0 else ' --'} ns, generate_to_receive={latencies[i]} ns")


asyncio.run(main())