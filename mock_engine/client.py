import asyncio
import time

import httpx


async def main(url):
    async with httpx.AsyncClient() as client:
        start = time.monotonic_ns()
        async with client.stream(
            method="POST",
            url=url,
            headers={"X-Request-ID": "debug-001"},
            json={
                "model": "Qwen3-8B",
                "messages": [{"role":"user", "content": "你好"}],
                "max_tokens": 20,
                "stream": True,
                "stream_options": {
                    "include_usage": True,
                    "continuous_usage_stats": True,
                }
            }
        ) as response:
            timestamps = []
            contents = []
            async for line in response.aiter_lines():
                if line:
                    timestamps.append(time.monotonic_ns())
                    contents.append(line)

        for i, c in enumerate(contents):
            if i == 0:
                print(f'timestamp: {timestamps[i]}, ttft = {timestamps[0] - start} ns, content={c}')
            else:
                print(f'timestamp: {timestamps[i]}, tpot = {timestamps[i] - timestamps[i - 1]} ns, content={c}')

if __name__ == "__main__":
    url = "http://127.0.0.1:8002/v1/chat/completions"
    asyncio.run(main(url))
    

                
                        
