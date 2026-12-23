import argparse
import asyncio

import httpx

from test_client import GATEWAY_URL, run_case


async def print_status(response: httpx.Response):
    request_id = response.request.headers["X-Request-ID"]
    print(f"[basic] request_id={request_id}, HTTP {response.status_code}", flush=True)


async def main(url: str):
    async with httpx.AsyncClient(
        timeout=httpx.Timeout(5.0, read=None),
        event_hooks={"response": [print_status]},
    ) as client:
        await asyncio.gather(*(run_case(client, url, "basic", read_delay=0) for _ in range(3)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Send three concurrent basic requests to the Gateway.")
    parser.add_argument("--url", default=GATEWAY_URL)
    asyncio.run(main(parser.parse_args().url))
