import argparse
import asyncio

import httpx

from test_client import GATEWAY_URL, run_case


async def print_status(response: httpx.Response):
    client_id = response.request.headers["X-Request-ID"]
    case = client_id.partition("-")[0]
    gateway_id = response.headers.get("X-Request-ID", "-")
    print(
        f"[{case}] client_request_id={client_id}, request_id={gateway_id}, HTTP {response.status_code}",
        flush=True,
    )


async def main(url: str, concurrency: int = 3, disconnect: int = 0):
    async with httpx.AsyncClient(
        limits=httpx.Limits(max_connections=concurrency),
        timeout=httpx.Timeout(5.0, read=None),
        event_hooks={"response": [print_status]},
    ) as client:
        await asyncio.gather(*(
            run_case(client, url, "disconnect" if i < disconnect else "continuous-usage", read_delay=0)
            for i in range(concurrency)
        ))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Send concurrent streaming requests to the Gateway.")
    parser.add_argument("--url", default=GATEWAY_URL)
    parser.add_argument("-n", "--concurrency", type=int, default=3, metavar="N",
                        help="Total concurrent requests (default: 3)")
    parser.add_argument("-m", "--disconnect", type=int, default=0, metavar="M",
                        help="Requests to close after 5 non-empty response lines (default: 0)")
    args = parser.parse_args()
    if args.concurrency < 1:
        parser.error("N must be at least 1")
    if not 0 <= args.disconnect <= args.concurrency:
        parser.error("M must satisfy 0 <= M <= N")
    asyncio.run(main(args.url, args.concurrency, args.disconnect))
