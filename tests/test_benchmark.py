import asyncio
from unittest.mock import patch

import httpx
import pytest

from benchmarks import benchmark as bench


TOKEN = 'data: {"choices":[{"delta":{"content":"Hi"}}]}\n\n'
DONE = "data: [DONE]\n\n"


async def request(body, status=200):
    def handle(req):
        if body is None:
            raise httpx.ReadTimeout("timeout")
        return httpx.Response(status, text=body)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        return await bench.send_request(client, 0, "1")


def test_output_intervals():
    stream = 'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n' + TOKEN
    stream += 'data: {"usage":{}}\n\n' + TOKEN + DONE
    with patch.object(bench, "time") as clock:
        clock.monotonic_ns.side_effect = [i * 1_000_000 for i in (0, 1, 3, 4, 8, 9)]
        assert asyncio.run(request(stream)) == bench.Latency(3, [5])


@pytest.mark.parametrize("body,status", [
    (TOKEN + DONE, 429), (TOKEN, 200), (DONE, 200), (None, 200),
    (TOKEN + 'data: {"error":{}}\n\n' + DONE, 200), ("data: bad\n\n", 200),
])
def test_failed_request(body, status):
    assert asyncio.run(request(body, status)) is None


def test_summary(capsys):
    bench.print_summary([bench.Latency(1, [3, 5]), None, bench.Latency(3, [7])])
    output = capsys.readouterr().out
    assert "Requests=3  Success=2  Failed=1" in output
    assert "TTFT (n=2)  P50=2.000 ms  P99=2.980 ms" in output
    assert "ITL (n=3)  P50=5.000 ms  P99=6.960 ms" in output


def test_shared_request_count(capsys):
    async def send(client, client_id, request_id, url):
        await asyncio.sleep(0)
        return bench.Latency(2, []) if request_id == "0" else None

    with patch.object(bench, "send_request", send):
        asyncio.run(bench.main(3, 10, 0))
    output = capsys.readouterr().out
    assert "Requests=10  Success=1  Failed=9" in output
    assert "TTFT (n=1)  P50=2.000 ms  P99=2.000 ms" in output
    assert "ITL (n=0)  P50=N/A  P99=N/A" in output


@pytest.mark.parametrize("target,port", [("engine", 8002), ("gateway", 8003)])
def test_local_targets(target, port):
    assert bench.resolve_url(target) == f"http://127.0.0.1:{port}/v1/chat/completions"


def test_custom_target(monkeypatch):
    url = bench.resolve_url("https://example.org/custom")
    monkeypatch.delenv("BENCHMARK_API_KEY", raising=False)

    def handle(req):
        assert str(req.url) == url
        assert "authorization" not in req.headers
        return httpx.Response(200, text=TOKEN + DONE)

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
            assert await bench.send_request(client, 0, "1", url) is not None

    asyncio.run(run())


def test_gateway_timing_summary(capsys):
    import json
    from scripts.summarize_gateway_timing import summarize

    def line(client_id, ms, status="success"):
        return json.dumps({
            "event": "gateway_request", "request_status": status,
            "client_request_id": client_id, "insert_ok": True,
            "timing_ms": {"gateway_ttft": ms, "settlement": None},
        })

    summarize(["INFO", line("client0-warmup", 200), line("client0-0", 1),
               line("client0-1", 3), line("client1-2", 10, "engine_error")])
    output = capsys.readouterr().out
    assert "Requests=3  Success=2  Failed=1" in output
    assert "| gateway_ttft | 2 | 2.000000 | 2.980000 |" in output
    assert "settlement" not in output
