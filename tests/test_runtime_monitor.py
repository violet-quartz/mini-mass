import asyncio
import json

from runtime_monitor import runtime_monitor
from scripts.summarize_gateway_timing import read_window, summarize_runtime


def test_runtime_monitor(monkeypatch, capsys):
    async def run():
        async with runtime_monitor("gateway"):
            await asyncio.sleep(1.15)
    monkeypatch.setenv("BENCHMARK_MONITOR", "1")
    asyncio.run(run())
    row = json.loads(capsys.readouterr().out.splitlines()[0])
    assert row["service"] == "gateway"
    assert row["cpu_pct"] >= 0
    assert row["lag_max_ms"] >= row["lag_p99_ms"] >= 0


def test_window_filter(tmp_path, capsys):
    client = tmp_path / "client.log"
    client.write_text("WindowMs=1500..3500\n")
    log = tmp_path / "gateway.log"
    log.write_text("".join(json.dumps({
        "event": "runtime", "service": "gateway", "end_ms": end,
        "duration_ms": 1000, "cpu_pct": cpu, "lag_p99_ms": 2, "lag_max_ms": 5,
    }) + "\n" for end, cpu in [(2000, 99), (3000, 60), (4000, 10)]))
    summarize_runtime(log, read_window(client))
    assert "samples=1 CPU_mean=60.00%" in capsys.readouterr().out
