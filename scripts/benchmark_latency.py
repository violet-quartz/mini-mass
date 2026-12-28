"""Run paired Engine/Gateway benchmarks sequentially and emit Markdown rows."""

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def measure(target, concurrency, requests, warmup):
    command = [
        sys.executable, "-m", "benchmarks.benchmark", "--url", target,
        "--concurrency", str(concurrency), "--num-requests", str(requests),
        "--warmup", str(warmup),
    ]
    output = subprocess.check_output(
        command, cwd=ROOT, text=True, env={**os.environ, "OUTPUT_TOKENS": "30"}
    )
    counts = re.search(r"Requests=(\d+)\s+Success=(\d+)\s+Failed=(\d+)", output)
    if not counts or int(counts[1]) != requests or int(counts[2]) + int(counts[3]) != requests:
        raise RuntimeError(output)
    values = [counts[2], counts[3]]
    for metric in ("TTFT", "ITL"):
        match = re.search(rf"{metric} \(n=\d+\)\s+P50=(\S+).*?P99=(\S+)", output)
        if not match:
            raise RuntimeError(output)
        values.extend(match.groups())
    return values


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--concurrency", nargs="+", type=int, default=[1, 5, 10, 50, 100])
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--start-round", type=int, default=1)
    parser.add_argument("--num-requests", type=int, default=1000)
    parser.add_argument("--warmup", type=float, default=10)
    args = parser.parse_args()
    if min(*args.concurrency, args.rounds, args.start_round, args.num_requests) < 1 or args.warmup < 0:
        parser.error("counts must be positive and warmup nonnegative")
    print("| 并发 | 轮次 | 路径 | 成功 | 失败 | TTFT P50 | TTFT P99 | ITL P50 | ITL P99 |")
    print("|---:|---:|---|---:|---:|---:|---:|---:|---:|", flush=True)
    for number in range(args.start_round, args.start_round + args.rounds):
        targets = ("engine", "gateway") if number % 2 else ("gateway", "engine")
        for concurrency in args.concurrency:
            for target in targets:
                values = measure(target, concurrency, args.num_requests, args.warmup)
                print(f"| {concurrency} | {number} | {target} | " + " | ".join(values) + " |", flush=True)
                if values[0] == "0":
                    raise SystemExit("All requests failed. Check services and quotas.")


if __name__ == "__main__":
    main()
