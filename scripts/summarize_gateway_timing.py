"""Summarize one benchmark run from Gateway stdout, excluding warmup."""

import argparse
from collections import defaultdict
import json
import re
from statistics import quantiles


def summarize(lines, window=None):
    samples = defaultdict(list)
    total = success = failed_inserts = 0
    for line in lines:
        if not line.startswith("{"):
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(row, dict) or row.get("event") != "gateway_request":
            continue
        if not re.fullmatch(r"client\d+-\d+", row.get("client_request_id") or ""):
            continue
        if window and not window[0] <= row["start_at"] <= window[1]:
            continue
        total += 1
        failed_inserts += not row["insert_ok"]
        if row["request_status"] != "success":
            continue
        success += 1
        for name, value in row["timing_ms"].items():
            if value is not None:
                samples[name].append(value)
    print(f"Requests={total}  Success={success}  Failed={total-success}  InsertFailed={failed_inserts}")
    print("| Stage | n | P50 (ms) | P99 (ms) |")
    print("|---|---:|---:|---:|")
    for name, values in samples.items():
        cuts = quantiles(values, n=100, method="inclusive") if len(values) > 1 else values
        print(f"| {name} | {len(values)} | {cuts[len(cuts)//2]:.6f} | {cuts[-1]:.6f} |")


def read_window(path):
    with open(path, encoding="utf-8") as log:
        matches = re.findall(r"WindowMs=(\d+)\.\.(\d+)", log.read())
    if len(matches) != 1:
        raise ValueError("Expected one benchmark run with WindowMs")
    return tuple(map(int, matches[0]))


def summarize_runtime(path, window):
    rows = []
    with open(path, encoding="utf-8") as log:
        for line in log:
            if not line.startswith('{"event": "runtime"'):
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if window and (row["end_ms"] - row["duration_ms"] < window[0]
                           or row["end_ms"] > window[1]):
                continue
            rows.append(row)
    if not rows:
        print(f"{path}: no complete runtime samples")
        return
    duration = sum(r["duration_ms"] for r in rows)
    cpu = sum(r["cpu_pct"] * r["duration_ms"] for r in rows) / duration
    print(f"{rows[0]['service']} samples={len(rows)} CPU_mean={cpu:.2f}% "
          f"CPU_peak={max(r['cpu_pct'] for r in rows):.2f}% "
          f"worst_window_p99={max(r['lag_p99_ms'] for r in rows):.3f} ms "
          f"lag_max={max(r['lag_max_ms'] for r in rows):.3f} ms")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log")
    parser.add_argument("--engine")
    parser.add_argument("--client", help="single benchmark stdout file containing WindowMs")
    args = parser.parse_args()
    window = read_window(args.client) if args.client else None
    with open(args.log, encoding="utf-8") as lines:
        summarize(lines, window)
    if window or args.engine:
        summarize_runtime(args.log, window)
        if args.engine:
            summarize_runtime(args.engine, window)
