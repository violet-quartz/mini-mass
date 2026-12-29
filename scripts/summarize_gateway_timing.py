"""Summarize one benchmark run from Gateway stdout, excluding warmup."""

import argparse
from collections import defaultdict
import json
import re
from statistics import quantiles


def summarize(lines):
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log")
    args = parser.parse_args()
    with open(args.log, encoding="utf-8") as lines:
        summarize(lines)
