"""Summarize GPU events from an existing PyTorch/Chrome trace without running a workload."""

import argparse
import gzip
import json
import math
from pathlib import Path

MAX_TRACE_BYTES = 16 * 1024 * 1024
MAX_EVENTS = 100_000
MAX_GROUPS = 4096
GPU_CATEGORIES = {"kernel", "gpu_memcpy", "gpu_memset"}


def summarize_trace(path, top=20):
    """Return summed event durations, not GPU utilization or critical-path time."""
    if type(top) is not int or not 1 <= top <= 100:
        raise ValueError("top must be between 1 and 100")
    path = Path(path)
    opener = gzip.open if path.suffix.lower() == ".gz" else open
    try:
        with opener(path, "rb") as source:
            raw = source.read(MAX_TRACE_BYTES + 1)
    except (OSError, EOFError) as exc:
        raise ValueError("Trace cannot be read") from exc
    if len(raw) > MAX_TRACE_BYTES:
        raise ValueError("Trace exceeds the uncompressed size limit")
    try:
        document = json.loads(raw)
    except (ValueError, RecursionError) as exc:
        raise ValueError("Trace is not valid JSON") from exc
    events = document.get("traceEvents") if isinstance(document, dict) else None
    if not isinstance(events, list) or len(events) > MAX_EVENTS:
        raise ValueError("Trace events are missing or exceed the event limit")
    totals = {}
    skipped = 0
    for event in events:
        if (not isinstance(event, dict) or not isinstance(event.get("cat"), str)
                or event["cat"] not in GPU_CATEGORIES or event.get("ph") != "X"):
            continue
        name, duration, category = event.get("name"), event.get("dur"), event["cat"]
        if (not isinstance(name, str) or not name.strip() or len(name) > 512
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in name)
                or type(duration) not in {int, float} or not 0 < duration <= 1e15):
            skipped += 1
            continue
        key = (category, name)
        if key not in totals:
            if len(totals) >= MAX_GROUPS:
                raise ValueError("Trace exceeds the distinct kernel limit")
            totals[key] = {"category": category, "name": name, "count": 0, "total_us": 0.0}
        row = totals[key]
        row["count"] += 1
        row["total_us"] += duration
        if not math.isfinite(row["total_us"]):
            raise ValueError("Trace duration is out of range")
    if not totals:
        raise ValueError("No valid GPU duration events in trace")
    total = math.fsum(row["total_us"] for row in totals.values())
    if not math.isfinite(total):
        raise ValueError("Trace duration is out of range")
    rows = sorted(totals.values(), key=lambda row: (-row["total_us"], row["category"], row["name"]))
    for row in rows:
        row["mean_us"] = row["total_us"] / row["count"]
        row["share_percent"] = 100 * (row["total_us"] / total)
    return {"protocol": "pilot-gpu-trace-summary-v1", "event_duration_us": total,
            "kernel_events": sum(row["count"] for row in rows if row["category"] == "kernel"),
            "distinct_groups": len(rows), "invalid_gpu_events": skipped, "top": rows[:top],
            "limitation": "Durations can overlap across streams; their sum is not wall time or utilization."}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", help="Existing local .json or .json.gz trace")
    parser.add_argument("--top", type=int, default=20)
    args = parser.parse_args()
    try:
        print(json.dumps(summarize_trace(args.trace, args.top), ensure_ascii=False, indent=2))
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
