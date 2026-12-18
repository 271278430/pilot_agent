"""Summarize GPU events from an existing PyTorch/Chrome trace without running a workload."""

import argparse
import gzip
import json
import math
import os
import stat
from pathlib import Path

MAX_TRACE_BYTES = 16 * 1024 * 1024
MAX_EVENTS = 100_000
MAX_GROUPS = 4096
GPU_CATEGORIES = {"kernel", "gpu_memcpy", "gpu_memset"}


class TraceEvidenceError(ValueError):
    def __init__(self, code, message, limit=None):
        super().__init__(message)
        self.diagnostic = {"code": code}
        if limit is not None:
            self.diagnostic["limit"] = limit


def trace_bytes(path, limit):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not 0 < info.st_size <= limit:
        raise ValueError("Trace file is outside the admitted scope")
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0))
    with os.fdopen(fd, "rb") as stream:
        if not os.path.samestat(info, os.fstat(stream.fileno())):
            raise ValueError("Trace file changed")
        content = stream.read(limit + 1)
    if len(content) != info.st_size:
        raise ValueError("Trace size changed")
    return content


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
    return summarize_document(document, top)


def summarize_document(document, top):
    events = document.get("traceEvents") if isinstance(document, dict) else None
    if not isinstance(events, list):
        raise TraceEvidenceError("missing_events", "Trace events are missing")
    if len(events) > MAX_EVENTS:
        raise TraceEvidenceError("event_limit", "Trace exceeds the event limit", MAX_EVENTS)
    result = gpu_ranking(events, top)
    shapes = observed_operator_shapes(events, {r["name"] for r in result["top"] if r["category"] == "kernel"})
    if shapes:
        result["operator_shapes"] = shapes
    return result


def gpu_ranking(events, top, *, name_limit=512, group_name_bytes=None):
    totals = {}
    skipped = 0
    names_size = 0
    for event in events:
        if (not isinstance(event, dict) or not isinstance(event.get("cat"), str)
                or event["cat"] not in GPU_CATEGORIES or event.get("ph") != "X"):
            continue
        name, duration, category = event.get("name"), event.get("dur"), event["cat"]
        if (not isinstance(name, str) or not name.strip() or len(name) > name_limit
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in name)
                or type(duration) not in {int, float} or not 0 < duration <= 1e15):
            skipped += 1
            continue
        key = (category, name)
        if key not in totals:
            if len(totals) >= MAX_GROUPS:
                raise TraceEvidenceError("group_limit", "Trace exceeds the distinct kernel limit", MAX_GROUPS)
            if group_name_bytes is not None:
                names_size += len(name.encode("utf-8"))
                if names_size > group_name_bytes:
                    raise TraceEvidenceError("group_name_limit", "Trace exceeds the kernel name byte budget", group_name_bytes)
            totals[key] = {"category": category, "name": name, "count": 0, "total_us": 0.0}
        row = totals[key]
        row["count"] += 1
        row["total_us"] += duration
        if not math.isfinite(row["total_us"]):
            raise ValueError("Trace duration is out of range")
    if not totals:
        raise TraceEvidenceError("no_gpu_events", "No valid GPU duration events in trace")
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


def observed_operator_shapes(events, kernels):
    operators, ambiguous, rows = {}, set(), {}
    for event in events:
        if not isinstance(event, dict) or event.get("cat") != "cpu_op" or event.get("ph") != "X":
            continue
        args = event.get("args")
        if not isinstance(args, dict):
            continue
        link, dims, types = (args.get(k) for k in ("External id", "Input Dims", "Input type"))
        if (type(link) is not int or not 0 < link < 2**63 or not isinstance(dims, list) or not 0 < len(dims) <= 16
                or not isinstance(types, list) or len(types) != len(dims) or not isinstance(event.get("name"), str)
                or not 0 < len(event["name"]) <= 180 or not event["name"].isprintable()
                or not all(isinstance(d, list) and len(d) <= 8 and all(type(i) is int and 0 <= i < 2**31 for i in d) for d in dims)
                or not all(isinstance(t, str) and 0 < len(t) <= 60 and t.isprintable() for t in types)):
            continue
        if link in operators:
            ambiguous.add(link)
        operators[link] = (event["name"], dims, types)
    for event in events:
        if (not isinstance(event, dict) or event.get("cat") != "kernel" or event.get("ph") != "X"
                or not isinstance(event.get("name"), str) or event["name"] not in kernels):
            continue
        args = event.get("args")
        link = args.get("External id") if isinstance(args, dict) else None
        if type(link) is int and link in operators and link not in ambiguous:
            name, dims, types = operators[link]
            entry = {"kernel": event["name"], "operator": name, "input_shapes": dims, "input_dtypes": types}
            rows[json.dumps(entry, sort_keys=True)] = entry
            if len(rows) >= 16:
                break
    return list(rows.values())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", help="Existing local .json or .json.gz trace")
    parser.add_argument("--top", type=int)
    parser.add_argument("--service-ranking", action="store_true", help="Replay bounded service GPU duration ranking without source attribution")
    args = parser.parse_args()
    try:
        if args.service_ranking:
            from .stream_trace import offline_ranking

            result = offline_ranking(Path(args.trace), 10 if args.top is None else args.top)
        else:
            result = summarize_trace(args.trace, 20 if args.top is None else args.top)
        print(json.dumps(result, ensure_ascii=False, indent=2))
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
