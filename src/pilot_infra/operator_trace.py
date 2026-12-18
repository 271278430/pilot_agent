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
KERNEL_CHECK = "Profile a known compute operator on the same image and GPU. Check for a device kernel duration and a matching correlation ID before repeating the service profile."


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


def summarize_document(document, top, *, activity=None):
    events = document.get("traceEvents") if isinstance(document, dict) else None
    if not isinstance(events, list):
        raise TraceEvidenceError("missing_events", "Trace events are missing")
    if len(events) > MAX_EVENTS:
        raise TraceEvidenceError("event_limit", "Trace exceeds the event limit", MAX_EVENTS)
    if activity is not None:
        info = document.get("distributedInfo")
        if "distributedInfo" in document:
            for key in ("rank", "world_size"):
                value = info.get(key) if isinstance(info, dict) else None
                activity[key] = value if type(value) is int and 0 <= value <= 2**31 else None
    result = gpu_ranking(events, top, activity=activity)
    shapes = observed_operator_shapes(events, {r["name"] for r in result["top"] if r["category"] == "kernel"})
    if shapes:
        result["operator_shapes"] = shapes
    return result


def activity_counts():
    return dict.fromkeys(("cpu_ops", "runtime_calls", "driver_calls", "host_kernel_launches", "user_annotations", "gpu_annotations", "transfers"), 0)


def observe_host_event(activity, category, name):
    if category == "cpu_op":
        activity["cpu_ops"] += 1
    elif category in {"cuda_runtime", "privateuse1_runtime", "hip_runtime", "cuda_driver", "privateuse1_driver", "hip_driver"}:
        activity["runtime_calls" if category.endswith("_runtime") else "driver_calls"] += 1
        if isinstance(name, str) and name.startswith(("musaLaunchKernel", "cudaLaunchKernel", "cuLaunchKernel", "hipLaunchKernel")):
            activity["host_kernel_launches"] += 1
    elif category in {"user_annotation", "gpu_user_annotation"}:
        activity["gpu_annotations" if category == "gpu_user_annotation" else "user_annotations"] += 1


def kernel_coverage(traces, expected):
    ranks = []
    for trace in traces:
        summary = trace.get("summary") or {}
        activity = trace.get("activity") or {}
        rank, world = activity.get("rank"), activity.get("world_size")
        if expected == 1 and len(traces) == 1 and "rank" not in activity and "world_size" not in activity:
            rank, world = 0, 1
        bound = type(rank) is int and type(world) is int and world == expected and 0 <= rank < expected
        count = summary.get("kernel_events")
        ranks.append({"file": trace.get("file"), "rank": rank if bound else None,
                      "kernel_events": count if type(count) is int and count >= 0 else None})
    complete = type(expected) is int and 1 <= expected <= 8 and len(ranks) == expected and {r["rank"] for r in ranks} == set(range(expected))
    result = {"expected_ranks": expected, "ranks": ranks}
    if not complete:
        return {**result, "status": "rank_coverage_unverified", "next_step": "verify_rank_metadata"}
    if not all(r["kernel_events"] for r in ranks):
        return {**result, "status": "compute_kernels_missing", "next_step": "profile_known_device_kernel", "next_action": KERNEL_CHECK}
    return {**result, "status": "compute_kernels_observed"}


def gpu_ranking(events, top, *, name_limit=512, group_name_bytes=None, activity=None):
    totals = {}
    skipped = 0
    names_size = 0
    for event in events:
        if not isinstance(event, dict) or not isinstance(event.get("cat"), str) or event.get("ph") != "X":
            continue
        name, duration, category = event.get("name"), event.get("dur"), event["cat"]
        if category not in GPU_CATEGORIES:
            if activity is not None:
                observe_host_event(activity, category, name)
            continue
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
        if activity is not None and category != "kernel":
            activity["transfers"] += 1
        row["count"] += 1
        row["total_us"] += duration
        if not math.isfinite(row["total_us"]):
            raise ValueError("Trace duration is out of range")
    if not totals and (activity is None or skipped or not any(activity.get(key) for key in ("cpu_ops", "runtime_calls", "driver_calls", "user_annotations", "gpu_annotations"))):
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
