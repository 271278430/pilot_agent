"""Client-observed inference measurements; target attainment stays separate."""

import math
import re
import statistics

from . import benchmark


def percentile(values, fraction):
    values = sorted(values)
    if not values:
        return None
    return values[min(len(values) - 1, math.ceil((len(values) - 1) * fraction))]


def samples(rows, key):
    return [
        row[key] for row in rows
        if type(row.get(key)) in {int, float} and math.isfinite(row[key]) and row[key] >= 0
    ]


def summarize(rows, elapsed_seconds, *, ttft_slo_ms=None):
    successful = [row for row in rows if row.get("ok") is True]
    attempted, accepted = len(rows), len(successful)
    ttft = samples(successful, "ttft_ms")
    latency = samples(successful, "latency_ms")
    tpot = samples(successful, "tpot_estimate_ms")
    token_counts = [
        row["output_tokens"] for row in successful
        if type(row.get("output_tokens")) is int and row["output_tokens"] >= 0
    ]
    elapsed_valid = type(elapsed_seconds) in {int, float} and math.isfinite(elapsed_seconds) and elapsed_seconds > 0
    result = {
        "attempted": attempted,
        "successful": accepted,
        "failed": attempted - accepted,
        "failure_rate": (attempted - accepted) / attempted if attempted else None,
        "elapsed_seconds": elapsed_seconds,
        "requests_per_second": accepted / elapsed_seconds if elapsed_valid else None,
        "output_tokens_per_second": sum(token_counts) / elapsed_seconds
        if accepted and elapsed_valid and len(token_counts) == accepted else None,
        "ttft_p50_ms": statistics.median(ttft) if ttft else None,
        "ttft_p95_ms": percentile(ttft, .95),
        "ttft_p99_ms": percentile(ttft, .99),
        "latency_p50_ms": statistics.median(latency) if latency else None,
        "latency_p95_ms": percentile(latency, .95),
        "latency_p99_ms": percentile(latency, .99),
        "tpot_estimate_p50_ms": statistics.median(tpot) if tpot else None,
        "tpot_estimate_p95_ms": percentile(tpot, .95),
        "metric_samples": {"ttft": len(ttft), "latency": len(latency), "tpot_estimate": len(tpot)},
        "timing_scope": "client_stream; TPOT estimates use content-chunk timestamps, not per-token ITL",
    }
    if ttft_slo_ms is not None:
        met = sum(value <= ttft_slo_ms for value in ttft)
        result["ttft_goodput"] = {
            "ttft_slo_ms": ttft_slo_ms,
            "met": met,
            "exceeded": len(ttft) - met,
            "unmeasured": accepted - len(ttft),
            "failed": attempted - accepted,
            "requests_per_second": met / elapsed_seconds
            if attempted and elapsed_valid and len(ttft) == accepted else None,
        }
    return result


def preferred_measurement(metric, pair):
    if pair["baseline"] == pair["candidate"]:
        return None
    candidate_lower = pair["candidate"] < pair["baseline"]
    return "candidate" if candidate_lower == (metric != "output_tokens_per_second") else "baseline"


def allocated_gpu_count(identity, gpu_ids):
    if (type(identity) is not dict or identity.get("passed") is not True or identity.get("runtime") not in ("docker", "remote-docker")
            or type(identity.get("checks")) is not dict or identity["checks"].get("devices") is not True
            or type(gpu_ids) is not list or not 1 <= len(gpu_ids) <= 8 or any(type(i) is not int or i < 0 for i in gpu_ids)
            or len(set(gpu_ids)) != len(gpu_ids)):
        return None
    if identity["runtime"] == "remote-docker":
        observed = identity.get("gpu_ids")
        if type(observed) is not list or any(type(i) is not int for i in observed) or observed != gpu_ids:
            return None
    return len(gpu_ids)


def gpu_seconds_per_success(case, count):
    """Wall-clock allocation during the measured workload, independent of device utilization."""
    successes, elapsed = case.get("successful"), case.get("elapsed_seconds")
    if (type(count) is not int or not 1 <= count <= 8 or type(successes) is not int or successes <= 0 or type(elapsed) not in (int, float)
            or not math.isfinite(elapsed) or elapsed <= 0):
        return None
    cost = count * (elapsed / successes)
    return cost if math.isfinite(cost) else None


def target_assessment(cases, complete, ttft_slo_ms):
    if ttft_slo_ms is None:
        return {"status": "inconclusive", "configured": False, "ttft_slo_ms": None,
                "reason": "未设置性能目标；仅报告测试完整性与测量值。"}
    def met(case):
        attempted = case.get("attempted")
        p95 = case.get("ttft_p95_ms")
        return (
            type(attempted) is int and attempted > 0
            and attempted == case.get("successful") == (case.get("metric_samples") or {}).get("ttft")
            and type(p95) in {int, float} and math.isfinite(p95) and 0 <= p95 <= ttft_slo_ms
        )

    status = "passed" if complete and cases and all(met(case) for case in cases) else "failed"
    return {"status": status, "configured": True, "ttft_slo_ms": ttft_slo_ms,
            "reason": "按全部负载组的TTFT P95判断；失败请求或不完整测量不能通过。"}


def _measured_goodput(case, target, count):
    """Recompute from the frozen timed batch, excluding warmup and requiring its original SLO."""
    raw, elapsed, saved = case.get("rows"), case.get("elapsed_seconds"), case.get("ttft_goodput")
    if (type(target) not in (int, float) or not 0 < target <= 600000 or type(raw) is not list
            or len(raw) != count or not all(type(r) is dict and r.get("ok") is True for r in raw)
            or type(elapsed) not in (int, float) or not math.isfinite(elapsed) or elapsed <= 0 or type(saved) is not dict
            or type(saved.get("ttft_slo_ms")) not in (int, float) or saved["ttft_slo_ms"] != target):
        return None
    timings = samples(raw, "ttft_ms")
    if len(timings) != count:
        return None
    met = sum(value <= target for value in timings)
    rate = met / elapsed
    if (not math.isfinite(rate) or any(type(saved.get(k)) is not int or saved[k] != v for k, v in (
            ("met", met), ("exceeded", count - met), ("unmeasured", 0), ("failed", 0)))
            or type(saved.get("requests_per_second")) not in (int, float) or saved["requests_per_second"] != rate):
        return None
    return met, rate


def compare_measurements(baseline, candidate, workload, *, ttft_slo_ms=None, gpu_ids=None):
    """Report observed B minus A only for fully paired requests under the frozen matrix."""
    result = {"baseline": baseline["candidate_id"], "candidate": candidate["candidate_id"],
              "jobs": [baseline["job_id"], candidate["job_id"]], "cases": [],
              "status": "not_comparable", "reason": None}
    pair = (baseline, candidate)
    gpu_counts = [allocated_gpu_count(item.get("identity"), gpu_ids) if item["gates"].get("identity") is True else None for item in pair]
    if any(item["gates"].get("quality") is not True for item in pair):
        return {**result, "reason": "quality_gate_failed"}
    quality = benchmark.quality_scope(workload) if workload.get("quality_cases") else None
    if any(item.get("quality_set") != quality for item in pair):
        return {**result, "reason": "quality_set_mismatch"}
    if baseline.get("metrics_protocol") != candidate.get("metrics_protocol"):
        return {**result, "reason": "metrics_protocol_mismatch"}
    precise = baseline.get("metrics_protocol") == benchmark.PRECISE_METRICS
    if not precise and any(benchmark.has_precise_timing(item) for item in pair):
        return {**result, "reason": "incomplete_measurements"}
    if precise:
        try:
            for item in pair:
                benchmark.batch_concurrency(item, workload)
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            return {**result, "reason": str(exc) if isinstance(exc, ValueError) else "incomplete_measurements"}
        if baseline["client_clock_id"] == candidate["client_clock_id"] or baseline["job_id"] == candidate["job_id"]:
            return {**result, "reason": "reused_evidence"}
    matrix = [(length, concurrency) for length in workload["input_lengths"] for concurrency in workload["concurrency"]]
    count = workload["requests_per_case"]
    indexed = []
    for item in pair:
        cases = item.get("cases") or []
        table = {(row.get("input_length"), row.get("concurrency")): row for row in cases}
        if len(cases) != len(table) or set(table) != set(matrix):
            return {**result, "reason": "workload_matrix_mismatch"}
        indexed.append(table)
    comparisons = []
    for key in matrix:
        a, b = (table[key] for table in indexed)
        hashes = a.get("input_payload_digests")
        if (not isinstance(hashes, list) or len(hashes) != count or hashes != b.get("input_payload_digests")
                or any(not isinstance(h, str) or not re.fullmatch(r"[0-9a-f]{64}", h) for h in hashes)):
            return {**result, "reason": "unmatched_input_payloads"}
        row = {"input_length": key[0], "concurrency": key[1], "requests": count}
        for entry in (a, b):
            if (entry.get("attempted") != count or entry.get("successful") != count
                    or (entry.get("metric_samples") or {}).get("ttft") != count):
                return {**result, "reason": "incomplete_measurements"}
        for metric in ("ttft_p95_ms", "output_tokens_per_second"):
            values = [entry.get(metric) for entry in (a, b)]
            if any(type(v) not in {int, float} or not math.isfinite(v) or v < 0 for v in values):
                return {**result, "reason": "missing_metric"}
            first, second = values
            row[metric] = {"baseline": first, "candidate": second, "delta": second - first}
        costs = [gpu_seconds_per_success(case, n) for case, n in zip((a, b), gpu_counts, strict=True)]
        if all(cost is not None for cost in costs):
            row["allocated_gpu_count"] = gpu_counts[0]
            row["gpu_seconds_per_success"] = {"baseline": costs[0], "candidate": costs[1], "delta": costs[1] - costs[0]}
        if ttft_slo_ms is not None:
            before, after = (_measured_goodput(entry, ttft_slo_ms, count) for entry in (a, b))
            if before is None or after is None:
                return {**result, "reason": "ttft_goodput_unconfirmed"}
            row["ttft_goodput"] = {"ttft_slo_ms": ttft_slo_ms, "met": {"baseline": before[0], "candidate": after[0]},
                                  "requests_per_second": {"baseline": before[1], "candidate": after[1], "delta": after[1] - before[1]}}
        comparisons.append(row)
    return {**result, "status": "paired_observation", "cases": comparisons, "concurrency_verified": precise}
