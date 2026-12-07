"""Client-observed inference measurements; target attainment stays separate."""

import math
import re
import statistics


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
        if attempted and elapsed_valid and len(token_counts) == accepted else None,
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


def compare_measurements(baseline, candidate, workload):
    """Report observed B minus A only for fully paired requests under the frozen matrix."""
    result = {"baseline": baseline["candidate_id"], "candidate": candidate["candidate_id"],
              "jobs": [baseline["job_id"], candidate["job_id"]], "cases": [],
              "status": "not_comparable", "reason": None}
    pair = (baseline, candidate)
    if any(item["gates"].get("quality") is not True for item in pair):
        return {**result, "reason": "quality_gate_failed"}
    if baseline.get("metrics_protocol") != candidate.get("metrics_protocol"):
        return {**result, "reason": "metrics_protocol_mismatch"}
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
        comparisons.append(row)
    return {**result, "status": "paired_observation", "cases": comparisons}
