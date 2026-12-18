"""Frozen synthetic input policy shared across candidates and engine protocols."""

import hashlib
import json
import math
import random
import re
from collections import Counter
from pathlib import Path

from .inference_stream import GenerationStream
from .store import digest

PRECISE_METRICS = "pilot-client-inference-metrics-v4"
LEGACY_METRICS = "pilot-client-inference-metrics-v3"


def quality_scope(workload):
    cases = workload.get("quality_cases")
    if cases is None:
        return {"quality_scope": "four_smoke_prompts"}
    return {"quality_scope": "frozen_exact_chat_v1", "quality_set_sha256": digest(cases), "quality_case_count": len(cases)}


def quality_protocol(workload, engine):
    quality = "pilot-quality-exact-v1" if workload.get("quality_cases") else "pilot-quality-smoke-v2"
    return quality + "+" + ("vllm-completions-matrix-v2" if engine == "vllm" else "sglang-native-matrix-v2")


def exact_chat_passed(row, payload, expected):
    sent = {**payload, "stream": True, "user": row.get("client_request_id")}
    if row.get("ok") is not True or row.get("sse_done") is not True or row.get("request_payload_sha256") != digest(sent):
        return False
    reply = GenerationStream(model=payload["model"])
    try:
        for event in row["events"]:
            if event.get("model") != payload["model"] or not event.get("id"):
                return False
            reply.accept_chat(event)
        return bool(reply.output.strip() and reply.response_id and reply.finish == "stop" and reply.completed_chat_usage(payload["max_tokens"])
                    and reply.output == row.get("output") and all(type(row.get(k)) is int for k in ("input_tokens", "output_tokens"))
                    and row.get("input_tokens") == reply.usage["prompt_tokens"]
                    and row.get("output_tokens") == reply.usage["completion_tokens"]
                    and hashlib.sha256(reply.output.encode()).hexdigest() == expected)
    except (AttributeError, KeyError, TypeError, ValueError):
        return False


def verify_quality_set(result, workload, model, serving):
    from .inference_http import chat_payload

    cases, rows = workload["quality_cases"], result.get("quality") or []
    settings = result.get("chat_generation") or {}
    adapter = settings.get("adapter_options")
    engine = (result.get("identity") or {}).get("engine")
    if (result.get("protocol_digest") != identity(workload) or result.get("quality_set") != quality_scope(workload)
            or engine not in {"sglang", "vllm"} or result.get("protocol") != quality_protocol(workload, engine)
            or not isinstance(adapter, dict) or settings.get("model") != model or digest(adapter) != result.get("adapter_digest")
            or len(rows) != len(cases) or result.get("gates", {}).get("quality") is not True):
        raise ValueError("quality_failed")
    client_ids, engine_ids = set(), set()
    for row, case in zip(rows, cases, strict=True):
        payload = chat_payload(model, serving, adapter, case["prompt"])
        if row.get("passed") is not True or not exact_chat_passed(row, payload, case["expected_sha256"]):
            raise ValueError("quality_failed")
        client_id, engine_id = row.get("client_request_id"), row["events"][0]["id"]
        if (not isinstance(client_id, str) or not re.fullmatch("[a-f0-9]{32}", client_id)
                or client_id in client_ids or engine_id in engine_ids):
            raise ValueError("quality_failed")
        client_ids.add(client_id)
        engine_ids.add(engine_id)


def quality_summary(result):
    if result.get("quality_set"):
        return [{key: row[key] for key in ("client_request_id", "request_payload_sha256", "ok", "passed") if key in row}
                for row in result["quality"]]
    return [{key: value for key, value in row.items() if key != "events"} for row in result["quality"]]


def observed_request_counts(quality, cases):
    def counts(rows, flag):
        return {"successful": sum(row.get(flag) is True for row in rows), "attempted": len(rows)}

    return {
        "quality": counts(quality, "passed"),
        "warmup": counts([row for case in cases for row in case["warmup"]], "ok"),
        "measured": counts([row for case in cases for row in case["rows"]], "ok"),
    }


def check_timing(condition, reason="incomplete_measurements"):
    if not condition:
        raise ValueError(reason)


def has_precise_timing(result):
    if "client_clock_id" in result:
        return True
    cases = result.get("cases") or []
    if any(any(k in case for k in ("batch_id", "batch_start_ns", "batch_end_ns")) for case in cases):
        return True
    rows = [*(result.get("quality") or []), *(r for case in cases for key in ("warmup", "rows") for r in case.get(key, []))]
    return any(any(k in r for k in ("client_clock_id", "started_ns", "finished_ns", "batch_id")) for r in rows if isinstance(r, dict))


def request_interval(row, clock, batch=None):
    keys = ("client_clock_id", "started_ns", "finished_ns", "batch_id")
    if not clock:
        check_timing(all(key not in row for key in keys))
        return row["started_at"], row["finished_at"]
    start, end = row.get("started_ns"), row.get("finished_ns")
    check_timing(row.get("client_clock_id") == clock and row.get("batch_id") == batch
                 and type(start) is int and type(end) is int and 0 <= start < end < 2**63
                 and type(row.get("latency_ms")) in (int, float) and 0 <= row["latency_ms"] <= (end - start) / 1_000_000)
    return start, end


def peak_concurrency(intervals):
    events = sorted(event for start, end in intervals if start < end for event in ((start, 1), (end, -1)))
    active = peak = 0
    for _, change in events:
        active += change
        peak = max(peak, active)
    return peak


def batch_concurrency(result, workload):
    clock = result.get("client_clock_id")
    if result.get("metrics_protocol") == PRECISE_METRICS:
        check_timing(isinstance(clock, str) and re.fullmatch("[a-f0-9]{32}", clock)
                     and isinstance(result.get("job_id"), str) and re.fullmatch("[a-f0-9]{32}", result["job_id"]))
    else:
        check_timing("client_clock_id" not in result)
    previous = 0
    for row in result["quality"]:
        start, end = request_interval(row, clock)
        if clock:
            check_timing(previous <= start)
            previous = end
    peaks = {}
    for case in result["cases"]:
        length, concurrency = case["input_length"], case["concurrency"]
        check_timing(type(concurrency) is int and concurrency > 0 and len(case["warmup"]) == 2
                     and len(case["rows"]) == workload["requests_per_case"])
        batch = digest([clock, result["job_id"], length, concurrency]) if clock else None
        for row in case["warmup"]:
            start, end = request_interval(row, clock, batch)
            if clock:
                check_timing(previous <= start)
                previous = end
        intervals = [request_interval(row, clock, batch) for row in case["rows"]]
        elapsed = case["elapsed_seconds"]
        check_timing(type(elapsed) in (int, float) and math.isfinite(elapsed) and elapsed > 0)
        if clock:
            begin, end = case.get("batch_start_ns"), case.get("batch_end_ns")
            check_timing(case.get("batch_id") == batch and type(begin) is int and type(end) is int
                         and previous <= begin < end < 2**63 and elapsed == (end - begin) / 1_000_000_000
                         and all(begin <= start < stop <= end for start, stop in intervals))
            previous = end
        else:
            check_timing(all(k not in case for k in ("batch_id", "batch_start_ns", "batch_end_ns")))
            check_timing(all(type(n) in (int, float) and math.isfinite(n) for span in intervals for n in span))
        peak = peak_concurrency(intervals)
        check_timing(peak == concurrency, "concurrency_unverified")
        if (interval := workload.get("burst_interval_ms")) is not None:
            minimum_gap = interval * 1_000_000 if clock else interval / 1000 - .001
            previous_end = None
            for i in range(0, len(intervals), concurrency):
                wave = intervals[i:i + concurrency]
                check_timing(peak_concurrency(wave) == len(wave) and (previous_end is None or
                             min(start for start, _ in wave) - previous_end >= minimum_gap), "burst_unverified")
                previous_end = max(end for _, end in wave)
        peaks[length, concurrency] = peak
    if clock:
        rows = [*result["quality"], *(r for case in result["cases"] for r in [*case["warmup"], *case["rows"]])]
        ids = [r.get("client_request_id") for r in rows]
        check_timing(all(isinstance(i, str) and re.fullmatch("[a-f0-9]{32}", i) for i in ids) and len(ids) == len(set(ids)))
    return peaks


def model_vocabulary(model):
    if model.get("server_id"):
        config = (model.get("manifest") or {}).get("config") or {}
    else:
        if not model.get("path"):
            return None
        path = Path(model["path"]) / "config.json"
        config = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}
    if not isinstance(config, dict):
        raise ValueError("Registered model configuration is invalid")
    text = config.get("text_config")
    size = text.get("vocab_size", config.get("vocab_size")) if isinstance(text, dict) else config.get("vocab_size")
    if size is not None and (type(size) is not int or size < 1):
        raise ValueError("Registered model vocabulary size is invalid")
    return size


def input_tokens(length, workload, sample, upper=None):
    mode = workload.get("cache_mode", "legacy_repeated")
    if mode == "legacy_repeated":
        return [min(1024, upper - 1) if upper is not None else 1024] * length
    upper = min(1024, upper) if upper is not None else 1024
    key = f"{workload.get('seed', 17)}:{length}:{sample if mode == 'cold' else 'shared-prefix'}"
    generator = random.Random(int(hashlib.sha256(key.encode()).hexdigest(), 16))
    if upper < 32:
        raise ValueError("Model vocabulary too small for the frozen performance protocol")
    return [generator.randrange(16, upper) for _ in range(length)]


def payload(base, length, workload, sample, upper=None):
    return {**base, "prompt" if "prompt" in base else "input_ids": input_tokens(length, workload, sample, upper)}


def identity(workload):
    return digest({"protocol": "pilot-input-policy-v2", "workload": workload})


def token_count_mismatches(rows):
    mismatches = Counter(
        tuple(row[key] if type(row.get(key)) is int else None for key in ("input_tokens", "output_tokens"))
        for row in rows if row.get("token_count_mismatch")
    )
    return [{"input_tokens": actual_input, "output_tokens": actual_output, "requests": count}
            for (actual_input, actual_output), count in mismatches.items()]
