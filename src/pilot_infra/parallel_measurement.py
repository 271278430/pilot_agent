import math
import re
import subprocess
import uuid
from itertools import accumulate, pairwise
from pathlib import Path

from . import benchmark
from .fleet_worker import layout_observer_available
from .inference_http import request
from .parallel_layout import single_layout
from .store import digest


def observer_source():
    return Path(__file__).with_name("vllm_layout_worker.py").read_text(encoding="utf-8")


def balanced_layers(profiles, budgets):
    if not profiles or len(profiles) > 256 or not 1 < len(budgets) <= min(len(profiles), 8):
        return None
    times = list(accumulate((row[0] for row in profiles), initial=0))
    weights = list(accumulate((row[1] for row in profiles), initial=0))
    choices = {0: (0, [])}
    for budget in budgets:
        following = {}
        for end in range(1, len(profiles) + 1):
            values = [(max(cost, times[end] - times[start]), [*groups, end - start])
                      for start, (cost, groups) in choices.items() if start < end and weights[end] - weights[start] <= budget]
            if values:
                following[end] = min(values)
        choices = following
    if len(profiles) not in choices:
        return None
    cost, groups = choices[len(profiles)]
    return {"pipeline_layers": groups, "estimated_busiest_stage_ns": cost, "layer_parameter_budgets_bytes": budgets,
            "basis": "measured_layer_time_and_parameter_bytes"}


def require(check, issue):
    if not check:
        raise ValueError(issue)


def integer(value, low=0):
    return type(value) is int and value >= low


def verified_cuda_activity(raw, gpu_uuid, outer_window_ns):
    require(isinstance(raw, dict), "invalid_cuda_timeline")
    if raw.get("status") == "unavailable":
        require(set(raw) == {"status", "reason"} and raw["reason"] in (
            "missing_forward_window", "invalid_cuda_timeline", "cuda_event_limit", "cuda_events_unavailable"), "invalid_cuda_timeline")
        return {"status": "unavailable", "reason": raw["reason"]}
    require(set(raw) == {"status", "scope", "gpu_uuid", "window_ns", "intervals_ns"} and raw["status"] == "observed"
            and raw["scope"] == "rank_forward_to_device_sync" and raw["gpu_uuid"] == gpu_uuid, "invalid_cuda_timeline")
    window, intervals = raw["window_ns"], raw["intervals_ns"]
    require(isinstance(window, list) and len(window) == 2 and all(integer(v) for v in window)
            and window[0] < window[1] <= 2**53 - 1 and window[1] - window[0] <= outer_window_ns, "invalid_cuda_timeline")
    require(isinstance(intervals, list) and 0 < len(intervals) <= 2048 and all(
        isinstance(pair, list) and len(pair) == 2 and all(integer(v) for v in pair) and
        window[0] <= pair[0] < pair[1] <= window[1] for pair in intervals), "invalid_cuda_timeline")
    covered_until, active = window[0], 0
    for start, end in sorted(intervals):
        if end > covered_until:
            active += end - max(start, covered_until)
            covered_until = end
    span = window[1] - window[0]
    gap = span - active
    return {"status": "observed", "scope": raw["scope"], "window_ns": span, "active_ns": active,
            "gap_ns": gap, "gap_fraction": gap / span, "event_count": len(intervals)}


def verify_layout(plan, geometry, candidate, sample, capture):
    settings = plan["serving"]["parallel"]
    sample_id, tokens = sample["client_request_id"], sample["input_tokens"]
    require(settings.get("prefill_context_parallel_size", 1) == 1, "prefill_context_observer_unavailable")
    require(sample.get("ok") is True and integer(tokens) and tokens == 32 and type(sample.get("output_tokens")) is int
            and sample["output_tokens"] == 2, "probe_token_usage")
    require(re.fullmatch("pilot-" + candidate[:16] + "-[0-9a-f]{32}", sample_id), "probe_identity")
    require(sample.get("events") and all(e.get("id") == "cmpl-" + sample_id and e.get("model") == plan["model_asset"]
            for e in sample["events"]) and any((e.get("usage") or {}).get("prompt_tokens") == tokens and
            (e.get("usage") or {}).get("completion_tokens") == 2 for e in sample["events"]), "response_identity")
    rows, uuids, expected = capture["workers"], capture["gpu_uuids"], geometry["ranks"]
    require(isinstance(rows, list) and isinstance(uuids, list) and len(rows) == len(expected) == len(uuids)
            and len(set(uuids)) == len(uuids) and all(re.fullmatch(r"GPU-[a-fA-F0-9-]{36}", value) for value in uuids),
            "rank_inventory")
    require(all(isinstance(r, dict) and integer(r.get("rank")) for r in rows), "invalid_rank")
    rows = sorted(rows, key=lambda r: r["rank"])
    observed, layers, budgets, pipeline, contexts, experts = [], {}, {}, {}, {}, {}
    for worker, rank in zip(rows, expected, strict=True):
        slot, pp = rank["rank"], rank["pipeline_rank"]
        require(worker["rank"] == slot and worker.get("request_id") == sample_id and worker.get("candidate_digest") == candidate
                and worker.get("engine_request_id") == "cmpl-" + sample_id + "-0" and worker.get("gpu_uuid") == uuids[slot]
                and worker.get("pp_rank") == pp and worker.get("tp_rank") == rank["tensor_rank"], "rank_or_request_mismatch")
        require(worker["tp_group"] == [r["rank"] for r in expected if r["pipeline_rank"] == pp]
                and worker["pp_group"] == [r["rank"] for r in expected if r["tensor_rank"] == rank["tensor_rank"]], "parallel_groups")
        require(isinstance(worker["stages"], list) and len(worker["stages"]) == 2, "missing_prefill_or_decode")
        summary = {"rank": slot, "gpu_id": rank["gpu_id"], "phases": []}
        for phase, stage in enumerate(worker["stages"]):
            positions = list(range(tokens)) if phase == 0 else [tokens]
            require(stage["positions"] == positions and isinstance(stage["kv_positions"], list) and
                    all(integer(n) and n in positions for n in stage["kv_positions"]), "observed_token_positions")
            ctx_group = [r["rank"] for r in expected if r["decode_group"] == rank["decode_group"]]
            if len(ctx_group) > 1:
                require(worker.get("dcp_group") == ctx_group and stage["collective_kernels"], "decode_context_collective")
            contexts.setdefault((phase, rank["decode_group"]), []).extend(stage["kv_positions"])
            measured = stage["layers"]
            require(isinstance(measured, list) and [row[0] for row in measured] == list(range(rank["layer_start"], rank["layer_end"]))
                    and all(len(row) == 3 and integer(row[1], 1) and integer(row[2], 1) for row in measured), "model_layer_forward")
            require(integer(stage["allocator_peak_bytes"], 1) and integer(stage["window_ns"], 1)
                    and integer(worker["device_capacity_bytes"], stage["allocator_peak_bytes"]), "device_timing_or_memory")
            require(isinstance(stage["collective_kernels"], list) and len(stage["collective_kernels"]) <= 16
                    and all(isinstance(name, str) and len(name) <= 160 and
                            re.search("nccl|all_?reduce|all_?gather|all_?to_?all|reduce_scatter|cross_device_reduce", name, re.I)
                            for name in stage["collective_kernels"]), "unrecognized_collective")
            pipeline.setdefault((phase, rank["tensor_rank"]), []).append((pp, stage["input_hash"], stage["output_hash"]))
            layer_ns = sum(ns for _, ns, _ in measured)
            summary["phases"].append({"phase": "decode" if phase else "prefill", "window_ns": stage["window_ns"],
                                      "decoder_layers_ns": layer_ns, "allocator_peak_bytes": stage["allocator_peak_bytes"],
                                      "collective_kernels": stage["collective_kernels"]})
            if "cuda_activity" in stage:
                summary["phases"][-1]["cuda_activity"] = verified_cuda_activity(stage["cuda_activity"], uuids[slot], stage["window_ns"])
            if phase == 0:
                for index, ns, size in measured:
                    prior = layers.get(index, (0, 0))
                    layers[index] = (max(prior[0], ns), max(prior[1], size))
                workspace = max(0, stage["allocator_peak_bytes"] - sum(row[2] for row in measured))
                allowed = math.floor(worker["device_capacity_bytes"] * plan["serving"]["mem_fraction_static"]) - workspace
                budgets[pp] = min(budgets.get(pp, allowed), allowed)
            if settings.get("enable_expert_parallel"):
                count = geometry["expert_count"]
                loads, ids = stage.get("token_counts"), stage.get("expert_ids")
                require(integer(stage.get("expert_layer")) and rank["layer_start"] <= stage["expert_layer"] < rank["layer_end"]
                        and isinstance(loads, list) and len(loads) == count and all(integer(n) for n in loads) and sum(loads) > 0
                        and isinstance(ids, list) and all(integer(n) and n < count for n in ids)
                        and stage["collective_kernels"], "expert_routing_or_collective")
                exchange = stage.get("exchange")
                require(isinstance(exchange, list) and 0 < len(exchange) <= 32 and all(
                    item["participants"] == worker["tp_group"] and len(item["participants"]) > 1
                    and integer(item["input_bytes"], 1) and item["input_bytes"] == item["output_bytes"]
                    and (item["operation"] == "all_reduce" and item["source_rank"] is None or
                         item["operation"] == "broadcast" and integer(item["source_rank"]) and item["source_rank"] in item["participants"])
                    for item in exchange), "expert_exchange_unverified")
                summary["phases"][-1]["expert_exchange"] = {"layer": stage["expert_layer"],
                    "scope": "collective_tensor_payload_per_rank", "calls": exchange}
                experts.setdefault((pp, phase), []).append((stage["expert_layer"], ids, exchange))
        observed.append(summary)
    for (phase, _), group in contexts.items():
        require(sorted(group) == (list(range(tokens)) if phase == 0 else [tokens]), "incomplete_or_overlapping_kv_shard")
    for lane in pipeline.values():
        for left, right in pairwise(sorted(lane)):
            require(isinstance(left[2], str) and re.fullmatch("[a-f0-9]{64}", left[2]) and left[2] == right[1],
                    "pipeline_stage_activation_mismatch")
    for routing in experts.values():
        require(len({r[0] for r in routing}) == 1 and sorted(n for _, ids, _ in routing for n in ids) == list(range(geometry["expert_count"])),
                "incomplete_expert_ownership")
        require(all(row[2] == routing[0][2] for row in routing), "expert_collective_peer_mismatch")
    recommendation = balanced_layers([layers[n] for n in sorted(layers)], [budgets[n] for n in sorted(budgets)])
    return {"status": "captured", "ranks": observed, "pipeline_recommendation": recommendation}


def measure_layout(engine, identity, guard, vocabulary):
    candidate = engine.candidate
    settings = candidate["serving"]
    if not layout_observer_available(engine.image, settings):
        return {"status": "unconfirmed", "reason": "requires_cuda_vllm_0_10_2_eager_observer"}
    plan = {**engine.task["plan"], "serving": settings}
    nonce = "pilot-" + candidate["digest"][:16] + "-" + uuid.uuid4().hex
    prompt = benchmark.input_tokens(32, {"cache_mode": "cold", "seed": 17}, "parallel-forward", vocabulary)
    sample = request(engine.endpoint() + "/v1/completions", {"model": engine.model["id"], "request_id": nonce, "prompt": prompt, "temperature": 0,
                     "max_tokens": 2, "ignore_eos": True, "stream_options": {"include_usage": True}}, guard=guard, client_request_id=nonce)
    report = {"status": "unconfirmed", "candidate_digest": candidate["digest"], "container_id": identity["container_id"],
              "job_id": engine.task.get("_operation_id"), "protocol": "vllm-v1-eager-prefill32-decode1", "sample": sample}
    try:
        geometry = single_layout(plan, engine.model, engine.image)
        capture = engine.layout_trace(nonce, identity)
        report.update(raw=capture, raw_sha256=digest(capture))
        report.update(verify_layout(plan, geometry, candidate["digest"], sample, capture))
        recommendation = report["pipeline_recommendation"]
        if recommendation and recommendation["pipeline_layers"] != geometry["pipeline_layers"]:
            new_layout = {**settings["parallel"], "pipeline_layers": recommendation["pipeline_layers"]}
            report["proposal_template"] = {"plan": {**plan, "authorization_id": None,
                "serving": {**settings, "parallel": new_layout}}, "limits": engine.limits(),
                "reason": "Compare the measured layer partition with the original under the same workload and resource limits."}
    except InterruptedError:
        raise
    except (ValueError, KeyError, IndexError, AttributeError, TypeError, OSError, RuntimeError, subprocess.SubprocessError) as exc:
        report["reason"] = str(exc)[:200]
    return report
