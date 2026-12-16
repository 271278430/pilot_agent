import math
import re
import subprocess
import uuid
from itertools import accumulate, pairwise
from pathlib import Path

from . import benchmark
from .fleet_worker import PCP_MAX_SEQS, layout_observer_available
from .inference_http import request
from .inference_stream import GenerationStream
from .parallel_layout import single_layout
from .resource_assessment import mla_pcp_capacity
from .store import digest
from .vllm_pcp_measurement import pcp_probe_payload, verify_pcp_layout


def observer_source(serving=None):
    serving = serving or {}
    if (serving.get("parallel") or {}).get("prefill_context_parallel_size", 1) > 1:
        worker = "vllm_pcp_worker.py"
    else:
        worker = "vllm_prefill_worker.py" if serving.get("prefill_token_budget") is not None else "vllm_layout_worker.py"
    return Path(__file__).with_name(worker).read_text(encoding="utf-8")


def layout_protocol(serving):
    if (serving.get("parallel") or {}).get("prefill_context_parallel_size", 1) > 1:
        return "vllm-0.35-flashmla-pcp2-prefill32-decode1-v1"
    return "vllm-v1-eager-chunked-prefill-v1" if serving.get("prefill_token_budget") is not None else "vllm-v1-eager-prefill32-decode1"


def pcp_capacity_for_plan(plan, model, image):
    serving = plan["serving"]
    if (serving.get("parallel") or {}).get("prefill_context_parallel_size", 1) > 1:
        return mla_pcp_capacity(model, image, serving["context_length"], max(plan["workload"]["concurrency"]),
                                serving["parallel"], max_num_seqs=PCP_MAX_SEQS)


def prefill_prompt(plan, vocabulary):
    workload = plan["workload"]
    return benchmark.input_tokens(max(workload["input_lengths"]), {"cache_mode": "cold", "seed": workload["seed"]},
                                  "parallel-chunked-prefill", vocabulary)


def probe_payload(model, nonce, prompt, chunked):
    return {"model": model, "request_id": nonce, "prompt": prompt, "temperature": 0, "max_tokens": 2, "ignore_eos": True,
            "stream_options": {"include_usage": True}, **({"cache_salt": nonce} if chunked else {})}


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


def _expert_histogram(peers, pipeline_rank, phase, tokens):
    counts = peers[0]["counts"]
    summary = {"pipeline_rank": pipeline_rank, "phase": "decode" if phase else "prefill", "layer": peers[0]["layer"]}
    if any(peer["counts"] != counts for peer in peers):
        return {**summary, "status": "unconfirmed", "reason": "different_router_counts"}
    total, maximum = sum(counts), max(counts)
    if total < tokens or total % tokens or maximum > tokens:
        return {**summary, "status": "unconfirmed", "reason": "router_sample_coverage"}
    hottest = [i for i, value in enumerate(counts) if value == maximum]
    return {**summary, "status": "observed", "expert_count": len(counts), "active_experts": sum(value > 0 for value in counts),
            "assignments": total, "max_expert_assignments": maximum, "hottest_expert_count": len(hottest),
            "hottest_expert_ids": hottest[:8],
            "ranks": [{"rank": peer["rank"], "gpu_id": peer["gpu_id"], "assignments": sum(counts[i] for i in peer["owned"])}
                      for peer in peers]}


def expert_routing_observation(peers, pipeline_rank, phase, tokens):
    summary = {"pipeline_rank": pipeline_rank, "phase": "decode" if phase else "prefill", "layer": peers[0]["layer"],
               "status": "unconfirmed"}
    if any("selection" not in peer for peer in peers):
        return {**summary, "reason": "router_detail_missing"}
    details = [peer["selection"] for peer in peers]
    if any(type(detail) is not dict or type(detail.get("calls")) is not int or not 0 <= detail["calls"] <= 128
           or "overflow" in detail and (detail["overflow"] is not True or detail["calls"] != 128) for detail in details):
        return {**summary, "reason": "invalid_router_selection"}
    if any(detail["calls"] != 1 for detail in details):
        return {**summary, "reason": "router_selection_calls"}
    for detail in details:
        shape = detail.get("shape")
        if (set(detail) != {"calls", "shape", "routes_sha256"} or type(shape) is not list or len(shape) != 2
                or not all(integer(n, 1) for n in shape) or shape[0] > 128 or shape[1] > len(peers[0]["counts"]) or shape[0] * shape[1] > 8192
                or type(detail["routes_sha256"]) is not str or not re.fullmatch("[0-9a-f]{64}", detail["routes_sha256"])):
            return {**summary, "reason": "invalid_router_selection"}
    rows, width = details[0]["shape"]
    if any(detail["shape"] != [rows, width] for detail in details) or rows != tokens:
        return {**summary, "reason": "router_sample_coverage"}
    observed = _expert_histogram(peers, pipeline_rank, phase, tokens)
    if observed["status"] != "observed":
        return observed
    if observed["assignments"] != rows * width:
        return {**summary, "reason": "router_sample_coverage"}
    routes = details[0]["routes_sha256"]
    if any(detail["routes_sha256"] != routes for detail in details):
        return {**summary, "reason": "different_token_routes"}
    return {**observed, "tokens": rows, "top_k": width, "routes_sha256": routes}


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


def verify_prefill(plan, geometry, candidate, sample_id, capture, prompt):
    budget = plan["serving"]["prefill_token_budget"]
    uuids, workers, expected = capture["gpu_uuids"], capture["workers"], geometry["ranks"]
    members = [r["rank"] for r in expected]
    width = len(members)
    require(type(budget) is int and 256 <= budget <= 16384 and 1 <= width <= 8 and members == list(range(width))
            and all(r["tensor_rank"] == r["rank"] for r in expected), "prefill_layout_mismatch")
    require(isinstance(uuids, list) and len(uuids) == width and len(set(uuids)) == width
            and all(re.fullmatch(r"GPU-[a-fA-F0-9]{8}(?:-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}", v) for v in uuids)
            and isinstance(workers, list) and len(workers) == width, "rank_inventory")
    reference, ranks = None, []
    for rank, worker in zip(expected, sorted(workers, key=lambda row: row["rank"]), strict=True):
        slot = rank["rank"]
        require(integer(worker["rank"]) and worker["rank"] == slot and worker["gpu_uuid"] == uuids[slot]
                and worker["request_id"] == sample_id and worker["engine_request_id"] == "cmpl-" + sample_id + "-0"
                and worker["candidate_digest"] == candidate and integer(worker["tp_rank"]) and worker["tp_rank"] == slot
                and worker["tp_group"] == members and all(integer(n) for n in worker["tp_group"]), "rank_or_request_mismatch")
        require("error" not in worker, "prefill_worker_capture_failed")
        require(type(worker["max_num_batched_tokens"]) is int and worker["max_num_batched_tokens"] == budget
                and type(worker["max_num_seqs"]) is int and worker["max_num_seqs"] == 16
                and worker["chunked_prefill_enabled"] is True, "prefill_scheduler_mismatch")
        stages = worker["stages"]
        require(isinstance(stages, list) and 2 <= len(stages) <= 65, "prefill_capture_limit")
        cursor, signature, phases = 0, [], []
        for index, stage in enumerate(stages):
            start, end = stage["start"], stage["end"]
            decode = index == len(stages) - 1
            require(integer(start) and start == cursor and integer(end, start + 1) and end - start <= budget
                    and (start == len(prompt) and end == start + 1 if decode else end <= len(prompt)),
                    "prefill_model_positions_unverified")
            token_hash = stage["token_sha256"]
            require(isinstance(token_hash, str) and re.fullmatch("[a-f0-9]{64}", token_hash)
                    and (decode or token_hash == digest(prompt[start:end])), "prefill_model_inputs_unverified")
            calls = stage["tp_collectives"]
            require(isinstance(calls, dict) and set(calls).issubset(("all_reduce", "all_gather", "reduce_scatter"))
                    and bool(calls) == (width > 1), "prefill_tp_payload_unverified")
            for kind, row in calls.items():
                require(isinstance(row, list) and len(row) == 3 and all(integer(n, 1) and n < 2**53 for n in row)
                        and row[0] <= 65536 and row[1] * (width if kind == "all_gather" else 1)
                        == row[2] * (width if kind == "reduce_scatter" else 1), "prefill_tp_payload_unverified")
            peak = stage["allocator_peak_bytes"]
            require(integer(peak, 1) and peak < 2**53, "device_timing_or_memory")
            phases.append({"phase": "decode" if decode else "prefill", "start": start, "end": end,
                           "allocator_peak_bytes": peak, "tp_collective_input_bytes": sum(v[1] for v in calls.values())})
            cursor = end
            signature.append((start, end, token_hash, calls))
        require(reference is None or signature == reference, "prefill_rank_step_mismatch")
        reference = signature
        ranks.append({"rank": slot, "gpu_id": rank["gpu_id"], "phases": phases})
    summary = {"input_tokens": len(prompt), "input_sha256": digest(prompt), "prefill_token_budget": budget,
               "prefill_chunk_lengths": [end - start for start, end, *_ in reference[:-1]],
               "prefill_allocator_peak_bytes_by_rank": [max(p["allocator_peak_bytes"] for p in r["phases"][:-1]) for r in ranks],
               "prefill_tp_collective_input_bytes_by_rank": [sum(p["tp_collective_input_bytes"] for p in r["phases"][:-1]) for r in ranks],
               "collective_scope": "completed_tp_group_all_reduce_all_gather_reduce_scatter_inputs"}
    return {"status": "captured", "ranks": ranks, "prefill_measurement": summary}


def verify_layout(plan, geometry, candidate, sample, capture, vocabulary=None, *, archived_routing=None, capacity=None):
    settings = plan["serving"]["parallel"]
    if settings.get("prefill_context_parallel_size", 1) > 1:
        require(capacity is not None, "prefill_context_observer_unavailable")
        return verify_pcp_layout(plan, geometry, candidate, sample, capture, vocabulary, capacity)
    sample_id, tokens = sample["client_request_id"], sample["input_tokens"]
    chunked = plan["serving"].get("prefill_token_budget") is not None
    expected_tokens = max(plan["workload"]["input_lengths"]) if chunked else 32
    require(sample.get("ok") is True and integer(tokens) and tokens == expected_tokens and type(sample.get("output_tokens")) is int
            and sample["output_tokens"] == 2, "probe_token_usage")
    require(re.fullmatch("pilot-" + candidate[:16] + "-[0-9a-f]{32}", sample_id), "probe_identity")
    require(sample.get("events") and all(e.get("id") == "cmpl-" + sample_id and e.get("model") == plan["model_asset"]
            for e in sample["events"]) and any((e.get("usage") or {}).get("prompt_tokens") == tokens and
            (e.get("usage") or {}).get("completion_tokens") == 2 for e in sample["events"]), "response_identity")
    if chunked:
        prompt = prefill_prompt(plan, vocabulary)
        payload = probe_payload(plan["model_asset"], sample_id, prompt, True)
        require(sample.get("request_payload_sha256") == digest({**payload, "stream": True}) and sample.get("sse_done") is True,
                "prefill_request_unverified")
        stream = GenerationStream(model=plan["model_asset"])
        for event in sample["events"]:
            stream.accept(event)
        require(stream.output and stream.output == sample.get("output") and stream.usage.get("prompt_tokens") == tokens
                and stream.usage.get("completion_tokens") == 2, "response_identity")
        return verify_prefill(plan, geometry, candidate, sample_id, capture, prompt)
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
                experts.setdefault((pp, phase), []).append({"layer": stage["expert_layer"], "owned": ids, "exchange": exchange,
                                                           "counts": loads, "rank": slot, "gpu_id": rank["gpu_id"],
                                                           **({"selection": stage["expert_selection"]} if "expert_selection" in stage else {})})
        observed.append(summary)
    for (phase, _), group in contexts.items():
        require(sorted(group) == (list(range(tokens)) if phase == 0 else [tokens]), "incomplete_or_overlapping_kv_shard")
    for lane in pipeline.values():
        for left, right in pairwise(sorted(lane)):
            require(isinstance(left[2], str) and re.fullmatch("[a-f0-9]{64}", left[2]) and left[2] == right[1],
                    "pipeline_stage_activation_mismatch")
    observations = []
    require(archived_routing is None or type(archived_routing) is list and len(archived_routing) == len(experts), "archived_expert_routing")
    for (pp, phase), routing in sorted(experts.items()):
        require(len({r["layer"] for r in routing}) == 1 and sorted(n for row in routing for n in row["owned"]) == list(range(geometry["expert_count"])),
                "incomplete_expert_ownership")
        require(all(row["exchange"] == routing[0]["exchange"] for row in routing), "expert_collective_peer_mismatch")
        phase_tokens = 1 if phase else tokens
        checked = expert_routing_observation(routing, pp, phase, phase_tokens)
        if archived_routing is not None:
            saved = archived_routing[len(observations)]
            saved_hash = digest(saved)
            require(saved_hash == digest(checked) or all("selection" not in peer for peer in routing)
                    and saved_hash == digest(_expert_histogram(routing, pp, phase, phase_tokens)), "archived_expert_routing")
        observations.append(checked)
    recommendation = balanced_layers([layers[n] for n in sorted(layers)], [budgets[n] for n in sorted(budgets)])
    return {"status": "captured", "ranks": observed, "pipeline_recommendation": recommendation,
            **({"expert_routing": observations} if observations else {})}


def measure_layout(engine, identity, guard, vocabulary, test_plan=None):
    candidate = engine.candidate
    settings = candidate["serving"]
    pcp = (settings.get("parallel") or {}).get("prefill_context_parallel_size", 1) > 1
    if not layout_observer_available(engine.image, settings):
        return {"status": "unconfirmed", "reason": "prefill_context_observer_unavailable" if pcp else "requires_cuda_vllm_0_10_2_eager_observer"}
    plan = {**(test_plan or engine.task["plan"]), "serving": settings}
    capacity = pcp_capacity_for_plan(plan, engine.model, engine.image)
    if pcp and capacity is None:
        return {"status": "unconfirmed", "reason": "pcp_capacity_unverified"}
    nonce = "pilot-" + candidate["digest"][:16] + "-" + uuid.uuid4().hex
    chunked = settings.get("prefill_token_budget") is not None
    prompt = prefill_prompt(plan, vocabulary) if chunked else benchmark.input_tokens(
        32, {"cache_mode": "cold", "seed": 17}, "parallel-forward", vocabulary)
    payload = pcp_probe_payload(engine.model["id"], nonce, prompt) if pcp else probe_payload(engine.model["id"], nonce, prompt, chunked)
    sample = request(engine.endpoint() + "/v1/completions", payload, guard=guard, client_request_id=nonce,
                     **({"timeout": plan["workload"]["timeout_seconds"]} if chunked else {}))
    report = {"status": "unconfirmed", "candidate_digest": candidate["digest"], "container_id": identity["container_id"],
              "job_id": engine.task.get("_operation_id"), "protocol": layout_protocol(settings), "sample": sample}
    try:
        geometry = single_layout(plan, engine.model, engine.image)
        capture = engine.layout_trace(nonce, identity)
        report.update(raw=capture, raw_sha256=digest(capture))
        if pcp:
            field = "device_uuid_digest" if identity.get("runtime") == "docker" else "cuda_visible_devices_sha256"
            require(identity.get(field) == digest(capture["gpu_uuids"]), "device_mismatch")
        report.update(verify_layout(plan, geometry, candidate["digest"], sample, capture, vocabulary, capacity=capacity))
        recommendation = report.get("pipeline_recommendation")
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
