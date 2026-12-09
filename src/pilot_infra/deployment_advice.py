"""Compare placements against the registered fleet without allocating resources."""

import math
import re

from .distributed_preparation import runtime_preparation
from .node_authority import allowed_operations
from .resource_assessment import (
    check_capacity,
    model_requirements,
    sglang_static_mib,
    suggested_host_limits,
    workspace_disk,
)
from .stack_catalog import select_stacks


def advice_result(request, candidates=(), checks=(), exploratory=(), *, hybrid_capacity=None):
    # Reserve a visible slot for each topology before filling the remaining slots.
    ordered = sorted(candidates, key=lambda c: (
        c["total_gpus"], len(c["nodes"]), -c.get("min_free_mib", 0), c["engine"],
        tuple((n["server_id"], n["gpu_ids"], n["image_asset"]) for n in c["nodes"]),
        c.get("source_task_id", ""),
    ))
    preferred = ordered[0] if ordered else None
    others = ordered[1:] + list(exploratory)
    seen = {preferred["topology"]} if preferred else set()
    distinct, remaining = [], []
    for item in others:
        (remaining if item["topology"] in seen else distinct).append(item)
        seen.add(item["topology"])
    alternatives = (distinct + remaining)[:8]
    experiment = {"latency": "compare_ttft", "throughput": "compare_goodput"}.get(
        request.objective, "measure_baseline")
    if not preferred:
        experiment = "measure_state_pool" if hybrid_capacity and "measure_state_pool" in checks else "verify_capacity"
    metric = {"resource_efficiency": "gpu_seconds_per_success",
              "latency": "ttft_p95_ms", "throughput": "ttft_goodput.requests_per_second"}[request.objective]
    return {
        "objective": request.objective, "context_length": request.context_length or 1024,
        "concurrency": request.concurrency or 1, "preferred": preferred, "alternatives": alternatives,
        "alternatives_total": len(others), "status": "baseline_available" if preferred else "needs_evidence",
        "blocking_checks": [] if preferred else sorted(set(checks)),
        "next_experiment": experiment,
        **({"hybrid_capacity": hybrid_capacity} if hybrid_capacity else {}),
        "experiment_protocol": {
            "metric": metric, "ttft_slo_ms": request.ttft_slo_ms,
            "needs_ttft_slo": request.objective == "throughput" and request.ttft_slo_ms is None,
            "controls": ["model_manifest", "tokenizer", "request_set", "sampling", "warmup", "concurrency"],
            "record": ["quality", "attempted", "successful", "ttft_p95_ms", "elapsed_seconds", "gpu_count"],
        },
    }


def _gpu_group(image, devices, requirements, ranks):
    """Find a group that can share one engine memory setting on every rank."""
    try:
        static = sglang_static_mib(requirements, ranks)
    except ValueError:
        return None
    engine = image["engine"]
    ranges = []
    for gpu in devices:
        free, total = gpu.get("free_mib"), gpu.get("total_mib")
        if not all(type(v) in (float, int) and math.isfinite(v) for v in (free, total)) or not 2048 < free <= total:
            continue
        if engine == "sglang":
            low, high = max(0.18, static / free), 1 - 2048 / free
        else:
            # vLLM's utilization is a fraction of total device memory, including
            # model state and engine workspace. Also obey Pilot admission's reserve.
            low = max(0.05, (static + 2048) / total)
            high = (free - requirements["weights_bytes"] / (1024**2 * ranks) - 2048) / total
        lower = math.ceil(low * 1000) / 1000
        if lower <= min(0.6, high):
            ranges.append((lower, high, gpu))
    # GPUs need one common value. Pick the group with the most free memory at
    # its weakest rank, then the lowest sufficient fraction and stable card IDs.
    best = None
    for fraction in sorted({lo for lo, _, _ in ranges}):
        compatible = {}
        for lo, hi, gpu in ranges:
            if lo <= fraction <= hi:
                compatible.setdefault(gpu.get("name"), []).append(gpu)
        for group in compatible.values():
            if len(group) < ranks:
                continue
            chosen = sorted(group, key=lambda g: (-g["free_mib"], g["index"]))[:ranks]
            ids = sorted(g["index"] for g in chosen)
            comparison = (-chosen[-1]["free_mib"], fraction, ids)
            if best is None or comparison < best:
                best = comparison
    return (-best[0], best[1], best[2]) if best else None


def _compatible_image(image, observation, config, manifest_digest):
    stack = image.get("stack_recipe") or {}
    environment = image.get("environment") or {}
    engine = image.get("engine")
    if (engine not in ("sglang", "vllm") or image.get("backend") != "docker"
            or image.get("platform") != observation["accelerator_platform"]
            or stack.get("engine") != engine or not (environment.get("modules") or {}).get(engine)
            or not re.fullmatch(r"sha256:[a-f0-9]{64}", str(image.get("digest")))
            or not stack.get("attention_backends")):
        return False
    bound_model = environment.get("probe_model")
    if bound_model and (not isinstance(bound_model, dict) or bound_model.get("manifest_digest") != manifest_digest):
        return False
    try:
        return select_stacks([stack], observation, config)[0]["matched"]
    except (AttributeError, KeyError, TypeError, ValueError):
        return False


def single_node_candidates(request, server, row, observation, executor, matches, images, local_root):
    policy = server["policy"]
    gaps = set(row["next_checks"]) & {"prepare_executor", "verify_node", "refresh_observation", "no_available_devices"}
    if observation and not re.fullmatch(r"[a-f0-9]{64}", str(observation.get("digest"))):
        gaps.add("refresh_observation")
    if not server["enabled"] or policy["mode"] != "review" or not {"inference", "containers"} <= allowed_operations(policy):
        gaps.add("review_policy")
    current = [m["id"] for m in row["model_assets"] if m["basis"] == "current"]
    if not current:
        gaps.add("verify_local_asset")
    if gaps:
        return [], gaps
    asset = request.model_asset if request.model_asset in current else min(current)
    model = matches[asset]
    config = model["manifest"]["config"]
    context, concurrency = request.context_length or 1024, request.concurrency or 1
    if context > 32768:
        return [], {"check_context_limit"}
    requirements = model_requirements(model, context, concurrency)
    if not requirements["known"]:
        return [], {requirements.get("check") or ("measure_state_pool" if requirements.get("attention_geometry") else "inspect_cache_layout")}
    root = local_root if server["connection"]["transport"] == "local" else executor["root"]
    limits = suggested_host_limits(policy, observation.get("cpu") or {}, observation.get("memory") or {},
                                   workspace_disk(observation.get("disks") or [], root))
    if not limits:
        return [], {"verify_host_limits"}
    if policy.get("max_pid_limit") is not None and policy["max_pid_limit"] < 512:
        limits["pid_limit"] = policy["max_pid_limit"]
    verified = [i for i in images if i["server_id"] == server["id"]
                and _compatible_image(i, observation, config, model["manifest"]["digest"])]
    if not verified:
        return [], {"verify_serving_image"}
    devices = [g for g in observation["gpus"] if g["index"] in row["idle_authorized_gpu_ids"]
               and g.get("platform") == observation["accelerator_platform"]]
    results = []
    for image in verified:
        issues = image_import_checks(image, model)
        if issues:
            gaps.update(issues)
            continue
        stack = image["stack_recipe"]
        output_tokens = 48
        context_headroom = 2 if image["engine"] == "sglang" else 0
        input_tokens = min(1024, context - output_tokens - context_headroom)
        reason = "Measure a resource-matched baseline."
        if context_headroom:
            reason += " The SGLang baseline leaves at least 2 context tokens free for its fixed-length generation test."
        max_ranks = min(len(devices), 8) if "tensor_parallel" in stack["capabilities"] else 1
        for ranks in range(1, max_ranks + 1):
            group = _gpu_group(image, devices, requirements, ranks)
            if not group:
                continue
            min_free, fraction, ids = group
            plan = {
                "title": "Inference baseline", "goal": "Measure quality, latency and throughput at the selected load.",
                "kind": "deploy_verify", "machine_id": server["id"], "gpu_ids": ids, "model_asset": asset,
                "image_asset": image["id"],
                "deadline_seconds": limits["duration_seconds"],
                "serving": {"context_length": context, "mem_fraction_static": fraction,
                            "attention_backend": stack["attention_backends"][0]},
                "workload": {"concurrency": [concurrency], "input_lengths": [input_tokens],
                             "max_new_tokens": output_tokens},
            }
            if request.ttft_slo_ms is not None:
                plan["ttft_slo_ms"] = request.ttft_slo_ms
            try:
                check_capacity(observation, plan, limits, model, root, image["engine"])
            except ValueError:
                continue
            evidence = {"model_manifest_sha256": model["manifest"]["digest"], "image_digest": image["digest"],
                        "observation_digest": observation["digest"]}
            if model.get("revision") is not None:
                evidence["model_revision"] = model["revision"]
            if image.get("fleet_asset_revision") is not None:
                evidence["image_revision"] = image["fleet_asset_revision"]
            results.append({
                "topology": "single_gpu" if ranks == 1 else "single_node_tp", "engine": image["engine"],
                "nodes": [{"server_id": server["id"], "gpu_ids": ids, "model_asset": asset,
                           "image_asset": image["id"], "role": "serve"}],
                "basis": "capacity_estimate", "tensor_parallel_size": ranks, "total_gpus": ranks,
                "mem_fraction_static": fraction, "min_free_mib": min_free,
                "memory_parameter": "--mem-fraction-static" if image["engine"] == "sglang" else "--gpu-memory-utilization",
                "proposal_template": {"plan": plan, "limits": limits, "reason": reason,
                                      "recommendation_evidence": evidence},
            })
    return results, set() if results else (gaps or {"verify_rank_capacity"})


def image_import_checks(image, model):
    environment = image.get("environment") or {}
    if image.get("engine") != "sglang" or environment.get("probe_profile") != "sglang_pd":
        return set()
    model = {**model, "manifest_digest": model["manifest"]["digest"]}
    return {r["action"] for r in runtime_preparation(environment, model) if r["status"] != "passed"}


def pd_option(roles, basis, **metadata):
    nodes = [{key: role[key] for key in ("role", "server_id", "model_asset", "image_asset", "gpu_ids")} for role in roles]
    fractions = {r["draft_mem_fraction_static"] for r in roles}
    for node, role in zip(nodes, roles, strict=True):
        node["mem_fraction_static"] = role["draft_mem_fraction_static"]
    return {"topology": "prefill_decode", "engine": "sglang", "nodes": nodes, "basis": basis,
            "tensor_parallel_size": len(nodes[0]["gpu_ids"]), "total_gpus": sum(len(n["gpu_ids"]) for n in nodes),
            "mem_fraction_static": fractions.pop() if len(fractions) == 1 else None, **metadata}
