"""Compare placements against the registered fleet without allocating resources."""

import math
import re

from .contracts import Workload, target_tokens
from .distributed_preparation import runtime_preparation
from .fleet_worker import (
    PCP_MAX_SEQS,
    deployment_pid_binding,
    layout_observer_available,
    mla_pcp_placement,
    pcp_cuda_device,
    pid_budget,
)
from .node_authority import allowed_operations
from .parallel_layout import (
    candidate_layouts,
    layout_reference,
    prefill_context_readiness,
    single_layout,
)
from .resource_assessment import (
    balanced_pipeline_partition,
    check_capacity,
    hybrid_capacity,
    layout_memory,
    mla_pcp_capacity,
    model_requirements,
    pipeline_costs,
    pipeline_partition_with_budgets,
    rank_static_mib,
    suggested_fraction_bounds,
    suggested_host_limits,
    workspace_disk,
)
from .resource_contracts import deployment_memory_limit
from .stack_catalog import device_groups, select_stacks, supported_devices
from .store import digest


def advice_result(request, candidates=(), checks=(), exploratory=(), *, hybrid_capacity=None, calibration=None):
    # Reserve a visible slot for each topology before filling the remaining slots.
    ordered = sorted(candidates, key=lambda c: (
        c["total_gpus"], len(c["nodes"]), -c.get("min_free_mib", 0), c["engine"],
        tuple((n["server_id"], n["gpu_ids"], n["image_asset"]) for n in c["nodes"]),
        (c["mem_fraction_static"], c["context_length"], c["max_concurrency"]) if c["topology"] == "vllm_ray" else (),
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
        experiment = "measure_state_pool" if calibration and calibration["targets"] else "verify_capacity"
        if experiment == "verify_capacity":
            if any("review_musa_tcp_site" in option.get("required_checks", []) for option in exploratory):
                experiment = "compose_pair_draft"
            else:
                experiment = next((option["required_checks"][0] for option in exploratory
                                   if option["basis"] == "reviewed_draft" and option.get("required_checks")), experiment)
        if calibration and calibration.get("execution_blockers") in (["review_weight_loading_retry"], ["review_pid_limit"], ["review_pid_headroom"], ["review_pid_comparison"]):
            experiment = calibration["execution_blockers"][0]
            if experiment == "review_pid_comparison" and "review_deployment_pid_limit" in checks:
                experiment = "review_deployment_pid_limit"
            checks = (set(checks) - {"measure_state_pool"}) | {experiment}
    metric = {"resource_efficiency": "gpu_seconds_per_success",
              "latency": "ttft_p95_ms", "throughput": "ttft_goodput.requests_per_second"}[request.objective]
    return {
        "model_asset": request.model_asset, "objective": request.objective, "context_length": request.effective_context, **request.workload_selection,
        "concurrency": request.concurrency or 1, "preferred": preferred, "alternatives": alternatives,
        **({"comparison_engine": request.comparison_engine} if request.comparison_engine else {}),
        **({"single_node_gpu_count": request.single_node_gpu_count} if request.single_node_gpu_count else {}),
        **({"single_node_host_limits": request.single_node_host_limits.model_dump()} if request.single_node_host_limits else {}),
        **({"single_node_pid_limit": request.single_node_pid_limit} if request.single_node_pid_limit is not None else {}),
        "alternatives_total": len(others), "status": "baseline_available" if preferred else "needs_evidence",
        "blocking_checks": [] if preferred else sorted(set(checks)),
        "next_experiment": experiment,
        **({"hybrid_capacity": hybrid_capacity} if hybrid_capacity else {}),
        **({"calibration": calibration} if calibration else {}),
        "experiment_protocol": {
            "metric": metric, "ttft_slo_ms": request.ttft_slo_ms,
            "needs_ttft_slo": request.objective == "throughput" and request.ttft_slo_ms is None,
            "controls": ["model_manifest", "tokenizer", "request_set", "sampling", "warmup", "concurrency"],
            "record": ["quality", "attempted", "successful", "ttft_p95_ms", "elapsed_seconds", "gpu_count"],
        },
    }


def _gpu_group(image, devices, statics, ceiling):
    """Find a group that can share one engine memory setting on every rank."""
    engine = image["engine"]
    ranges = {}
    for gpu in devices:
        free, total = gpu.get("free_mib"), gpu.get("total_mib")
        if not all(type(v) in (float, int) and math.isfinite(v) for v in (free, total)) or not 2048 < free <= total:
            continue
        ranges[gpu["index"]] = {static: bounds for static in set(statics)
                                if (bounds := suggested_fraction_bounds(engine, static, free, total, ceiling))}
    rank_order = sorted(range(len(statics)), key=lambda rank: -statics[rank])
    fractions = sorted({lo for card in ranges.values() for lo, _ in card.values()})
    best = None
    for fraction in fractions:
        compatible = [gpu for gpu in devices if any(lo <= fraction <= hi for lo, hi in ranges.get(gpu["index"], {}).values())]
        for priority, group in device_groups(compatible):
            if len(group) < len(statics):
                continue
            remaining = sorted(group, key=lambda g: (-g["free_mib"], g["index"]))
            ids = [None] * len(statics)
            for rank in rank_order:
                selected = next((g for g in remaining if (bounds := ranges[g["index"]].get(statics[rank])) and bounds[0] <= fraction <= bounds[1]), None)
                if selected is None:
                    break
                ids[rank] = selected["index"]
                remaining.remove(selected)
            if None in ids:
                continue
            for static in set(statics):
                ranks = [index for index, value in enumerate(statics) if value == static]
                for rank, device in zip(ranks, sorted(ids[i] for i in ranks), strict=True):
                    ids[rank] = device
            weakest = min(g["free_mib"] for g in group if g["index"] in ids)
            comparison = (priority if len(statics) > 1 else 0, -weakest, fraction, ids)
            if best is None or comparison < best:
                best = comparison
    return (-best[1], best[2], best[3]) if best else None


def _pipeline_partitions(devices, requirements, layout, ceiling):
    tp, stages = layout["tensor_parallel_size"], layout["pipeline_parallel_size"]
    costs = pipeline_costs(requirements, tp)
    balanced = balanced_pipeline_partition(costs, stages)
    yield {**layout, "pipeline_layers": balanced}
    cards = [(gpu["total_mib"], math.floor(min(ceiling, gpu["free_mib"] / gpu["total_mib"]) * 1000)) for gpu in devices
             if all(type(gpu.get(k)) in (int, float) and math.isfinite(gpu[k]) for k in ("free_mib", "total_mib"))
             and 2048 < gpu["free_mib"] <= gpu["total_mib"]]
    if len({total for total, _ in cards}) < 2:
        return
    seen = {tuple(balanced)}
    for fraction in sorted({upper for _, upper in cards if upper >= 50}):
        totals = sorted((total for total, upper in cards if upper >= fraction), reverse=True)
        if len(totals) < stages * tp:
            continue
        budgets = [math.floor((total * (fraction / 1000) - 2048) * 1024**2 / 1.1)
                   for total in totals[tp - 1:stages * tp:tp]]
        lengths = pipeline_partition_with_budgets(costs, budgets)
        if lengths and tuple(lengths) not in seen:
            seen.add(tuple(lengths))
            yield {**layout, "pipeline_layers": lengths}


def _placement_for_layout(image, devices, requirements, ranks, layout, ceiling):
    layouts = [layout]
    if layout and layout.get("pipeline_parallel_size") == 2 and requirements.get("pipeline_weights"):
        layers = requirements["layer_count"]
        layouts = ({**layout, "pipeline_layers": [cut, layers - cut]} for cut in range(1, layers))
    elif layout and layout.get("pipeline_parallel_size", 1) > 2 and requirements.get("pipeline_weights"):
        layouts = _pipeline_partitions(devices, requirements, layout, ceiling)
    best = None
    for choice in layouts:
        try:
            statics, pipeline = layout_memory(requirements, ranks, choice)
        except ValueError:
            continue
        group = _gpu_group(image, devices, statics, ceiling)
        if not group:
            continue
        free, fraction, ids = group
        priority = (fraction, max(statics), -free, ids)
        if best is None or priority < best[0]:
            best = priority, choice, pipeline, group
    return best[1:] if best else None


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


def calibration_binding(executor):
    probe = (executor or {}).get("probe") or {}
    if (not executor or executor.get("platform") not in {"cuda", "musa"}
            or not all(re.fullmatch(r"[a-f0-9]{64}", str(executor.get(key))) for key in ("node_identity", "machine_identity"))
            or not re.fullmatch(r"[a-f0-9]{32}", str(probe.get("executor_epoch")))
            or not re.fullmatch(r"[a-f0-9]{64}", str(probe.get("worker_sha256")))
            or not re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", str(probe.get("boot_id")))):
        return None
    return digest({key: executor.get(key) for key in ("node_identity", "machine_identity", "platform", "root", "asset_root",
                  "storage_devices", "owner_namespace", "resource_owner_namespace", "cuda_runtime")} |
                  {key: probe[key] for key in ("boot_id", "executor_epoch", "worker_sha256")} |
                  ({"image_store": executor["image_store"]} if executor.get("image_store") else {}))


def calibration_static_mib(model, capacity, ranks):
    config = model["manifest"]["config"]
    text = config.get("text_config", config)
    if any(type(text.get(key)) is int and text[key] % ranks for key in ("linear_num_key_heads", "linear_num_value_heads")):
        raise ValueError("Hybrid attention heads cannot be evenly sharded across the selected ranks")
    known = {"weights_bytes": capacity["weights_bytes"], "kv_bytes": capacity["full_attention_kv_bytes_at_load_fp16"],
             "query_heads": text["num_attention_heads"], "kv_heads": text["num_key_value_heads"]}
    return rank_static_mib(known, ranks)


def workload_evidence(context, engine, length, output):
    if (length, output) == target_tokens(context, engine):
        return {}
    return {"input_tokens": length, "output_tokens": output}


def _calibration_targets(image, model, asset, observation, devices, capacity, executor, limits, selection, ceiling):
    groups = {}
    for gpu in devices:
        free, total = gpu.get("free_mib"), gpu.get("total_mib")
        if (all(type(n) in (int, float) and math.isfinite(n) for n in (free, total))
                and 2048 < free <= total):
            groups.setdefault((gpu.get("name"), gpu.get("driver"), total), []).append(gpu)
    choices = []
    for (name, driver, _), group in groups.items():
        group.sort(key=lambda g: (-g["free_mib"], g["index"]))
        limit = min(8, len(group)) if name and driver and "tensor_parallel" in image["stack_recipe"]["capabilities"] else 1
        for ranks in range(1, limit + 1):
            try:
                static = calibration_static_mib(model, capacity, ranks)
            except ValueError:
                continue
            free = group[ranks - 1]["free_mib"]
            if static <= free - 2048:
                choice = (ranks, -free, sorted(g["index"] for g in group[:ranks]))
                fraction = min(ceiling, math.floor((1 - 2048 / free) * 1000) / 1000)
                bounded = (name and driver and fraction >= min(0.18, ceiling) and static <= free * fraction and free * (1 - fraction) >= 2048
                           and _compatible_image(image, {**observation, "gpus": group[:ranks]}, model["manifest"]["config"], model["manifest"]["digest"]))
                choices.append((*choice, fraction if bounded else None))
    binding = calibration_binding(executor)
    return [_calibration_target(image, model, asset, observation, capacity, binding, limits, ids, fraction, selection)
            for _, _, ids, fraction in sorted(choices)]


def _calibration_target(image, model, asset, observation, capacity, binding, limits, ids, fraction, selection):
    target = {"server_id": model["server_id"], "model_asset": asset, "model_manifest_sha256": model["manifest"]["digest"],
            "image_asset": image["id"], "image_digest": image["digest"], "engine": image["engine"],
            "gpu_ids": ids, "observation_digest": observation["digest"],
            "context_length": capacity["context_length"], "concurrency": capacity["concurrency"], **selection}
    environment = image.get("environment") or {}
    check = (environment.get("cli_checks") or {}).get("sglang_calibration_hook")
    detail = (environment.get("cli_diagnostics") or {}).get("sglang_calibration_hook") or {}
    target["scheduler_hook"] = "unverified"
    if check is True and detail.get("status") == "ok" and detail.get("exit_code") == 0 and detail.get("missing_flags") == []:
        target["scheduler_hook"] = "matched"
    elif check is False and detail.get("status") == "failed" and detail.get("exception") == "CalibrationHookMismatchError":
        target["scheduler_hook"] = "unmatched"
    if not binding:
        return {**target, "review_blocker": "verify_calibration_executor"}
    if type(model.get("revision")) is not int or model["revision"] < 1:
        return {**target, "review_blocker": "verify_local_asset"}
    if type(image.get("fleet_asset_revision")) is not int or image["fleet_asset_revision"] < 1:
        return {**target, "review_blocker": "verify_serving_image"}
    if fraction is None:
        return {**target, "review_blocker": "verify_rank_capacity"}
    context = capacity["context_length"]
    workload = Workload.calibration(context, capacity["concurrency"], **selection)
    target["proposal_template"] = {
        "plan": {
            "title": "Hybrid attention capacity calibration",
            "goal": "Verify TP rank placement, sample device memory during loading, warm-up and generation, and collect available state-pool logs for one fixed batch.",
            "kind": "capacity_calibration", "strategy": "single", "performance_required": False,
            "machine_id": model["server_id"], "gpu_ids": ids, "model_asset": asset, "image_asset": image["id"],
            "deadline_seconds": limits["duration_seconds"],
            "serving": {"context_length": context, "mem_fraction_static": fraction, "max_new_tokens": workload.max_new_tokens,
                        "attention_backend": image["stack_recipe"]["attention_backends"][0]},
            "workload": workload.model_dump(),
        },
        "limits": limits, "reason": "Collect runtime evidence for the unknown memory footprint in one isolated batch.",
        "recommendation_evidence": {"model_manifest_sha256": target["model_manifest_sha256"], "image_digest": image["digest"],
            "observation_digest": observation["digest"], "executor_binding_sha256": binding,
            **workload_evidence(context, image["engine"], workload.input_lengths[0], workload.max_new_tokens),
            "model_revision": model["revision"], "image_revision": image["fleet_asset_revision"]},
    }
    return target


def calibrated_trial(target, model, observation, ttft_slo_ms, *, max_pid_limit=None):
    source = target.get("calibration_observation")
    template = target.get("proposal_template")
    if not source or not template:
        return None, None
    if template["recommendation_evidence"].get("pid_limit_failure") and (
            type(max_pid_limit) is not int or max_pid_limit < template["limits"]["pid_limit"]):
        return None, "review_deployment_pid_limit"
    readings = source["observations"]
    ids = target["gpu_ids"]
    pools = readings.get("rank_state_pool")
    capacity = hybrid_capacity(model, target["context_length"], target["concurrency"])
    if (not pools or [row["gpu_id"] for row in pools] != ids or not capacity
            or any(row["slots"] < target["concurrency"] or row["layers"] != capacity["linear_attention_layers"] for row in pools)):
        return None, "verify_rank_state_pool"
    if set(source["missing_measurements"]) - {"phase_memory_peaks", "rank_allocator_high_water", "rank_driver_high_water"} or not readings.get("phase_memory_samples"):
        return None, "verify_phase_samples"
    plan = template["plan"]
    fraction = plan["serving"]["mem_fraction_static"]
    known_static = calibration_static_mib(model, capacity, len(ids))
    free = readings["device_free_mib"]
    windows = readings["phase_memory_samples"]
    allocator = readings.get("rank_allocator_high_water")
    accounting = readings.get("rank_driver_high_water")
    devices = {g["index"]: g for g in observation["gpus"]}
    floors = []
    for i, device in enumerate(ids):
        gpu = devices[device]
        occupied = gpu["total_mib"] - free["before_start"][i]
        observed_free = min(min(free[phase][i], gpu["total_mib"] - row["sampled_max_used_mib"][i])
                            for phase, row in windows.items())
        growth = max(0, gpu["total_mib"] - observed_free - occupied)
        if allocator:
            growth = max(growth, max(row["reserved_peak_bytes"] for row in allocator["ranks"][i]["checkpoints"].values()) / 1024**2)
        if accounting:
            growth = max(growth, accounting["ranks"][i]["checkpoints"]["generated"]["max_used_mib"])
        limit = math.ceil(max((known_static + pools[i]["storage_bytes"] / 1024**2) / fraction,
                              2048 / (1 - fraction), growth + 2048))
        if observed_free < 2048 or gpu["free_mib"] < limit:
            return None, "verify_rank_capacity"
        floors.append(limit)
    workload = {**plan["workload"], "requests_per_case": max(4, 2 * target["concurrency"])}
    trial = {**plan, "title": "Calibrated inference trial", "goal": "Measure quality, latency and throughput at the calibrated load.",
             "kind": "deploy_verify", "performance_required": True, "workload": workload}
    if ttft_slo_ms is not None:
        trial["ttft_slo_ms"] = ttft_slo_ms
    evidence = {k: v for k, v in template["recommendation_evidence"].items() if k not in {"calibration_failure", "pid_limit_failure", "calibration_replay", "collector_sha256", "calibration_replay_after"}}
    evidence["calibration"] = {k: source[k] for k in ("task_id", "job_id", "evidence_sha256")}
    return {"topology": "single_gpu" if len(ids) == 1 else "single_node_tp", "engine": target["engine"],
            "basis": "calibrated_trial", "nodes": [{**{k: target[k] for k in ("server_id", "gpu_ids", "model_asset", "image_asset")}, "role": "serve"}],
            "tensor_parallel_size": len(ids), "total_gpus": len(ids), "min_free_mib": min(devices[i]["free_mib"] for i in ids),
            "required_free_mib": floors, "mem_fraction_static": fraction, "memory_parameter": "--mem-fraction-static",
            "proposal_template": {"plan": trial, "limits": template["limits"], "recommendation_evidence": evidence,
                                  "reason": "Run an independent serving trial at the calibrated placement and workload."}}, None


def _pcp_placement(image, model, devices, context, concurrency, ceiling):
    reason = prefill_context_readiness(image, model["manifest"]["config"])
    if reason != "pcp_mla_capacity_and_capture_unverified":
        return None, reason
    layout = {"tensor_parallel_size": 1, "prefill_context_parallel_size": 2}
    serving = {"parallel": layout, "disable_cuda_graph": True, "attention_backend": "flashmla"}
    capacity = mla_pcp_capacity(model, image, context, concurrency, layout, max_num_seqs=PCP_MAX_SEQS)
    if capacity is None:
        return None, reason
    if not layout_observer_available(image, serving):
        return None, "pcp_flashmla_recipe_unverified"
    eligible = [gpu for gpu in devices if pcp_cuda_device(gpu)]
    if len(eligible) < 2:
        return None, "pcp_flashmla_devices_unverified"
    group = _gpu_group(image, eligible, [capacity["planning_static_mib_per_rank"]] * 2, ceiling)
    return ((layout, None, group), None) if group else (None, "pcp_rank_memory_insufficient")


def single_node_candidates(request, server, row, observation, executor, matches, images, local_root, *, prefill_context_checks=None):
    policy = server["policy"]
    ceiling = deployment_memory_limit(policy)
    gaps = set(row["next_checks"]) & {"prepare_executor", "verify_node", "refresh_observation", "no_available_devices"}
    if observation and not re.fullmatch(r"[a-f0-9]{64}", str(observation.get("digest"))):
        gaps.add("refresh_observation")
    if not server["enabled"] or policy["mode"] != "review" or not {"inference", "containers"} <= allowed_operations(policy):
        gaps.add("review_policy")
    current = [m["id"] for m in row["model_assets"] if m["basis"] == "current"]
    if not current:
        gaps.add("verify_local_asset")
    if gaps:
        return [], gaps, []
    asset = request.model_asset if request.model_asset in current else min(current)
    model = matches[asset]
    config = model["manifest"]["config"]
    context, concurrency = request.effective_context, request.concurrency or 1
    if context > 32768:
        return [], {"check_context_limit"}, []
    requirements = model_requirements(model, context, concurrency, pipeline=True)
    if observation["accelerator_platform"] != "cuda":
        requirements.pop("pipeline_weights", None)
    capacity = hybrid_capacity(model, context, concurrency) if requirements.get("attention_geometry") else None
    eligible = [g for g in observation["gpus"] if g["index"] in row["idle_authorized_gpu_ids"]
                and g.get("platform") == observation["accelerator_platform"]]
    verified = [(i, devices) for i in images if i["server_id"] == server["id"] and (devices := supported_devices(i, eligible))
                and _compatible_image(i, {**observation, "gpus": devices}, config, model["manifest"]["digest"])]
    pcp_options = {}
    if context >= 8192 and observation["accelerator_platform"] == "cuda":
        for image, devices in verified:
            if image["engine"] != "vllm" or "tensor_parallel" not in image["stack_recipe"]["capabilities"]:
                continue
            limit = min(8, len(devices))
            ranks = [n for n in range(2, limit + 1, 2) if request.single_node_gpu_count in (None, n)]
            if ranks:
                selection, reason = _pcp_placement(image, model, devices, context, concurrency, ceiling)
                if selection and 2 in ranks:
                    pcp_options[image["id"]] = selection
                missing = [] if selection and 2 in ranks else ["single_node_pcp"]
                if any(n % 4 == 0 for n in ranks):
                    missing.append("single_node_mixed")
                if missing and prefill_context_checks is not None:
                    prefill_context_checks.append({"server_id": server["id"], "model_asset": asset, "image_asset": image["id"],
                        "engine_version": (image["environment"].get("packages") or {}).get("vllm"),
                        "reason": reason or "pcp_other_layout_unverified", "topologies": missing})
    if not requirements["known"] and not capacity and not pcp_options:
        return [], {requirements.get("check") or ("measure_state_pool" if requirements.get("attention_geometry") else "inspect_cache_layout")}, []
    root = local_root if server["connection"]["transport"] == "local" else executor["root"]
    limits = suggested_host_limits(policy, observation.get("cpu") or {}, observation.get("memory") or {},
                                   workspace_disk(observation.get("disks") or [], root), request.single_node_host_limits)
    if not limits:
        return [], {"verify_host_limits"}, []
    pid_binding = None
    if request.single_node_pid_limit is not None:
        if request.single_node_pid_limit > pid_budget(policy.get("max_pid_limit")):
            return [], {"review_deployment_pid_limit"}, []
        if server["connection"]["transport"] == "local" or not executor:
            return [], {"prepare_executor"}, []
        pid_binding = deployment_pid_binding(observation.get("pid_headroom"), request.single_node_pid_limit,
                                             (observation.get("identity") or {}).get("machine_fingerprint"))
        if (not pid_binding or executor.get("machine_identity") != pid_binding["machine_identity"]
                or (executor.get("probe") or {}).get("boot_id") != pid_binding["boot_id"]
                or policy.get("deployment_pid_parent") not in (None, pid_binding["docker_parent"])):
            return [], {"observe_deployment_pid_parent"}, []
        limits["pid_limit"] = request.single_node_pid_limit
    elif policy.get("max_pid_limit") is not None and policy["max_pid_limit"] < 512:
        limits["pid_limit"] = policy["max_pid_limit"]
    if not verified:
        return [], {"verify_serving_image"}, []
    results, calibrations = [], []
    for image, devices in verified:
        try:
            input_tokens, output_tokens = target_tokens(context, image["engine"], **request.workload_selection)
        except ValueError:
            gaps.add("workload_context_exceeded")
            continue
        issues = image_import_checks(image, model, require_collector=bool(capacity))
        if issues:
            gaps.update(issues)
            continue
        if capacity:
            remote = executor if server["connection"]["transport"] in {"ssh", "ssh_chain", "existing_tunnel"} else None
            targets = _calibration_targets(image, model, asset, observation, devices, capacity, remote, limits, request.workload_selection, ceiling)
            if request.single_node_gpu_count:
                targets = [t for t in targets if len(t["gpu_ids"]) == request.single_node_gpu_count]
            calibrations.extend(targets)
            gaps.add("measure_state_pool" if targets else "verify_rank_capacity")
            continue
        stack = image["stack_recipe"]
        context_headroom = 2 if image["engine"] == "sglang" else 0
        reason = "Measure a resource-matched baseline."
        if context_headroom:
            reason += " The SGLang baseline leaves at least 2 context tokens free for its fixed-length generation test."
        max_ranks = min(len(devices), 8) if "tensor_parallel" in stack["capabilities"] else 1
        observe_ranks = image["environment"].get("cli_checks", {}).get("vllm_server_help") is True and layout_observer_available(
            image, {"parallel": {"tensor_parallel_size": 1}, "disable_cuda_graph": True})
        layouts = ((ranks, topology, layout) for ranks in range(1, max_ranks + 1) if request.single_node_gpu_count in (None, ranks)
                   for topology, layout in candidate_layouts(ranks, config, context, verified_pipeline=bool(requirements.get("pipeline_weights")))
                   if layout is None or (image["engine"] == "vllm" and image.get("environment", {}).get("cli_checks", {}).get("vllm_server_help") is True))
        if not requirements["known"]:
            selected = pcp_options.get(image["id"])
            layouts = [(2, "single_node_pcp", selected[0])] if selected else ()
        for ranks, topology, layout in layouts:
            tensor_ranks = layout["tensor_parallel_size"] if layout else ranks
            pcp = topology == "single_node_pcp"
            selection = pcp_options[image["id"]] if pcp else _placement_for_layout(image, devices, requirements, ranks, layout, ceiling)
            if not selection:
                continue
            layout, pipeline, group = selection
            min_free, fraction, ids = group
            plan = {
                "title": "Inference baseline", "goal": "Measure quality, latency and throughput at the selected load.",
                "kind": "deploy_verify", "machine_id": server["id"], "gpu_ids": ids, "model_asset": asset,
                "image_asset": image["id"],
                "deadline_seconds": limits["duration_seconds"],
                "serving": {"context_length": context, "mem_fraction_static": fraction,
                            **({"max_new_tokens": output_tokens} if request.output_tokens is not None else {}),
                            **({"attention_backend": "flashmla", "disable_cuda_graph": True} if pcp else
                               {"attention_backend": stack["attention_backends"][0]})},
                "workload": {"concurrency": [concurrency], "input_lengths": [input_tokens],
                             "requests_per_case": max(4, concurrency), "max_new_tokens": output_tokens},
            }
            if request.ttft_slo_ms is not None:
                plan["ttft_slo_ms"] = request.ttft_slo_ms
            if layout:
                plan["serving"]["parallel"] = layout
            elif observe_ranks:
                plan["serving"]["parallel"] = {"tensor_parallel_size": ranks}
            try:
                geometry = single_layout(plan, model, image)
            except ValueError:
                if layout:
                    continue
                plan["serving"].pop("parallel", None)
                geometry = None
            reference = {}
            if geometry:
                reference = layout_reference(plan["serving"]["parallel"], geometry)
                plan["serving"]["parallel"] = reference["parallel"]
                reference.update(parallel_layout=geometry, rank_capture_available=pcp or observe_ranks)
            if pipeline:
                reference["pipeline_memory"] = pipeline
            try:
                checked = check_capacity(observation, plan, limits, model, root, image["engine"], image=image)
                if pcp:
                    reference["mla_pcp_capacity"] = checked["mla_pcp_capacity"]
                    reference["mla_pcp_placement"] = mla_pcp_placement((observation.get("identity") or {}).get("machine_fingerprint"),
                                                                       ids, observation["gpus"])
            except ValueError:
                continue
            evidence = {"model_manifest_sha256": model["manifest"]["digest"], "image_digest": image["digest"],
                        "observation_digest": observation["digest"], **workload_evidence(context, image["engine"], input_tokens, output_tokens)}
            if model.get("revision") is not None:
                evidence["model_revision"] = model["revision"]
            if image.get("fleet_asset_revision") is not None:
                evidence["image_revision"] = image["fleet_asset_revision"]
            results.append({
                "topology": topology, "engine": image["engine"],
                "nodes": [{"server_id": server["id"], "gpu_ids": ids, "model_asset": asset,
                           "image_asset": image["id"], "role": "serve"}],
                "basis": "capacity_estimate", "tensor_parallel_size": tensor_ranks, "total_gpus": ranks,
                **reference,
                "mem_fraction_static": fraction, "min_free_mib": min_free,
                "memory_parameter": "--mem-fraction-static" if image["engine"] == "sglang" else "--gpu-memory-utilization",
                "proposal_template": {"plan": plan, "limits": limits, "reason": reason,
                                      "recommendation_evidence": evidence},
            })
    selected = {}
    if request.single_node_host_limits:
        selected["single_node_host_limits"] = request.single_node_host_limits.model_dump()
    if pid_binding:
        selected.update(single_node_pid_limit=request.single_node_pid_limit, pid_parent_sha256=digest(pid_binding))
    for item in [*results, *calibrations]:
        if template := item.get("proposal_template"):
            template["recommendation_evidence"].update(selected)
    groups = {}
    for option in results:
        if option.get("rank_capture_available"):
            node, = option["nodes"]
            groups.setdefault((node["image_asset"], tuple(node["gpu_ids"])), []).append(option)
    for options in groups.values():
        fraction = max(option["mem_fraction_static"] for option in options)
        for option in options:
            option["mem_fraction_static"] = fraction
            option["proposal_template"]["plan"]["serving"]["mem_fraction_static"] = fraction
    return results, set() if results else (gaps or {"verify_rank_capacity"}), calibrations


def image_import_checks(image, model, *, require_collector=False):
    environment = image.get("environment") or {}
    if image.get("engine") != "sglang":
        return {"verify_state_pool_collector"} if require_collector else set()
    if not require_collector and environment.get("probe_profile") != "sglang_pd":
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
