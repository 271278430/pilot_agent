"""Role-specific PD planning from a registered model and current device observations."""

import math
import re

from .distributed_preparation import runtime_preparation
from .pd_site_protocol import head_slice_fanout, head_slice_geometry, ranked_aux_contraction
from .resource_assessment import gpu_occupancy_known, manifest_weight_bytes, model_requirements
from .store import digest

UNEQUAL_TP_BLOCKER = "非等宽 TP 需要站点逐请求核验各层 KV 头的发送 rank、接收内容与 Decode 提交。"
UNEQUAL_TP_CROSSING = "该 TP 组合需要跨 rank 拆头，原版 Mooncake 切片覆盖了错误的头范围。请改选分片边界可对齐的宽度。"
MERGED_AUX_BLOCKER = "TP4 → TP2 的原版辅助消息没有发送 rank。请为支持的 BF16 纯 KV 模型新建带来源编号的双端配方，或选择可用的等宽 TP。"
QWEN_NESTED_ATTENTION = {"Qwen3_5ForConditionalGeneration", "Qwen3_5MoeForConditionalGeneration"}
QWEN_HYBRID_ATTENTION = QWEN_NESTED_ATTENTION | {"Qwen3NextForCausalLM"}


def frozen_fractions(receipt, task_id, plan_digest):
    """Report only the fractions recorded by the owner driver for this exact run."""
    scope = receipt.get("workload_scope")
    if (receipt.get("execution_mode") == "single_node_baseline" or receipt.get("task_id") != task_id
            or receipt.get("plan_digest") != plan_digest or not isinstance(scope, dict)
            or scope.get("plan_digest") != plan_digest or not re.fullmatch("[a-f0-9]{64}", str(scope.get("environment_sha256")))
            or not re.fullmatch("[a-f0-9]{32}", str(receipt.get("run_id")))):
        return None
    settings = scope.get("settings")
    if not isinstance(settings, dict):
        return None
    shared = settings.get("memory_fraction")
    fractions = {role: settings.get(role + "_memory_fraction", shared) for role in ("prefill", "decode")}
    if not all(type(n) in (int, float) and 0 < n < 1 for n in fractions.values()):
        return None
    if "memory_fraction" in settings and any(n != shared for n in fractions.values()):
        return None
    return {"run_id": receipt["run_id"], **fractions}


def role_capacity_inputs(plan, node):
    if plan.mode != "sglang_pd":
        return {"context_length": plan.context_length, "mem_fraction_static": plan.ray_memory_fraction,
                "max_running_requests": plan.max_concurrency, "attention_tp_size": plan.ray_tensor_parallel_size}
    parallel = plan.pd_parallel if plan.pd_runtime or plan.pd_dp_protocol else None
    prefill = node.role == "prefill"
    fraction = (parallel.prefill_memory_fraction if prefill else parallel.decode_memory_fraction) if parallel else (plan.pd_memory_fraction or 0.18)
    requests = (parallel.prefill_max_running_requests if prefill else parallel.decode_max_running_requests) if parallel else plan.max_concurrency
    return {"context_length": plan.context_length, "mem_fraction_static": fraction, "max_running_requests": requests,
            "attention_tp_size": len(node.gpu_ids) // (parallel.dp_size if parallel and parallel.dp_attention else 1)}


def sglang_attention_layout(plan, node, model, image):
    """Static head partition rules of the native SGLang 0.5.17 model classes."""
    if plan.mode != "sglang_pd" or plan.pd_parallel and not (plan.pd_runtime or plan.pd_dp_protocol):
        return None
    return _attention_layout(model, image, len(node.gpu_ids), role_capacity_inputs(plan, node)["attention_tp_size"])


def _attention_layout(model, image, width, attention_tp):
    if not model or not image:
        return None
    environment = image.get("environment") or {}
    packages = environment.get("packages") if isinstance(environment, dict) else None
    if (image.get("engine") != "sglang" or not isinstance(packages, dict) or packages.get("sglang") != "0.5.17"
            or any(row["status"] != "passed" for row in runtime_preparation(environment, model))):
        return None
    return _model_attention_layout(model["manifest"]["config"], width, attention_tp)


def _model_attention_layout(config, width, attention_tp):
    architectures = config.get("architectures")
    if not isinstance(architectures, list) or len(architectures) != 1 or not isinstance(architectures[0], str):
        return None
    architecture = architectures[0]
    # srt/models/{llama,qwen2}.py select get_parallel().tp_size; the Qwen3
    # implementations below select get_parallel().attn_tp_size instead.
    if architecture in {"LlamaForCausalLM", "Qwen2ForCausalLM"}:
        group = width
    elif architecture in QWEN_HYBRID_ATTENTION | {"Qwen3ForCausalLM", "Qwen3MoeForCausalLM"}:
        group = attention_tp
    else:
        return None
    if architecture in QWEN_NESTED_ATTENTION:
        config = config.get("text_config")
        if not isinstance(config, dict):
            return None
    query, kv = config.get("num_attention_heads"), config.get("num_key_value_heads")
    issues = []
    result = {"architecture": architecture, "sglang_version": "0.5.17", "attention_tp_size": group,
              "issues": issues}
    if type(query) is int and query > 0:
        if query % group:
            issues.append(f"{architecture} 的 {query} 个查询头无法均分给 {group} 个 Attention TP rank")
        else:
            result["query_heads_per_rank"] = query // group
    if type(kv) is int and kv > 0:
        if kv % group and group % kv:
            issues.append(f"{architecture} 的 {kv} 个 KV 头无法在 {group} 个 Attention TP rank 间均分或复制")
        else:
            result.update(kv_heads_per_rank=max(1, kv // group), kv_replication_factor=max(1, group // kv))
    layout = config.get("layer_types")
    if architecture in QWEN_HYBRID_ATTENTION and isinstance(layout, list) and "linear_attention" in layout:
        # These CUDA/MUSA Gated DeltaNet implementations slice both head
        # counts by attention TP, including their per-rank state tensors.
        for key in ("linear_num_key_heads", "linear_num_value_heads"):
            heads = config.get(key)
            if type(heads) is int and heads > 0:
                if heads % group:
                    issues.append(f"{architecture} 的 {key}={heads} 无法均分给 {group} 个 Attention TP rank")
                else:
                    result[key + "_per_rank"] = heads // group
    return result


def weight_review_tp_widths(config, minimum, gpu_count):
    reference = _model_attention_layout(config, 1, 1)
    text = config.get("text_config", config)
    if not reference or not isinstance(text, dict) or config.get("auto_map") or text.get("auto_map"):
        return None
    query, kv = text.get("num_attention_heads"), text.get("num_key_value_heads")
    if any(type(heads) is not int or heads <= 0 for heads in (query, kv)) or query % kv:
        return None
    architecture = reference["architecture"]
    hybrid = architecture in QWEN_HYBRID_ATTENTION
    if (text is not config) != (architecture in QWEN_NESTED_ATTENTION):
        return None
    layers = text.get("layer_types")
    if hybrid or layers is not None:
        if (not isinstance(layers, list) or not layers or len(layers) != text.get("num_hidden_layers")
                or any(kind not in ("full_attention", "linear_attention") for kind in layers)
                or ("linear_attention" in layers) != hybrid or "full_attention" not in layers):
            return None
    if hybrid and any(type(text.get(key)) is not int or text[key] <= 0 for key in ("linear_num_key_heads", "linear_num_value_heads")):
        return None
    return [width for width in range(minimum, min(gpu_count, 8) + 1) if not _model_attention_layout(config, width, width)["issues"]]


def _head_ranges(width, heads):
    size, replicas = max(1, heads // width), max(1, width // heads)
    return [(rank // replicas * size, (rank // replicas + 1) * size) for rank in range(width)]


def head_slice_eligible(plan, layout):
    from .pd_site_prefill import ORIGINAL_SHA256

    if type(plan) is not dict or type(layout) is not dict:
        return False
    try:
        roles = {n["role"]: {"server_id": n["server_id"], "gpu_ids": n["gpu_ids"]} for n in plan["nodes"]}
        p, d = (roles[r]["gpu_ids"] for r in ("prefill", "decode"))
        heads, dim = layout["kv_heads"], layout["connector"]["head_dim"]
        fanout = head_slice_fanout(plan)
        contraction = ranked_aux_contraction(plan)
        page = plan.get("pd_page_size", 1)
        geometry = head_slice_geometry(heads, len(p), len(d))
        if (not (fanout or contraction) or not geometry or type(dim) is not int or not 1 <= dim <= 65536 or type(page) is not int
                or layout["connector"].get("aux_protocol") != plan.get("pd_aux_protocol") or "request_blocker" in layout["connector"]
                or page not in (1, 2, 4) or type(layout.get("page_size", 1)) is not int or layout.get("page_size", 1) != page):
            return False
        source_heads, target_heads, replicas = geometry
        source_replicas = max(1, len(p) // heads)
        routes, slices = [], []
        for target in range(len(d)):
            if contraction:
                for source in (2 * target, 2 * target + 1):
                    start = source * source_heads
                    routes.append({"head_start": start, "head_end": start + source_heads, "prefill_ranks": [source], "decode_rank": target})
                    slices.append({"prefill_rank": source, "decode_rank": target, "source_offset_elements": 0,
                                   "destination_offset_elements": (source % 2) * source_heads * dim, "elements": source_heads * dim})
                continue
            source = target // fanout
            start = target // replicas * target_heads
            first = source // source_replicas * source_replicas
            owners = list(range(first, first + source_replicas))
            routes.append({"head_start": start, "head_end": start + target_heads, "prefill_ranks": owners, "decode_rank": target})
            for owner in owners:
                slices.append({"prefill_rank": owner, "decode_rank": target,
                               "source_offset_elements": (start - owner // source_replicas * source_heads) * dim,
                               "destination_offset_elements": 0, "elements": target_heads * dim})
        physical = layout["connector"].get("source_rank_by_target")
        if source_replicas > 1:
            if physical != [target // fanout for target in range(len(d))] or any(type(n) is not int for n in physical):
                return False
        elif physical is not None:
            return False
        return (p == sorted(set(p)) and d == sorted(set(d)) and all(type(device) is int and 0 <= device <= 127 for device in (*p, *d))
                and layout["status"] == "planned" and digest(roles) == digest(layout["roles"])
                and type(layout["layer_start"]) is int and layout["layer_start"] == 0
                and (not contraction or type(layout.get("schema_version")) is int and layout["schema_version"] == 1 and layout.get("basis") == "static")
                and type(layout["layer_end"]) is int and 1 <= layout["layer_end"] <= 2048
                and layout["architecture"] in {"LlamaForCausalLM", "Qwen2ForCausalLM", "Qwen3ForCausalLM", "Qwen3MoeForCausalLM"}
                and layout["sglang_version"] == "0.5.17" and layout["connector"]["connector_sha256"] == ORIGINAL_SHA256
                and layout["connector"]["method"] == "send_kvcache_slice" and digest(layout["routes"]) == digest(routes)
                and all(re.fullmatch("[a-f0-9]{64}", str(layout[k])) for k in ("model_manifest_sha256", "environment_sha256"))
                and re.fullmatch("sha256:[a-f0-9]{64}", str(layout["image_digest"])) is not None
                and digest(layout["connector"]["slices"]) == digest(slices) and layout["connector"]["status"] == ("replicated" if replicas > 1 else "aligned")
                and layout["connector"].get("declared_dtype") == "bfloat16" and layout["connector"]["declared_element_bytes"] == 2)
    except (AttributeError, KeyError, TypeError, ValueError):
        return False


def connector_head_slices(heads, roles, routes, config):
    from .pd_site_prefill import ORIGINAL_SHA256

    p, d = (len(roles[k]["gpu_ids"]) for k in ("prefill", "decode"))
    result = {"connector_sha256": ORIGINAL_SHA256, "method": "send_kvcache_slice", "scope": "per_token_per_layer_per_k_or_v"}
    dimension = config.get("head_dim")
    if "head_dim" not in config:
        hidden, query = config.get("hidden_size"), config.get("num_attention_heads")
        if type(hidden) is int and hidden > 0 and type(query) is int and query > 0 and hidden % query == 0:
            dimension = hidden // query
    if type(dimension) is not int or not 1 <= dimension <= 65536:
        return {**result, "status": "unavailable", "reason": "verify_head_dimension"}
    declared = [config[k] for k in ("torch_dtype", "dtype") if k in config]
    scalar_bytes = 2 if declared and all(v == declared[0] and v in ("bfloat16", "float16") for v in declared) else None
    result.update(head_dim=dimension, declared_element_bytes=scalar_bytes)
    if scalar_bytes and declared[0] == "bfloat16":
        result["declared_dtype"] = "bfloat16"
    a, b = max(1, heads // p), max(1, heads // d)
    samples = []
    for route in routes:
        dst = route["decode_rank"]
        dst_first = dst // max(1, d // heads) * b
        for src in route["prefill_ranks"]:
            src_first = src // max(1, p // heads) * a
            src_offset, dst_offset, count = (0, src_first % b, a) if p > d else (dst_first % a, 0, b)
            if (src_first + src_offset != route["head_start"] or dst_first + dst_offset != route["head_start"]
                    or count != route["head_end"] - route["head_start"] or src_offset + count > a or dst_offset + count > b):
                return {**result, "status": "incompatible", "reason": "slice_crosses_rank_boundary",
                        "conflict": {"prefill_rank": src, "decode_rank": dst, "required_heads": [route["head_start"], route["head_end"]],
                                     "source_heads": [src_first + src_offset, src_first + src_offset + count],
                                     "destination_heads": [dst_first + dst_offset, dst_first + dst_offset + count]}}
            samples.append({"prefill_rank": src, "decode_rank": dst, "source_offset_elements": src_offset * dimension,
                            "destination_offset_elements": dst_offset * dimension, "elements": count * dimension})
    return {**result, "status": "replicated" if max(p, d) > heads else "aligned", "slices": samples}


def pd_kv_shard_layout(plan, models, images):
    if not plan.unequal_pd_widths:
        return None
    result = {"schema_version": 1, "basis": "static", "status": "unavailable"}
    if plan.pd_parallel and (not plan.pd_runtime or plan.pd_parallel.dp_size != 1 or plan.pd_parallel.ep_size != 1
            or plan.pd_runtime.nextn or plan.pd_runtime.trust_remote_code):
        return {**result, "reason": "unsupported_parallel_recipe"}
    roles, assets = {}, {}
    for node in plan.nodes:
        model = next((m for m in models if m.get("server_id") == node.server_id and m["id"] == node.model_asset), None)
        image = next((i for i in images if i.get("server_id") == node.server_id and i["id"] == node.image_asset), None)
        roles[node.role] = {"server_id": node.server_id, "gpu_ids": node.gpu_ids}
        assets[node.role] = (model, image, role_capacity_inputs(plan, node)["attention_tp_size"])
    layout = asset_kv_shard_layout(plan.context_length, plan.pd_transport, roles, assets, aux_protocol=plan.pd_aux_protocol)
    if plan.pd_page_size != 1:
        layout["page_size"] = plan.pd_page_size
    return layout


def full_kv_geometry(model, context_length):
    config = model["manifest"]["config"]
    layers = config.get("num_hidden_layers")
    quantization = config.get("quantization_config") or {}
    return (model_requirements(model, context_length, 1)["known"]
            and all(type(n) is int and 1 <= n <= 65536 for n in
                    (layers, config.get("num_key_value_heads"), config.get("num_attention_heads")))
            and ("layer_types" not in config or config["layer_types"] == ["full_attention"] * layers)
            and (config.get("sliding_window") is None or config.get("use_sliding_window") is False)
            and not any(config.get(k) for k in ("auto_map", "text_config", "kv_cache_scheme", "kv_cache_dtype",
                                                 "attention_chunk_size", "num_nextn_predict_layers"))
            and isinstance(quantization, dict) and not quantization.get("kv_cache_scheme"))


def asset_kv_shard_layout(context_length, transport, roles, assets, *, aux_protocol=None):
    result = {"schema_version": 1, "basis": "static", "status": "unavailable"}
    configs, manifests, image_pins = [], set(), set()
    for role, (model, image, attention_tp) in assets.items():
        width = len(roles[role]["gpu_ids"])
        manifest = (model or {}).get("manifest")
        if (not isinstance(manifest, dict) or not isinstance(manifest.get("config"), dict)
                or manifest_weight_bytes(manifest) is None or model.get("manifest_digest") != manifest["digest"]
                or not image
                or image.get("backend") != "docker" or not re.fullmatch("sha256:[0-9a-f]{64}", str(image.get("digest")))):
            return {**result, "reason": "verify_assets"}
        layout = _attention_layout(model, image, width, attention_tp)
        if not layout:
            return {**result, "reason": "verify_model_class"}
        if layout["architecture"] not in {"LlamaForCausalLM", "Qwen2ForCausalLM", "Qwen3ForCausalLM", "Qwen3MoeForCausalLM"}:
            return {**result, "reason": "unsupported_cache_layout"}
        config = model["manifest"]["config"]
        if not full_kv_geometry(model, context_length):
            return {**result, "reason": "verify_full_kv_geometry"}
        if layout["issues"] or layout["attention_tp_size"] != width:
            return {**result, "reason": "incompatible_head_shards"}
        configs.append(config)
        manifests.add(model["manifest_digest"])
        image_pins.add((image["digest"], digest(image["environment"])))
    if len(manifests) != 1 or configs[0] != configs[1]:
        return {**result, "reason": "different_model"}
    if len(image_pins) != 1:
        return {**result, "reason": "different_runtime"}
    config = configs[0]
    heads = config["num_key_value_heads"]
    sources = {}
    for rank, span in enumerate(_head_ranges(len(roles["prefill"]["gpu_ids"]), heads)):
        sources.setdefault(span, []).append(rank)
    routes = []
    for target, (left, right) in enumerate(_head_ranges(len(roles["decode"]["gpu_ids"]), heads)):
        for (start, end), ranks in sources.items():
            if max(left, start) < min(right, end):
                routes.append({"head_start": max(left, start), "head_end": min(right, end),
                               "prefill_ranks": ranks, "decode_rank": target})
    image_digest, environment_digest = image_pins.pop()
    connector = connector_head_slices(heads, roles, routes, config)
    p, d = (len(roles[role]["gpu_ids"]) for role in ("prefill", "decode"))
    if transport == "ssh_tcp" and heads < p < d and head_slice_geometry(heads, p, d) and connector["status"] == "replicated":
        connector["source_rank_by_target"] = [target // (d // p) for target in range(d)]
    if transport == "ssh_tcp" and connector["status"] == "aligned" and (p, d) == (4, 2):
        if aux_protocol == "source_rank_v1" and all(image.get("platform") == "musa" for _, image, _ in assets.values()):
            connector["aux_protocol"] = aux_protocol
        else:
            connector["request_blocker"] = "shared_aux_slot_without_sender"
    return {**result, "status": "planned", "roles": roles, "model_manifest_sha256": manifests.pop(),
            "image_digest": image_digest, "environment_sha256": environment_digest,
            "architecture": config["architectures"][0], "sglang_version": "0.5.17",
            "layer_start": 0, "layer_end": config["num_hidden_layers"], "kv_heads": heads, "routes": routes,
            "connector": connector}


def shard_transfer_blocker(layout):
    return MERGED_AUX_BLOCKER if (layout or {}).get("connector", {}).get("request_blocker") == "shared_aux_slot_without_sender" else UNEQUAL_TP_BLOCKER


def _device_budget(observation, gpu_ids, fraction):
    if not observation or not gpu_occupancy_known(observation):
        return None, "refresh_observation"
    devices = {row["index"]: row for row in observation["gpus"]}
    occupied = {p["gpu_uuid"] for p in observation["gpu_processes"]}
    free = []
    for index in gpu_ids:
        row = devices.get(index, {})
        if row.get("uuid") in occupied:
            return None, "wait_for_idle_gpus"
        available, total = row.get("free_mib"), row.get("total_mib")
        if (row.get("platform") not in {"cuda", "musa"}
                or not all(type(n) in (int, float) and math.isfinite(n) for n in (available, total))
                or not 0 <= available <= total or total <= 0):
            return None, "refresh_observation"
        free.append((available, index))
    minimum, index = min(free)
    return {"limiting_gpu_id": index, "observed_min_free_mib": minimum,
            "static_budget_bytes": int(minimum * 1024**2 * fraction)}, None


def _linear_state(config, geometry, attention_tp, runtime):
    # These Gated DeltaNet layouts shard Q/K/V channels over attention TP.
    # Other hybrid architectures can have different state layouts.
    if config.get("model_type") not in {"qwen3_next", "qwen3_5_text", "qwen3_5_moe_text"} or not runtime:
        return None
    fields = [config.get(name) for name in ("linear_num_key_heads", "linear_num_value_heads", "linear_key_head_dim",
                                            "linear_value_head_dim", "linear_conv_kernel_dim")]
    if not all(type(n) is int and 1 <= n <= 65536 for n in fields):
        return None
    key_heads, value_heads, key_dim, value_dim, kernel = fields
    if key_heads % attention_tp or value_heads % attention_tp or kernel < 2:
        return None
    layers = geometry["linear_attention_layers"]
    conv = layers * ((2 * key_heads * key_dim + value_heads * value_dim) // attention_tp) * (kernel - 1)
    temporal = layers * (value_heads // attention_tp) * key_dim * value_dim
    dtype = runtime.mamba_ssm_dtype
    return {"conv_dtype_assumption": "bfloat16", "temporal_dtype_requested": dtype,
            "estimated_bytes_per_rank_per_slot": conv * 2 + temporal * (4 if dtype == "float32" else 2)}


def pd_capacity_advice(plan, node, model, observation, *, attention_layout=None, observation_action=None):
    """Explain a single-request sizing estimate; no result grants admission."""
    if plan.mode != "sglang_pd":
        return None
    if plan.pd_parallel and not (plan.pd_runtime or plan.pd_dp_protocol):
        return {"basis": "planning_estimate", "next_checks": ["complete_runtime_recipe"]}
    if not model:
        return {"basis": "planning_estimate", "next_checks": ["verify_local_asset"]}
    inputs = role_capacity_inputs(plan, node)
    if attention_layout:
        inputs["attention_tp_size"] = attention_layout["attention_tp_size"]
    attn_tp = inputs["attention_tp_size"]
    config = (model.get("manifest") or {}).get("config") or {}
    text_config = config.get("text_config") if isinstance(config, dict) else None
    requirements = model_requirements(model, plan.context_length, 1)
    geometry = requirements.get("attention_geometry")
    report = {"basis": "planning_estimate", **inputs, "tensor_ranks": len(node.gpu_ids),
              "fraction_source": "structured_runtime" if plan.pd_runtime or plan.pd_dp_protocol or plan.pd_memory_fraction is not None else "static_recipe_default",
              "dp_groups": plan.pd_parallel.dp_size if plan.pd_parallel else 1,
              "ep_size": plan.pd_parallel.ep_size if plan.pd_parallel else 1}
    if attention_layout:
        report["attention_layout"] = attention_layout
    budget, issue = (None, observation_action) if observation_action else _device_budget(observation, node.gpu_ids, inputs["mem_fraction_static"])
    checks = [issue] if issue else []
    if budget:
        report.update(budget)
    weights = requirements.get("weights_bytes")
    if type(weights) is int and weights > 0:
        report["even_shard_weight_bytes"] = (weights + len(node.gpu_ids) - 1) // len(node.gpu_ids)
    kv_heads = requirements.get("kv_heads")
    query_heads = requirements.get("query_heads")
    if geometry:
        report["full_attention_layers"] = geometry["full_attention_layers"]
        report["linear_attention_layers"] = geometry["linear_attention_layers"]
        config = text_config if isinstance(text_config, dict) else config
        kv_heads = config["num_key_value_heads"]
        query_heads = config["num_attention_heads"]
        kv = geometry["full_attention_kv_bytes_per_token_fp16"]
        state = _linear_state(config, geometry, attn_tp, plan.pd_runtime)
        if state:
            report["linear_state"] = state
        checks.append("measure_state_pool")
        if node.role == "decode" and plan.pd_runtime and plan.pd_runtime.nextn:
            report["draft_tokens"] = plan.pd_runtime.nextn.draft_tokens
            checks.append("measure_draft_buffers")
    elif requirements["known"]:
        kv = requirements["kv_bytes"] // plan.context_length
    else:
        kv = None
        checks.append("inspect_cache_layout")
    if attention_layout and attention_layout["issues"]:
        checks.append("inspect_attention_sharding")
    elif kv and kv_heads and query_heads % attn_tp == 0 and (kv_heads % attn_tp == 0 or attn_tp % kv_heads == 0):
        per_token = kv // kv_heads * max(1, kv_heads // attn_tp)
        report["full_kv_bytes_per_token_per_rank_fp16"] = per_token
        report["single_request_full_kv_bytes_per_rank_fp16"] = plan.context_length * per_token
        if budget and "even_shard_weight_bytes" in report:
            # Same 10% planning margin as the SGLang admission estimator.
            # The unused static budget excludes extra state, fragmentation,
            # unequal weight placement, allocator pools and runtime workspaces.
            room = budget["static_budget_bytes"] * 10 // 11 - report["even_shard_weight_bytes"]
            if room < plan.context_length * per_token:
                context = min(plan.context_length, max(0, room) // per_token)
                if context >= 512:
                    report["suggested_probe_context_length"] = context
                    checks.append("test_shorter_context")
                else:
                    checks.append("review_weight_placement")
            elif requirements["known"] and room < plan.context_length * per_token * inputs["max_running_requests"]:
                report["suggested_probe_request_cap"] = room // (plan.context_length * per_token)
                checks.append("test_lower_concurrency")
    elif kv:
        checks.append("inspect_attention_sharding")
    checks.append("measure_rank_peaks")
    report["next_checks"] = checks
    return report
