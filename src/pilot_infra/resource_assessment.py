"""Evidence-based capacity analysis, never a grant or an installation claim."""

import json
import math
import re
from bisect import bisect_right
from functools import cache
from itertools import accumulate
from pathlib import Path

from .fleet_worker import PCP_MAX_SEQS, layout_observer_available, pcp_cuda_device, uses_mla_pcp
from .resource_contracts import ResourceLimits, deployment_memory_limit
from .stack_catalog import supported_devices
from .store import digest

GIB = 1024**3
VLLM_RUNTIME_HEADROOM_MIB = 2048


def gpu_occupancy_known(observation):
    """Only a complete probe may classify an empty process list as idle."""
    gpus = observation.get("gpus")
    processes = observation.get("gpu_processes")
    if observation.get("gpu_processes_known") is not True or not isinstance(gpus, list) or not isinstance(processes, list):
        return False
    if not gpus or not all(
        isinstance(gpu, dict) and isinstance(gpu.get("uuid"), str) and gpu["uuid"]
        and type(gpu.get("index")) is int and gpu["index"] >= 0 for gpu in gpus
    ):
        return False
    uuids = {gpu["uuid"] for gpu in gpus}
    indices = {gpu["index"] for gpu in gpus}
    return len(uuids) == len(gpus) and len(indices) == len(gpus) and all(
        isinstance(process, dict) and isinstance(process.get("gpu_uuid"), str)
        and process["gpu_uuid"] in uuids for process in processes
    )


def check_gpu_occupancy(observation, gpu_ids, *, allow_shared=False):
    if not gpu_ids:
        return
    if not gpu_occupancy_known(observation):
        raise ValueError("GPU进程占用未知，请检查设备查询并重新观测")
    devices = {g.get("index"): g for g in observation["gpus"]}
    if any(index not in devices for index in gpu_ids):
        raise ValueError("GPU设备未在完整观测中发现")
    busy = {p["gpu_uuid"] for p in observation["gpu_processes"]}
    if not allow_shared and any(devices[index]["uuid"] in busy for index in gpu_ids):
        raise ValueError("设备已有业务占用；未批准共享负载")


def calibration_devices(observation, gpu_ids):
    cards = {g["index"]: g for g in observation["gpus"]}
    if len(cards) != len(observation["gpus"]) or any(i not in cards for i in gpu_ids):
        raise ValueError("校准设备编号与整机观测不匹配")
    devices = [tuple(cards[i].get(k) for k in ("platform", "uuid", "name", "driver", "total_mib")) for i in gpu_ids]
    if (not devices or len({d[1] for d in devices}) != len(devices)
            or any(d[0] not in {"cuda", "musa"} or not all(isinstance(v, str) and v for v in d[1:4])
                   or type(d[4]) not in (int, float) or not math.isfinite(d[4]) or d[4] <= 0 for d in devices)):
        raise ValueError("所选设备缺少可验证的物理身份")
    return devices


def calibration_conditions(plan, limits, evidence, observation):
    return digest({"serving": plan["serving"], "workload": plan["workload"], "limits": limits,
                   "assets_and_executor": {k: v for k, v in evidence.items() if k not in {"observation_digest", "single_node_host_limits", "single_node_pid_limit"}},
                   "devices": calibration_devices(observation, plan["gpu_ids"])})


def workspace_disk(disks, root):
    directory = str(root).replace("\\", "/").rstrip("/")
    matching = [
        d
        for d in disks
        if directory == d["mount"].replace("\\", "/").rstrip("/")
        or directory.startswith(d["mount"].replace("\\", "/").rstrip("/") + "/")
    ]
    return max(matching, key=lambda d: len(d["mount"]), default=None)


def _attention_dimensions(config):
    fields = [config.get(k) for k in ("num_hidden_layers", "num_key_value_heads", "hidden_size", "num_attention_heads")]
    if not all(type(value) is int and value > 0 for value in fields):
        return None
    layers, kv_heads, hidden, query_heads = fields
    if query_heads % kv_heads or ("head_dim" not in config and hidden % query_heads):
        return None
    head_dim = config.get("head_dim", hidden // query_heads)
    if type(head_dim) is not int or head_dim <= 0:
        return None
    return layers, kv_heads, head_dim


def _hybrid_attention_geometry(config):
    """Describe only the conventional KV portion of an explicit full/linear layer layout."""
    dimensions = _attention_dimensions(config)
    layout = config.get("layer_types")
    if not dimensions or not isinstance(layout, list) or len(layout) != dimensions[0]:
        return None
    if any(kind not in ("full_attention", "linear_attention") for kind in layout):
        return None
    full = layout.count("full_attention")
    if not 0 < full < len(layout):
        return None
    _, kv_heads, head_dim = dimensions
    return {"full_attention_layers": full, "linear_attention_layers": len(layout) - full,
            "full_attention_kv_bytes_per_token_fp16": 2 * full * kv_heads * head_dim * 2}


def model_context_limit(config):
    text = config.get("text_config")
    limit = (text if isinstance(text, dict) else config).get("max_position_embeddings")
    return limit if type(limit) is int and limit > 0 else None


def manifest_weight_bytes(manifest):
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        return None
    sizes = {}
    for entry in files:
        if not isinstance(entry, dict):
            return None
        path, size = entry.get("path"), entry.get("bytes")
        if (not isinstance(path, str) or not path or path in sizes or type(size) is not int or size < 0
                or not re.fullmatch(r"[0-9a-f]{64}", str(entry.get("sha256")))):
            return None
        sizes[path] = size
    if ("config.json" not in sizes or not ("tokenizer.json" in sizes or any(p.endswith(".model") for p in sizes))
            or type(manifest.get("bytes")) is not int or sum(sizes.values()) != manifest["bytes"]
            or digest(files) != manifest.get("digest")):
        return None
    weights = {p: n for p, n in sizes.items() if p.endswith(".safetensors")}
    if (not weights or min(weights.values()) == 0 or "adapter_config.json" in sizes
            or "adapter_model.safetensors" in weights):
        return None
    shards = [re.fullmatch(r"(.+)-([0-9]{1,8})-of-([0-9]{1,8})\.safetensors", p) for p in weights]
    if len(weights) > 1 or any(shards) or "model.safetensors.index.json" in sizes:
        if ("model.safetensors.index.json" not in sizes or not all(shards)
                or len({s[1] for s in shards}) != 1 or any(int(s[3]) != len(shards) for s in shards)
                or {int(s[2]) for s in shards} != set(range(1, len(shards) + 1))):
            return None
    return sum(weights.values())


def hybrid_capacity(model, context, concurrency):
    if (not model or model.get("basis") != "current" or not model.get("server_id")
            or any(type(value) is not int or value <= 0 for value in (context, concurrency))):
        return None
    manifest = model.get("manifest")
    config = manifest.get("config") if isinstance(manifest, dict) else None
    if not isinstance(config, dict) or (limit := model_context_limit(config)) is not None and context > limit:
        return None
    text = config.get("text_config", config)
    if not isinstance(text, dict) or any(part.get("kv_lora_rank") is not None for part in (config, text)):
        return None
    geometry = _hybrid_attention_geometry(text)
    if not geometry or any(key in text for key in ("k_head_dim", "v_head_dim", "qk_nope_head_dim", "qk_rope_head_dim")):
        return None
    weights = manifest_weight_bytes(manifest)
    if weights is None:
        return None
    return {
        "model_manifest_sha256": manifest["digest"], "weights_bytes": weights, **geometry,
        "full_attention_kv_bytes_at_load_fp16": geometry["full_attention_kv_bytes_per_token_fp16"] * context * concurrency,
        "context_length": context, "concurrency": concurrency, "unknown": ["linear_state_pool", "runtime_peak_memory"],
        "next_check": "measure_state_pool",
    }


def mla_pcp_capacity(model, image, context, concurrency, layout, *, block_size=64, max_num_seqs=None):
    from .parallel_layout import dense_mla_pcp_geometry

    if (not isinstance(model, dict) or not isinstance(image, dict) or not isinstance(layout, dict)
            or model.get("basis", "current") != "current" or image.get("basis", "current") != "current" or not model.get("server_id")
            or model["server_id"] != image.get("server_id") or image.get("engine") != "vllm" or image.get("platform") != "cuda"
            or ((image.get("environment") or {}).get("packages") or {}).get("vllm") != "0.35.0"
            or not re.fullmatch(r"sha256:[a-f0-9]{64}", str(image.get("digest")))
            or type(block_size) is not int or block_size != 64
            or any(type(n) is not int or not 1 <= n < 2**31 for n in (context, concurrency))
            or max_num_seqs is not None and (type(max_num_seqs) is not int or not concurrency <= max_num_seqs <= 65536)):
        return None
    tp, pcp = layout.get("tensor_parallel_size"), layout.get("prefill_context_parallel_size")
    if (any(type(n) is not int or not 1 <= n <= 8 for n in (tp, pcp)) or pcp < 2 or tp * pcp > 8
            or any(type(layout.get(k, 1)) is not int or layout.get(k, 1) != 1 for k in ("pipeline_parallel_size", "decode_context_parallel_size"))
            or layout.get("enable_expert_parallel", False) is not False or layout.get("pipeline_layers")):
        return None
    manifest = model.get("manifest")
    if (not isinstance(manifest, dict) or model.get("manifest_digest") != manifest.get("digest")
            or not re.fullmatch(r"[a-f0-9]{64}", str(manifest.get("digest")))):
        return None
    config = manifest.get("config")
    geometry = dense_mla_pcp_geometry(config)
    if not geometry or geometry["layers"] > 256 or geometry["query_heads"] % tp or not (limit := model_context_limit(config)) or context > limit:
        return None
    weights = manifest_weight_bytes(manifest)
    if not weights:
        return None
    layers = geometry["layers"]
    token_bytes = 2 * (geometry["latent_width"] + geometry["rope_width"])
    block_bytes = block_size * token_bytes * layers
    blocks_per_request = (context + block_size - 1) // block_size
    required_blocks = concurrency * blocks_per_request + 1
    workspace_rows = None if max_num_seqs is None else min(max(8 * context, 4 * max_num_seqs * block_size), 65536)
    workspace_bytes = None if workspace_rows is None else ((workspace_rows + block_size - 1) // block_size) * block_size * token_bytes
    workspace_bound = 65536 * token_bytes
    planning_static = (weights + required_blocks * block_bytes + (workspace_bytes or workspace_bound)) * 1.1 / 1024**2
    return {"model_manifest_sha256": manifest["digest"], "image_digest": image["digest"], "tensor_parallel_size": tp,
            "prefill_context_parallel_size": pcp, "context_length": context, "concurrency": concurrency, "cache_dtype": "torch.bfloat16",
            **geometry, "cache_block_size": block_size, "cache_bytes_per_layer_token": token_bytes, "cache_bytes_per_block_per_rank": block_bytes,
            "blocks_per_request": blocks_per_request, "reserved_null_blocks": 1, "required_cache_blocks": required_blocks,
            "required_kv_bytes_per_rank": required_blocks * block_bytes, "checkpoint_bytes_per_pcp_group": weights,
            "chunked_prefill_workspace_bytes_per_builder": workspace_bytes, "chunked_prefill_workspace_upper_bound_bytes_per_builder": workspace_bound,
            "planning_static_mib_per_rank": planning_static, "planning_instance_mib_per_rank": planning_static + VLLM_RUNTIME_HEADROOM_MIB,
            "missing_measurements": ["rank_weight_memory", "rank_non_kv_memory", "rank_cache_pool"]}


def mla_pcp_rank_budgets(capacity, ranks):
    count = capacity["tensor_parallel_size"] * capacity["prefill_context_parallel_size"]
    if ((capacity["tensor_parallel_size"], capacity["prefill_context_parallel_size"]) != (1, 2)
            or type(ranks) is not list or len(ranks) != count):
        raise ValueError("MLA capacity requires every original PCP/TP rank")
    measured = []
    for rank, row in enumerate(ranks):
        if (type(row) is not dict or type(row.get("rank")) is not int or row["rank"] != rank or type(row.get("pcp_rank")) is not int
                or row["pcp_rank"] != rank or row.get("pcp_group") != list(range(count))
                or any(type(n) is not int for n in row["pcp_group"]) or type(row.get("capacity")) is not dict):
            raise ValueError("MLA capacity has a missing or repeated rank")
        sample = row["capacity"]
        fields = ("requested_memory", "model_memory_usage", "peak_activation_memory", "available_kv_cache_memory_bytes", "cache_num_blocks", "cache_block_size")
        if (any(type(sample.get(k)) is not int or not 0 <= sample[k] < 2**63 for k in fields)
                or sample.get("cache_dtype") != capacity["cache_dtype"] or sample["cache_block_size"] != capacity["cache_block_size"]):
            raise ValueError("MLA rank profile or cache type differs from the reviewed layout")
        requested, weights, peak, available, blocks = (sample[k] for k in fields[:5])
        non_kv = requested - available
        allocated = blocks * capacity["cache_bytes_per_block_per_rank"]
        if (weights <= 0 or non_kv < weights + peak or blocks < capacity["required_cache_blocks"] or not 0 < allocated <= available
                or measured and blocks != measured[0]["cache_num_blocks"]):
            raise ValueError("MLA rank pool or profiled memory cannot cover the reviewed cache budget")
        measured.append({"rank": rank, "tensor_rank": rank % capacity["tensor_parallel_size"],
                         "prefill_context_rank": rank // capacity["tensor_parallel_size"], "requested_bytes": requested,
                         "weight_bytes": weights, "peak_activation_bytes": peak, "profiled_non_kv_bytes": non_kv,
                         "available_kv_bytes": available, "cache_num_blocks": blocks, "allocated_kv_bytes": allocated,
                         "required_kv_bytes": capacity["required_kv_bytes_per_rank"]})
    return measured


def model_requirements(model, context, concurrency, *, pipeline=False):
    if not model:
        return {"known": False, "reason": "尚未选择已登记模型"}
    try:
        if model.get("server_id"):
            config = model["manifest"]["config"]
            weights = sum(
                f["bytes"] for f in model["manifest"]["files"] if f["path"].endswith(".safetensors")
            )
        else:
            path = Path(model["path"])
            config = json.loads((path / "config.json").read_text(encoding="utf-8"))
            weights = sum(p.stat().st_size for p in path.glob("*.safetensors"))
    except (OSError, ValueError, KeyError, TypeError):
        return {"known": False, "reason": "模型配置或权重大小无法核验"}
    if not isinstance(config, dict):
        return {"known": False, "reason": "模型配置格式无效，容量不能判定通过"}
    if (limit := model_context_limit(config)) is not None and context > limit:
        return {"known": False, "check": "check_context_limit", "reason": "请求上下文超过模型声明的长度"}
    text_config = config.get("text_config")
    configurations = [config] + ([text_config] if isinstance(text_config, dict) else [])
    latent = any(part.get("kv_lora_rank") is not None for part in configurations)
    hybrid = any(
        (isinstance(part.get("layer_types"), list)
         and any(layer != "full_attention" for layer in part["layer_types"]))
        or any(key in part for key in ("mamba_ssm_dtype", "linear_num_key_heads", "linear_num_value_heads"))
        for part in configurations
    )
    dimensions = _attention_dimensions(config)
    nested = _attention_dimensions(text_config) if isinstance(text_config, dict) else None
    extra_encoder = config.get("is_encoder_decoder") is True or any(config.get(k) is not None for k in
        ("vision_config", "audio_config", "encoder_config", "vision_tower"))
    separate_kv_dims = any(key in part for part in configurations for key in ("k_head_dim", "v_head_dim", "qk_nope_head_dim", "qk_rope_head_dim"))
    scope_unknown = extra_encoder or separate_kv_dims or isinstance(text_config, dict) and (dimensions != nested or
        config.get("num_attention_heads") != text_config.get("num_attention_heads"))
    kv = None
    if dimensions and weights > 0 and not hybrid and not latent and not scope_unknown:
        layers, heads, head_dim = dimensions
        kv = 2 * layers * heads * head_dim * 2 * context * concurrency
    geometry = (_hybrid_attention_geometry(configurations[-1]) if hybrid and not latent else None)
    reason = "KV配置缺失，容量不能判定通过"
    if kv is not None:
        reason = "权重 + KV + 2 GiB工作区的规划估算，启动时重新核验"
    elif hybrid:
        reason = "混合注意力模型的额外状态容量尚无核验规则，不能判定通过"
    elif latent:
        reason = "多头潜在注意力（MLA）的缓存布局待核验，容量未知"
    elif extra_encoder:
        reason = "文本 KV 估算未覆盖额外编码器的运行内存，需按目标负载实测"
    elif separate_kv_dims:
        reason = "模型声明了单独的 K/V 维度，需要核验实际缓存布局"
    elif scope_unknown:
        reason = "需核对引擎实际采用的文本配置，顶层与嵌套配置未能确认相同的注意力维度"
    partial = {}
    if pipeline and kv is not None:
        partial.update(layer_count=dimensions[0], hidden_size=config["hidden_size"])
        if model.get("server_id"):
            manifest = model["manifest"]
            profile = manifest.get("pipeline_weights")
            signature = manifest.get("digest")
            if profile and digest(manifest["files"]) != signature:
                profile = None
        else:
            from .fleet_worker import pipeline_weight_profile

            signature = model.get("manifest_digest")
            base = Path(model["path"]).resolve()
            try:
                files = [{"path": p.name, "bytes": p.stat().st_size} for p in sorted(base.glob("*.safetensors"))]
                profile = pipeline_weight_profile(base, config, files, signature)
            except OSError:
                profile = None
        if valid_pipeline_profile(profile, signature, config, weights):
            partial["pipeline_weights"] = profile
    if nested and scope_unknown and not hybrid and not latent and not separate_kv_dims:
        layers, heads, head_dim = nested
        partial["text_kv_bytes_at_load_fp16"] = 2 * layers * heads * head_dim * 2 * context * concurrency
    return {
        "known": kv is not None,
        "weights_bytes": weights,
        "kv_bytes": kv,
        "kv_heads": dimensions[1] if dimensions else None,
        "query_heads": config["num_attention_heads"] if dimensions else None,
        **partial,
        **({"attention_geometry": geometry} if geometry else {}),
        "dtype_assumption": "KV按BF16/FP16两字节估算",
        "context_length": context,
        "concurrency": concurrency,
        "minimum_gpu_gib": (weights + kv + 2 * GIB) / GIB if kv is not None else None,
        "reason": reason,
    }


def suggested_host_limits(policy, cpu, memory, disk, requested=None):
    """Reserve experiment quotas within both the current sample and the owner's bounds."""
    cores = cpu.get("affinity_cores")
    available = memory.get("available_bytes")
    space = (disk or {}).get("available_bytes")
    if type(cores) is not int or cores < 1 or not all(
        type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in (available, space)
    ):
        return None
    limits = {
        "cpu_cores": min(policy["max_cpu_cores"], cores),
        "memory_gib": min(policy["max_memory_gib"], available / GIB * 0.8),
        "disk_gib": min(policy["max_disk_gib"], space / GIB * 0.8),
        "duration_seconds": policy["max_duration_seconds"],
    }
    if requested:
        selected = requested.model_dump()
        return selected if all(value <= limits[key] for key, value in selected.items()) else None
    limits = {key: min(default, limits[key]) for key, default in ResourceLimits().model_dump().items()}
    if limits["memory_gib"] < 0.5 or limits["disk_gib"] < 0.1 or limits["duration_seconds"] < 120:
        return None
    return limits


def assess(server, observation, assets, model_id=None, context=4096, concurrency=2, root=None):
    from .node_authority import allowed_operations

    remote = server["connection"]["transport"] != "local"
    model = next(
        (m for m in assets["models"] if m["id"] == model_id
         and (m.get("server_id") == server["id"] if remote else m.get("server_id") in (None, server["id"]))),
        None,
    )
    requirements = model_requirements(model, context, concurrency)
    policy = server["policy"]
    occupancy_known = gpu_occupancy_known(observation)
    devices = []
    for gpu in observation.get("gpus", []):
        free, total = gpu.get("free_mib"), gpu.get("total_mib")
        known = (
            all(type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in (free, total))
            and total > 0
            and free <= total
        )
        required = requirements.get("minimum_gpu_gib")
        devices.append(
            {
                **gpu,
                "approvable": gpu["index"] in policy["approvable_gpu_ids"],
                "capacity": "unknown"
                if not known or required is None
                else "fits_estimate"
                if free / 1024 >= required
                else "insufficient",
                "processes": [
                    p for p in (observation.get("gpu_processes") or [])
                    if isinstance(p, dict) and p.get("gpu_uuid") == gpu["uuid"]
                ],
            }
        )
    engines, image_devices = [], {}
    for image in assets["images"]:
        if image.get("server_id") and image["server_id"] != server["id"]:
            continue
        if not image.get("server_id") and server["connection"]["transport"] != "local":
            continue
        platform = image.get("platform") or "unknown"
        runtime = image.get("backend", "docker") == "docker" and image.get("engine", "sglang") in {
            "sglang",
            "vllm",
        }
        compatible = platform in {"cuda", "musa"} and platform == observation.get("accelerator_platform") and runtime
        image_devices[image["id"]] = {g["index"] for g in supported_devices(image, devices, observation.get("accelerator_platform"))}
        compatible = compatible and bool(image_devices[image["id"]])
        engines.append(
            {
                "id": image["id"],
                "label": image.get("label", image["id"]),
                "platform": platform,
                "compatible": compatible,
                "registered": True,
                "executor": image.get("backend", "docker"),
                "engine": image.get("engine", "sglang"),
                "reason": "匹配当前设备平台的登记配方"
                if compatible
                else "平台、驱动或引擎未满足已登记配方",
            }
        )
    engines.sort(key=lambda e: not e["compatible"])
    disks = observation.get("disks", [])
    directory = (
        (str(Path(root).resolve()) if server["connection"]["transport"] == "local" else str(root))
        if root
        else None
    )
    selected_disk = workspace_disk(disks, directory) if directory else None
    memory = observation.get("memory", {})
    feasible = sorted(
        (d for d in devices if occupancy_known and d["approvable"] and d["capacity"] == "fits_estimate" and not d["processes"]),
        key=lambda d: (
            d.get("utilization_percent") if d.get("utilization_percent") is not None else 100,
            -(d.get("free_mib") or 0),
        ),
    )
    findings = []
    for disk in disks:
        total, available = disk.get("total_bytes"), disk.get("available_bytes")
        if total and available is not None and available / total < 0.05:
            findings.append(
                {
                    "kind": "disk_pressure",
                    "scope": disk["mount"],
                    "reason": "挂载盘空闲不足5%；先核对任务目录，不自动删除其他用户文件",
                }
            )
    cpu = observation.get("cpu", {})
    load = cpu.get("load_average")
    if load and cpu.get("logical_cores") and load[0] >= cpu["logical_cores"]:
        findings.append(
            {
                "kind": "cpu_pressure",
                "scope": "whole-machine",
                "reason": "整机负载达到逻辑CPU数量；建议减少并发或等待",
            }
        )
    limits = suggested_host_limits(policy, cpu, memory, selected_disk)
    serving = None
    suggested_ids = []
    suggested_image = None
    compatible = [item for item in engines if item["compatible"]]
    if compatible and feasible:
        static = rank_static_mib(requirements, 1)
        for gpu in feasible:
            choices = []
            for item in compatible:
                if gpu["index"] not in image_devices[item["id"]]:
                    continue
                bounds = suggested_fraction_bounds(item["engine"], static, gpu["free_mib"], gpu["total_mib"], deployment_memory_limit(policy))
                if bounds:
                    choices.append((item["id"], *bounds))
            if choices:
                suggested_image, fraction, _ = choices[0]
                common = max(lo for _, lo, _ in choices)
                if common <= min(hi for _, _, hi in choices):
                    fraction = common
                serving = {"context_length": context, "mem_fraction_static": fraction}
                suggested_ids = [gpu["index"]]
                break
    limitations = [
        "容量估算不是实测吞吐或性能保证",
        "其他用户占用保持原状；不停止或抢占服务",
        "仅登记配方参与执行推荐，未知栈需先准备并验收",
    ]
    if root is None:
        limitations.append("节点持久执行器未启用或已失效")
    if model_id and model is None:
        limitations.append("所选模型未在当前节点核验")
    if not occupancy_known:
        limitations.append("GPU进程占用未知，请刷新整机观测并检查设备查询是否完整")
    if policy["mode"] != "review":
        limitations.append("当前节点仅允许观察")
    elif not {"inference", "containers"}.issubset(allowed_operations(policy)):
        limitations.append("制定推理方案需同时允许推理和本任务容器")
    if not feasible and any(d["approvable"] and d["processes"] for d in devices):
        limitations.append("可审批设备已有进程，不作为自动推荐")
    return {
        "server_id": server["id"],
        "scope": "whole-machine",
        "observation_id": observation["id"],
        "requirements": requirements,
        "devices": devices,
        "cpu": observation.get("cpu", {}),
        "memory": memory,
        "disks": disks,
        "workspace_disk": selected_disk,
        "engines": engines,
        "policy": policy,
        "suggested_gpu_ids": suggested_ids,
        "suggested_image_asset": suggested_image,
        "suggested_limits": limits,
        "suggested_serving": serving,
        "health_findings": findings,
        "recommendation_ready": bool(
            limits
            and serving
            and any(e["compatible"] for e in engines)
            and root is not None
            and server["enabled"]
            and policy["mode"] == "review"
            and {"inference", "containers"}.issubset(allowed_operations(policy))
        ),
        "executor_available": root is not None,
        "limitations": limitations,
    }


def rank_static_mib(requirements, ranks, attention_ranks=None):
    heads = requirements["kv_heads"]
    group = ranks if attention_ranks is None else attention_ranks
    if type(group) is not int or group <= 0 or ranks % group:
        raise ValueError("Attention TP 分组必须整除已选设备数量")
    if requirements["query_heads"] % group or (heads % group and group % heads):
        raise ValueError("Attention TP 与模型的查询头或 KV 头无法均匀分片或复制")
    # Grouped-query KV heads can be replicated when there are more ranks than heads.
    per_rank = requirements["weights_bytes"] / ranks + requirements["kv_bytes"] * math.ceil(heads / group) / heads
    return per_rank * 1.1 / 1024**2


def valid_pipeline_profile(profile, signature, config, weights):
    if (not isinstance(profile, dict) or profile.get("source") != "dense_safetensors_v1"
            or not re.fullmatch(r"[a-f0-9]{64}", str(signature)) or profile.get("manifest_sha256") != signature
            or profile.get("config_sha256") != digest(config) or type(profile.get("tied_embeddings")) is not bool
            or type(profile.get("header_bytes")) is not int or not 0 < profile["header_bytes"] <= 32 * 1024**2):
        return False
    rows = profile.get("weights_by_tp")
    layers = config["num_hidden_layers"]
    if not isinstance(rows, list) or len(rows) != 8 or not 0 < layers <= 512 or not all(
        isinstance(row, list) and len(row) == layers + 2 and all(type(value) is int and 0 < value <= weights for value in row) for row in rows
    ):
        return False
    return (sum(rows[0]) + profile["header_bytes"] == weights
            and all(all(value <= whole <= tp * value for value, whole in zip(row, rows[0], strict=True)) for tp, row in enumerate(rows, 1))
            and digest({k: v for k, v in profile.items() if k != "sha256"}) == profile.get("sha256"))


def pipeline_layer_bytes(requirements, tp):
    profile = requirements["pipeline_weights"]
    first, *layers, last = profile["weights_by_tp"][tp - 1]
    padding = 64 * requirements["hidden_size"] * 2
    layers[0] += first + padding
    layers[-1] += last + padding + (first if profile["tied_embeddings"] else 0)
    return layers


def pipeline_costs(requirements, tp):
    layers = pipeline_layer_bytes(requirements, tp)
    per_head = requirements["kv_bytes"] // (len(layers) * requirements["kv_heads"])
    kv = per_head * math.ceil(requirements["kv_heads"] / tp)
    return [weight + kv for weight in layers]


def balanced_pipeline_partition(costs, stages):
    def partition(limit):
        groups = [0]
        used = 0
        for i, cost in enumerate(costs):
            if groups[-1] and (used + cost > limit or len(costs) - i == stages - len(groups)):
                groups.append(0)
                used = 0
            groups[-1] += 1
            used += cost
        return groups

    lower, upper = max(costs), sum(costs)
    while lower < upper:
        mid = (lower + upper) // 2
        if len(partition(mid)) <= stages:
            upper = mid
        else:
            lower = mid + 1
    return partition(lower)


def pipeline_partition_with_budgets(costs, budgets):
    ends = list(accumulate(costs, initial=0))
    layer_count = len(costs)
    stages = len(budgets)
    if min(budgets) < min(costs) or sum(budgets) < ends[-1] or max(budgets) < max(costs):
        return None
    furthest = {limit: [bisect_right(ends, total + limit) - 1 for total in ends] for limit in set(budgets)}
    def last_stage(group):
        for i, limit in enumerate(group):
            if i == 0 or limit != group[i - 1]:
                yield limit, group[:i] + group[i + 1:]

    @cache
    def reachable(group):
        if not group:
            return (0,)
        last_layer = layer_count - (stages - len(group))
        cuts = set()
        for limit, previous in last_stage(group):
            covered = 0
            for start in reachable(previous):
                end = min(furthest[limit][start], last_layer)
                cuts.update(range(max(covered, start) + 1, end + 1))
                covered = end
        return tuple(sorted(cuts))

    group = tuple(sorted(budgets))
    if layer_count not in reachable(group):
        return None
    lengths = []
    end = layer_count
    while group:
        for limit, previous in last_stage(group):
            starts = reachable(previous)
            boundary = bisect_right(starts, end - 1)
            if boundary:
                start = starts[boundary - 1]
                if ends[end] - ends[start] <= limit:
                    lengths.append(end - start)
                    end, group = start, previous
                    break
    return lengths[::-1]


def layout_memory(requirements, count, layout=None, attention_tp=None):
    layout = layout or {}
    tp = layout.get("tensor_parallel_size", count)
    whole = rank_static_mib(requirements, tp, attention_tp)
    if layout.get("pipeline_parallel_size", 1) == 1:
        return [whole] * count, None
    stages = layout.get("pipeline_layers") or []
    layer_count = requirements.get("layer_count")
    width = tp * layout.get("prefill_context_parallel_size", 1)
    if (len(stages) != layout["pipeline_parallel_size"] or not all(type(n) is int and n > 0 for n in stages)
            or sum(stages) != layer_count or count != width * len(stages)):
        raise ValueError("流水线层段、模型层数或已选设备数量不符")
    profile = requirements.get("pipeline_weights")
    if not profile:
        return [whole] * count, {"basis": "whole_model_fallback", "static_mib_by_rank": [whole] * count}
    layers = pipeline_layer_bytes(requirements, tp)
    kv_rank = requirements["kv_bytes"] * math.ceil(requirements["kv_heads"] / tp) / requirements["kv_heads"]
    result = []
    start = 0
    for length in stages:
        weights = sum(layers[start:start + length])
        result.extend([(weights + kv_rank * length / layer_count) * 1.1 / 1024**2] * width)
        start += length
    return result, {"basis": profile["source"], "profile_sha256": profile["sha256"], "static_mib_by_rank": result}


def memory_budget_mib(engine, static, free, total):
    if engine == "sglang":
        return free, static, free - 2048
    if engine == "vllm":
        return total, static + VLLM_RUNTIME_HEADROOM_MIB, free
    raise ValueError("需要已核验的推理引擎以估算显存")


def suggested_fraction_bounds(engine, static, free, total, ceiling):
    basis, minimum, maximum = memory_budget_mib(engine, static, free, total)
    preferred = min(0.18, ceiling) if engine == "sglang" else 0.05
    lower = max(preferred, math.ceil(minimum / basis * 1000) / 1000)
    upper = min(ceiling, maximum / basis)
    return (lower, upper) if lower <= upper else None


def check_capacity(observation, plan, limits, model, root, engine=None, *, attention_tp_size=None, image=None):
    layout = plan["serving"].get("parallel") or {}
    requirements = model_requirements(
        model, plan["serving"]["context_length"], max(plan["workload"]["concurrency"]), pipeline=layout.get("pipeline_parallel_size", 1) > 1
    )
    if observation.get("accelerator_platform") != "cuda":
        requirements.pop("pipeline_weights", None)
    capacity = None
    gpus = {g["index"]: g for g in observation.get("gpus", [])}
    if image and engine == "vllm" and uses_mla_pcp(image, plan["serving"]):
        serving = plan["serving"]
        if (observation.get("accelerator_platform") != "cuda" or image.get("server_id") != plan.get("machine_id")
                or serving.get("attention_backend") != "flashmla" or serving.get("disable_cuda_graph") is not True
                or serving.get("speculative_algorithm") or not layout_observer_available(image, serving)
                or (layout.get("tensor_parallel_size"), layout.get("prefill_context_parallel_size")) != (1, 2)
                or any(type(n) is not int or not 1 <= n <= PCP_MAX_SEQS for n in plan["workload"]["concurrency"])
                or any(not pcp_cuda_device(gpus.get(device) or {}) for device in plan["gpu_ids"])):
            raise ValueError("MLA PCP 需要固定的 eager FlashMLA 配方、采集器和两张已观测的 Hopper GPU")
        capacity = mla_pcp_capacity(model, image, serving["context_length"], max(plan["workload"]["concurrency"]), layout, max_num_seqs=PCP_MAX_SEQS)
        if capacity is None:
            raise ValueError("MLA PCP 容量缺少同节点已核验的 BF16 模型清单、负载或原生缓存布局")
    if not requirements["known"] and capacity is None:
        if "混合注意力" in requirements.get("reason", "") or "MLA" in requirements.get("reason", ""):
            raise ValueError(requirements["reason"])
        raise ValueError("模型KV配置缺失，不能批准容量未知的执行方案；" + requirements.get("reason", "未知"))
    if capacity is None:
        budgets, pipeline = layout_memory(requirements, len(plan["gpu_ids"]), layout, attention_tp_size if engine == "sglang" else None)
    else:
        count = capacity["tensor_parallel_size"] * capacity["prefill_context_parallel_size"]
        if len(plan["gpu_ids"]) != count or len(set(plan["gpu_ids"])) != count:
            raise ValueError("MLA PCP/TP 布局与授权物理设备不符")
        budgets, pipeline = [capacity["planning_static_mib_per_rank"]] * count, None
        requirements = {"known": True, "mla_pcp_capacity": capacity, "reason": "按角色逐卡估算，运行时权重、工作区和缓存池需由原作业复核"}
    for device, static in zip(plan["gpu_ids"], budgets, strict=True):
        gpu = gpus.get(device)
        if not gpu or gpu.get("platform") not in {"cuda", "musa"}:
            raise ValueError("设备容量未知或当前平台尚无可执行数值观测")
        total, free = gpu.get("total_mib"), gpu.get("free_mib")
        if (not all(type(v) in {int, float} and math.isfinite(v) and v >= 0
                    for v in (total, free)) or total == 0 or free > total):
            raise ValueError("显存读数未知，不能批准")
        fraction = plan["serving"]["mem_fraction_static"]
        if type(fraction) not in {int, float} or not math.isfinite(fraction) or not 0 < fraction < 1:
            raise ValueError("静态显存比例无效，不能批准")
        basis, minimum, maximum = memory_budget_mib(engine, static, free, total)
        allocated = basis * fraction
        if allocated < minimum:
            if engine == "sglang":
                raise ValueError(f"GPU {device} 的静态显存预算不足；估算需要约 {minimum:.0f} MiB，预算约 {allocated:.0f} MiB")
            raise ValueError(f"GPU {device} 的 vLLM 实例预算不足；估算需要约 {minimum:.0f} MiB，预算约 {allocated:.0f} MiB")
        if allocated > maximum:
            if engine == "sglang":
                raise ValueError(f"GPU {device} 的动态显存余量不足；需要至少 2048 MiB")
            raise ValueError(f"GPU {device} 可用显存不足；需要约 {allocated:.0f} MiB，当前 {free:.0f} MiB")
    check_host_capacity(observation, limits, root)
    requirements.pop("pipeline_weights", None)
    if pipeline:
        requirements["pipeline_memory"] = pipeline
    return requirements


def check_host_capacity(observation, limits, root):
    cpu = observation.get("cpu", {}).get("affinity_cores")
    available = observation.get("memory", {}).get("available_bytes")
    disk = workspace_disk(observation.get("disks", []), root)
    if type(cpu) is not int or cpu <= 0 or limits["cpu_cores"] > cpu:
        raise ValueError("CPU配额超过当前可用范围或观测未知")
    if (type(available) not in {int, float} or not math.isfinite(available) or available < 0
            or limits["memory_gib"] * GIB > available):
        raise ValueError("宿主可用内存不足或未知")
    if (
        not disk
        or type(disk.get("available_bytes")) not in {int, float}
        or not math.isfinite(disk["available_bytes"])
        or disk["available_bytes"] < 0
        or limits["disk_gib"] * GIB > disk["available_bytes"]
    ):
        raise ValueError("Pilot工作区磁盘可用空间不足或未知")
