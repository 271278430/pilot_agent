import json
import re
from itertools import accumulate, pairwise
from pathlib import Path

from .contracts import ParallelLayout
from .distributed_preparation import missing_help_flags
from .fleet_worker import parallel_args
from .store import digest


def mla_prefill_context_check(config, dcp=1):
    if not isinstance(config, dict):
        return "pcp_model_unverified"
    text = config.get("text_config", config)
    if not isinstance(text, dict):
        return "pcp_model_unverified"
    if config.get("is_encoder_decoder") or text.get("is_encoder_decoder") or text.get("is_causal") is False:
        return "pcp_requires_causal_mla"
    if text.get("model_type") in ("llama", "mistral", "qwen2", "qwen3") and text.get("kv_lora_rank") is None:
        return "pcp_requires_causal_mla"
    if text.get("model_type") not in ("deepseek_v2", "deepseek_v3"):
        return "pcp_model_unverified"
    if any(config.get(key) is not None for key in ("vision_config", "audio_config", "encoder_config", "vision_tower")):
        return "pcp_multimodal_unsupported"
    architecture = "DeepseekV2ForCausalLM" if text["model_type"] == "deepseek_v2" else "DeepseekV3ForCausalLM"
    if (config.get("architectures") != [architecture] or type(text.get("kv_lora_rank")) is not int or type(text.get("qk_rope_head_dim")) is not int
            or (text["kv_lora_rank"], text["qk_rope_head_dim"]) != (512, 64)):
        return "pcp_model_unverified"
    if dcp > 1 and "index_topk" not in text:
        return "pcp_dense_mla_dcp_unsupported"
    return None


def dense_mla_pcp_geometry(config):
    if mla_prefill_context_check(config) is not None or "text_config" in config:
        return None
    layers, heads = config.get("num_hidden_layers"), config.get("num_attention_heads")
    dtypes = {config[key] for key in ("dtype", "torch_dtype") if isinstance(config.get(key), str)}
    if (any(type(n) is not int or not 1 <= n <= 65536 for n in (layers, heads))
            or dtypes != {"bfloat16"} or any(key in config and not isinstance(config[key], str) for key in ("dtype", "torch_dtype"))
            or "index_topk" in config or config.get("use_mla") is False or config.get("use_sliding_window") is True
            or config.get("sliding_window") is not None or config.get("layer_types") not in (None, ["full_attention"] * layers)
            or any(config.get(key) for key in ("quantization_config", "compression_config", "kv_cache_scheme", "kv_cache_quant_algo",
                                              "mamba_ssm_dtype", "linear_num_key_heads", "linear_num_value_heads"))
            or config.get("kv_cache_dtype") not in (None, "auto", "bfloat16")):
        return None
    return {"layers": layers, "query_heads": heads, "latent_width": config["kv_lora_rank"], "rope_width": config["qk_rope_head_dim"]}


def prefill_context_readiness(image, config):
    environment = image["environment"]
    version = (environment.get("packages") or {}).get("vllm")
    if version == "0.10.2":
        return "pcp_version_unsupported"
    if version != "0.35.0":
        return "prefill_context_observer_unavailable"
    if reason := mla_prefill_context_check(config):
        return reason
    required = ["--prefill-context-parallel-size", "--tensor-parallel-size", "--enforce-eager", "--worker-cls"]
    if ((environment.get("cli_checks") or {}).get("vllm_server_help") is not True
            or missing_help_flags(environment, "vllm_server_help", required) != []):
        return "pcp_cli_unverified"
    return "pcp_mla_capacity_and_capture_unverified"


def layout_reference(settings, geometry):
    layout = ParallelLayout.model_validate(settings).model_dump()
    modes = [name for name, enabled in (("pp", layout["pipeline_parallel_size"] > 1),
             ("pcp", layout["prefill_context_parallel_size"] > 1), ("dcp", layout["decode_context_parallel_size"] > 1),
             ("ep", layout["enable_expert_parallel"])) if enabled]
    topology = "single_gpu" if geometry["world_size"] == 1 else "single_node_tp"
    if modes:
        topology = "single_node_" + (modes[0] if len(modes) == 1 else "mixed")
    return {"parallel": layout, "topology": topology, "layout_sha256": digest({"parallel": layout, "geometry": geometry})}


def candidate_layouts(ranks, config, context, *, verified_pipeline=False):
    yield "single_gpu" if ranks == 1 else "single_node_tp", None
    if ranks < 2:
        return
    text = config.get("text_config", config)
    if not isinstance(text, dict):
        return
    layers = text.get("num_hidden_layers")
    if ranks % 2 == 0 and type(layers) is int and layers >= 2:
        partition = [(layers + 1) // 2, layers // 2]
        yield "single_node_pp", {"tensor_parallel_size": ranks // 2, "pipeline_parallel_size": 2, "pipeline_layers": partition}
        if context >= 8192:
            yield "single_node_dcp", {"tensor_parallel_size": ranks, "decode_context_parallel_size": 2}
    if verified_pipeline and type(layers) is int:
        for stages in range(3, min(ranks, layers) + 1):
            if ranks % stages == 0:
                yield "single_node_pp", {"tensor_parallel_size": ranks // stages, "pipeline_parallel_size": stages}
    if any(type(text.get(key)) is int and text[key] >= ranks for key in ("num_local_experts", "num_experts", "n_routed_experts")):
        yield "single_node_ep", {"tensor_parallel_size": ranks, "enable_expert_parallel": True}


def compile_layout(settings, devices, model, image, *, ray=False):
    command = parallel_args(settings, len(devices), (image or {}).get("engine"), image)
    if ray:
        command += ["--distributed-executor-backend", "--max-num-seqs", "--gpu-memory-utilization"]
    missing = missing_help_flags((image or {}).get("environment") or {}, "vllm_server_help", command)
    if missing is None:
        raise ValueError("需要使用 vllm_parallel 核验固定镜像中的服务参数")
    if missing:
        raise ValueError("vLLM 镜像缺少所选布局参数：" + ", ".join(missing))
    manifest_config = ((model or {}).get("manifest") or {}).get("config") or {}
    config = manifest_config.get("text_config", manifest_config) if isinstance(manifest_config, dict) else None
    if not isinstance(config, dict):
        raise ValueError("模型文本配置不可用")
    tp = settings["tensor_parallel_size"]
    pcp, dcp = settings.get("prefill_context_parallel_size", 1), settings.get("decode_context_parallel_size", 1)
    pinned_mla = (pcp > 1 and image.get("platform") == "cuda"
                  and ((image.get("environment") or {}).get("packages") or {}).get("vllm") == "0.35.0")
    if pinned_mla:
        issue = mla_prefill_context_check(manifest_config, dcp)
        if issue in ("pcp_requires_causal_mla", "pcp_dense_mla_dcp_unsupported", "pcp_multimodal_unsupported"):
            raise ValueError(issue)
    heads, kv, layers = (config.get(name) for name in ("num_attention_heads", "num_key_value_heads", "num_hidden_layers"))
    if pinned_mla and dense_mla_pcp_geometry(manifest_config):
        kv = 1
    if (any(type(value) is not int or not 0 < value <= 65536 for value in (heads, kv, layers))
            or heads % kv or heads % tp or (kv % tp and tp % kv)):
        raise ValueError("模型层数或注意力头数不能支持请求的 TP 分组")
    stages = settings.get("pipeline_layers") or [layers]
    if sum(stages) != layers:
        raise ValueError("流水线各段层数总和与模型清单不符")
    experts = None
    if settings.get("enable_expert_parallel"):
        experts = next((config[key] for key in ("num_local_experts", "num_experts", "n_routed_experts") if key in config), None)
        if type(experts) is not int or not tp * pcp <= experts <= 65536:
            raise ValueError("缺少可按 EP 组分发的已核验 MoE 专家数")
    boundaries = list(accumulate(stages, initial=0))
    ranks = []
    for rank, (server, gpu) in enumerate(devices):
        stage, offset = divmod(rank, tp * pcp)
        context, tensor = divmod(offset, tp)
        group = (tensor * pcp + context) // dcp
        ranks.append({"rank": rank, "server_id": server, "gpu_id": gpu, "pipeline_rank": stage, "tensor_rank": tensor,
                      "prefill_context_rank": context, "decode_group": stage * (tp * pcp // dcp) + group,
                      "layer_start": boundaries[stage], "layer_end": boundaries[stage + 1]})
    return {"schema_version": 1, "placement": "planned", "world_size": len(devices),
            "pipeline_layers": stages, "expert_count": experts, "ranks": ranks}


def single_layout(plan, model, image):
    settings = plan["serving"].get("parallel")
    if settings is None:
        return None
    if not model.get("server_id") and not model.get("manifest"):
        path = Path(model["path"]) / "config.json"
        try:
            if path.is_symlink() or path.stat().st_size > 1024 * 1024:
                raise ValueError("本机模型配置无效")
            model = {**model, "manifest": {"config": json.loads(path.read_text(encoding="utf-8"))}}
        except (OSError, ValueError) as exc:
            raise ValueError("本机模型配置不可用") from exc
    return compile_layout(settings, [(plan["machine_id"], gpu) for gpu in plan["gpu_ids"]], model, image)


def ray_layout(plan, model, image):
    nodes = sorted(plan.nodes, key=lambda node: node.role != "head")
    devices = [(node.server_id, gpu) for node in nodes for gpu in node.gpu_ids]
    return compile_layout(plan.ray_parallel.model_dump(), devices, model, image, ray=True)


def covered(ranges, total):
    ordered = sorted(ranges)
    return bool(ordered) and ordered[0][0] == 0 and ordered[-1][1] == total and all(
        previous[1] == current[0] for previous, current in pairwise(ordered))


def verified_ray_layout(task, evidence):
    ray, http = evidence["ray"], evidence["http"]
    reviewed = task["review"]["scope"]["nodes"]
    settings = task["plan"]["ray_parallel"]
    layouts = [node.get("parallel_layout") for node in reviewed]
    if not layouts[0] or any(layout != layouts[0] for layout in layouts):
        return False
    layout = layouts[0]
    workers = ray["workers"]
    if not isinstance(layout, dict) or not isinstance(layout.get("ranks"), list) or len(layout["ranks"]) != len(workers):
        return False
    expected = {(row["server_id"], row["gpu_id"]): row for row in layout["ranks"]}
    images = {node["server_id"]: node.get("image_digest") for node in reviewed}
    tokens = http.get("prompt_tokens")
    if (type(tokens) is not int or not 1 <= tokens <= task["plan"]["context_length"]
            or type(http.get("completion_tokens")) is not int or http["completion_tokens"] < 1
            or tokens + http["completion_tokens"] > task["plan"]["context_length"]
            or http.get("path") not in {"/v1/chat/completions", "/v1/completions"}):
        return False
    group = ray.get("placement_group_id")
    if not isinstance(group, str) or not 1 <= len(group.strip()) <= 128:
        return False
    prefill, decode, experts, stages = {}, {}, {}, {}
    for worker in workers:
        server = worker["server_id"]
        row = expected.get((server, worker["gpu_id"]))
        if (not row or any(type(worker.get(key)) is not int or worker[key] != row[key] for key in
                          ("rank", "pipeline_rank", "tensor_rank", "prefill_context_rank", "decode_group", "layer_start", "layer_end"))
                or not images[server] or worker.get("image_digest") != images[server]
                or worker.get("placement_group_id") != group
                or type(worker.get("bundle_index")) is not int or worker["bundle_index"] < 0):
            return False
        if settings.get("pipeline_parallel_size", 1) > 1:
            if (any(type(worker.get(key)) is not int or worker[key] <= 0 for key in
                    ("stage_window_ns", "stage_busy_ns", "peak_device_mib"))
                    or worker["stage_busy_ns"] > worker["stage_window_ns"]):
                return False
            stages.setdefault((row["tensor_rank"], row["prefill_context_rank"]), []).append(
                (row["pipeline_rank"], worker.get("stage_input_sha256"), worker.get("stage_output_sha256")))
        if max(settings.get("prefill_context_parallel_size", 1), settings.get("decode_context_parallel_size", 1)) > 1:
            if type(worker.get("context_collective_bytes")) is not int or worker["context_collective_bytes"] <= 0:
                return False
        for collection, key, shard in (
            (prefill, "prefill_token_ranges", (row["pipeline_rank"], row["tensor_rank"])),
            (decode, "decode_kv_ranges", row["decode_group"]),
        ):
            ranges = worker.get(key)
            if (not isinstance(ranges, list) or not 0 < len(ranges) <= min(tokens, 4096)
                    or any(not isinstance(pair, list) or len(pair) != 2 or any(type(n) is not int for n in pair)
                           or not 0 <= pair[0] < pair[1] <= tokens for pair in ranges)):
                return False
            collection.setdefault(shard, []).extend(ranges)
        if settings.get("enable_expert_parallel"):
            owned = worker.get("expert_ids")
            routes = worker.get("expert_tokens")
            if (not isinstance(owned, list) or not 0 < len(owned) <= layout["expert_count"]
                    or any(type(n) is not int or not 0 <= n < layout["expert_count"] for n in owned)
                    or not isinstance(routes, list) or len(routes) != len(owned)
                    or any(type(n) is not int or n < 0 for n in routes)):
                return False
            experts.setdefault(row["pipeline_rank"], []).extend(zip(owned, routes, strict=True))
    if len({worker["bundle_index"] for worker in workers}) != len(workers):
        return False
    for lane in stages.values():
        for left, right in pairwise(sorted(lane)):
            if not isinstance(left[2], str) or not re.fullmatch("[0-9a-f]{64}", left[2]) or left[2] != right[1]:
                return False
    if any(sorted(index for index, _ in group) != list(range(layout["expert_count"])) or not any(n for _, n in group)
           for group in experts.values()):
        return False
    return all(covered(ranges, tokens) for ranges in [*prefill.values(), *decode.values()])
