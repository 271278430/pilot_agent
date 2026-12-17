import copy
import json

import pytest
from pydantic import ValidationError

from pilot_infra.distributed_contracts import DistributedPlan
from pilot_infra.distributed_recipes import (
    render_commands,
    render_environment,
    render_materials,
    review_material,
)
from pilot_infra.store import digest
from tests.test_distributed_planning import parallel_plan


def test_explicit_kv_page_size_is_frozen_for_both_head_sliced_roles_and_preserves_single_token_drafts(ssh_plan_catalog):
    from pilot_infra.pd_capacity import head_slice_eligible
    from tests.test_distributed_planning import tcp_plan

    service = ssh_plan_catalog[0]
    raw = tcp_plan(asymmetric_catalog(ssh_plan_catalog, [0, 1], [0, 1, 2, 3], heads=2, dtype="bfloat16"))
    default = DistributedPlan.model_validate(raw).model_dump()
    assert "pd_page_size" not in default
    assert DistributedPlan.model_validate({**raw, "pd_page_size":1}).model_dump() == default
    for page in (2, 4):
        requested = {**raw, "pd_page_size":page}
        checked = service.preflight(requested)
        assert checked["ready_for_review"] and checked["kv_shard_layout"]["page_size"] == page
        assert head_slice_eligible(requested, checked["kv_shard_layout"])
        assert not head_slice_eligible(default, checked["kv_shard_layout"])
        commands = review_material(requested, site=True)["commands"]
        for role in ("prefill", "decode"):
            assert flag(commands[role], "--page-size") == str(page)
        assert "--page-size" not in commands["router"]
    for invalid in (None, "2", True, 3, 8):
        with pytest.raises(ValidationError):
            DistributedPlan.model_validate({**raw, "pd_page_size":invalid})
    for nodes in ([{**node, "gpu_ids":[0]} for node in raw["nodes"]],
                  [{**node, "gpu_ids":([0,1] if node["role"] == "prefill" else [0,1,2])} for node in raw["nodes"]]):
        with pytest.raises(ValidationError):
            DistributedPlan.model_validate({**raw, "nodes":nodes, "pd_page_size":4})


def test_fixed_attention_dp_plan_requires_exact_topology_and_preserves_legacy_semantics():
    from pilot_infra.pd_participants import attention_dp_parallel
    from tests.test_distributed_planning import tcp_plan

    legacy = tcp_plan()
    old = DistributedPlan.model_validate(legacy).model_dump()
    assert "pd_dp_protocol" not in old and DistributedPlan.model_validate({**legacy, "pd_dp_protocol": None}).model_dump() == old
    raw = tcp_plan()
    raw["pd_dp_protocol"] = "attention_dp2_tcp_v1"
    for node, devices in zip(raw["nodes"], ([1, 3], [2, 6]), strict=True):
        node["gpu_ids"] = devices
        node["ports"]["dist_init"] = 31004
    normalized = DistributedPlan.model_validate(raw).model_dump()
    assert normalized["pd_parallel"] == attention_dp_parallel() and normalized["max_concurrency"] == 1
    assert digest(DistributedPlan.model_validate(normalized).model_dump()) == digest(normalized)
    recipe = review_material(raw, site=True)
    for role in ("prefill", "decode"):
        cmd = recipe["commands"][role]
        assert [flag(cmd, k) for k in ("--tp-size", "--dp-size", "--ep-size", "--pp-size", "--page-size", "--dtype",
                                         "--max-running-requests", "--dist-init-addr")] == [
            "2", "2", "1", "1", "1", "bfloat16", "2", "127.0.0.1:31004"]
        assert "--enable-dp-attention" in cmd and "--disable-radix-cache" in cmd
        assert recipe["environment"][role]["SGLANG_MOONCAKE_SEND_AUX_TCP"] == "1"
    tuned = {**raw, "pd_parallel": {**attention_dp_parallel(), "prefill_memory_fraction": .3, "decode_memory_fraction": .4}}
    for plan, expected in ((tuned, [.3, .4]), ({**raw, "pd_memory_fraction": .35}, [.35, .35])):
        commands = render_commands(plan)
        assert [float(flag(commands[role], "--mem-fraction-static")) for role in ("prefill", "decode")] == expected
    invalid = [{"max_concurrency": n} for n in (True, "1", 2)]
    invalid += [{"pd_parallel": {**attention_dp_parallel(), key: value}} for key, value in
                (("dp_size", 1), ("ep_size", 2), ("decode_nextn", True), ("dp_lm_head", True))]
    invalid.extend([{"mode": "vllm_ray"}, {"pd_transport": "rdma"}, {"pd_page_size": 2},
                    {"pd_aux_protocol": "source_rank_v1"}, {"pd_decode_radix_cache": True}, {"pd_online_serving": True},
                    {"pd_runtime": runtime_plan()["pd_runtime"]}, {"pd_dp_protocol": "v2"}])
    for change in invalid:
        with pytest.raises(ValidationError):
            DistributedPlan.model_validate({**raw, **change})
    for gpus in ([1], [3, 1], [1, 2, 3, 4]):
        with pytest.raises(ValidationError):
            DistributedPlan.model_validate({**raw, "nodes": [{**raw["nodes"][0], "gpu_ids": gpus}, raw["nodes"][1]]})


@pytest.mark.parametrize("defect", ["hybrid", "global_attention_tp", "version", "platform", "unknown_geometry", "missing_flag"])
def test_fixed_attention_dp_checks_actual_registered_model_image_and_flags(ssh_plan_catalog, defect):
    from tests.test_distributed_planning import tcp_plan

    service, servers, _, models, images = ssh_plan_catalog
    arch = "LlamaForCausalLM" if defect == "global_attention_tp" else "Qwen3ForCausalLM"
    raw = tcp_plan(asymmetric_catalog(ssh_plan_catalog, [1, 3], [2, 6], architecture=arch))
    raw["pd_dp_protocol"] = "attention_dp2_tcp_v1"
    for node, model, image in zip(raw["nodes"], models, images, strict=True):
        node["ports"]["dist_init"] = 31004
        servers[node["server_id"]]["policy"]["network_ports"] = list(node["ports"].values())
        flags = image["environment"]["cli_diagnostics"]["sglang_server_help"]["available_flags"]
        flags.extend(["--dp-size", "--ep-size", "--pp-size", "--enable-dp-attention", "--disable-radix-cache", "--dist-init-addr"])
        if defect == "missing_flag":
            flags.remove("--enable-dp-attention")
        elif defect == "hybrid":
            model["manifest"]["config"]["layer_types"] = ["linear_attention"]
        elif defect == "version":
            image["environment"]["packages"]["sglang"] = "0.5.16"
        elif defect == "platform":
            image["platform"] = "cuda"
        elif defect == "unknown_geometry":
            model["manifest"]["config"].pop("num_key_value_heads")
    check = service.preflight(raw)
    assert not check["ready_for_review"] and not check["ready_for_execution"]
    reason = "--enable-dp-attention" if defect == "missing_flag" else "跨 DP 双组协议"
    assert all(any(reason in issue for issue in row["issues"]) for row in check["nodes"])


def runtime_plan():
    plan = parallel_plan()
    for node in plan["nodes"]:
        node["ports"]["dist_init"] = 31004
    plan["pd_runtime"] = {
        "attention_backend": "fa3", "linear_attention_backend": "flashinfer", "mm_attention_backend": "fa3",
        "moe_runner_backend": "auto", "sampling_backend": "flashinfer", "tokenizer_backend": "fastokens",
        "mamba_ssm_dtype": "bfloat16", "moe_dense_tp_size": 1, "trust_remote_code": True,
        "disable_overlap_schedule": True, "disable_piecewise_cuda_graph": True,
        "prefill_disable_cuda_graph": True, "decode_disable_cuda_graph": False,
        "decode_cuda_graph_batch_sizes": list(range(1, 17)),
        "prefill_deepep_mode": "normal", "decode_deepep_mode": "low_latency",
        "prefill_deepep_config": {
            "normal_dispatch": {"num_sms": 60, "num_max_nvl_chunked_send_tokens": 26},
            "normal_combine": {"num_sms": 60, "num_max_nvl_chunked_send_tokens": 16},
        },
        "prefill_chunked_size": -1, "decode_chunked_size": -1, "prefill_mamba_scheduler": "extra_buffer",
        "prefill_cache_report": True, "prefill_schedule_conservativeness": 1.0,
        "decode_round_robin_balance": True, "decode_log_interval": 1,
        "nextn": {"steps": 1, "eagle_topk": 1, "draft_tokens": 2}, "router_mini_lb": True,
        "router_request_timeout_seconds": 7200, "router_startup_timeout_seconds": 600,
    }
    return plan


def flag(command, name):
    return command[command.index(name) + 1]


def test_parallel_runtime_renders_role_specific_original_service_arguments():
    plan = runtime_plan()
    plan["context_length"] = 262144
    commands = render_commands(plan)
    prefill, decode, router = (commands[name] for name in ("prefill", "decode", "router"))
    for command in (prefill, decode):
        assert [flag(command, key) for key in ("--tp-size", "--dp-size", "--ep-size")] == ["8", "8", "8"]
        assert flag(command, "--attention-backend") == "fa3"
        assert flag(command, "--linear-attn-backend") == "flashinfer"
        assert flag(command, "--mamba-ssm-dtype") == "bfloat16"
        assert flag(command, "--context-length") == "262144"
        assert "--enable-dp-attention" in command and "--enable-dp-lm-head" in command
        assert "--trust-remote-code" in command and "--disable-overlap-schedule" in command
        assert flag(command, "--dist-init-addr") == "127.0.0.1:31004"
    assert flag(prefill, "--mem-fraction-static") == "0.8"
    assert flag(decode, "--mem-fraction-static") == "0.85"
    assert flag(prefill, "--max-running-requests") == "64"
    assert flag(decode, "--max-running-requests") == "32"
    assert flag(prefill, "--deepep-mode") == "normal" and flag(decode, "--deepep-mode") == "low_latency"
    assert "--disable-cuda-graph" in prefill and "--disable-cuda-graph" not in decode
    assert flag(decode, "--speculative-algorithm") == "NEXTN"
    start = decode.index("--cuda-graph-bs") + 1
    assert decode[start:start + 16] == list(map(str, range(1, 17)))
    assert "--mini-lb" in router
    assert json.loads(render_materials(plan)["prefill"]["/config/deepep.json"]) == plan["pd_runtime"]["prefill_deepep_config"]


def test_generated_config_is_bound_to_review_material():
    plan = runtime_plan()
    previous = digest(review_material(plan))
    plan["pd_runtime"]["prefill_deepep_config"]["normal_dispatch"]["num_sms"] += 1
    assert digest(review_material(plan)) != previous


def test_only_formal_pd_engine_material_enables_tcp_auxiliary_transfer():
    from tests.test_distributed_planning import plan

    flag = "SGLANG_MOONCAKE_SEND_AUX_TCP"
    for mode in ("sglang_pd", "sglang_ray", "vllm_ray"):
        raw = plan(mode)
        baseline = review_material(raw)
        assert all(flag not in env for env in baseline["environment"].values())
        material = review_material(raw, site=True, environment=baseline["environment"])
        if mode == "sglang_pd":
            assert digest(material) != digest(baseline)
            assert all(material["environment"][role][flag] == "1" for role in ("prefill", "decode"))
            assert flag not in material["environment"].get("router", {})
        else:
            assert material == baseline


def test_per_gpu_rdma_devices_and_environment_are_explicit():
    plan = runtime_plan()
    for node in plan["nodes"]:
        node["rdma_device"] = None
        node["rdma_devices"] = ["hca" + str(i) for i in range(8)]
    plan["pd_runtime"]["environment"] = {
        "disaggregation_gpu_mapping": True, "disaggregation_queue_size": 8,
        "disaggregation_thread_pool_size": 16, "deepep_bf16_dispatch": False,
        "musa_enable_llc_opt": True, "musa_launch_blocking": False,
    }
    commands, environment = render_commands(plan), render_environment(plan)
    devices = ",".join("hca" + str(i) for i in range(8))
    for role in ("prefill", "decode"):
        assert json.loads(flag(commands[role], "--disaggregation-ib-device")) == {
            str(i): "hca" + str(i) for i in range(8)
        }
        assert environment[role]["SGLANG_DISAGGREGATION_IB_DEVICES"] == devices
        assert environment[role]["SGLANG_DISAGGREGATION_MAPPING_IB_DEVICE_TO_GPU"] == "0"
    changed = copy.deepcopy(plan)
    changed["nodes"][0]["rdma_devices"].pop()
    with pytest.raises(ValidationError):
        DistributedPlan.model_validate(changed)
    changed = copy.deepcopy(plan)
    changed["nodes"][0]["gpu_ids"].reverse()
    with pytest.raises(ValidationError, match="升序"):
        DistributedPlan.model_validate(changed)
    changed = copy.deepcopy(plan)
    changed["nodes"][0]["rdma_devices"][0] = "other_hca"
    assert digest(review_material(plan)) != digest(review_material(changed))


def test_preflight_rejects_unverified_image_mapping_support(tmp_path, monkeypatch):
    from tests.test_distributed_planning import preflight_fixture

    service, _, _, _, images = preflight_fixture(tmp_path, monkeypatch)
    plan = runtime_plan()
    plan["pd_runtime"]["environment"] = {
        "disaggregation_gpu_mapping": True, "disaggregation_queue_size": 8,
        "disaggregation_thread_pool_size": 16, "deepep_bf16_dispatch": False,
        "musa_enable_llc_opt": True, "musa_launch_blocking": False,
    }
    for node in plan["nodes"]:
        node.update(rdma_device=None, rdma_devices=["hca" + str(i) for i in range(8)])
    assert any("逐GPU RDMA映射源码行为" in issue for issue in service.preflight(plan)["issues"])
    for image in images:
        image["environment"]["cli_checks"]["sglang_rdma_map_source"] = True
    assert not any("逐GPU RDMA映射源码行为" in issue for issue in service.preflight(plan)["issues"])
    assert any("完整导入核验" in issue for issue in service.preflight(plan)["issues"])
    for image in images:
        image["environment"]["probe_profile"] = "sglang_pd"
        image["environment"]["cli_checks"]["sglang_rdma_map_import"] = True
    assert not any("完整导入核验" in issue for issue in service.preflight(plan)["issues"])


@pytest.mark.parametrize("change", ["missing_parallel", "missing_port", "unexpected_option", "bad_graph",
                                   "duplicate_graph", "nextn_mismatch", "bad_deepep", "zero_chunk"])
def test_unreviewable_runtime_values_are_rejected(change):
    plan = runtime_plan()
    if change == "missing_parallel":
        plan.pop("pd_parallel")
    elif change == "missing_port":
        plan["nodes"][0]["ports"].pop("dist_init")
    elif change == "unexpected_option":
        plan["pd_runtime"]["extra_args"] = ["--unsafe"]
    elif change == "bad_graph":
        plan["pd_runtime"]["decode_cuda_graph_batch_sizes"] = [True]
    elif change == "duplicate_graph":
        plan["pd_runtime"]["decode_cuda_graph_batch_sizes"] = [1, 1]
    elif change == "nextn_mismatch":
        plan["pd_runtime"]["nextn"] = None
    elif change == "bad_deepep":
        plan["pd_parallel"]["moe_a2a_backend"] = "none"
    elif change == "zero_chunk":
        plan["pd_runtime"]["prefill_chunked_size"] = 0
    with pytest.raises(ValidationError):
        DistributedPlan.model_validate(plan)


def test_runtime_cannot_turn_a_partial_plan_into_a_launch():
    plan = runtime_plan()
    normalized = DistributedPlan.model_validate(copy.deepcopy(plan))
    assert normalized.pd_runtime is not None
    # Rendering fixed arguments does not connect a node, authorize a model,
    # or provide the independent evidence needed for distributed execution.
    assert render_commands(plan)["prefill"][0] == "python3"


def test_preflight_capacity_uses_each_roles_runtime_limits(tmp_path, monkeypatch):
    from tests.test_distributed_planning import preflight_fixture

    service, *_ = preflight_fixture(tmp_path, monkeypatch)
    plan = runtime_plan()
    plan["pd_parallel"]["dp_size"] = 4
    rows = service.preflight(plan)["nodes"]
    for row in rows:
        is_prefill = row["role"] == "prefill"
        assert row["capacity_inputs"] == {"max_running_requests": 64 if is_prefill else 32,
                                         "mem_fraction_static": 0.8 if is_prefill else 0.85,
                                         "context_length": plan["context_length"], "attention_tp_size": 2}


@pytest.mark.parametrize(("architecture", "group", "query", "kv", "blocked"), [
    ("LlamaForCausalLM", 8, 4, 2, "查询头"), ("Qwen2ForCausalLM", 8, 24, 6, "KV 头"),
    ("Qwen3ForCausalLM", 4, 4, 2, None), ("Qwen3MoeForCausalLM", 4, 16, 8, None),
    ("Qwen3ForCausalLM", 4, 12, 3, "KV 头"),
])
def test_native_attention_tp_uses_model_group_and_reports_kv_replicas(tmp_path, monkeypatch, architecture, group, query, kv, blocked):
    from tests.test_distributed_planning import preflight_fixture

    service, _, _, models, images = preflight_fixture(tmp_path, monkeypatch)
    plan = runtime_plan()
    plan["pd_parallel"]["dp_size"] = 2
    for model, image in zip(models, images, strict=True):
        model["manifest"]["config"].update(architectures=[architecture], num_attention_heads=query,
            num_key_value_heads=kv, head_dim=64)
        image["environment"].update(packages={"sglang": "0.5.17"},
            probe_model={"architectures": [architecture], "manifest_digest": model["manifest_digest"]})
    checked = service.preflight(plan)
    for row in checked["nodes"]:
        advice = row["capacity_advice"]
        layout = advice["attention_layout"]
        assert row["capacity_inputs"]["attention_tp_size"] == advice["attention_tp_size"] == group
        if blocked:
            assert any(blocked in problem for problem in layout["issues"])
            assert set(layout["issues"]).issubset(row["issues"]) and not checked["ready_for_review"]
            assert "inspect_attention_sharding" in advice["next_checks"]
        else:
            assert layout["issues"] == [] and layout["query_heads_per_rank"] == query // group
            assert layout["kv_heads_per_rank"] == max(1, kv // group)
            assert layout["kv_replication_factor"] == max(1, group // kv)


@pytest.mark.parametrize("change", ["valid", "linear-keys", "linear-values", "other-version", "other-class", "stale-probe"])
def test_hybrid_tp_reports_linear_head_constraints_only_for_profiled_model(tmp_path, monkeypatch, change):
    from tests.test_distributed_planning import preflight_fixture

    service, _, _, models, images = preflight_fixture(tmp_path, monkeypatch)
    plan = runtime_plan()
    plan["pd_parallel"]["dp_size"] = 2
    for model, image in zip(models, images, strict=True):
        architecture = "UnknownForCausalLM" if change == "other-class" else "Qwen3_5MoeForConditionalGeneration"
        config = model["manifest"]["config"]
        config.update(architectures=[architecture], text_config={"model_type": "qwen3_5_moe_text",
            "num_hidden_layers": 2, "num_attention_heads": 8, "num_key_value_heads": 2, "hidden_size": 128,
            "layer_types": ["linear_attention", "full_attention"], "linear_num_key_heads": 6 if change == "linear-keys" else 4,
            "linear_num_value_heads": 10 if change == "linear-values" else 8})
        image["environment"].update(packages={"sglang": "0.5.17+vendor" if change == "other-version" else "0.5.17"},
            probe_model={"architectures": [architecture], "manifest_digest": "0" * 64 if change == "stale-probe" else model["manifest_digest"]})
    for row in service.preflight(plan)["nodes"]:
        layout = row["capacity_advice"].get("attention_layout")
        assert any("额外状态" in problem for problem in row["issues"])
        if change in {"other-version", "other-class", "stale-probe"}:
            assert layout is None
        elif change == "valid":
            assert layout["issues"] == [] and layout["kv_replication_factor"] == 2
            assert layout["linear_num_key_heads_per_rank"] == 1 and layout["linear_num_value_heads_per_rank"] == 2
        else:
            field = "linear_num_key_heads=6" if change == "linear-keys" else "linear_num_value_heads=10"
            assert any(field in problem for problem in layout["issues"])
            assert set(layout["issues"]).issubset(row["issues"])


def test_pd_hybrid_role_advice_uses_observed_memory_attention_shards_and_draft_buffers(tmp_path, monkeypatch):
    from tests.test_distributed_planning import preflight_fixture

    service, _, observations, models, images = preflight_fixture(tmp_path, monkeypatch)
    plan = runtime_plan()
    plan["context_length"] = 262144
    for model in models:
        model["manifest"].update(config={"text_config": {
            "model_type": "qwen3_5_moe_text", "num_hidden_layers": 60, "num_attention_heads": 32,
            "hidden_size": 4096, "head_dim": 256, "num_key_value_heads": 2,
            "layer_types": 15 * ["linear_attention", "linear_attention", "linear_attention", "full_attention"],
            "linear_num_key_heads": 16, "linear_num_value_heads": 32, "linear_key_head_dim": 128,
            "linear_value_head_dim": 128, "linear_conv_kernel_dim": 4}}, files=[{"path": "model.safetensors", "bytes": 384 * 1024**3}])
    for obs in observations.values():
        obs["gpus"] = [{"index": i, "uuid": f"gpu-{i}", "platform": "musa", "total_mib": 81920,
                        "free_mib": 71680 if i == 3 else 81920} for i in range(8)]
    check = service.preflight(plan)
    assert not check["ready_for_execution"] and any("额外状态" in problem for problem in check["issues"])
    before, after = [row["capacity_advice"] for row in check["nodes"]]
    assert before["even_shard_weight_bytes"] == 48 * 1024**3
    assert before["full_kv_bytes_per_token_per_rank_fp16"] == 30720 and before["attention_tp_size"] == 1
    assert before["single_request_full_kv_bytes_per_rank_fp16"] == 30720 * 262144
    assert before["linear_state"] == {"conv_dtype_assumption": "bfloat16", "temporal_dtype_requested": "bfloat16",
        "estimated_bytes_per_rank_per_slot": 2 * 45 * ((2 * 16 * 128 + 32 * 128) * 3 + 32 * 128 * 128)}
    assert before["limiting_gpu_id"] == 3 and before["observed_min_free_mib"] == 71680
    assert 512 <= before["suggested_probe_context_length"] < 262144
    assert "measure_state_pool" in before["next_checks"] and "measure_rank_peaks" in before["next_checks"]
    assert "draft_tokens" not in before and after["draft_tokens"] == 2 and "measure_draft_buffers" in after["next_checks"]
    task = service.create(plan)
    service.assets.rows = lambda _: [{"server_id": m["server_id"], "kind": "model", "asset_id": m["id"], "status": "ready"}
                                    for m in models]
    service.assets.projected = lambda: (models, images)
    assert service.inspect_for_agent({"task_id": task["id"]})["nodes"][0]["capacity_advice"] == before
    observations["node-0"]["gpu_processes"] = [{"gpu_uuid": "gpu-3"}]
    observations["node-1"]["received_at"] -= 601
    inspected = service.inspect_for_agent({"task_id": task["id"]})["nodes"]
    for row, action in zip(inspected, ("wait_for_idle_gpus", "refresh_observation"), strict=True):
        advice = row["capacity_advice"]
        assert action in advice["next_checks"] and "static_budget_bytes" not in advice and "suggested_probe_context_length" not in advice


def test_pd_capacity_unsupported_state_layout_and_partial_recipe_stay_unknown():
    from pilot_infra.pd_capacity import pd_capacity_advice

    plan = DistributedPlan.model_validate(runtime_plan())
    model = {"server_id": "fixture", "manifest": {"config": {"model_type": "different", "num_hidden_layers": 2,
             "num_attention_heads": 4, "hidden_size": 64, "num_key_value_heads": 2, "layer_types": ["linear_attention", "full_attention"]},
             "files": [{"path": "model.safetensors", "bytes": 4096}]}}
    advice = pd_capacity_advice(plan, plan.nodes[0], model, None)
    assert "linear_state" not in advice and "measure_state_pool" in advice["next_checks"]
    assert "static_budget_bytes" not in advice and advice["single_request_full_kv_bytes_per_rank_fp16"] > 0
    partial = DistributedPlan.model_validate(parallel_plan())
    assert pd_capacity_advice(partial, partial.nodes[0], model, None)["next_checks"] == ["complete_runtime_recipe"]


def make_plan_catalog(tmp_path, monkeypatch, *, transport="local"):
    from tests.test_distributed_planning import preflight_fixture
    from tests.test_fleet_assets import recipe

    service, servers, obs, models, images = preflight_fixture(tmp_path, monkeypatch, simulated_state_inspector=False, transport=transport)
    service.registry.catalog = lambda: list(servers.values())
    for observation in obs.values():
        observation["identity"]["architecture"] = "x86_64"
        for gpu in observation["gpus"]:
            gpu["driver"] = "3.3.8"
    for image in images:
        image["stack_recipe"] = {**recipe(), **image["stack_recipe"]}
    for model in models:
        model["manifest"]["digest"] = model["manifest_digest"]
    service.assets.rows = lambda _: [{"asset_id": m["id"], "server_id": m["server_id"], "kind": "model",
                                     "status": "ready", "prepared": {"manifest": m["manifest"]}} for m in models]
    service.assets.projected = lambda: (models, images)
    return service, servers, obs, models, images


@pytest.fixture
def plan_catalog(tmp_path, monkeypatch):
    return make_plan_catalog(tmp_path, monkeypatch)


@pytest.fixture
def ssh_plan_catalog(tmp_path, monkeypatch):
    return make_plan_catalog(tmp_path, monkeypatch, transport="ssh")


def asymmetric_catalog(catalog, prefill, decode, heads=8, *, dtype=None, weight_bytes=1024**3, architecture="Qwen3ForCausalLM"):
    from tests.test_distributed_planning import plan as distributed_plan

    _, servers, observations, models, images = catalog
    plan = distributed_plan()
    for node, model, image, devices in zip(plan["nodes"], models, images, (prefill, decode), strict=True):
        node["gpu_ids"] = devices
        host = node["server_id"]
        servers[host]["policy"]["approvable_gpu_ids"] = devices
        gpu = observations[host]["gpus"][0]
        observations[host]["gpus"] = [{**gpu, "index": i, "uuid": f"gpu-{i}"} for i in devices]
        manifest = model["manifest"]
        config = manifest["config"]
        config.update(model_type="qwen3", architectures=[architecture], num_attention_heads=24, num_key_value_heads=heads, head_dim=16)
        if dtype is not None:
            config["dtype"] = dtype
        files = [{"path": path, "bytes": size, "sha256": value} for path, size, value in (
            ("config.json", 128, digest(config)), ("tokenizer.json", 256, "1" * 64), ("model.safetensors", weight_bytes, "2" * 64))]
        manifest.update(files=files, bytes=sum(row["bytes"] for row in files), digest=digest(files))
        model["manifest_digest"] = manifest["digest"]
        image["environment"].update(packages={"sglang": "0.5.17"}, probe_model={
            "architectures": config["architectures"], "manifest_digest": manifest["digest"]})
        image["environment"]["cli_diagnostics"]["sglang_server_help"]["available_flags"].extend(["--page-size", "--dtype"])
        image["stack_recipe"]["model_types"] = ["qwen3"]
    return plan


def test_shared_auxiliary_slots_block_reverse_execution_and_reselect_available_equal_width_devices(plan_catalog):
    from pilot_infra.pd_capacity import MERGED_AUX_BLOCKER
    from tests.test_distributed_planning import tcp_plan

    service, servers, observations, models, _ = plan_catalog
    args = tcp_plan(asymmetric_catalog(plan_catalog, [0, 1, 2, 3], [0, 1]))
    for server in servers.values():
        server["connection"]["transport"] = "ssh"
    checked = service.preflight(args)
    assert checked["kv_shard_layout"]["connector"]["request_blocker"] == "shared_aux_slot_without_sender"
    assert MERGED_AUX_BLOCKER in checked["issues"] and not checked["ready_for_review"]
    task = service.create(args)
    assert service.review(task["id"])["review_digest"] is None
    assert service.inspect_for_agent({"task_id":task["id"]})["formal_execution_blocker"] == MERGED_AUX_BLOCKER
    query = {"model_asset":models[0]["id"], "pd_transport":"ssh_tcp", "context_length":512}
    advice = service.readiness(query, owner=True)
    assert all("shared_aux_slot_without_sender" in role["next_checks"] for role in advice["candidates"][0]["roles"])
    proposal = advice["asset_proposal"]
    assert proposal and len({len(r["gpu_ids"]) for r in proposal["roles"]}) == 1 and proposal["context_length"] == 512
    for node in proposal["roles"]:
        assert set(node["gpu_ids"]) <= set(servers[node["server_id"]]["policy"]["approvable_gpu_ids"])
    observations["node-1"]["gpu_processes"] = [{"gpu_uuid":g["uuid"]} for g in observations["node-1"]["gpus"]]
    unavailable = service.readiness(query, owner=True)
    assert unavailable["asset_proposal"] is None and "no_available_devices" in unavailable["next_checks"]
    assert service.get(task["id"])["plan"]["nodes"] == task["plan"]["nodes"]


def test_ranked_contraction_freezes_physical_devices_source_slices_and_protocol(ssh_plan_catalog):
    from pilot_infra.pd_capacity import head_slice_eligible
    from tests.test_distributed_planning import tcp_plan

    service, _, _, _, images = ssh_plan_catalog
    raw = tcp_plan(asymmetric_catalog(ssh_plan_catalog, [1, 3, 5, 7], [2, 6], dtype="bfloat16"))
    ranked = {**raw, "pd_aux_protocol": "source_rank_v1"}
    old = service.preflight(raw)
    check = service.preflight(ranked)
    layout = check["kv_shard_layout"]
    assert not old["ready_for_review"] and check["ready_for_review"], check["issues"]
    assert head_slice_eligible(ranked, layout) and not head_slice_eligible(raw, layout)
    assert not head_slice_eligible(ranked, old["kv_shard_layout"])
    assert layout["connector"]["aux_protocol"] == "source_rank_v1"
    slices = layout["connector"]["slices"]
    assert [(s["prefill_rank"], s["decode_rank"], s["destination_offset_elements"], s["elements"]) for s in slices] == [
        (0, 0, 0, 32), (1, 0, 32, 32), (2, 1, 0, 32), (3, 1, 32, 32)]
    wrong = copy.deepcopy(layout)
    wrong["connector"]["slices"][1]["destination_offset_elements"] = 0
    assert not head_slice_eligible(ranked, wrong)
    wrong = copy.deepcopy(layout)
    wrong["routes"][0]["decode_rank"] = False
    assert not head_slice_eligible(ranked, wrong)
    for options in ({"pd_decode_radix_cache": True}, {"pd_page_size": 2}, {"pd_online_serving": True},
                    {"pd_transport": "rdma"}, {"pd_aux_protocol": "other"}):
        with pytest.raises(ValueError):
            DistributedPlan.model_validate({**ranked, **options})
    draft = service.create(ranked)
    assert service.inspect_for_agent({"task_id": draft["id"]})["pd_aux_protocol"] == "source_rank_v1"
    assert review_material(draft["plan"], site=True)["commands"]["decode"][-4:] == ["--page-size", "1", "--dtype", "bfloat16"]
    images[0]["platform"] = "cuda"
    assert not service.preflight(ranked)["ready_for_review"]


def test_resource_recommendation_chooses_ranked_contraction_when_only_prefill_node_has_router_ports(ssh_plan_catalog):
    from tests.test_deployment_advice import pair_adoption

    service, _, observations, _, _ = ssh_plan_catalog
    asymmetric_catalog(ssh_plan_catalog, [1, 3, 5, 7], [2, 6], dtype="bfloat16", weight_bytes=33 * 1024**3)
    for index, capacity in enumerate((12_288, 30_000)):
        obs = observations[f"node-{index}"]
        for gpu in obs["gpus"]:
            gpu.update(total_mib=capacity, free_mib=capacity)
        obs["digest"] = digest({k: v for k, v in obs.items() if k != "digest"})
    query = {"model_asset": "model-0", "pd_transport": "ssh_tcp", "context_length": 512, "concurrency": 3}
    offer = service.readiness(query, owner=True)["asset_proposal"]
    assert offer and offer["pd_aux_protocol"] == "source_rank_v1" and offer["tensor_ranks_by_role"] == {"prefill": 4, "decode": 2}
    request = pair_adoption(service, **query)
    with pytest.raises(ValueError):
        service.adopt(request)
    request["plan"]["pd_aux_protocol"] = offer["pd_aux_protocol"]
    saved = service.adopt(request)
    assert service.preflight(saved["plan"])["ready_for_review"]
    assert service.adopt(request)["id"] == saved["id"] and len(service.list()) == 1


@pytest.mark.parametrize("case", ["approved", "unapproved_device", "busy_device", "missing_flag", "unordered",
                                  "reverse", "crossing", "replicated", "source_replicas", "float16", "unknown_dtype"])
def test_tcp_head_slice_preflight_binds_the_discovered_model_and_selected_physical_devices(ssh_plan_catalog, case):
    from pilot_infra.pd_capacity import head_slice_eligible
    from tests.test_distributed_planning import tcp_plan

    service, servers, observations, _, images = ssh_plan_catalog
    prefill, decode = [4, 7], [0, 1, 3, 4, 6, 7]
    if case == "reverse":
        prefill, decode = decode, prefill
    elif case == "crossing":
        decode = [1, 4, 7]
    elif case == "unordered":
        decode = [1, 0, 3, 4, 6, 7]
    dtype = {"float16": "float16", "unknown_dtype": None}.get(case, "bfloat16")
    heads = {"replicated": 2, "source_replicas": 1}.get(case, 24)
    topology = asymmetric_catalog(ssh_plan_catalog, prefill, decode, heads=heads, dtype=dtype)
    raw = DistributedPlan.model_validate(tcp_plan(topology)).model_dump()
    if case == "unapproved_device":
        servers["node-1"]["policy"]["approvable_gpu_ids"] = decode[:-1]
    elif case == "busy_device":
        observations["node-1"]["gpu_processes"] = [{"gpu_uuid": "gpu-7"}]
    elif case == "missing_flag":
        for image in images:
            image["environment"]["cli_diagnostics"]["sglang_server_help"]["available_flags"].remove("--dtype")
    checked = service.preflight(raw)
    assert checked["ready_for_review"] is (case in ("approved", "replicated", "source_replicas")), checked["issues"]
    eligible = case in ("approved", "replicated", "source_replicas", "unapproved_device", "busy_device", "missing_flag")
    layout = checked["kv_shard_layout"]
    assert head_slice_eligible(raw, layout) is eligible
    assert not checked["ready_for_execution"]
    if case in ("approved", "replicated", "source_replicas"):
        assert layout["roles"] == {"prefill": {"server_id": "node-0", "gpu_ids": prefill},
                                   "decode": {"server_id": "node-1", "gpu_ids": decode}}
        commands = review_material(raw, site=True)["commands"]
        for role, devices in (("prefill", prefill), ("decode", decode)):
            assert [flag(commands[role], name) for name in ("--tp-size", "--page-size", "--dtype")] == [
                str(len(devices)), "1", "bfloat16"]
        assert "--page-size" not in commands["router"] and "--dtype" not in commands["router"]
        wrong = copy.deepcopy(layout)
        wrong["connector"]["slices"][1]["source_offset_elements"] += 1
        assert not head_slice_eligible(raw, wrong)
        if case == "source_replicas":
            assert layout["connector"]["source_rank_by_target"] == [0, 0, 0, 1, 1, 1]
            assert all(route["prefill_ranks"] == [0, 1] and (route["head_start"], route["head_end"]) == (0, 1)
                       for route in layout["routes"])
            wrong = copy.deepcopy(layout)
            wrong["connector"]["source_rank_by_target"][0] = 1
            assert not head_slice_eligible(raw, wrong)
            del wrong["connector"]["source_rank_by_target"]
            assert not head_slice_eligible(raw, wrong)


@pytest.mark.parametrize("prefill,decode,heads,routes", [
    ([7, 1], [6, 2, 4, 0], 8, [(0, 2, [0], 0), (2, 4, [0], 1), (4, 6, [1], 2), (6, 8, [1], 3)]),
    ([6, 2, 4, 0], [7, 1], 8, [(0, 2, [0], 0), (2, 4, [1], 0), (4, 6, [2], 1), (6, 8, [3], 1)]),
    ([6, 2, 4, 0], [7, 1], 2, [(0, 1, [0, 1], 0), (1, 2, [2, 3], 1)]),
    ([7, 1], [6, 2, 4, 0], 2, [(0, 1, [0], 0), (0, 1, [0], 1), (1, 2, [1], 2), (1, 2, [1], 3)]),
    ([7, 1], [6, 2, 4], 12, [(0, 4, [0], 0), (4, 6, [0], 1), (6, 8, [1], 1), (8, 12, [1], 2)]),
])
def test_unequal_tp_shard_routes_round_trip_without_admitting_execution(plan_catalog, prefill, decode, heads, routes):
    service, _, _, models, images = plan_catalog
    plan = asymmetric_catalog(plan_catalog, prefill, decode, heads)
    plan["nodes"].reverse()
    checked = service.preflight(plan)
    layout = checked["kv_shard_layout"]
    assert layout["status"] == "planned" and layout["basis"] == "static"
    assert (layout["layer_start"], layout["layer_end"], layout["kv_heads"]) == (0, 4, heads)
    assert layout["roles"] == {"prefill": {"server_id": "node-0", "gpu_ids": prefill}, "decode": {"server_id": "node-1", "gpu_ids": decode}}
    assert [(r["head_start"], r["head_end"], r["prefill_ranks"], r["decode_rank"]) for r in layout["routes"]] == routes
    assert layout["model_manifest_sha256"] == models[0]["manifest_digest"] and layout["image_digest"] == images[1]["digest"]
    for role, args in render_commands(plan).items():
        if role != "router":
            assert args[args.index("--tp-size") + 1] == str(len(layout["roles"][role]["gpu_ids"]))
    assert not checked["ready_for_review"] and not checked["ready_for_execution"]
    crossing = len(prefill) == 2 and len(decode) == 3
    assert len(checked["issues"]) == 1 + crossing and any("非等宽 TP" in issue for issue in checked["issues"])
    connector = layout["connector"]
    assert connector["status"] == ("incompatible" if crossing else "replicated" if max(len(prefill), len(decode)) > heads else "aligned")
    if crossing:
        assert connector["conflict"] == {"prefill_rank": 0, "decode_rank": 1, "required_heads": [4, 6], "source_heads": [4, 8], "destination_heads": [4, 8]}
        assert "slices" not in connector and "错误的头范围" in checked["issues"][0]
    else:
        for (start, end, source, target), row in zip([(a, b, src, dst) for a, b, ranks, dst in routes for src in ranks], connector["slices"], strict=True):
            assert (row["prefill_rank"], row["decode_rank"], row["elements"]) == (source, target, (end - start) * 16)
            assert row["source_offset_elements"] == (start % max(1, heads // len(prefill))) * 16
            assert row["destination_offset_elements"] == (start % max(1, heads // len(decode))) * 16
    draft = service.create(plan)
    assert service.get(draft["id"])["kv_shard_layout"] == layout
    assert service.create(plan) == draft and draft["kv_shard_sha256"] == digest([draft["plan_digest"], layout])
    assert service.review(draft["id"])["review_digest"] is None
    inspection = service.inspect_for_agent({"task_id": draft["id"]})
    assert inspection["kv_shard_layout"] == {**layout, "matches_saved_layout": True}
    assert not inspection["ready_for_execution"] and "formal_run" not in inspection
    option = service.readiness({"model_asset": "model-0"})["candidates"][0]
    assert not option["static_review_passed"] and option["kv_shard_layout"] == layout
    assert all("verify_unequal_tp_transfer" in role["next_checks"] for role in option["roles"])
    assert all(("select_aligned_kv_shards" in role["next_checks"]) == crossing for role in option["roles"])
    original = {k: v for k, v in layout.items() if k != "connector"}
    with service.store.db() as db:
        db.execute("BEGIN")
        old = {**draft, "kv_shard_layout": original, "kv_shard_sha256": digest([draft["plan_digest"], original])}
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(old), draft["id"]))
    assert service.inspect_for_agent({"task_id": draft["id"]})["kv_shard_layout"] == {**layout, "matches_saved_layout": True}
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(draft), draft["id"]))
    images[1]["digest"] = "sha256:" + "b" * 64
    current = service.inspect_for_agent({"task_id": draft["id"]})["kv_shard_layout"]
    assert not current["matches_saved_layout"] and current["reason"] == "different_runtime" and current["saved_layout"] == layout
    assert "routes" not in current and service.get(draft["id"])["kv_shard_layout"] == layout


def test_connector_head_dimension_requires_an_explicit_size_or_an_exact_quotient(plan_catalog):
    from pilot_infra.pd_capacity import connector_head_slices

    service, _, _, models, _ = plan_catalog
    plan = asymmetric_catalog(plan_catalog, [1, 3], [2], heads=8)
    layout = service.preflight(plan)["kv_shard_layout"]
    def shape(config):
        return connector_head_slices(8, layout["roles"], layout["routes"], config)
    assert shape({"head_dim": 11})["head_dim"] == 11
    assert shape({"head_dim": 11, "hidden_size": None, "num_attention_heads": 0})["head_dim"] == 11
    assert shape({"hidden_size": 120, "num_attention_heads": 12})["head_dim"] == 10
    assert shape({"head_dim": 4, "dtype": "float16", "torch_dtype": "bfloat16"})["declared_element_bytes"] is None
    for values in ({}, {"hidden_size": None}, {"hidden_size": 10, "num_attention_heads": 3}, {"hidden_size": 16, "num_attention_heads": 0},
                   {"head_dim": True}, {"head_dim": None, "hidden_size": 16, "num_attention_heads": 2}, {"head_dim": -1}):
        assert shape(values)["reason"] == "verify_head_dimension"
    for model in models:
        model["manifest"]["config"]["hidden_size"] = None
    assert service.preflight(plan)["kv_shard_layout"]["reason"] == "verify_full_kv_geometry"


@pytest.mark.parametrize("change,reason", [
    ("hybrid", "verify_full_kv_geometry"), ("mla", "verify_full_kv_geometry"), ("wrong_layers", "verify_full_kv_geometry"),
    ("window", "verify_full_kv_geometry"), ("missing_geometry", "verify_full_kv_geometry"),
    ("wrong_heads", "incompatible_head_shards"), ("stale_import", "verify_model_class"),
    ("image_version", "verify_model_class"), ("incomplete_manifest", "verify_assets"),
    ("other_model", "different_model"), ("different_runtime", "different_runtime"), ("dp_groups", "unsupported_parallel_recipe"),
    ("hybrid_class", "unsupported_cache_layout"),
])
def test_unequal_tp_layout_explains_missing_or_unsupported_evidence(plan_catalog, change, reason):
    from pilot_infra.pd_capacity import pd_kv_shard_layout

    _, _, _, models, images = plan_catalog
    topology = asymmetric_catalog(plan_catalog, [0, 1], [0, 1, 2, 3], heads=3 if change == "wrong_heads" else 8)
    manifest = models[1]["manifest"]
    config = manifest["config"]
    if change == "hybrid":
        config["layer_types"] = ["full_attention", "linear_attention"] * 2
    elif change == "mla":
        config["kv_lora_rank"] = 128
    elif change == "wrong_layers":
        config["layer_types"] = ["full_attention"]
    elif change == "window":
        config["sliding_window"] = 128
    elif change == "missing_geometry":
        del config["num_hidden_layers"]
    elif change == "stale_import":
        images[1]["environment"]["probe_model"]["manifest_digest"] = "e" * 64
    elif change == "image_version":
        images[1]["environment"]["packages"]["sglang"] = "0.5.17+custom"
    elif change == "incomplete_manifest":
        manifest["files"].pop()
    elif change == "other_model":
        manifest["files"][1]["sha256"] = "e" * 64
        manifest["digest"] = models[1]["manifest_digest"] = images[1]["environment"]["probe_model"]["manifest_digest"] = digest(manifest["files"])
    elif change == "different_runtime":
        images[1]["environment"]["runtime_packages_sha256"] = "e" * 64
    elif change == "dp_groups":
        topology["pd_parallel"] = {**runtime_plan()["pd_parallel"], "dp_size": 2, "ep_size": 2}
    elif change == "hybrid_class":
        config.update(model_type="qwen3_next", architectures=["Qwen3NextForCausalLM"], layer_types=["full_attention", "linear_attention"] * 2)
        images[1]["environment"]["probe_model"]["architectures"] = config["architectures"]
    layout = pd_kv_shard_layout(DistributedPlan.model_validate(topology), models, images)
    assert layout == {"status": "unavailable", "schema_version": 1, "basis": "static", "reason": reason}
    topology["nodes"][0]["gpu_ids"] = topology["nodes"][1]["gpu_ids"]
    assert pd_kv_shard_layout(DistributedPlan.model_validate(topology), models, images) is None


def test_model_recommendation_explains_incompatible_native_attention_group(plan_catalog):
    service, _, _, models, images = plan_catalog
    plan = runtime_plan()
    plan["pd_parallel"]["dp_size"] = 2
    for model, image in zip(models, images, strict=True):
        config = model["manifest"]["config"]
        config.update(architectures=["LlamaForCausalLM"], num_attention_heads=4, num_key_value_heads=2)
        image["environment"].update(packages={"sglang": "0.5.17"}, probe_model={
            "architectures": config["architectures"], "manifest_digest": model["manifest_digest"]})
    draft = service.create(plan)
    recommendation = service.readiness({"model_asset": "model-0"})["candidates"][0]
    assert recommendation["source_task_id"] == draft["id"] and not recommendation["static_review_passed"]
    for role in recommendation["roles"]:
        assert role["attention_layout"]["attention_tp_size"] == 8
        assert "inspect_attention_sharding" in role["next_checks"]


@pytest.mark.parametrize(("settings", "expected"), [
    ({"prefill_memory_fraction": 0.82, "decode_memory_fraction": 0.80}, {"prefill": 0.82, "decode": 0.80}),
    ({"memory_fraction": 0.82}, {"prefill": 0.82, "decode": 0.82}),
    ({"memory_fraction": 0.82, "decode_memory_fraction": 0.80}, None),
])
def test_model_matched_plans_rank_permissions_not_alias_and_never_create_tasks(plan_catalog, settings, expected):
    from tests.test_distributed_planning import plan

    service, _, observations, models, _ = plan_catalog
    baseline = plan()
    suitable = service.create(baseline)
    changed = copy.deepcopy(baseline)
    changed.update(request_id="other-ports", context_length=1024)
    changed["nodes"][0]["ports"]["api"] += 300
    other = service.create(changed)
    mismatched = copy.deepcopy(baseline)
    mismatched.update(request_id="same-alias")
    mismatched["nodes"][1]["model_asset"] = "different-weights"
    models.append({**models[1], "id": "different-weights", "manifest": {**models[1]["manifest"], "digest": "1"*64}})
    service.create(mismatched)
    service.create({**baseline, "request_id": "agent-copy"}, session_id="another-session")
    count = len(service.list())
    run_id = "3"*32
    history = {"run_id": run_id, "task_id": suitable["id"], "plan_digest": suitable["plan_digest"],
               "workload_scope": {"plan_digest": suitable["plan_digest"], "environment_sha256": "9"*64,
                                  "settings": settings}}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (run_id,suitable["id"],json.dumps(history)))
    result = service.readiness({"model_asset": models[0]["id"]})
    assert [c["source_task_id"] for c in result["candidates"]] == [suitable["id"], other["id"]]
    assert result["candidates"][0]["static_review_passed"] and not result["ready_for_execution"]
    assert result["candidates"][0]["roles"][0]["draft_mem_fraction_static"] == 0.18
    assert result["candidates"][0].get("last_frozen_memory_fractions") == ({"run_id": run_id, **expected} if expected else None)
    assert "last_frozen_memory_fractions" not in result["candidates"][1]
    assert result["candidates"][1]["roles"][0]["next_checks"] == ["review_policy"]
    assert len(service.list()) == count and "address" not in json.dumps(result) and "/data/" not in json.dumps(result)
    filtered = service.readiness({"model_asset": models[0]["id"], "context_length": 1024, "pd_transport": "rdma"})
    assert [c["source_task_id"] for c in filtered["candidates"]] == [other["id"]]
    assert not service.readiness({"model_asset": models[0]["id"], "pd_transport": "ssh_tcp"})["candidates"]
    history["workload_scope"]["plan_digest"] = "0"*64
    with service.store.db() as db:
        db.execute("UPDATE pd_rehearsal_runs SET receipt=? WHERE id=?", (json.dumps(history),run_id))
        db.execute("INSERT INTO locks VALUES(?,?)", ("node-0:gpu:0", "other-run"))
    observations["node-0"]["cpu"]["affinity_cores"] = 1
    observations["node-1"]["memory"]["available_bytes"] = 1024
    blocked = service.readiness({"model_asset": models[0]["id"]})["candidates"][0]
    assert not blocked["static_review_passed"]
    assert "last_frozen_memory_fractions" not in blocked
    assert {"verify_cpu_capacity","check_selected_gpus"} <= set(blocked["roles"][0]["next_checks"])
    assert "verify_host_memory" in blocked["roles"][1]["next_checks"]


def test_recommendations_recall_scoped_native_failures_without_promoting_single_node_or_pd_acceptance(plan_catalog):
    from pilot_infra.pd_trial import record
    from tests.test_distributed_planning import plan
    from tests.test_pd_rehearsal import MARKER, event

    service, _, _, models, _ = plan_catalog
    expected = models[0]["manifest_digest"]
    saved = {}
    for index, (name, sha, session) in enumerate([
        ("owner", expected, None), ("same-alias", "2" * 64, None), ("private-session", expected, "other-session")]):
        task = service.create({**plan(), "request_id": "fault-" + name}, session_id=session)
        nodes = {p["role"]: {key: p[key] for key in ("gpu_ids", "server_id", "model_asset", "image_asset")}
                 for p in task["plan"]["nodes"]}
        for node in nodes.values():
            node.update(model_manifest_sha256=sha, trace_lines=[event("route", marker=MARKER)])
        nodes["prefill"]["trace_lines"].extend([event("prefill_binding", rank=0, rid="p", fake=False),
                                               event("extra_started", rank=0), "Fatal Python error: Segmentation fault"])
        run = str(index + 1) * 32
        record(service, dict(run_id=run, task_id=task["id"], transport="rdma", served_model_name="fixture", nodes=nodes,
                             probe={"probe_id": MARKER, "status": 503}))
        saved[name] = (task["id"], run)
    args = {"model_asset": models[0]["id"]}
    result = service.readiness(args)
    history = result["prior_native_failures"]
    assert [(r["source_task_id"], r["run_id"]) for r in history] == [saved["owner"]]
    item = history[0]
    assert item["stage"] == "native_crash_with_pending_extra_state" and item["tensor_ranks"] == {"prefill": 1, "decode": 1}
    assert item["next_checks"] == ["compare_state_transfer_layout_and_transport_in_isolation", "verify_single_node_then_same_request_pd"]
    assert not item["formal_acceptance"] and not result["ready_for_execution"]
    assert not service.readiness({**args, "pd_transport": "ssh_tcp"}).get("prior_native_failures")


def test_planner_carries_settled_pd_response_only_for_the_same_nodes_model_and_images(plan_catalog):
    from pilot_infra.pd_trial import record
    from tests.test_distributed_planning import plan
    from tests.test_pd_rehearsal import MARKER, event

    service, servers, _, models, images = plan_catalog
    assets = service.assets.rows("fleet_assets")
    for image in images:
        assets.append({"asset_id": image["id"], "server_id": image["server_id"], "kind": "image",
                       "status": "registered", "source": {"kind": "existing", "location": image["digest"]}})
    service.assets.rows = lambda _: assets
    task = service.create(plan())
    run = "7" * 32
    nodes, bindings = {}, {}
    for node, image in zip(task["plan"]["nodes"], images, strict=True):
        key, role = node["server_id"], node["role"]
        binding = {"container_id":"7"*64, "boot_id":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "image_id":image["digest"],
                   "recipe_sha256":"8"*64, "server_revision":1, "policy_revision":1}
        bindings[key] = {"node_identity": servers[key]["last_node_check"]["node_identity"], "binding": binding}
        nodes[role] = {k:node[k] for k in ("server_id", "gpu_ids", "model_asset", "image_asset")}
        nodes[role].update(model_manifest_sha256=models[0]["manifest_digest"], container_absent=True,
                           directory_absent=True, baseline_rechecked=True, trace_lines=[event("route", marker=MARKER)])
    nodes["prefill"]["trace_lines"].extend([event("prefill_binding", rank=0, rid="r", fake=False),
        event("kv_result", rank=0, logical_gpu=0, bytes=1024, return_code=0, final=True),
        event("extra_started", rank=0, logical_gpu=0), event("extra_result", rank=0, logical_gpu=0, return_code=-1)])
    saved = {"task_id":task["id"], "plan_digest":task["plan_digest"], "run_id":run, "execution_mode":"disaggregated_pair",
             "container_cleanup_confirmed":True, "binding_digest":digest({k:p["binding"] for k,p in bindings.items()}),
             "stages":[{"stage":"send_probe", "probe_id":MARKER}, {"stage":"generation_failed", "probe_id":MARKER, "http_status":500}]}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (run,task["id"],json.dumps(saved)))
        db.execute("INSERT INTO pd_rehearsal_bindings VALUES(?,?)", (run,json.dumps(bindings)))
    record(service, {"task_id":task["id"],"run_id":run,"transport":"rdma","served_model_name":"fixture","nodes":nodes,
                     "probe":{"probe_id":MARKER, "model":"fixture", "status":500}})
    args = {"model_asset":models[0]["id"]}
    history, = service.readiness(args)["prior_pd_transfers"]
    assert history["source_task_id"] == task["id"] and history["http_status"] == 500
    assert history["request_transfer_failures"] == {"extra":[{"rank":0,"return_code":-1}]}
    assert not history["formal_acceptance"] and "node_identity" not in json.dumps(history)
    assert "prior_pd_transfers" not in service.readiness({**args,"pd_transport":"ssh_tcp"})
    assets[-1]["source"]["location"] = "sha256:"+"f"*64
    assert "prior_pd_transfers" not in service.readiness(args)
    assets[-1]["source"]["location"] = images[-1]["digest"]
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=json_set(data,'$.session_id','different-session') WHERE id=?", (task["id"],))
    assert "prior_pd_transfers" not in service.readiness(args)


@pytest.mark.parametrize("success", [False, True])
def test_draft_reuses_only_the_matching_owned_model_probe_and_authenticated_workload(plan_catalog, monkeypatch, success):
    from pilot_infra.pd_rehearsal import probe_result_sha256
    from pilot_infra.pd_trial import record
    from pilot_infra.pd_workload import attach_recorded, store_channel_batches
    from tests.test_distributed_planning import plan
    from tests.test_pd_rehearsal import MARKER, event

    service, servers, _, models, images = plan_catalog
    assets = service.assets.rows("fleet_assets") + [
        {"asset_id": i["id"], "server_id": i["server_id"], "kind": "image",
         "status": "registered", "source": {"kind": "existing", "location": i["digest"]}} for i in images]
    service.assets.rows = lambda _: assets
    draft = {**plan(), "pd_transport": "ssh_tcp"}
    for node in draft["nodes"]:
        node["rdma_device"] = None
    task = service.create(draft)
    run, native = "7" * 32, "b" * 64
    settings = {"prefill_memory_fraction": 0.75, "decode_memory_fraction": 0.75, "transfer_batch_blocks": 12}
    bindings, nodes = {}, {}
    for node, image in zip(draft["nodes"], images, strict=True):
        key, role = node["server_id"], node["role"]
        bindings[key] = {"node_identity": servers[key]["last_node_check"]["node_identity"],
                         "workspace": {"owner_namespace": digest(str(service.root))},
                         "binding": {"container_id": "7"*64, "boot_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                                     "image_id": image["digest"], "recipe_sha256": "8"*64,
                                     "server_revision": 1, "policy_revision": 1}}
        nodes[role] = {k: node[k] for k in ("server_id", "gpu_ids", "model_asset", "image_asset")}
        nodes[role].update(model_manifest_sha256=models[0]["manifest_digest"], runtime_manifest_sha256="9"*64,
                           container_absent=True, directory_absent=True, baseline_rechecked=True,
                           trace_lines=[event("route", marker=MARKER)])
    nodes["prefill"]["trace_lines"].extend([event("prefill_binding", rank=0, rid="source", fake=False),
        event("kv_result", rank=0, logical_gpu=0, bytes=128, return_code=0, final=True),
        event("extra_started", rank=0, logical_gpu=0), event("extra_result", rank=0, logical_gpu=0, return_code=0 if success else -1),
        event("aux_started", rank=0, logical_gpu=0), event("aux_result", rank=0, logical_gpu=0, return_code=0)])
    nodes["decode"]["trace_lines"].append(event("decode_commit", rank=0, rid="destination", metadata_valid=True, fake=False))
    probe = {"probe_id": MARKER, "model": "fixture", "status": 200 if success else 500, "output": "OK" if success else ""}
    history = {"task_id": task["id"], "run_id": run, "plan_digest": task["plan_digest"], "formal_acceptance": False,
               "execution_mode": "disaggregated_pair", "container_cleanup_confirmed": True, "workspace_cleanup": "verified_absent",
               "binding_digest": digest({k: b["binding"] for k,b in bindings.items()}),
               "workspace_digest": digest({k: b["workspace"] for k,b in bindings.items()}),
               "workload_scope": {"environment_sha256": "c"*64, "plan_digest": task["plan_digest"], "settings": settings},
               "stages": [{"stage": "send_probe", "probe_id": MARKER}, {"stage": "probe_dispatched", "probe_id": MARKER},
                          {"stage": "generation_observed" if success else "generation_failed", "probe_id": MARKER,
                           "http_status": probe["status"], "response_sha256": probe_result_sha256(probe)}]}
    material = {"run_id": run, "task_id": task["id"], "plan_digest": task["plan_digest"],
                "settings": {"transfer_native_sha256": native, "transfer_batch_blocks": 12},
                "role_recipe_sha256": {role: "8"*64 for role in nodes}}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (run,task["id"],json.dumps(history)))
        db.execute("INSERT INTO pd_rehearsal_bindings VALUES(?,?)", (run,json.dumps(bindings)))
        db.execute("INSERT INTO pd_transfer_materials VALUES(?,?,?,?)", (run,task["id"],digest(material),json.dumps(material)))
    summary = record(service, {"task_id":task["id"], "run_id":run, "transport":"ssh_tcp", "served_model_name":"fixture",
                               "nodes":nodes, "probe":probe})
    observations = []
    if success:
        sample = {"request_id": "d"*32, "payload_sha256":"c"*64, "output_sha256":"f"*64, "expected_output_sha256":"f"*64,
                  "latency_ms":2.0, "response_model":"fixture", "http_status":200, "ttft_ms":1.0, "output_tokens":1}
        warm = {"samples":[sample], "concurrency":1, "elapsed_ms":3.0}
        measure = {**warm, "samples":[{**sample, "request_id":"e"*32}]}
        store_channel_batches(service, task["id"], run, {"run_id":run, "recipe_sha256":"8"*64, "challenge":"f"*32,
            "batches":{"warmup":warm, "measured":measure}}, challenge="f"*32, recipe="8"*64, alias="fixture", requests=1, concurrency=1)
        observations.append(attach_recorded(service, task["id"], run)["observation_id"])
    benchmark = {"run_id":"0"*32, "native_sha256":native, "next_check":"verify_model_request_on_pair",
        "roles":{n["role"]:{k:n[k] for k in ("server_id","image_asset","gpu_ids")} for n in draft["nodes"]},
        "rounds":[{"rank_count":1, "successful_ranks":1}], "bytes_per_rank":1024, "evidence_sha256":"c"*64}
    monkeypatch.setattr("pilot_infra.pd_transport_benchmark.previous_benchmarks", lambda *args: [benchmark])

    def recommended():
        result = service.readiness({"model_asset":models[0]["id"], "pd_transport":"ssh_tcp"})
        assert result["ready_for_execution"] is False
        return result["candidates"][0]["transport_advice"]

    advice = recommended()
    assert advice["action"] == ("retest_target_workload" if success else "inspect_model_request_stage")
    assert advice["source_run_id"] == benchmark["run_id"] and advice["model_run_id"] == run
    assert advice["probe_id"] == MARKER and advice["request_stage"] == summary["stage"]
    assert advice["workload_observation_ids"] == observations and advice["settings_basis"] == "draft_freeze"
    assert advice["formal_acceptance"] is False
    if not success:
        assert "check_extra_state_start_and_return_per_device" in advice["request_checks"]
    benchmark["data_path"] = "peer_ssh_stdio"
    assert recommended()["action"] == "verify_model_request_on_pair"
    del benchmark["data_path"]
    fresh = service.create({**draft, "request_id":"copy-pd-draft", "title":"Copied plan"})
    assert recommended()["settings_basis"] == "suggested_from_history"
    changed_run = "4"*32
    changed_history = {**history, "task_id": fresh["id"], "plan_digest": fresh["plan_digest"], "run_id":changed_run,
                       "workload_scope": {**history["workload_scope"], "plan_digest":fresh["plan_digest"],
                                          "settings":{**settings,"transfer_batch_blocks":8}}}
    changed_material = {**material,"run_id":changed_run,"task_id":fresh["id"],"plan_digest":fresh["plan_digest"],
                        "settings":{**material["settings"],"transfer_batch_blocks":8}}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (changed_run,fresh["id"],json.dumps(changed_history)))
        db.execute("INSERT INTO pd_rehearsal_bindings VALUES(?,?)", (changed_run,json.dumps(bindings)))
        db.execute("INSERT INTO pd_transfer_materials VALUES(?,?,?,?)",
                   (changed_run,fresh["id"],digest(changed_material),json.dumps(changed_material)))
    assert recommended()["action"] == "verify_model_request_on_pair"


def test_planner_checks_response_digest_dispatch_and_peer_window_for_the_actual_probe():
    from pilot_infra.pd_recommend import _has_request_receipt

    probe, sha, manifest = "a"*32, "b"*64, "f"*64
    run = {"workspace_cleanup":"verified_absent", "container_cleanup_confirmed":True,
           "stages":[{"stage":"send_probe","probe_id":probe}, {"stage":"probe_dispatched","probe_id":probe},
                     {"stage":"generation_observed","probe_id":probe,"http_status":200,"response_sha256":sha}]}
    trial = {"probe_id":probe, "stage":"request_kv_observed", "formal_acceptance":False, "route_correlated":True,
             "generation_observed":True, "http_status":200, "model_manifest_sha256":manifest, "matches_planned_alias":True,
             "model_manifests":{"prefill":manifest,"decode":manifest},
             "owner_request":{"dispatch_basis":"owner_response","terminal_stage":"generation_observed",
                              "http_status":200,"response_sha256":sha}}
    path = {"rounds":[{"challenge":probe, "clean_completion":True}],
            "request_window":{"probe_id":probe,"state":"reconciled"}}
    assert _has_request_receipt(run, trial, path)
    for key, value in (("probe_id","0"*32),("stage","generation_unverified"),("response_sha256","d"*64)):
        stages = copy.deepcopy(run["stages"])
        stages[-1][key] = value
        assert not _has_request_receipt({**run, "stages":stages}, trial, path)
    for change in ({"request_window":{"probe_id":"0"*32,"state":"reconciled"}},
                   {"request_window":{"probe_id":probe,"state":"unreconciled"}},
                   {"rounds":[{"challenge":"0"*32,"clean_completion":True}]}):
        assert not _has_request_receipt(run, trial, {**path, **change})
    for whole_run in ({"challenge":probe,"state":"awaiting_final_counters"}, {"challenge":probe,"clean_completion":False}):
        assert _has_request_receipt(run, trial, {**path,"rounds":[whole_run]})
    assert not _has_request_receipt(run, {**trial, "model_manifests":{"prefill":manifest}}, path)
    assert not _has_request_receipt({**run,"workspace_cleanup":"remaining"}, trial, path)


@pytest.fixture
def saved_single_baseline(plan_catalog):
    from pilot_infra.pd_workload import store_channel_batches
    from tests.test_distributed_planning import plan
    from tests.test_pd_workload import batch

    service, servers, _, models, images = plan_catalog
    original_assets = service.assets.rows("fleet_assets")
    image = {"asset_id": images[0]["id"], "server_id": images[0]["server_id"], "kind": "image", "status": "registered",
             "source": {"kind": "existing", "location": images[0]["digest"]},
             "runtime_packages": {"manifest_sha256": "6" * 64, "image_id": images[0]["digest"]}}
    service.assets.rows = lambda _: original_assets + [image]
    source = service.create({**plan(), "request_id": "baseline-source"})
    target = service.create({**plan(), "request_id": "future-plan"})
    run, marker = "3" * 32, "a" * 32
    server = servers[image["server_id"]]
    s = server["id"]
    stages = [{"stage": "containers_verified", "sandbox_limits": {s: {"pids_limit": 256, "nano_cpus": 2000000000}}},
              {"stage": "start_engines", "elapsed_s": 0.1}, {"stage": "engine_ready", "elapsed_s": 10.35},
              {"stage": "verify_devices", "devices": {s: {"owned_gpu_ids": [0], "processes": 1}}},
              {"stage": "send_probe", "probe_id": marker, "elapsed_s": 11.0},
              {"stage": "generation_observed", "model": "fixture", "probe_id": marker, "output": "OK", "http_status": 200, "elapsed_s": 30.2}]
    bindings = {"node_identity": server["last_node_check"]["node_identity"], "model_manifest_sha256": models[0]["manifest_digest"],
                "model_manifest_basis": "historical", "image_id": images[0]["digest"], "runtime_packages_sha256": "6" * 64,
                "runtime_binding": "run_overlay", "run_overlay_sha256": "7" * 64, "engine_source_sha256": "8" * 64}
    history = {"run_id": run, "task_id": source["id"], "execution_mode": "single_node_baseline", "baseline_role": "prefill",
               "server_id": s, "model_asset": models[0]["id"], "image_asset": image["asset_id"], "gpu_ids": [0],
               "formal_acceptance": False, "plan_digest": source["plan_digest"], "baseline_assets": bindings, "stages": stages,
               "workload_scope": {"settings": {"prefill_memory_fraction": 0.82}, "plan_digest": source["plan_digest"],
                                  "environment_sha256": "b"*64}, "workload_requests": 2}
    batches = {key: {k: v for k, v in batch(source).items() if k in ("concurrency", "elapsed_ms", "samples")}
               for key in ("warmup", "measured")}
    event = {"run_id": run, "challenge": marker, "recipe_sha256": "5" * 64, "batches": batches}
    with service.store.db() as db:
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (run, source["id"], json.dumps(history)))
    stages.append(store_channel_batches(service, source["id"], run, event, challenge=marker, recipe="5" * 64,
                                        alias="fixture", requests=2, concurrency=1, include_metrics=True))
    with service.store.db() as db:
        row = db.execute("UPDATE pd_rehearsal_runs SET receipt=json_set(receipt,'$.stages',json(?)) "
                         "WHERE id=? AND task_id=? RETURNING receipt", (json.dumps(stages),run,source["id"])).fetchone()
        history = json.loads(row[0])
    return service, source, target, server, image, history


def test_matching_single_node_baseline_is_visible_from_model_and_future_draft(saved_single_baseline):
    service, source, target, _, _, history = saved_single_baseline
    model = service.readiness({"model_asset": history["model_asset"], "pd_transport": "rdma"})
    draft = service.inspect_for_agent({"task_id": target["id"]})
    assert model["prior_single_node_baselines"] == draft["prior_single_node_baselines"]
    selected = service.readiness({"model_asset": history["model_asset"], "single_node_gpu_count": 1})
    assert selected["prior_single_node_baselines"] == model["prior_single_node_baselines"]
    assert "prior_single_node_baselines" not in service.readiness({"model_asset": history["model_asset"], "single_node_gpu_count": 2})
    result, = model["prior_single_node_baselines"]
    assert result["first_probe_seconds"] == 19.2 and result["tuning_settings"] == {"loader_threads": None, "gemv_autotune_max_tokens": None}
    assert (result["source_task_id"], result["run_id"], result["gpu_ids"]) == (source["id"], history["run_id"], [0])
    assert result["output"] == "OK" and result["engine_startup_seconds"] == 10.25 and result["mem_fraction_static"] == 0.82
    assert result["container_limits"]["pids_limit"] == 256 and result["context_length"] == 512
    assert result["sample_outcome"] == {"concurrency": 1, "attempted": 2, "successful": 2, "warmup_verified": True}
    assert result["metrics"]["output_tokens_per_second"] == 80 and result["metrics"]["latency_p95_ms"] == 24
    assert result["next_checks"] == ["verify_baseline_overlay", "collect_two_node_request_evidence"]
    assert result["run_overlay_sha256"] == "7" * 64 and not result["formal_acceptance"]
    assert not model["ready_for_execution"] and not draft["ready_for_execution"]
    assert "node_identity" not in result and "/data/" not in json.dumps(result)
    from pilot_infra.pd_capacity import frozen_fractions

    history["workload_scope"]["settings"]["memory_fraction"] = 0.82
    assert frozen_fractions(history, source["id"], source["plan_digest"]) is None


@pytest.mark.parametrize("defect", ["weights", "machine", "image", "packages", "missing_assets", "wrong_model",
                                     "different_probe", "no_devices", "other_scope", "private_task", "paired_run"])
def test_changed_or_sparse_baselines_do_not_prove_a_future_draft(saved_single_baseline, defect):
    service, source, target, server, image, history = saved_single_baseline
    if defect == "weights":
        history["baseline_assets"]["model_manifest_sha256"] = "0" * 64
    elif defect == "machine":
        server["last_node_check"]["node_identity"] = "c" * 64
    elif defect == "image":
        image["source"]["location"] = "sha256:" + "b" * 64
    elif defect == "packages":
        image["runtime_packages"]["manifest_sha256"] = "c" * 64
    elif defect == "missing_assets":
        history.pop("baseline_assets")
    elif defect == "wrong_model":
        history["stages"][-2]["model"] = "other"
    elif defect == "different_probe":
        history["stages"][-2]["probe_id"] = "9" * 32
    elif defect == "no_devices":
        history["stages"][3]["devices"] = {}
    elif defect == "other_scope":
        history["plan_digest"] = "d" * 64
    elif defect == "private_task":
        source["session_id"] = "another-agent-session"
    else:
        history["execution_mode"] = "disaggregated_pair"
    with service.store.db() as db:
        db.execute("UPDATE pd_rehearsal_runs SET receipt=? WHERE id=?", (json.dumps(history), history["run_id"]))
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(source), source["id"]))
    assert "prior_single_node_baselines" not in service.readiness({"model_asset": history["model_asset"]})
    assert "prior_single_node_baselines" not in service.inspect_for_agent({"task_id": target["id"]})


def test_single_node_warm_metrics_require_matched_durable_samples(saved_single_baseline):
    service, _, target, _, _, history = saved_single_baseline
    with service.store.db() as db:
        db.execute("UPDATE pd_runner_batches SET warm_ok=0 WHERE id=?", (history["run_id"],))
    record, = service.inspect_for_agent({"task_id": target["id"]})["prior_single_node_baselines"]
    assert record["output"] == "OK" and not record["sample_outcome"]["warmup_verified"] and "metrics" not in record
    with service.store.db() as db:
        db.execute("UPDATE pd_runner_batches SET measured_digest=? WHERE id=?", ("f"*64, history["run_id"]))
    record, = service.inspect_for_agent({"task_id": target["id"]})["prior_single_node_baselines"]
    assert record["output"] == "OK" and "sample_outcome" not in record and "metrics" not in record


def test_asset_pair_estimate_requires_matching_images_fresh_devices_and_host_resources(plan_catalog):
    service, _, obs, models, images = plan_catalog
    args = {"model_asset": models[0]["id"]}
    initial = service.readiness(args)
    suggestion = initial["asset_proposal"]
    assert not initial["candidates"] and not service.list() and not initial["ready_for_execution"]
    assert suggestion["context_length"] == 1024 and suggestion["max_concurrency"] == 1
    assert [(row["role"], row["gpu_ids"]) for row in suggestion["roles"]] == [("prefill",[0]),("decode",[1])]
    images[1]["digest"] = "sha256:"+"b"*64
    assert "verify_matching_images" in service.readiness(args)["next_checks"]
    images[1]["digest"] = images[0]["digest"]
    obs["node-0"]["received_at"] -= 601
    stopped = service.readiness(args)
    assert stopped["asset_proposal"] is None and "refresh_observation" in stopped["next_checks"]
    assert stopped["nodes"][0]["idle_authorized_gpu_ids"] is None


@pytest.mark.parametrize("case", [
    pytest.param("adopt", marks=pytest.mark.pilot_scenario("resource_selection", workflow="fleet_pd_adoption")),
    "equal_fits", "decode_replicas", "prefill_replicas", "unsupported_model", "--dtype", "--page-size", "rdma",
])
def test_resource_derived_pd_pair_balances_large_and_small_devices(ssh_plan_catalog, case):
    from tests.test_deployment_advice import pair_adoption

    service, _, observations, models, images = ssh_plan_catalog
    architecture = "Qwen3ForSequenceClassification" if case == "unsupported_model" else "Qwen3ForCausalLM"
    prefill, decode = ([2, 3], [1, 3, 5, 7]) if case == "prefill_replicas" else ([3], [1, 5])
    asymmetric_catalog(ssh_plan_catalog, prefill, decode, heads=1 if case in ("decode_replicas", "prefill_replicas") else 8, dtype="bfloat16",
                       weight_bytes=14 * len(prefill) * 1024**3, architecture=architecture)
    for gpu in observations["node-1"]["gpus"]:
        gpu.update(name="small", free_mib=12288, total_mib=12288)
    if case == "equal_fits":
        observations["node-1"]["gpus"][0].update(name="large", free_mib=30000, total_mib=32768)
    if case in ("--dtype", "--page-size"):
        for image in images:
            image["environment"]["cli_diagnostics"]["sglang_server_help"]["available_flags"].remove(case)
    for gpu in observations["node-0"]["gpus"]:
        gpu["name"] = "large"
    for obs in observations.values():
        obs["digest"] = digest({k: v for k, v in obs.items() if k != "digest"})
    query = {"model_asset": models[0]["id"], "context_length": 512, "concurrency": 3,
             "pd_transport": "rdma" if case == "rdma" else "ssh_tcp"}
    result = service.readiness(query, owner=True)
    assert not result["candidates"] and not service.list() and not result["ready_for_execution"]
    proposal = result["asset_proposal"]
    if case in ("unsupported_model", "--dtype", "--page-size", "rdma"):
        assert proposal is None, proposal
        return
    if case == "equal_fits":
        assert proposal["tensor_ranks_per_node"] == 1 and [r["gpu_ids"] for r in proposal["roles"]] == [[3], [1]]
        return
    assert proposal and proposal["basis"] == "registered_asset_estimate" and proposal["proposed_transport"] == "ssh_tcp"
    assert proposal["tensor_ranks_by_role"] == {"prefill": len(prefill), "decode": len(decode)} and "tensor_ranks_per_node" not in proposal
    assert [(r["role"], r["server_id"], r["gpu_ids"]) for r in proposal["roles"]] == [
        ("prefill", "node-0", prefill), ("decode", "node-1", decode)]
    request = pair_adoption(service, **query)
    assert request["expected_digest"] == proposal["adoption_sha256"]
    peer = observations["node-1"]
    peer["gpu_processes"] = [{"gpu_uuid": peer["gpus"][1]["uuid"]}]
    with pytest.raises(ValueError):
        service.adopt(request)
    assert not service.list()
    peer["gpu_processes"] = []
    saved = service.adopt(request)
    assert saved["status"] == "draft" and saved["adoption"]["sha256"] == proposal["adoption_sha256"]
    assert saved["kv_shard_layout"]["roles"] == {"prefill": {"server_id": "node-0", "gpu_ids": prefill},
                                               "decode": {"server_id": "node-1", "gpu_ids": decode}}
    if case in ("decode_replicas", "prefill_replicas"):
        assert saved["kv_shard_layout"]["connector"]["status"] == "replicated"
    if case == "prefill_replicas":
        assert saved["kv_shard_layout"]["connector"]["source_rank_by_target"] == [0, 0, 1, 1]
    assert service.preflight(saved["plan"])["ready_for_review"] and service.adopt(request)["id"] == saved["id"]
    assert len(service.list()) == 1


def test_larger_model_gets_a_shared_fraction_that_survives_plan_review_and_command_freeze(plan_catalog):
    from pilot_infra.distributed_recipes import render_commands
    from tests.test_distributed_planning import plan

    service, _, obs, models, _ = plan_catalog
    for observation in obs.values():
        for gpu in observation["gpus"]:
            gpu.update(total_mib=16384, free_mib=16384)
    for model in models:
        model["manifest"]["files"][0]["bytes"] = 8 * 1024**3
    recommended = service.readiness({"model_asset": models[0]["id"]})["asset_proposal"]
    fraction = recommended["mem_fraction_static"]
    assert .5 < fraction < .8
    task = service.create({**plan(), "pd_memory_fraction": fraction})
    for node in service.inspect_for_agent({"task_id": task["id"]})["nodes"]:
        assert node["capacity_advice"]["mem_fraction_static"] == fraction
    for name, argv in render_commands(task["plan"]).items():
        if name in ("prefill", "decode"):
            assert argv[argv.index("--mem-fraction-static") + 1] == str(fraction)


def test_old_busy_gpu_draft_does_not_hide_a_new_idle_device_pair(plan_catalog):
    from tests.test_distributed_planning import plan

    service, servers, observations, models, _ = plan_catalog
    saved = service.create(plan())
    left = observations["node-0"]
    free_gpu = {**left["gpus"][0], "index": 2, "uuid": "replacement-device"}
    left["gpus"].append(free_gpu)
    servers["node-0"]["policy"]["approvable_gpu_ids"].append(2)
    with service.store.db() as db:
        db.execute("INSERT INTO locks VALUES(?,?)", ("node-0:gpu:0", "other-task"))
    args = {"model_asset": models[0]["id"], "pd_transport": "rdma", "context_length": 512}
    result = service.readiness(args)
    original, = result["candidates"]
    assert original["source_task_id"] == saved["id"] and not original["static_review_passed"]
    assert "check_selected_gpus" in original["roles"][0]["next_checks"]
    assert [role["gpu_ids"] for role in result["asset_proposal"]["roles"]] == [[2], [1]]
    assert result["asset_proposal"]["context_length"] == args["context_length"]
    assert result["asset_proposal"]["requested_transport"] == "rdma"
    assert "compose_pair_draft" in result["next_checks"] and not result["ready_for_execution"]
    assert service.get(saved["id"])["plan"]["nodes"][0]["gpu_ids"] == [0]
    servers["node-0"]["policy"]["approvable_gpu_ids"].remove(2)
    limited = service.readiness(args)
    assert limited["asset_proposal"] is None and "no_available_devices" in limited["next_checks"]


def test_model_selection_rejects_unbound_constraints_and_capacity_conflicts_rank_last(plan_catalog):
    from pilot_infra.distributed_contracts import DistributedReadiness
    from tests.test_distributed_planning import plan

    with pytest.raises(ValidationError, match="模型资产"):
        DistributedReadiness.model_validate({"pd_transport":"rdma"})
    service, _, obs, models, _ = plan_catalog
    base = runtime_plan()
    large_fraction = service.create(base)
    small = plan()
    small["request_id"] = "small-fraction"
    for role in small["nodes"]:
        role["gpu_ids"] = list(range(8))
    service.create(small)
    for model in models:
        model["manifest"]["files"][0]["bytes"] = 8 * 40 * 1024**3
    for record in obs.values():
        record["gpus"] = [{"index": n,"uuid": f"gpu-{n}","platform":"musa","total_mib":81920,"free_mib":81920} for n in range(8)]
        record["received_at"] -= 601
    ranked = service.readiness({"model_asset":models[0]["id"]})
    assert ranked["candidates"][0]["source_task_id"] == large_fraction["id"]
    assert "static_budget_below_weights" in ranked["candidates"][1]["roles"][0]["next_checks"]
    assert all(node["idle_authorized_gpu_ids"] is None for node in ranked["nodes"])


def test_agent_can_save_a_scoped_draft_without_leaking_addresses_or_starting(tmp_path):
    from pilot_infra.distributed_service import DistributedService
    from pilot_infra.presets import tools
    from tests.test_pilot_infra import setup

    infra, plan = setup(tmp_path), runtime_plan()
    source = DistributedService(infra).create(plan)
    request = {"source_task_id": source["id"], "request_id": "agent-draft-123"}
    result = infra.call_tool("distributed_plan", "root-session", "infra-lead", request)
    assert result["requires_start"] is True and result["execution_available"] is False
    task = result["distributed_task"]
    assert task["title"] == plan["title"] and task["status"] == "draft"
    assert task["pd_runtime"]["nextn"]["draft_tokens"] == 2
    assert "10.0.0." not in json.dumps(result) and "address" not in json.dumps(result)
    assert infra.call_tool("distributed_plan", "root-session", "infra-lead", request)["distributed_task"]["task_id"] == task["task_id"]
    with pytest.raises(ValueError, match="Owner"):
        infra.call_tool("distributed_plan", "other-session", "infra-lead", {**request, "source_task_id": task["task_id"]})
    with pytest.raises(ValueError, match="属于其他会话"):
        infra.call_tool("distributed_plan", "other-session", "infra-lead", request)
    with pytest.raises(ValueError, match="outside"):
        infra.call_tool("distributed_plan", "root-session", "infra-expert", request)
    with pytest.raises(ValidationError):
        infra.call_tool("distributed_plan", "root-session", "infra-lead", plan)
    assert DistributedService(infra).get(task["task_id"])["status"] == "draft"
    assert any(tool["name"] == "infra_distributed_plan" for tool in tools("infra-lead"))
