"""Exercise the normal fleet selection entry point and its hand-off to resource review."""

import copy
import json

import pytest
from pydantic import ValidationError

from pilot_infra.distributed_contracts import DistributedReadiness
from pilot_infra.resource_assessment import hybrid_capacity
from pilot_infra.resource_contracts import ResourceProposal
from pilot_infra.store import digest
from tests.test_distributed_planning import plan
from tests.test_pd_runtime_recipe import make_plan_catalog


@pytest.fixture
def fleet(tmp_path, monkeypatch):
    service, servers, observations, models, images = make_plan_catalog(tmp_path, monkeypatch)
    monkeypatch.setattr("pilot_infra.asset_service.AssetService.executor",
                        lambda self, server_id: service.assets.executor(server_id))
    for server in servers.values():
        server["connection"]["transport"] = "ssh"
        observations[server["id"]]["digest"] = "b" * 64
    return service, servers, observations, models, images


def test_one_node_is_a_complete_baseline_without_network_permission_or_pd_image(fleet):
    service, servers, _, _, images = fleet
    servers["node-0"]["policy"].update(operations=["inference", "containers"], max_cpu_cores=2)
    images[0]["stack_recipe"]["capabilities"] = ["chat", "completions"]
    result = service.readiness({"server_ids": ["node-0"], "model_asset": "model-0", "context_length": 512,
                                "concurrency": 4, "objective": "throughput", "ttft_slo_ms": 250, "pd_transport": "rdma"})
    advice = result["deployment_advice"]
    choice = advice["preferred"]
    assert advice["status"] == "baseline_available" and advice["next_experiment"] == "compare_goodput"
    assert choice["topology"] == "single_gpu" and choice["basis"] == "capacity_estimate"
    assert not result["ready_for_execution"] and not service.list()
    assert choice["nodes"] == [{"server_id": "node-0", "role": "serve", "gpu_ids": [0],
                                "model_asset": "model-0", "image_asset": "image-0"}]
    review = ResourceProposal.model_validate({"request_id": "review-test", **choice["proposal_template"]})
    assert choice["proposal_template"]["recommendation_evidence"] == {
        "model_manifest_sha256": "f" * 64, "image_digest": "sha256:" + "a" * 64, "observation_digest": "b" * 64,
    }
    assert review.limits.cpu_cores == 2 and review.plan.serving.context_length == 512
    assert review.plan.workload.concurrency == [4] and review.plan.ttft_slo_ms == 250
    assert review.plan.serving.attention_backend == "torch_native" and review.plan.authorization_id is None
    assert advice["experiment_protocol"]["needs_ttft_slo"] is False
    assert "/data/" not in json.dumps(choice)
    assert advice["knowledge"]["platforms"] == ["musa"]
    assert advice["knowledge"]["performance"] == []


def test_background_for_unverified_models_uses_selected_fresh_hardware(fleet):
    service, servers, observations, _, _ = fleet
    observations["node-1"]["accelerator_platform"] = "cuda"
    servers["node-0"]["last_node_check"]["platform"] = "Linux"
    unknown = {"model_asset": "unknown"}
    def knowledge(ids):
        result = service.readiness({**unknown, "server_ids": ids})
        assert result["next_checks"] == ["select_registered_model"]
        assert result["deployment_advice"]["preferred"] is None
        return result["deployment_advice"]["knowledge"]

    assert knowledge(["node-0", "node-1"])["platforms"] == ["cuda", "musa"]
    assert knowledge(["node-1"])["platforms"] == ["cuda"]
    observations["node-0"]["received_at"] -= 700
    assert knowledge(["node-0"])["platforms"] == []
    observations["node-1"]["server_id"] = "node-0"
    assert knowledge(["node-1"])["references"] == []
    assert knowledge(["node-1"])["next_step"] == "verify_environment"


def test_three_node_inventory_selects_by_resources_and_results_are_stable(fleet):
    service, servers, observations, models, images = fleet
    original = service.assets.executor
    third = "node-z"
    servers[third] = copy.deepcopy(servers["node-1"])
    servers[third]["id"] = third
    servers[third]["last_node_check"]["node_identity"] = "e" * 64
    executor = {**original("node-1"), "node_identity": "e" * 64, "machine_identity": "d" * 64}
    service.assets.executor = lambda key: executor if key == third else original(key)
    observations[third] = copy.deepcopy(observations["node-1"])
    observations[third]["identity"]["machine_fingerprint"] = executor["machine_identity"]
    observations[third]["gpus"][0]["free_mib"] = 31500
    models.append({**models[1], "id": "model-z", "server_id": third})
    images.append({**images[1], "id": "image-z", "server_id": third})
    observations["node-0"]["gpu_processes"] = [{"gpu_uuid": "gpu-0"}]
    request = {"model_asset": "model-0", "objective": "latency"}
    first = service.readiness(request)["deployment_advice"]
    reverse = service.readiness({**request, "server_ids": list(reversed(servers))})["deployment_advice"]
    assert first == reverse
    assert first["preferred"]["nodes"][0]["server_id"] == third and first["next_experiment"] == "compare_ttft"
    assert {c["topology"] for c in first["alternatives"]} == {"single_gpu", "prefill_decode"}
    exploratory = next(c for c in first["alternatives"] if c["topology"] == "prefill_decode")
    assert "compose_pair_draft" in exploratory["required_checks"] and exploratory["basis"] == "capacity_estimate"
    assert all(n["server_id"] != "node-0" for c in first["alternatives"] for n in c["nodes"])


def test_tensor_parallel_uses_only_eligible_ranks_and_requires_a_compatible_stack(fleet):
    service, servers, observations, models, images = fleet
    server, obs = servers["node-0"], observations["node-0"]
    server["policy"]["approvable_gpu_ids"] = [0, 2, 4, 5]
    obs["gpus"] = [{**obs["gpus"][0], "index": i, "uuid": f"gpu-{i}", "free_mib": free}
                   for i, free in [(0, 10240), (1, 32000), (2, 30000), (4, 30400), (5, 32768)]]
    with service.store.db() as db:
        db.execute("INSERT INTO locks VALUES(?,?)", ("node-0:gpu:5", "other-task"))
    models[0]["manifest"]["files"][0]["bytes"] = 24 * 1024**3
    args = {"model_asset": "model-0", "server_ids": ["node-0"]}
    proposed = service.readiness(args)["deployment_advice"]["preferred"]
    assert proposed["topology"] == "single_node_tp" and proposed["tensor_parallel_size"] == 2
    assert proposed["nodes"][0]["gpu_ids"] == [2, 4] and proposed["mem_fraction_static"] <= 0.6
    images[0]["stack_recipe"]["capabilities"] = ["completions"]
    missing = service.readiness(args)["deployment_advice"]
    assert missing["preferred"] is None and "verify_rank_capacity" in missing["blocking_checks"]


@pytest.mark.parametrize(("change", "check"), [
    ("stale", "refresh_observation"), ("policy", "review_policy"), ("foreign_image", "verify_serving_image"),
    ("busy_unknown", "refresh_observation"), ("context", "check_context_limit"),
    ("hybrid", "inspect_cache_layout"), ("host", "verify_host_limits"), ("image_id", "verify_serving_image"),
])
def test_missing_evidence_is_actionable_without_selection(fleet, change, check):
    service, servers, observations, models, images = fleet
    obs = observations["node-0"]
    if change == "stale":
        obs["received_at"] -= 1000
    elif change == "policy":
        servers["node-0"]["policy"]["mode"] = "observe"
    elif change == "foreign_image":
        images[0]["environment"]["probe_model"]["manifest_digest"] = "c" * 64
    elif change == "busy_unknown":
        obs["gpu_processes_known"] = False
    elif change == "context":
        models[0]["manifest"]["config"]["max_position_embeddings"] = 512
    elif change == "hybrid":
        models[0]["manifest"]["config"]["kv_lora_rank"] = 64
    elif change == "host":
        obs["disks"] = []
    else:
        images[0]["digest"] = "latest"
    result = service.readiness({"server_ids": ["node-0"], "model_asset": "model-0"})["deployment_advice"]
    assert result["status"] == "needs_evidence" and result["preferred"] is None
    assert result["next_experiment"] == "verify_capacity" and check in result["blocking_checks"]


def hybrid_manifest():
    config = {
        "num_hidden_layers": 40, "layer_types": ["linear_attention"] * 30 + ["full_attention"] * 10,
        "num_key_value_heads": 2, "num_attention_heads": 16, "hidden_size": 2048, "head_dim": 256,
        "max_position_embeddings": 32768, "num_experts": 256, "num_experts_per_tok": 8,
    }
    sizes = {"config.json": 400, "tokenizer.json": 1, "model.safetensors.index.json": 50,
             "model-00001-of-00002.safetensors": 2**32, "model-00002-of-00002.safetensors": 2**31}
    files = [{"path": path, "bytes": size, "sha256": digest(path)} for path, size in sizes.items()]
    return {"config": {"text_config": config}, "files": files, "bytes": sum(sizes.values()), "digest": digest(files)}


def test_hybrid_memory_report_surfaces_only_the_measurable_portion_of_the_requested_load(fleet):
    service, servers, _, models, _ = fleet
    manifest = hybrid_manifest()
    models[0].update(manifest=manifest, manifest_digest=manifest["digest"])
    args = {"model_asset": "model-0", "server_ids": ["node-0"], "context_length": 2048, "concurrency": 3}
    result = service.readiness(args)
    advice = result["deployment_advice"]
    assert advice["hybrid_capacity"] == {
        "model_manifest_sha256": manifest["digest"], "weights_bytes": 6 * 1024**3,
        "full_attention_layers": 10, "linear_attention_layers": 30, "full_attention_kv_bytes_per_token_fp16": 20480,
        "full_attention_kv_bytes_at_load_fp16": 20480 * 2048 * 3, "context_length": 2048, "concurrency": 3,
        "unknown": ["linear_state_pool", "runtime_peak_memory"], "next_check": "measure_state_pool",
    }
    assert "measure_state_pool" in advice["blocking_checks"] and advice["next_experiment"] == "measure_state_pool"
    assert result["ready_for_execution"] is False and advice["preferred"] is None and not service.list()
    assert advice["alternatives"] == [] and result.get("asset_proposal") is None
    servers["node-0"]["policy"]["mode"] = "observe"
    observing = service.readiness(args)["deployment_advice"]
    assert observing["hybrid_capacity"] == advice["hybrid_capacity"] and observing["preferred"] is None
    assert "review_policy" in observing["blocking_checks"] and observing["next_experiment"] == "verify_capacity"


@pytest.mark.parametrize("case", [
    "missing_shard", "duplicate_file", "duplicate_index", "negative_bytes", "empty_weight", "missing_hash",
    "wrong_total", "wrong_digest", "missing_index", "historical", "invalid_geometry", "unsupported_layer",
    "latent", "value_head_dim", "past_context",
])
def test_incomplete_or_unsupported_hybrid_models_have_no_numeric_report(case):
    manifest = hybrid_manifest()
    files = manifest["files"]
    text = manifest["config"]["text_config"]
    if case == "missing_shard":
        files.pop()
    elif case == "duplicate_file":
        files.append(files[-1])
    elif case == "duplicate_index":
        files[-1]["path"] = "model-01-of-00002.safetensors"
    elif case == "negative_bytes":
        files[-1]["bytes"] = -1
    elif case == "empty_weight":
        files[-1]["bytes"] = 0
    elif case == "missing_index":
        files.pop(2)
    elif case == "missing_hash":
        files[-1].pop("sha256")
    elif case == "invalid_geometry":
        text.pop("num_key_value_heads")
    elif case == "unsupported_layer":
        text["layer_types"][0] = "sliding_attention"
    elif case == "latent":
        manifest["config"]["kv_lora_rank"] = 128
    elif case == "value_head_dim":
        text["v_head_dim"] = 64
    manifest.update(digest="c" * 64 if case == "wrong_digest" else digest(files),
                    bytes=sum(f["bytes"] for f in files) + (case == "wrong_total"))
    model = {"basis": "historical" if case == "historical" else "current", "server_id": "node", "manifest": manifest}
    assert hybrid_capacity(model, 65536 if case == "past_context" else 1024, 2) is None


def test_vllm_emits_total_device_utilization_and_checked_load(fleet):
    service, _, _, _, images = fleet
    image = images[0]
    image["engine"] = image["stack_recipe"]["engine"] = "vllm"
    image["environment"]["modules"] = {"vllm": True}
    result = service.readiness({"server_ids": ["node-0"], "model_asset": "model-0", "objective": "throughput"})
    choice = result["deployment_advice"]["preferred"]
    assert choice["engine"] == "vllm" and choice["memory_parameter"] == "--gpu-memory-utilization"
    assert choice["mem_fraction_static"] * 32768 >= 1024 + 2048
    assert result["deployment_advice"]["experiment_protocol"]["needs_ttft_slo"]


def test_failed_import_blocks_single_node_and_pair_and_identifies_missing_dependency(fleet):
    service, _, _, _, images = fleet
    for image in images:
        env = image["environment"]
        env["cli_diagnostics"]["sglang_model_class_import"] = {"status": "failed", "missing_modules": ["example_dep"]}
        env["cli_checks"]["sglang_model_class_import"] = False
    result = service.readiness({"model_asset": "model-0"})
    assert result["asset_proposal"] is None and result["deployment_advice"]["preferred"] is None
    assert "fix_image_dependencies" in result["deployment_advice"]["blocking_checks"]


def test_pair_obeys_model_context_and_uses_available_quotas(fleet):
    service, servers, _, models, _ = fleet
    servers["node-1"]["policy"].update(max_cpu_cores=2, max_memory_gib=4)
    args = {"model_asset": "model-0", "context_length": 2048}
    pair = service.readiness(args)["asset_proposal"]
    assert pair["limits_per_node"]["cpu_cores"] == 2 and pair["limits_per_node"]["memory_gib"] == 4
    for model in models:
        model["manifest"]["config"]["max_position_embeddings"] = 1024
    result = service.readiness(args)
    assert result["asset_proposal"] is None and result["deployment_advice"]["preferred"] is None
    assert "check_context_limit" in result["deployment_advice"]["blocking_checks"]


def test_higher_memory_pd_recipe_can_be_a_reviewable_baseline(fleet):
    service, _, _, models, _ = fleet
    for model in models:
        model["manifest"]["files"][0]["bytes"] = 18 * 1024**3
    draft = service.create({**plan(), "pd_memory_fraction": 0.76})
    result = service.readiness({"model_asset": "model-0", "context_length": 512})
    choice = result["deployment_advice"]["preferred"]
    assert choice["topology"] == "prefill_decode" and choice["total_gpus"] == 2
    assert choice["source_task_id"] == draft["id"] and choice["basis"] == "reviewed_draft"
    assert choice["mem_fraction_static"] == 0.76 and not result["ready_for_execution"]


@pytest.mark.parametrize("params", [{"ttft_slo_ms": -1}, {"ttft_slo_ms": True}, {"ttft_slo_ms": float("nan")},
                                    {"ttft_slo_ms": 600001}, {"server_ids": ["a"] * 2},
                                    {"server_ids": [f"n{i}" for i in range(51)]}, {"objective": "fastest"}])
def test_selection_rejects_invalid_targets(params):
    with pytest.raises(ValidationError):
        DistributedReadiness.model_validate({"model_asset": "weights", **params})
