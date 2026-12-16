import copy
import hashlib
import importlib.util
import json
import math
import random
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from itertools import accumulate, combinations, pairwise
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from pilot_infra.contracts import InfraPlan
from pilot_infra.distributed_contracts import DistributedPlan
from pilot_infra.distributed_recipes import render_commands, render_environment
from pilot_infra.distributed_service import DistributedService
from pilot_infra.engine import VLLMEngine
from pilot_infra.fleet_worker import node_engine_command
from pilot_infra.parallel_layout import compile_layout, ray_layout
from pilot_infra.parallel_measurement import (
    balanced_layers,
    layout_protocol,
    observer_source,
    prefill_prompt,
    probe_payload,
    verify_layout,
)
from pilot_infra.store import digest
from tests.test_distributed_planning import evidence_task, plan, simulated_evidence
from tests.test_pilot_infra import plan as single_plan
from tests.test_resource_authority import approved, fixture, proposal


def pipeline_checkpoint(root, *, tied=False, layers=3):
    from pilot_infra.fleet_worker import model_manifest

    root.mkdir()
    config = {"model_type": "llama", "architectures": ["LlamaForCausalLM"], "num_hidden_layers": layers,
              "hidden_size": 256, "intermediate_size": 2048, "vocab_size": 4096, "num_key_value_heads": 2,
              "num_attention_heads": 8, "tie_word_embeddings": tied, "torch_dtype": "bfloat16"}
    (root / "config.json").write_text(json.dumps(config))
    (root / "tokenizer.json").write_text("{}")
    shapes = {"model.embed_tokens.weight": [4096, 256], "model.norm.weight": [256]}
    if not tied:
        shapes["lm_head.weight"] = [4096, 256]
    for i in range(layers):
        fields = {"self_attn.q_proj": [256, 256], "self_attn.k_proj": [64, 256], "self_attn.v_proj": [64, 256],
                  "self_attn.o_proj": [256, 256], "mlp.up_proj": [2048, 256], "mlp.gate_proj": [2048, 256],
                  "mlp.down_proj": [256, 2048], "input_layernorm": [256], "post_attention_layernorm": [256]}
        shapes.update({f"model.layers.{i}.{field}.weight": shape for field, shape in fields.items()})
    header, offset = {}, 0
    for name, shape in shapes.items():
        size = 2 * math.prod(shape)
        header[name] = {"dtype": "BF16", "shape": shape, "data_offsets": [offset, offset + size]}
        offset += size
    data = json.dumps(header).encode()
    data += b" " * (-len(data) % 8)
    with (root / "model.safetensors").open("wb") as file:
        file.write(len(data).to_bytes(8, "little") + data)
        file.truncate(file.tell() + offset)
    return model_manifest(root)


def pipeline_fleet(tmp_path, monkeypatch, ids, layers):
    from tests.test_deployment_advice import calibration_fleet

    domain, _, observation, model, engine, resources = calibration_fleet(tmp_path, monkeypatch, ids, platform="cuda")
    manifest = pipeline_checkpoint(tmp_path / "checkpoint", layers=layers)
    with domain.registry.db() as db:
        stack = engine["stack_recipe"]
        stack.update(engine="vllm", platform="cuda", model_types=["llama"], capabilities=["chat", "completions", "tensor_parallel"],
                     image_probe_profile="vllm_parallel", minimum_driver="1.0", runtime_versions=[])
        db.execute("UPDATE fleet_stacks SET data=?", (json.dumps({"recipe": stack}),))
        for asset_id, key, value in ((model["id"], "manifest", manifest),
                                      (engine["id"], "environment", {**image()["environment"], "python_path": stack["python_path"],
                                                                     "modules": {"vllm": True}, "packages": {"vllm": "0.10.2"}})):
            asset = json.loads(db.execute("SELECT data FROM fleet_assets WHERE id=?", (asset_id,)).fetchone()[0])
            asset["prepared"][key] = value
            db.execute("UPDATE fleet_assets SET data=? WHERE id=?", (json.dumps(asset), asset_id))
    return domain, observation, model, resources, manifest


@pytest.mark.pilot_scenario("resource_selection", workflow="pipeline_capacity_admission")
def test_pipeline_recommendation_binds_rank_budgets_to_cards_and_rechecks_before_approval(tmp_path, monkeypatch):
    from pilot_infra.resource_assessment import check_capacity

    domain, observation, model, resources, manifest = pipeline_fleet(tmp_path, monkeypatch, [1, 3], 3)
    for gpu, mib in zip(observation["gpus"], [3429, 3432], strict=True):
        gpu.update(total_mib=mib, free_mib=mib, driver="550", uuid="GPU-" + str(uuid.UUID(int=gpu["index"] + 1)))
    resources.observe({"server_id": "node-0"})
    query = {"model_asset": model["id"], "server_ids": ["node-0"], "context_length": 512, "concurrency": 1}
    advice = domain.readiness(query, owner=True)["deployment_advice"]
    options = [o for o in (advice["preferred"], *advice["alternatives"]) if o]
    assert not any(o["topology"] == "single_gpu" for o in options)
    candidate, = [o for o in options if o["topology"] == "single_node_pp"]
    memory = candidate["pipeline_memory"]
    assert memory["basis"] == "dense_safetensors_v1" and memory["profile_sha256"] == manifest["pipeline_weights"]["sha256"]
    template = candidate["proposal_template"]
    plan = template["plan"]
    assert plan["gpu_ids"][memory["static_mib_by_rank"].index(max(memory["static_mib_by_rank"]))] == 3
    assert sorted(plan["serving"]["parallel"]["pipeline_layers"]) == [1, 2]
    item = resources.propose({"request_id": "select-pipeline", **template}, "pipeline-session")
    assert item["pipeline_memory"] == memory
    with pytest.raises(ValueError, match="摘要不符"):
        resources.recheck({**item, "pipeline_memory": {**memory, "static_mib_by_rank": memory["static_mib_by_rank"][::-1]}})
    args = {"proposal_id": item["id"], "expected_digest": item["digest"]}
    def verify(target):
        return check_capacity(observation, target, template["limits"], item["assets"]["model"],
                              domain.assets.executor("node-0")["root"], "vllm")
    assert verify(plan)["pipeline_memory"] == memory
    with pytest.raises(ValueError, match="预算不足"):
        verify({**plan, "gpu_ids": plan["gpu_ids"][::-1]})
    observation["gpus"][1]["free_mib"] = 2049
    resources.observe({"server_id": "node-0"})
    with pytest.raises(ValueError, match="可用显存不足"):
        resources.decide({**args, "decision": "allowed-once"}, owner=True)
    observation["gpus"][1]["free_mib"] = observation["gpus"][1]["total_mib"]
    resources.observe({"server_id": "node-0"})
    resources.decide({**args, "decision": "allowed-once"}, owner=True)
    task = resources.activate(args, owner=True)["task"]
    assert task["plan"]["gpu_ids"] == plan["gpu_ids"] and task["plan"]["serving"]["parallel"] == plan["serving"]["parallel"]


@pytest.mark.pilot_scenario("resource_selection", workflow="pipeline_capacity_admission")
def test_three_stage_placement_finds_uneven_cuts_for_mixed_cards_and_freezes_them(tmp_path, monkeypatch):
    from pilot_infra.fleet_worker import parallel_environment
    from pilot_infra.resource_assessment import layout_memory, model_requirements

    ids = [5, 1, 3]
    domain, observation, model, resources, manifest = pipeline_fleet(tmp_path, monkeypatch, ids, 7)
    requirements = model_requirements({"server_id": "node-0", "manifest": manifest}, 512, 1, pipeline=True)
    manual = {"tensor_parallel_size": 1, "pipeline_parallel_size": 3, "pipeline_layers": [1, 5, 1]}
    budgets, _ = layout_memory(requirements, 3, manual)
    for gpu, static in zip(observation["gpus"], budgets, strict=True):
        mib = math.ceil((2048 + static) / 0.6)
        gpu.update(total_mib=mib, free_mib=mib, driver="550", uuid="GPU-" + str(uuid.UUID(int=gpu["index"] + 1)))
    resources.observe({"server_id": "node-0"})
    query = {"model_asset": model["id"], "server_ids": ["node-0"], "context_length": 512, "single_node_gpu_count": 3}
    advice = domain.readiness(query, owner=True)["deployment_advice"]
    candidate = advice["preferred"]
    assert candidate["topology"] == "single_node_pp" and candidate["parallel"]["pipeline_layers"] == [1, 5, 1]
    geometry = candidate["parallel_layout"]["ranks"]
    assert [r["gpu_id"] for r in geometry][1] == ids[1]
    assert [(r["layer_start"], r["layer_end"]) for r in geometry] == [(0, 1), (1, 6), (6, 7)]
    item = resources.propose({"request_id": "mixed-pp", **candidate["proposal_template"]}, "pipeline-session")
    args = {"proposal_id": item["id"], "expected_digest": item["digest"]}
    observation["gpus"][1]["free_mib"] = 2049
    resources.observe({"server_id": "node-0"})
    with pytest.raises(ValueError, match="可用显存不足"):
        resources.decide({**args, "decision": "allowed-once"}, owner=True)
    observation["gpus"][1]["free_mib"] = observation["gpus"][1]["total_mib"]
    resources.observe({"server_id": "node-0"})
    resources.decide({**args, "decision": "allowed-once"}, owner=True)
    plan = resources.activate(args, owner=True)["task"]["plan"]
    assert plan["gpu_ids"] == [r["gpu_id"] for r in geometry]
    assert parallel_environment(plan["serving"]["parallel"]) == {"VLLM_PP_LAYER_PARTITION": "1,5,1"}


@pytest.mark.pilot_scenario("resource_selection", workflow="pipeline_capacity_admission")
def test_owner_memory_ceiling_changes_available_placement_and_binds_trial(tmp_path, monkeypatch):
    domain, observation, model, resources, _ = pipeline_fleet(tmp_path, monkeypatch, [3], 3)
    card = observation["gpus"][0]
    card.update(total_mib=3100, free_mib=3100, driver="550", uuid="GPU-" + str(uuid.UUID(int=4)))
    query = {"model_asset": model["id"], "server_ids": ["node-0"], "context_length": 512, "single_node_gpu_count": 1}
    def preferred():
        resources.observe({"server_id": "node-0"})
        return domain.readiness(query, owner=True)["deployment_advice"]["preferred"]
    def ceiling(value):
        node = resources.registry.get("node-0")
        updated = resources.registry.policy({"server_id": "node-0", "expected_revision": node["revision"],
                                             "policy": {**node["policy"], "max_deployment_memory_fraction": value}})
        with pytest.raises(ValueError):
            domain.assets.executor("node-0")
        resources.registry.node_check_result("node-0", updated["revision"], {**node["last_node_check"], "server_revision": updated["revision"]})
        with domain.registry.db() as db:
            db.execute("UPDATE fleet_executors SET data=json_set(data, '$.server_revision', ?, '$.server_snapshot', json(?)) WHERE server_id=?",
                       (updated["revision"], json.dumps(updated), "node-0"))
    assert preferred() is None
    ceiling(0.8)
    candidate = preferred()
    fraction = candidate["mem_fraction_static"]
    assert 0.6 < fraction <= 0.8
    assessed = resources.assessment({"server_id": "node-0", "model_asset": model["id"], "context_length": 512, "concurrency": 1})
    assert assessed["suggested_serving"]["mem_fraction_static"] == fraction
    proposal = candidate["proposal_template"]
    review = resources.propose({"request_id": "review-higher-fraction", **proposal}, "capacity-session")
    args = {"proposal_id": review["id"], "expected_digest": review["digest"]}
    resources.decide({**args, "decision": "allowed-once"}, owner=True)
    task = resources.activate(args, owner=True)["task"]
    assert task["plan"]["serving"]["mem_fraction_static"] == fraction
    command = node_engine_command({"recipe": {"engine": "vllm"}, "model": model,
                                   "candidate": {"serving": task["plan"]["serving"]}, "gpu_ids": [3]}, "job", None)
    assert command[command.index("--gpu-memory-utilization") + 1] == str(fraction)
    resources.check_task(task, "validate")
    with pytest.raises(ValueError, match="独立|independent"):
        resources.check_task({**task, "plan": {**task["plan"], "authorization_id": None}}, "validate")
    ceiling(0.55)
    assert preferred() is None
    with pytest.raises(ValueError):
        resources.check_task(task, "validate")
    with pytest.raises(ValueError, match="显存比例"):
        resources.propose({"request_id": "recheck-old-fraction", **proposal}, "capacity-second-session")


def test_multistage_memory_partitions_agree_with_exhaustive_contiguous_cuts():
    from pilot_infra.resource_assessment import (
        balanced_pipeline_partition,
        pipeline_partition_with_budgets,
    )

    def loads(offsets, cuts):
        return sorted(offsets[b] - offsets[a] for a, b in pairwise((0, *cuts, len(offsets) - 1)))

    generator = random.Random(142)
    for _ in range(180):
        layers = generator.randint(3, 10)
        stages = generator.randint(3, min(layers, 8))
        costs = [generator.randint(1, 12) for _ in range(layers)]
        budgets = sorted(generator.choices(range(2, 26), k=stages))
        offsets = list(accumulate(costs, initial=0))

        possibilities = [loads(offsets, cuts) for cuts in combinations(range(1, layers), stages - 1)]
        balanced = balanced_pipeline_partition(costs, stages)
        assert len(balanced) == stages and sum(balanced) == layers
        assert max(loads(offsets, list(accumulate(balanced))[:-1])) == min(max(row) for row in possibilities)
        feasible = any(all(load <= limit for load, limit in zip(row, budgets, strict=True)) for row in possibilities)
        selected = pipeline_partition_with_budgets(costs, budgets)
        assert bool(selected) == feasible
        if selected:
            assert len(selected) == stages and sum(selected) == layers
            assert all(load <= limit for load, limit in zip(loads(offsets, list(accumulate(selected))[:-1]), budgets, strict=True))


@pytest.mark.parametrize("issue", ["legacy", "digest", "config", "scope", "bad_header", "source_profile"])
def test_pipeline_unknown_uses_whole_model_without_inventing_equal_layers(tmp_path, issue):
    from pilot_infra.fleet_worker import model_manifest
    from pilot_infra.resource_assessment import layout_memory, model_requirements, rank_static_mib

    root = tmp_path / "weights"
    manifest = pipeline_checkpoint(root)
    if issue == "legacy":
        manifest.pop("pipeline_weights")
    elif issue == "digest":
        manifest["files"][0]["sha256"] = "1" * 64
    elif issue == "config":
        manifest["config"]["tie_word_embeddings"] = True
    elif issue == "scope":
        config = manifest["config"] | {"model_type": "other"}
        (root / "config.json").write_text(json.dumps(config))
        manifest = model_manifest(root)
    elif issue == "bad_header":
        with (root / "model.safetensors").open("r+b") as file:
            file.write((2**50).to_bytes(8, "little"))
        manifest = model_manifest(root)
    else:
        manifest["pipeline_weights"]["weights_by_tp"][0][1] = 1
    result = model_requirements({"server_id": "node", "manifest": manifest}, 512, 1, pipeline=True)
    needs, source = layout_memory(result, 2, {"tensor_parallel_size": 1, "pipeline_parallel_size": 2, "pipeline_layers": [1, 2]})
    assert source["basis"] == "whole_model_fallback" and needs == [rank_static_mib(result, 1)] * 2


def test_tensor_pipeline_budget_preserves_tied_weights_norms_and_replicated_kv_heads(tmp_path):
    from pilot_infra.resource_assessment import layout_memory, model_requirements

    root = tmp_path / "weights"
    manifest = pipeline_checkpoint(root, tied=True)
    model = {"server_id": "node", "manifest": manifest}
    loaded = model_requirements(model, 512, 3, pipeline=True)
    local = model_requirements({"path": str(root), "manifest_digest": manifest["digest"]}, 512, 3, pipeline=True)
    assert local == loaded
    needs, source = layout_memory(loaded, 8, {"tensor_parallel_size": 4, "pipeline_parallel_size": 2, "pipeline_layers": [1, 2]})
    assert needs[:4] == [needs[0]] * 4 and needs[4:] == [needs[4]] * 4 and needs[4] > needs[0]
    embedding, layer, *_ = manifest["pipeline_weights"]["weights_by_tp"][3]
    assert layer == (256 * 256 * 2 * 2 + 256 * 2048 * 2 * 3) // 4 + 64 * 256 * 2 * 2 // 2 + 256 * 2 * 2
    first = (embedding + layer + 64 * 256 * 2 + loaded["kv_bytes"] / 2 / 3) * 1.1 / 1024**2
    last = (embedding + 256 * 2 + 2 * layer + 64 * 256 * 2 + loaded["kv_bytes"] / 2 * 2 / 3) * 1.1 / 1024**2
    assert needs[0] == pytest.approx(first) and needs[-1] == pytest.approx(last) and source["basis"] == "dense_safetensors_v1"


def image():
    flags = ["--tensor-parallel-size", "--pipeline-parallel-size", "--prefill-context-parallel-size",
             "--decode-context-parallel-size", "--enable-expert-parallel", "--distributed-executor-backend",
             "--max-num-seqs", "--gpu-memory-utilization"]
    return {"engine": "vllm", "environment": {"probe_profile": "vllm_parallel",
            "cli_checks": {"vllm_server_help": True}, "cli_diagnostics": {"vllm_server_help": {"status": "ok", "available_flags": flags}}}}


MODEL = {"manifest": {"config": {"num_hidden_layers": 24, "num_attention_heads": 16, "num_key_value_heads": 4,
                                  "num_local_experts": 8}}}
LAYOUT = {"tensor_parallel_size": 1, "pipeline_parallel_size": 2, "prefill_context_parallel_size": 2,
          "decode_context_parallel_size": 2, "enable_expert_parallel": True, "pipeline_layers": [11, 13]}


def test_registered_proposal_freezes_physical_cards_layers_and_both_engine_entrypoints(tmp_path):
    _, resources, _ = fixture(tmp_path)
    catalog_path = tmp_path / ".local/infra-assets.json"
    catalog = json.loads(catalog_path.read_text())
    catalog["images"][0].update(image())
    catalog_path.write_text(json.dumps(catalog))
    server = resources.registry.get("a100-server")
    resources.registry.policy({"server_id": server["id"], "expected_revision": server["revision"],
                               "policy": {**server["policy"], "approvable_gpu_ids": [2, 3, 4, 5, 7]}})
    resources.observe({"server_id": server["id"]})
    settings = {**LAYOUT, "enable_expert_parallel": False}
    value = single_plan(gpu_ids=[5, 4, 3, 2], serving={"parallel": settings, "attention_backend": "auto"})
    frozen = proposal(resources, plan=value)
    ranks = frozen["assets"]["parallel_layout"]["ranks"]
    assert [(r["gpu_id"], r["layer_start"], r["layer_end"]) for r in ranks] == [(5, 0, 11), (4, 0, 11), (3, 11, 24), (2, 11, 24)]
    task = approved(resources, frozen)
    serving = task["plan"]["serving"]
    resources.check_task(task, "candidate", {"serving": serving})
    with pytest.raises(ValueError, match="并行布局"):
        resources.check_task(task, "candidate", {"serving": {**serving, "parallel": None}})
    engine = SimpleNamespace(candidate={"serving": serving}, task=task, model={"id": "fixture"})
    local = VLLMEngine.command(engine)
    remote = node_engine_command({"candidate": engine.candidate, "gpu_ids": value["gpu_ids"],
                                  "recipe": {"engine": "vllm"}, "model": engine.model}, "test", None)
    for argv in (local, remote):
        assert argv[argv.index("--tensor-parallel-size") + 1] == "1"
        for flag in ("--prefill-context-parallel-size", "--pipeline-parallel-size", "--decode-context-parallel-size"):
            assert argv[argv.index(flag) + 1] == "2"


@pytest.mark.pilot_scenario("resource_selection", workflow="chunked_prefill_budget")
def test_prefill_budget_uses_an_independent_grant_and_the_same_pinned_recipe_on_host_and_node(tmp_path, monkeypatch):
    from pilot_infra.fleet_worker import observed_layout_command

    _, resources, _ = fixture(tmp_path)
    path = tmp_path / ".local/infra-assets.json"
    catalog = json.loads(path.read_text())
    asset = ordinary_scope({"tensor_parallel_size": 4})[2]
    flags = asset["environment"]["cli_diagnostics"]["vllm_server_help"]["available_flags"]
    flags.append("--enable-chunked-prefill")
    catalog["images"][0].update(asset)
    path.write_text(json.dumps(catalog))
    value = single_plan(gpu_ids=[7], serving={"parallel": {"tensor_parallel_size": 1}, "prefill_token_budget": 512,
        "attention_backend": "auto"}, workload={"input_lengths": [1537], "concurrency": [1]})
    with pytest.raises(ValueError, match="verified CUDA"):
        proposal(resources, plan=value)
    flags.append("--max-num-batched-tokens")
    path.write_text(json.dumps(catalog))
    frozen = proposal(resources, plan=value)
    task = approved(resources, frozen)
    serving = task["plan"]["serving"]
    resources.check_task(task, "launch", {"serving": serving})
    with pytest.raises(ValueError, match="Prefill token budget"):
        resources.check_task(task, "candidate", {"serving": {**serving, "prefill_token_budget": 2048}})
    with pytest.raises(ValueError, match="independently approved"):
        resources.check_task({**task, "plan": {**task["plan"], "authorization_id": None}}, "launch", {"serving": serving})
    engine = SimpleNamespace(candidate={"digest": "a" * 64, "serving": serving}, task=task, model={"id": "fixture"}, image=asset)
    remote = node_engine_command({"candidate": engine.candidate, "gpu_ids": value["gpu_ids"], "image": asset,
                                  "recipe": {"engine": "vllm"}, "model": engine.model}, "test", None)
    for command in (VLLMEngine.command(engine), remote):
        assert command[-5:] == ["--enable-chunked-prefill", "--max-num-batched-tokens", "512", "--max-num-seqs", "16"]
        assert observer_source(serving) in observed_layout_command(command, engine.candidate, asset, observer_source(serving))
        with pytest.raises(ValueError, match="observer"):
            observed_layout_command(command, engine.candidate, asset, observer_source())
    registered = resources.assets.read()
    registered["images"][0]["server_id"] = value["machine_id"]
    monkeypatch.setattr(resources.assets, "read", lambda: registered)
    probe = {"executor_epoch": "a" * 32, "worker_sha256": "b" * 64}
    monkeypatch.setattr("pilot_infra.asset_service.AssetService.executor", lambda *_: {"probe": probe})
    with pytest.raises(ValueError, match="Node executor lacks"):
        resources.snapshot_assets(value)
    probe["vllm_prefill_budget"] = 1
    assert resources.snapshot_assets(value)["prefill_executor"] == {k: probe[k] for k in ("executor_epoch", "worker_sha256")}


def test_ray_plan_order_and_parameters_are_stable_and_do_not_touch_legacy_plans():
    from pilot_infra.pd_capacity import role_capacity_inputs

    raw = evidence_task("vllm_ray")["plan"]
    raw.update(ray_parallel=LAYOUT, ray_gpu_memory_utilization=0.42)
    plan_a = DistributedPlan.model_validate(raw)
    geometry = ray_layout(plan_a, MODEL, image())
    raw["nodes"].reverse()
    assert geometry == ray_layout(DistributedPlan.model_validate(raw), MODEL, image())
    assert [r["gpu_id"] for r in geometry["ranks"]] == [0, 2, 1, 3]
    assert render_environment(raw) == {key: {"VLLM_PP_LAYER_PARTITION": "11,13"} for key in ("head", "worker", "serve")}
    argv = render_commands(raw)["serve"]
    assert argv.count("--gpu-memory-utilization") == argv.count("--max-num-seqs") == 1
    assert argv[argv.index("--gpu-memory-utilization") + 1] == "0.42"
    assert all(role_capacity_inputs(plan_a, node)["attention_tp_size"] == LAYOUT["tensor_parallel_size"] for node in plan_a.nodes)
    assert "--enable-expert-parallel" in argv and argv[argv.index("--max-num-seqs") + 1] == str(plan_a.max_concurrency)
    old = plan("vllm_ray")
    assert "ray_parallel" not in DistributedPlan.model_validate(old).model_dump()
    assert "parallel" not in InfraPlan.model_validate(single_plan()).model_dump()["serving"]
    assert "parallel" not in InfraPlan.model_validate(single_plan(serving={"parallel": None})).model_dump()["serving"]
    assert "--pipeline-parallel-size" not in render_commands(old)["serve"]


@pytest.mark.parametrize("changes", [
    {"tensor_parallel_size": True}, {"prefill_context_parallel_size": 3}, {"decode_context_parallel_size": 3},
    {"pipeline_layers": [24]}, {"pipeline_layers": [0, 24]}, {"pipeline_layers": [1, 2]},
])
def test_layout_rejects_invalid_rank_geometry_and_layer_coverage(changes):
    with pytest.raises(ValueError):
        compile_layout({**LAYOUT, **changes}, [("a", n) for n in range(4)], MODEL, image())


def test_explicit_layout_fails_closed_on_unprobed_flags_and_dense_weights():
    value = image()
    value["environment"]["cli_diagnostics"]["vllm_server_help"]["available_flags"].remove("--prefill-context-parallel-size")
    with pytest.raises(ValueError, match="prefill-context-parallel-size"):
        compile_layout(LAYOUT, [("a", n) for n in range(4)], MODEL, value)
    config = dict(MODEL["manifest"]["config"])
    del config["num_local_experts"]
    with pytest.raises(ValueError, match="MoE"):
        compile_layout(LAYOUT, [("a", n) for n in range(4)], {"manifest": {"config": config}}, image())
    with pytest.raises(ValueError, match="vLLM"):
        compile_layout(LAYOUT, [("a", n) for n in range(4)], MODEL, {"engine": "sglang"})


@pytest.mark.pilot_scenario("resource_selection", workflow="hybrid_rank_evidence")
def test_cuda_0102_cli_claim_cannot_approve_or_launch_prefill_context_parallelism(tmp_path):
    from pilot_infra.fleet_worker import layout_observer_available
    from pilot_infra.parallel_measurement import measure_layout

    _, resources, _ = fixture(tmp_path)
    asset = ordinary_scope({"tensor_parallel_size": 4})[2]
    assert "--prefill-context-parallel-size" in asset["environment"]["cli_diagnostics"]["vllm_server_help"]["available_flags"]
    path = tmp_path / ".local/infra-assets.json"
    catalog = json.loads(path.read_text())
    catalog["images"][0].update(asset)
    path.write_text(json.dumps(catalog))
    server = resources.registry.get("a100-server")
    resources.registry.policy({"server_id": server["id"], "expected_revision": server["revision"],
                               "policy": {**server["policy"], "approvable_gpu_ids": [2, 7]}})
    resources.observe({"server_id": server["id"]})
    plan = single_plan(gpu_ids=[2, 7], serving={"parallel": {"tensor_parallel_size": 1, "prefill_context_parallel_size": 2},
                                                "attention_backend": "auto"})
    serving = InfraPlan.model_validate(plan).serving.model_dump()
    engine = SimpleNamespace(image=asset, candidate={"serving": serving}, task={"plan": plan}, model={"id": "fixture"})
    with pytest.raises(ValueError, match="0.10.2"):
        proposal(resources, plan=plan)
    with pytest.raises(ValueError, match="0.10.2"):
        VLLMEngine.command(engine)
    with pytest.raises(ValueError, match="0.10.2"):
        node_engine_command({"candidate": engine.candidate, "image": asset, "gpu_ids": plan["gpu_ids"], "recipe": {"engine": "vllm"},
                             "model": engine.model}, "job", None)
    assert not layout_observer_available(asset, serving)
    assert measure_layout(engine, {}, None, 128) == {"status": "unconfirmed", "reason": "prefill_context_observer_unavailable"}


@pytest.mark.parametrize("config,dcp,reason", [
    ({"model_type": "qwen3"}, 1, "pcp_requires_causal_mla"),
    ({"model_type": "deepseek_v3", "is_causal": False}, 1, "pcp_requires_causal_mla"),
    ({"model_type": "deepseek_v2", "vision_config": {}}, 1, "pcp_multimodal_unsupported"),
    ({"model_type": "deepseek_v3", "architectures": ["DeepseekV3ForCausalLM"], "kv_lora_rank": 512, "qk_rope_head_dim": 64},
     2, "pcp_dense_mla_dcp_unsupported")])
def test_cuda_035_rejects_known_incompatible_prefill_context_models_despite_the_cli_flag(config, dcp, reason):
    asset = image()
    asset.update(platform="cuda")
    asset["environment"]["packages"] = {"vllm": "0.35.0"}
    manifest = {"config": {**MODEL["manifest"]["config"], **config}}
    with pytest.raises(ValueError, match=reason):
        compile_layout({"tensor_parallel_size": 1, "prefill_context_parallel_size": 2, "decode_context_parallel_size": dcp},
                       [("a", 0), ("a", 1)], {"manifest": manifest}, asset)


@pytest.mark.pilot_scenario("resource_selection", workflow="hybrid_rank_evidence")
def test_long_context_planner_checks_fixed_cuda_mla_eligibility_and_omits_unmeasurable_pcp_drafts(tmp_path, monkeypatch):
    from tests.test_pd_runtime_recipe import make_plan_catalog

    domain, servers, observations, models, images = make_plan_catalog(tmp_path, monkeypatch, transport="ssh")
    server, observation, model, asset = servers["node-0"], observations["node-0"], models[0], images[0]
    server["policy"]["approvable_gpu_ids"] = [0, 1]
    cards = observation["gpus"]
    cards[0].update(platform="cuda", name="CUDA fixture", uuid="GPU-" + str(uuid.UUID(int=1)))
    cards.append({**cards[0], "index": 1, "uuid": "GPU-" + str(uuid.UUID(int=2))})
    observation.update(accelerator_platform="cuda", digest="a" * 64)
    domain.assets.executor("node-0")["platform"] = "cuda"
    asset.update(engine="vllm", platform="cuda")
    asset["stack_recipe"].update(engine="vllm", platform="cuda", model_types=["qwen3", "deepseek_v3"])
    env = asset["environment"]
    env.pop("probe_model", None)
    env.update(**image()["environment"], packages={"vllm": "0.10.2"}, modules={"vllm": True})
    flags = env["cli_diagnostics"]["vllm_server_help"]["available_flags"]
    config = model["manifest"]["config"]
    config.update(model_type="qwen3", architectures=["Qwen3ForCausalLM"])
    query = {"model_asset": model["id"], "server_ids": ["node-0"], "context_length": 8192, "single_node_gpu_count": 2}

    def inspect(reason):
        advice = domain.readiness(query, owner=True)["deployment_advice"]
        check, = advice["prefill_context_checks"]
        assert check == {"server_id": "node-0", "image_asset": asset["id"], "model_asset": model["id"],
                         "engine_version": env["packages"]["vllm"], "topologies": ["single_node_pcp"], "reason": reason}
        assert all((o.get("parallel") or {}).get("prefill_context_parallel_size", 1) == 1
                   for o in (advice["preferred"], *advice["alternatives"]) if o)
        return advice

    assert inspect("pcp_version_unsupported")["preferred"]
    env["packages"]["vllm"] = "0.35.0"
    assert inspect("pcp_requires_causal_mla")["preferred"]
    config.update(model_type="deepseek_v3", architectures=["DeepseekV3ForCausalLM"], kv_lora_rank=512, qk_rope_head_dim=64)
    assert not inspect("pcp_cli_unverified")["preferred"]
    flags.extend(["--worker-cls", "--enforce-eager"])
    advice = inspect("pcp_mla_capacity_and_capture_unverified")
    assert not advice["preferred"] and "inspect_cache_layout" in advice["blocking_checks"]
    query["context_length"] = 1024
    assert "prefill_context_checks" not in domain.readiness(query, owner=True)["deployment_advice"]

    from pilot_infra.fleet_worker import PCP_FLAGS, observed_layout_command, scheduler_args

    query["context_length"] = 8192
    config.update(torch_dtype="bfloat16", max_position_embeddings=32768)
    files = [{"path": name, "bytes": size, "sha256": digest(name)} for name, size in
             (("config.json", 500), ("tokenizer.json", 1000), ("model.safetensors", 1024**3))]
    model["manifest"].update(files=files, bytes=sum(f["bytes"] for f in files), digest=digest(files))
    model["manifest_digest"] = model["manifest"]["digest"]
    assert not inspect("pcp_flashmla_recipe_unverified")["preferred"]
    flags.extend(sorted(PCP_FLAGS.difference(flags)))
    asset["stack_recipe"]["attention_backends"] = ["auto", "flashmla"]
    for gpu, metric in zip(cards, ([9, 0], [8, 0]), strict=True):
        gpu["compute_capability"] = metric
    assert not inspect("pcp_flashmla_devices_unverified")["preferred"]
    cards[1]["compute_capability"] = [10, 0]
    assert not inspect("pcp_flashmla_devices_unverified")["preferred"]
    cards[1]["compute_capability"] = [9, 0]
    chosen = domain.readiness(query, owner=True)["deployment_advice"]["preferred"]
    assert chosen["topology"] == "single_node_pcp" and chosen["rank_capture_available"]
    plan = InfraPlan.model_validate(chosen["proposal_template"]["plan"]).model_dump()
    assert plan["gpu_ids"] == [0, 1] and plan["serving"]["attention_backend"] == "flashmla"
    assert chosen["mla_pcp_capacity"]["context_length"] == 8192
    local = VLLMEngine.__new__(VLLMEngine)
    local.task, local.candidate, local.model, local.image = {"plan": plan}, {"serving": plan["serving"]}, model, asset
    command = local.command()
    remote = node_engine_command({"recipe": asset["stack_recipe"], "candidate": local.candidate,
                                  "gpu_ids": plan["gpu_ids"], "image": asset, "model": model}, "test", None)
    for args in (command, remote):
        for key, value in (("--block-size", "64"), ("--kv-cache-dtype", "auto"), ("--attention-backend", "FLASHMLA"),
                           ("--prefill-context-parallel-size", "2"), ("--max-num-seqs", "16")):
            assert args.count(key) == 1 and args[args.index(key) + 1] == value
        assert "--enforce-eager" in args
    with pytest.raises(ValueError, match="PCP"):
        scheduler_args({**plan["serving"], "attention_backend": "auto"}, "vllm", asset)
    candidate = {**local.candidate, "digest": digest(plan)}
    worker = observer_source(plan["serving"])
    for args in (command, remote):
        assert worker in observed_layout_command(args, candidate, asset, worker)
        with pytest.raises(ValueError, match="fixed"):
            observed_layout_command(args, candidate, asset, observer_source())


def explicit_trace():
    task = evidence_task("vllm_ray")
    task["plan"]["ray_parallel"] = dict(LAYOUT)
    layout = ray_layout(DistributedPlan.model_validate(task["plan"]), MODEL, image())
    scope = task["review"]["scope"]
    for node in scope["nodes"]:
        node["parallel_layout"] = layout
    scope["plan_digest"] = task["plan_digest"] = digest(task["plan"])
    task["review"]["digest"] = digest(scope)
    result = simulated_evidence(task)
    result["ray"]["placement_group_id"] = "group-1"
    result["http"].update(path="/v1/completions", prompt_tokens=16, completion_tokens=2)
    for worker, row in zip(result["ray"]["workers"], layout["ranks"], strict=True):
        part = row["prefill_context_rank"]
        worker.update(row, bundle_index=row["rank"], placement_group_id="group-1", image_digest="sha256:" + "a" * 64,
                      prefill_token_ranges=[[8 * part, 8 * (part + 1)]], decode_kv_ranges=[[8 * part, 8 * (part + 1)]],
                      expert_ids=list(range(4 * part, 4 * (part + 1))), expert_tokens=[0, 1, 1, 5],
                      stage_input_sha256="b" * 64, stage_output_sha256="b" * 64, peak_device_mib=800,
                      stage_window_ns=123, stage_busy_ns=90, context_collective_bytes=64)
    return task, result


@pytest.mark.parametrize("defect", [
    {"engine_request_id": "other"}, {"rank": 2}, {"pipeline_rank": 1}, {"image_digest": "sha256:" + "b" * 64},
    {"bundle_index": 1}, {"placement_group_id": "other"}, {"layer_end": 12}, {"prefill_token_ranges": [[1, 8]]},
    {"decode_kv_ranges": [[0, 9]]}, {"expert_ids": [0, 2, 2, 3]}, {"stage_busy_ns": 178},
    {"stage_output_sha256": "a" * 64}, {"context_collective_bytes": 0},
])
def test_rank_receipts_reject_forwards_from_another_request_or_incomplete_execution(defect):
    task, result = explicit_trace()
    assert DistributedService.verified_evidence(task, result)
    result["ray"]["workers"][0].update(copy.deepcopy(defect))
    assert not DistributedService.verified_evidence(task, result)


def ordinary_scope(layout=None):
    cfg = {"tensor_parallel_size": 2, "pipeline_parallel_size": 2, "pipeline_layers": [2, 2],
           "decode_context_parallel_size": 2, "enable_expert_parallel": True} if layout is None else layout
    value = InfraPlan.model_validate(single_plan(gpu_ids=[0, 1, 2, 3],
        serving={"parallel": cfg, "disable_cuda_graph": True, "attention_backend": "auto"},
        workload={"input_lengths": [32], "concurrency": [1], "requests_per_case": 2, "max_new_tokens": 8})).model_dump()
    model = {"id": value["model_asset"], "server_id": value["machine_id"],
             "manifest": {"config": {**MODEL["manifest"]["config"], "num_hidden_layers": 4, "vocab_size": 100}}}
    asset = {**image(), "platform": "cuda"}
    asset["environment"].update(packages={"vllm": "0.10.2", "torch": "2"}, modules={"vllm": True, "torch": True})
    asset["environment"]["cli_diagnostics"]["vllm_server_help"]["available_flags"].append("--worker-cls")
    geometry = compile_layout(value["serving"]["parallel"], [(value["machine_id"], i) for i in value["gpu_ids"]], model, asset)
    return value, model, asset, geometry


def expert_sample(routes):
    ordered = [sorted(row) for row in routes]
    counts = [sum(row.count(i) for row in ordered) for i in range(8)]
    routes_hash = hashlib.sha256(json.dumps(ordered, separators=(",", ":")).encode()).hexdigest()
    return {"token_counts": counts, "expert_selection": {"calls": 1, "shape": [len(routes), len(routes[0])], "routes_sha256": routes_hash}}


def rank_trace(plan, geometry, candidate, request_id):
    workers = []
    uuids = ["GPU-" + str(uuid.UUID(int=i + 1)) for i in plan["gpu_ids"]]
    times = [2, 1, 1, 8]
    for r in geometry["ranks"]:
        pp, tp, slot = r["pipeline_rank"], r["tensor_rank"], r["rank"]
        dcp_group = [x["rank"] for x in geometry["ranks"] if x["decode_group"] == r["decode_group"]]
        stages = []
        for positions in (list(range(32)), [32]):
            stages.append({"positions": positions, "kv_positions": [p for p in positions if p % len(dcp_group) == dcp_group.index(slot)],
                "collective_kernels": ["ncclDevKernel_AllGather"], "window_ns": 99, "allocator_peak_bytes": 80,
                "cuda_activity": {"status": "observed", "scope": "rank_forward_to_device_sync", "gpu_uuid": uuids[slot],
                                  "window_ns": [7, 87], "intervals_ns": [[44, 51], [9, 19], [13, 29], [51, 55], [46, 48], [68, 82]]},
                "layers": [[i, times[i], 10] for i in range(r["layer_start"], r["layer_end"])],
                "input_hash": "b" * 64 if pp else None, "output_hash": "b" * 64,
                "exchange": [{"operation": "all_reduce", "participants": [x["rank"] for x in geometry["ranks"] if x["pipeline_rank"] == pp],
                              "source_rank": None, "input_bytes": 256, "output_bytes": 256}],
                "expert_layer": r["layer_start"], "expert_ids": list(range(tp * 4, tp * 4 + 4)),
                **expert_sample([[i % 8, (i + 1) % 8] for i in positions])})
        workers.append({"rank": slot, "gpu_uuid": uuids[slot], "device_capacity_bytes": 1000, "pp_rank": pp, "tp_rank": tp,
            "tp_group": [x["rank"] for x in geometry["ranks"] if x["pipeline_rank"] == pp],
            "pp_group": [x["rank"] for x in geometry["ranks"] if x["tensor_rank"] == tp], "dcp_group": dcp_group,
            "request_id": request_id, "engine_request_id": "cmpl-" + request_id + "-0", "candidate_digest": candidate, "stages": stages})
    return {"workers": workers, "gpu_uuids": uuids}


def record_layout_probe(plan, geometry, result, launch):
    candidate = result["candidate_digest"]
    nonce = "pilot-" + candidate[:16] + "-" + uuid.uuid4().hex
    chunked = "prefill_token_budget" in plan["serving"]
    length = max(plan["workload"]["input_lengths"]) if chunked else 32
    sample = {"client_request_id": nonce, "ok": True, "input_tokens": length, "output_tokens": 2, "started_at": 8, "finished_at": 9,
              "events": [{"id": "cmpl-" + nonce, "model": plan["model_asset"], "usage": {"prompt_tokens": length, "completion_tokens": 2}}]}
    if chunked:
        payload = probe_payload(plan["model_asset"], nonce, prefill_prompt(plan, 100), True)
        sample.update(sse_done=True, output="x", request_payload_sha256=digest({**payload, "stream": True}))
        sample["events"][0]["choices"] = [{"text": "x", "finish_reason": "length"}]
    raw = prefill_trace(plan, geometry, candidate, nonce) if chunked else rank_trace(plan, geometry, candidate, nonce)
    result["parallel_measurement"] = {"job_id": result["job_id"], "candidate_digest": candidate, "container_id": launch["container_id"],
        "sample": sample, "raw": raw, "raw_sha256": digest(raw), "protocol": layout_protocol(plan["serving"]),
        **verify_layout(plan, geometry, candidate, sample, raw, 100)}
    result["gates"]["parallel_layout"] = True
    return result["parallel_measurement"]


@pytest.mark.pilot_scenario("resource_selection", workflow="hybrid_rank_evidence")
def test_four_pipeline_stages_require_all_three_activation_handoffs_on_the_same_request():
    plan, _, _, geometry = ordinary_scope({"tensor_parallel_size": 1, "pipeline_parallel_size": 4, "pipeline_layers": [1] * 4})
    candidate = "8" * 64
    report = record_layout_probe(plan, geometry, {"candidate_digest": candidate, "job_id": "pp4-test", "gates": {}},
                                 {"container_id": "pp4-container"})
    assert report["status"] == "captured" and [r["gpu_id"] for r in report["ranks"]] == plan["gpu_ids"]
    for downstream in (1, 2, 3):
        for phase in (0, 1):
            damaged = copy.deepcopy(report["raw"])
            damaged["workers"][downstream]["stages"][phase]["input_hash"] = "4" * 64
            with pytest.raises(ValueError, match="pipeline_stage_activation_mismatch"):
                verify_layout(plan, geometry, candidate, report["sample"], damaged, 100)


@pytest.mark.pilot_scenario("resource_selection", workflow="hybrid_rank_evidence")
def test_sampled_expert_assignments_are_counted_once_and_inconsistent_phases_stay_unconfirmed():
    plan, _, _, geometry = ordinary_scope()
    candidate = "8" * 64
    report = record_layout_probe(plan, geometry, {"candidate_digest": candidate, "job_id": "ep-test", "gates": {}},
                                 {"container_id": "ep-container"})
    raw = report["raw"]
    for worker in raw["workers"]:
        worker["stages"][0].update(expert_sample([[0, 1]] * 30 + [[0, 4]] * 2))
        worker["stages"][1].update(expert_sample([[5, 7]]))

    def verify():
        return verify_layout(plan, geometry, candidate, report["sample"], raw)["expert_routing"]

    prefill, decode, second_prefill, second_decode = verify()
    assert prefill["assignments"] == 64 and prefill["active_experts"] == 3 and prefill["hottest_expert_ids"] == [0]
    assert prefill["max_expert_assignments"] == 32 and prefill["ranks"] == [
        {"rank": 0, "gpu_id": 0, "assignments": 62}, {"rank": 1, "gpu_id": 1, "assignments": 2}]
    assert decode["hottest_expert_ids"] == [5, 7] and decode["assignments"] == 2
    assert (prefill["tokens"], prefill["top_k"], decode["tokens"], decode["top_k"]) == (32, 2, 1, 2)
    assert second_prefill["layer"] == 2 and second_decode["phase"] == "decode"
    raw["workers"][1]["stages"][0]["token_counts"] = [30, 32, 0, 0, 2, 0, 0, 0]
    for worker in raw["workers"][2:]:
        worker["stages"][1]["token_counts"] = [2] * 8
    first, intact_decode, intact_prefill, last = verify()
    assert first["reason"] == "different_router_counts" and "hottest_expert_ids" not in first
    assert last["reason"] == "router_sample_coverage" and "assignments" not in last
    assert (intact_decode, intact_prefill) == (decode, second_prefill)


@pytest.mark.parametrize("defect,reason", [
    ("missing", "router_detail_missing"), ("same_histogram", "different_token_routes"),
    ("repeated", "router_selection_calls"), ("zero", "router_selection_calls"), ("overflow", "router_selection_calls"),
    ("partial_rows", "router_sample_coverage"), ("partial_width", "router_sample_coverage"), ("overcount", "router_sample_coverage"),
    ("invalid_hash", "invalid_router_selection"), ("no_hash", "invalid_router_selection"), ("boolean", "invalid_router_selection"),
    ("excessive", "invalid_router_selection")])
def test_expert_routing_requires_one_complete_ordered_set_per_token_across_peers(defect, reason):
    plan, _, _, geometry = ordinary_scope()
    candidate = "a" * 64
    report = record_layout_probe(plan, geometry, {"candidate_digest": candidate, "job_id": "job", "gates": {}}, {"container_id": "runtime"})
    raw = report["raw"]
    baseline = verify_layout(plan, geometry, candidate, report["sample"], raw)
    stage = raw["workers"][1]["stages"][0]
    selection = stage["expert_selection"]
    if defect == "missing":
        del stage["expert_selection"]
    elif defect == "same_histogram":
        rows = [[i % 8, (i + 1) % 8] for i in reversed(range(32))]
        different = expert_sample(rows)
        assert stage["token_counts"] == different["token_counts"] and selection != different["expert_selection"]
        stage.update(different)
    elif defect in ("repeated", "zero", "overflow", "boolean"):
        selection["calls"] = {"zero": 0, "repeated": 2, "overflow": 128, "boolean": True}[defect]
        if defect == "overflow":
            selection["overflow"] = True
    elif defect in ("partial_rows", "partial_width", "excessive"):
        selection["shape"] = {"partial_rows": [16, 4], "partial_width": [32, 1], "excessive": [32, 9]}[defect]
    elif defect == "overcount":
        for row in raw["workers"][:2]:
            row["stages"][0]["expert_selection"]["shape"] = [32, 3]
    elif defect == "invalid_hash":
        selection["routes_sha256"] = "x" * 64
    else:
        del selection["routes_sha256"]
    result = verify_layout(plan, geometry, candidate, report["sample"], raw)
    first, *others = result["expert_routing"]
    assert first == {"status": "unconfirmed", "pipeline_rank": 0, "layer": 0, "phase": "prefill", "reason": reason}
    assert result["ranks"] == baseline["ranks"] and others == baseline["expert_routing"][1:]


def prefill_trace(plan, geometry, candidate, nonce):
    raw = rank_trace(plan, geometry, candidate, nonce)
    tokens = prefill_prompt(plan, 100)
    budget = plan["serving"]["prefill_token_budget"]
    for worker in raw["workers"]:
        stages = []
        for start in [*range(0, len(tokens), budget), len(tokens)]:
            ids = tokens[start:start + budget] or [12]
            stages.append({"start": start, "end": start + len(ids), "token_sha256": digest(ids),
                           "allocator_peak_bytes": 2000 + start, "tp_collectives": {"all_reduce": [2, len(ids) * 32, len(ids) * 32]}})
        worker.update(stages=stages, max_num_seqs=16, max_num_batched_tokens=budget, chunked_prefill_enabled=True)
    return raw


@pytest.mark.pilot_scenario("resource_selection", workflow="hybrid_rank_evidence")
@pytest.mark.parametrize("chunked", [False, True])
def test_test_job_uses_separate_forward_after_matrix_and_suggests_new_review(monkeypatch, chunked):
    value, model, asset, geometry = ordinary_scope({"tensor_parallel_size": 4} if chunked else None)
    length = 1537 if chunked else 32
    if chunked:
        value["serving"]["prefill_token_budget"] = 512
        value["workload"]["input_lengths"] = [length]
    candidate = {"id": "c1", "digest": "f" * 64, "serving": value["serving"]}
    engine = object.__new__(VLLMEngine)
    engine.candidate, engine.model, engine.image = candidate, model, asset
    engine.task = {"id": "a" * 32, "_operation_id": "b" * 32, "plan": {**value, "authorization_id": "c" * 32}}
    identity = {"passed": True, "runtime": "remote-docker", "engine": "vllm", "container_id": "d" * 64,
                "gpu_ids": value["gpu_ids"], "checks": {"devices": True}}
    monkeypatch.setattr(engine, "verify_identity", lambda: identity)
    monkeypatch.setattr(engine, "endpoint", lambda: "http://layout.invalid")
    quality = iter(["A", "4", "猫", '{"ok":true}'])
    requests = []
    def respond(req):
        body = json.loads(req.content)
        requests.append(body)
        rid = req.headers["x-request-id"]
        if "request_id" in body:
            assert body["request_id"] == rid and len(body["prompt"]) == length and body["max_tokens"] == 2
            if chunked:
                assert body["prompt"] == prefill_prompt(value, 100) and body["cache_salt"] == rid
        event = {"id": "cmpl-" + rid, "model": model["id"],
                 "choices": [{"text": next(quality) if "messages" in body else "x"}],
                 "usage": {"prompt_tokens": length, "completion_tokens": 1 if "messages" in body else body["max_tokens"]}}
        return httpx.Response(200, text="data: " + json.dumps(event) + "\n\ndata: [DONE]\n\n")
    client = httpx.AsyncClient
    monkeypatch.setattr("pilot_infra.inference_http.httpx.AsyncClient", lambda **kwargs: client(transport=httpx.MockTransport(respond), **kwargs))
    trace = prefill_trace if chunked else rank_trace
    monkeypatch.setattr(engine, "layout_trace", lambda nonce, obj: trace(value, geometry, candidate["digest"], nonce))
    report = engine.test({})
    assert report["passed"] and report["gates"]["parallel_layout"] and len(requests) == 9
    assert [bool(r.get("request_id")) for r in requests] == [False] * 8 + [True]
    measured = report["parallel_measurement"]
    assert measured["job_id"] == engine.task["_operation_id"] and measured["container_id"] == identity["container_id"]
    assert measured["raw_sha256"] == digest(measured["raw"])
    if chunked:
        assert measured["prefill_measurement"]["prefill_chunk_lengths"] == [512, 512, 512, 1]
        assert measured["prefill_measurement"]["prefill_tp_collective_input_bytes_by_rank"] == [length * 32] * 4
        assert measured["prefill_measurement"]["prefill_allocator_peak_bytes_by_rank"] == [3536] * 4
        return
    for worker in measured["ranks"]:
        for phase in worker["phases"]:
            assert phase["cuda_activity"] == {"status": "observed", "scope": "rank_forward_to_device_sync",
                "window_ns": 80, "active_ns": 45, "gap_ns": 35, "gap_fraction": 35 / 80, "event_count": 6}
    assert measured["pipeline_recommendation"]["pipeline_layers"] == [3, 1]
    next_plan = InfraPlan.model_validate(measured["proposal_template"]["plan"])
    assert next_plan.authorization_id is None and next_plan.serving.parallel.pipeline_layers == [3, 1]
    quality = iter(["A", "4", "猫", '{"ok":true}'])
    monkeypatch.setattr(engine, "layout_trace", lambda *args: {"workers": [], "gpu_uuids": []})
    failed = engine.test({})
    assert not failed["passed"] and failed["parallel_measurement"]["reason"] == "rank_inventory"


@pytest.mark.parametrize("defect", ["peer", "wrong-model", "wrong-request", "gpu", "layer", "kv", "kernel", "expert", "exchange", "peer-bytes", "handoff", "token-usage"])
def test_forward_verifier_rejects_mismatched_or_unobserved_layout(defect):
    value, model, _, geometry = ordinary_scope()
    candidate = "e" * 64
    nonce = "pilot-" + candidate[:16] + "-" + uuid.uuid4().hex
    capture = rank_trace(value, geometry, candidate, nonce)
    sample = {"client_request_id": nonce, "ok": True, "input_tokens": 32, "output_tokens": 2,
              "events": [{"id": "cmpl-" + nonce, "model": model["id"], "usage": {"prompt_tokens": 32, "completion_tokens": 2}}]}
    assert verify_layout(value, geometry, candidate, sample, capture)["status"] == "captured"
    worker = capture["workers"][0]
    if defect == "peer":
        worker["dcp_group"] = [2, 3]
    elif defect == "wrong-model":
        sample["events"][0]["model"] = "different"
    elif defect == "wrong-request":
        worker["engine_request_id"] += "-1"
    elif defect == "gpu":
        worker["gpu_uuid"] = capture["gpu_uuids"][1]
    elif defect == "layer":
        worker["stages"][0]["layers"].pop()
    elif defect == "kv":
        worker["stages"][0]["kv_positions"].pop()
    elif defect == "kernel":
        worker["stages"][0]["collective_kernels"] = ["gemm"]
    elif defect == "expert":
        worker["stages"][0]["expert_ids"] = [3, 4, 5, 6]
    elif defect == "exchange":
        worker["stages"][0]["exchange"] = []
    elif defect == "peer-bytes":
        worker["stages"][1]["exchange"][0].update(input_bytes=64, output_bytes=64)
    elif defect == "handoff":
        worker["stages"][1]["output_hash"] = "a" * 64
    else:
        sample["events"][0]["usage"]["completion_tokens"] = 1
    with pytest.raises(ValueError):
        verify_layout(value, geometry, candidate, sample, capture)


def test_balancer_respects_stage_memory_and_node_only_accepts_packaged_worker():
    from pilot_infra.fleet_worker import observed_layout_command

    assert balanced_layers([(1, 10), (20, 30), (1, 10)], [35, 35]) is None
    assert balanced_layers([(1, 10), (20, 30), (1, 10)], [40, 15])["pipeline_layers"] == [2, 1]
    plan, _, image_asset, _ = ordinary_scope()
    candidate = {"digest": "f" * 64, "serving": plan["serving"]}
    cmd = ["python3", "-m", "vllm.entrypoints.openai.api_server"]
    assert observed_layout_command(cmd, candidate, image_asset, observer_source())[1:3] == ["-B", "-c"]
    with pytest.raises(ValueError):
        observed_layout_command(cmd, candidate, image_asset, observer_source() + "\n")


def test_forward_cuda_activity_is_optional_and_reconstructed_from_bounded_raw_intervals():
    value, _, _, geometry = ordinary_scope()
    candidate = "e" * 64
    nonce = "pilot-" + candidate[:16] + "-" + uuid.uuid4().hex
    capture = rank_trace(value, geometry, candidate, nonce)
    sample = {"client_request_id": nonce, "ok": True, "input_tokens": 32, "output_tokens": 2,
              "events": [{"id": "cmpl-" + nonce, "model": value["model_asset"], "usage": {"prompt_tokens": 32, "completion_tokens": 2}}]}
    def verify():
        return verify_layout(value, geometry, candidate, sample, capture)["ranks"][0]["phases"][0]
    stage = capture["workers"][0]["stages"][0]
    complete = stage.pop("cuda_activity")
    assert "cuda_activity" not in verify()
    stage["cuda_activity"] = {"status": "unavailable", "reason": "cuda_events_unavailable"}
    assert verify()["cuda_activity"] == stage["cuda_activity"]
    stage["cuda_activity"] = {**complete, "intervals_ns": [[7, 87], [15, 20]]}
    assert verify()["cuda_activity"]["gap_fraction"] == 0
    for change in ({"gpu_uuid": capture["gpu_uuids"][1]}, {"scope": "device_idle"}, {"window_ns": [0, 100]},
                   {"window_ns": [3, 3]}, {"intervals_ns": [[8, True]]}, {"intervals_ns": [[6, 10]]},
                   {"intervals_ns": [[9, 88]]}, {"intervals_ns": []}, {"intervals_ns": [[9, 20]] * 2049},
                   {"gap_fraction": 0.1}, {"status": "unavailable", "reason": "cuda_event_limit"}):
        stage["cuda_activity"] = {**complete, **change}
        with pytest.raises(ValueError, match="invalid_cuda_timeline"):
            verify()


def load_layout_worker(monkeypatch, torch, groups, worker=object):
    monkeypatch.setitem(sys.modules, "vllm.distributed.parallel_state", groups)
    monkeypatch.setitem(sys.modules, "vllm.v1.worker.gpu_worker", SimpleNamespace(Worker=worker))
    monkeypatch.setitem(sys.modules, "torch", torch)
    path = Path(__file__).parents[1] / "src/pilot_infra/vllm_layout_worker.py"
    spec = importlib.util.spec_from_file_location("pilot_test_layout_worker", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_worker_limits_cuda_capture_to_activities_on_its_rank_inside_the_synchronized_forward(monkeypatch):
    device_types = SimpleNamespace(CPU="CPU", CUDA="CUDA")
    torch = SimpleNamespace(autograd=SimpleNamespace(DeviceType=device_types))
    groups = SimpleNamespace(get_tp_group=None, get_dp_group=None, get_pp_group=None, get_dcp_group=None)
    runtime = load_layout_worker(monkeypatch, torch, groups)
    def event(device, index, name, start, end, annotation=False):
        return SimpleNamespace(device_type=device, device_index=index, name=name, is_user_annotation=annotation,
                               time_range=SimpleNamespace(start=start, end=end))
    scope = event("CPU", 0, runtime.FORWARD_SCOPE, 7.5, 57.5, True)
    selected = event("CUDA", 3, "ncclKernel", 21, 30)
    overlapping = event("CUDA", 3, "gemm", 19.5, 24)
    omitted = [event("CPU", 0, "launch", 1, 20), event("CUDA", 0, "gemm", 2, 200),
               event("CUDA", 3, "annotation", 7.5, 57.5, True), event("CUDA", 3, "copy", 60, 70)]
    observed = runtime.cuda_activity([scope, selected, overlapping, *omitted], 3, "GPU-specific")
    assert observed == {"status": "observed", "scope": "rank_forward_to_device_sync", "gpu_uuid": "GPU-specific",
                        "window_ns": [7500, 57500], "intervals_ns": [[21000, 30000], [19500, 24000]]}
    for events, reason in (([scope, *omitted], "cuda_events_unavailable"), ([selected], "missing_forward_window"),
                           ([scope, scope, selected], "missing_forward_window"),
                           ([scope, selected, event("CUDA", 3, "crosses", 50, 60)], "invalid_cuda_timeline"),
                           ([scope, selected, event("CUDA", -1, "unknown device", 30, 40)], "invalid_cuda_timeline"),
                           ([scope, *[selected] * (runtime.MAX_CUDA_INTERVALS + 1)], "cuda_event_limit")):
        assert runtime.cuda_activity(events, 3, "GPU-specific") == {"status": "unavailable", "reason": reason}


def test_prefill_worker_observes_only_completed_model_calls_and_preserves_execution_after_capture_failure(tmp_path, monkeypatch):
    candidate = "f" * 64
    nonce = "pilot-" + candidate[:16] + "-" + "a" * 32
    requests = []
    class Tensor(list):
        is_cuda, dtype, device = True, "int64", SimpleNamespace(index=1)
        @property
        def shape(self):
            return (len(self),)
        def numel(self):
            return len(self)
        def element_size(self):
            return 8
        def tolist(self):
            return list(self)
    class Group:
        rank_in_group, ranks, world_size = 1, [0, 1], 2
        def all_reduce(self, input_):
            return input_
        all_gather = reduce_scatter = all_reduce
    group = Group()
    class Model:
        enter = leave = None
        def register_forward_pre_hook(self, hook, with_kwargs=False):
            assert with_kwargs
            self.enter = hook
            return SimpleNamespace(remove=lambda: setattr(self, "enter", None))
        def register_forward_hook(self, hook):
            self.leave = hook
            return SimpleNamespace(remove=lambda: setattr(self, "leave", None))
    class Runner:
        model = Model()
        scheduler_config = SimpleNamespace(chunked_prefill_enabled=True, max_num_batched_tokens=256, max_num_seqs=16)
        def execute_model(self, schedule):
            requests.append(schedule)
            if schedule.fail:
                raise RuntimeError("model failed")
            ids = Tensor([7, 8])
            self.model.enter and self.model.enter(self.model, (), {"positions": Tensor(schedule.positions), "input_ids": ids})
            group.all_reduce(input_=ids)
            self.model.leave and self.model.leave(self.model, (), ids)
            return ids
    class Worker:
        rank = 1
        def init_device(self):
            self.model_runner = Runner()
            return "ready"
    peaks = []
    cuda = SimpleNamespace(current_device=lambda: 1, synchronize=lambda _: None, reset_peak_memory_stats=peaks.append,
                           max_memory_allocated=lambda _: 1234)
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(cuda=cuda, int64="int64", int32="int32", is_tensor=lambda t: isinstance(t, Tensor)))
    monkeypatch.setitem(sys.modules, "pilot_cuda_identity", SimpleNamespace(device_uuid=lambda _: "rank-one"))
    monkeypatch.setitem(sys.modules, "vllm.distributed.parallel_state", SimpleNamespace(get_tp_group=lambda: group))
    monkeypatch.setitem(sys.modules, "vllm.v1.worker.gpu_worker", SimpleNamespace(Worker=Worker))
    path = Path(__file__).parents[1] / "src/pilot_infra/vllm_prefill_worker.py"
    spec = importlib.util.spec_from_file_location("pilot_test_prefill_worker", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "reviewed_runtime", lambda: True)
    monkeypatch.setattr(module, "Path", lambda _: tmp_path)
    monkeypatch.setenv("PILOT_LAYOUT_CANDIDATE", candidate)
    worker = module.PilotWorker()
    assert worker.init_device() == "ready"
    run = worker.model_runner.execute_model
    def schedule(key, positions, fail=False):
        return SimpleNamespace(num_scheduled_tokens={key: 2}, total_num_scheduled_tokens=2, positions=positions, fail=fail)
    key = "cmpl-" + nonce + "-0"
    record = tmp_path / "pilot-layout-rank-1.json"
    assert run(schedule("unrelated", [1, 2])) == [7, 8] and not record.exists() and not peaks
    assert run(schedule(key, [0, 1])) == [7, 8]
    row = json.loads(record.read_text())
    assert row["request_id"] == nonce and row["tp_group"] == [0, 1] and row["max_num_batched_tokens"] == 256
    assert row["stages"] == [{"start": 0, "end": 2, "token_sha256": digest([7, 8]), "allocator_peak_bytes": 1234,
                              "tp_collectives": {"all_reduce": [1, 16, 16]}}]
    assert run(schedule(key, [2, 4])) == [7, 8]
    assert json.loads(record.read_text())["error"] == "prefill_model_positions_unverified"
    with pytest.raises(RuntimeError, match="model failed"):
        run(schedule(key, [], fail=True))
    with pytest.raises(RuntimeError, match="model failed"):
        run(schedule(key.replace("a" * 32, "c" * 32), [], fail=True))
    assert len(requests) == 5 and peaks == [1, 1, 1] and not vars(group)


def test_worker_marks_only_the_dedicated_forward_and_gpu_sync_without_replaying_model_calls(tmp_path, monkeypatch):
    candidate = "a" * 64
    nonce = "pilot-" + candidate[:16] + "-" + "b" * 32
    target = "cmpl-" + nonce + "-0"
    scopes, calls, syncs = [], [], []
    @contextmanager
    def marker(name):
        scopes.append(name)
        try:
            yield
        finally:
            scopes.pop()
    @contextmanager
    def profile(activities):
        assert activities == ["CPU", "CUDA"]
        events = [SimpleNamespace(device_type="CPU", name=runtime.FORWARD_SCOPE, time_range=SimpleNamespace(start=1, end=20)),
                  SimpleNamespace(device_type="CUDA", device_index=3, is_user_annotation=False, name="gemm",
                                  time_range=SimpleNamespace(start=4, end=11))]
        yield SimpleNamespace(events=lambda: events)
    def original(schedule):
        calls.append((list(schedule.num_scheduled_tokens), list(scopes)))
        return "model output"
    class Positions:
        def __getitem__(self, key):
            return SimpleNamespace(tolist=lambda: [0])
    def hook(*_):
        return SimpleNamespace(remove=lambda: None)
    layer = SimpleNamespace(parameters=lambda: [], register_forward_hook=hook, register_forward_pre_hook=hook)
    runner = SimpleNamespace(execute_model=original, model=SimpleNamespace(model=SimpleNamespace(start_layer=0, end_layer=1, layers=[layer])),
        positions=SimpleNamespace(np=Positions()), input_batch=SimpleNamespace(block_table=SimpleNamespace(block_tables=[SimpleNamespace(slot_mapping_np=[0])])))
    class Worker:
        rank = 0
        parallel_config = SimpleNamespace(decode_context_parallel_size=1, enable_expert_parallel=False)
        def init_device(self):
            self.model_runner = runner
            return "ready"
    cuda = SimpleNamespace(current_device=lambda: 3, synchronize=lambda device: syncs.append((device, list(scopes))),
        Event=lambda **_: SimpleNamespace(elapsed_time=lambda _: 1), get_device_properties=lambda _: SimpleNamespace(total_memory=100),
        max_memory_allocated=lambda: 20)
    types = SimpleNamespace(CPU="CPU", CUDA="CUDA")
    torch = SimpleNamespace(cuda=cuda, autograd=SimpleNamespace(DeviceType=types),
                            profiler=SimpleNamespace(profile=profile, record_function=marker, ProfilerActivity=types))
    def group():
        return SimpleNamespace(rank_in_group=0, ranks=[0])
    runtime = load_layout_worker(monkeypatch, torch, SimpleNamespace(get_tp_group=group, get_pp_group=group, get_dcp_group=group, get_dp_group=group), Worker)
    monkeypatch.setattr(runtime, "device_uuid", lambda device: "GPU-" + str(device))
    monkeypatch.setattr(runtime, "Path", lambda _: tmp_path)
    monkeypatch.setenv("PILOT_LAYOUT_CANDIDATE", candidate)
    worker = runtime.PilotWorker()
    assert worker.init_device() == "ready"
    requests = [{"ordinary": 1}, {target: 1, "other": 2}, {target: 1}]
    for batch in requests:
        result = worker.model_runner.execute_model(SimpleNamespace(num_scheduled_tokens=batch, total_num_scheduled_tokens=sum(batch.values())))
        assert result == "model output"
    assert calls == [(list(requests[0]), []), (list(requests[1]), []), ([target], [runtime.FORWARD_SCOPE])]
    assert syncs == [(3, []), (3, [runtime.FORWARD_SCOPE])]
    row = json.loads((tmp_path / "pilot-layout-rank-0.json").read_text())
    assert row["request_id"] == nonce and row["stages"][0]["cuda_activity"]["intervals_ns"] == [[4000, 11000]]


def test_expert_collective_hook_records_completed_tensor_payload_and_restores_original_methods(monkeypatch):
    class Tensor:
        is_cuda = True
        def numel(self):
            return 6
        def element_size(self):
            return 2
    class Group:
        ranks = [2, 3]
        def all_reduce(self, tensor):
            return tensor
        def broadcast(self, tensor, src=0):
            return tensor
    group = Group()
    class Expert:
        def maybe_all_reduce_tensor_model_parallel(self, tensor):
            return group.all_reduce(tensor)
    parallel = SimpleNamespace(get_tp_group=lambda: group, get_dp_group=lambda: SimpleNamespace(ranks=[0]), get_pp_group=None, get_dcp_group=None)
    runtime = load_layout_worker(monkeypatch, SimpleNamespace(is_tensor=lambda obj: isinstance(obj, Tensor)), parallel)
    active, routing, expert, tensor = [False], {}, Expert(), Tensor()
    with ExitStack() as scope:
        runtime.track_expert_collectives(scope, active, expert, routing)
        assert group.all_reduce(tensor) is tensor and not routing["exchange"]
        assert expert.maybe_all_reduce_tensor_model_parallel(tensor) is tensor and not active[0]
        active[0] = True
        group.broadcast(tensor, 1)
    assert routing["exchange"] == [{"operation": kind, "source_rank": src, "participants": [2, 3], "input_bytes": 12, "output_bytes": 12}
                                  for kind, src in (("all_reduce", None), ("broadcast", 3))]
    assert not vars(group) and not vars(expert)


@pytest.fixture
def selection_probe(monkeypatch):
    class Tensor:
        def __init__(self, values, shape=None, *, device=0, cuda=True, dtype="int32", copy_error=False):
            self.values = values
            self.shape = shape if shape is not None else (len(values), len(values[0]))
            self.ndim = len(self.shape)
            self.device = SimpleNamespace(index=device)
            self.is_cuda, self.dtype, self.copy_error = cuda, dtype, copy_error
            self.copies = 0

        def detach(self):
            return self

        def cpu(self):
            self.copies += 1
            if self.copy_error:
                raise RuntimeError("copy failed")
            return self

        def tolist(self):
            return self.values

    calls = []

    class Expert:
        def __init__(self, count, top_k):
            self.global_num_experts = count
            self.top_k = top_k
            self.expert_map = Tensor([i // 2 if i % 2 == 0 else -1 for i in range(count)], (count,))
            self.hooks = {}

        def register_forward_pre_hook(self, fn):
            self.hooks["enter"] = fn
            return SimpleNamespace(remove=lambda: self.hooks.pop("enter"))

        def register_forward_hook(self, fn, *, always_call):
            assert always_call is True
            self.hooks["leave"] = fn
            return SimpleNamespace(remove=lambda: self.hooks.pop("leave"))

        @staticmethod
        def select_experts(result):
            calls.append(result)
            if isinstance(result, Exception):
                raise result
            return result

        def __call__(self, forward):
            self.hooks["enter"](self, ())
            try:
                return forward()
            finally:
                self.hooks["leave"](self, (), None)

    torch = SimpleNamespace(is_tensor=lambda x: isinstance(x, Tensor), int32="int32", int64="int64", cuda=SimpleNamespace(current_device=lambda: 0))
    groups = SimpleNamespace(get_tp_group=None, get_dp_group=None, get_pp_group=None, get_dcp_group=None)
    runtime = load_layout_worker(monkeypatch, torch, groups)

    @contextmanager
    def probe(count=8, top_k=2):
        expert, routing, active = Expert(count, top_k), {}, [False]
        original = Expert.select_experts
        with ExitStack() as scope:
            runtime.track_expert_selection(scope, Expert, expert, 3, active, routing)
            yield expert, routing
        assert Expert.select_experts is original and not expert.hooks and not active[0]

    return Tensor, probe, calls


def test_expert_selection_hook_binds_choices_to_token_rows_and_returns_original_tensor_tuple(selection_probe):
    tensor, probe, calls = selection_probe
    first_routes = [[2, 0], [3, 1], [2, 0]]
    samples = []
    for routes in (first_routes, [row[::-1] for row in first_routes], first_routes[1:] + first_routes[:1]):
        result = (object(), tensor(routes, dtype="int64"), object())
        with probe() as (expert, routing):
            assert expert(lambda result=result: expert.select_experts(result)) is result
        assert routing == {"expert_layer": 3, "expert_ids": [0, 2, 4, 6], **expert_sample(routes)}
        samples.append(routing)
    assert len(calls) == 3 and samples[0] == samples[1]
    assert samples[0]["token_counts"] == samples[2]["token_counts"] and samples[0]["expert_selection"] != samples[2]["expert_selection"]


def test_expert_selection_hook_bounds_calls_and_ignores_other_threads_and_layers(selection_probe):
    tensor, probe, calls = selection_probe
    first, later = (None, tensor([[2, 0]])), (None, tensor([[3, 4]]))
    with probe() as (expert, routing), ThreadPoolExecutor(max_workers=1) as thread:
        assert expert.select_experts(later) is later

        def forward():
            assert thread.submit(expert.select_experts, later).result() is later
            assert routing["expert_selection"] == {"calls": 0}
            assert expert.select_experts(first) is first
            for _ in range(128):
                assert expert.select_experts(later) is later

        expert(forward)
        assert expert.select_experts(later) is later
    expected = expert_sample([[2, 0]])
    assert routing["expert_selection"] == {**expected["expert_selection"], "calls": 128, "overflow": True}
    assert routing["token_counts"] == expected["token_counts"] and len(calls) == 132
    assert first[1].copies == 1 and later[1].copies == 0


@pytest.mark.parametrize("values,options,count,copies", [
    ([[3, 3]], {}, 8, 1), ([[-1]], {}, 8, 1), ([[8]], {}, 8, 1), ([[True]], {}, 8, 1),
    ([[1], [2, 3]], {}, 8, 1), ([[1]], {"shape": (2, 1)}, 8, 1), ([[1]], {"copy_error": True}, 8, 1),
    ([[1]], {"shape": (1,)}, 8, 0), ([[1]], {"shape": (129, 1)}, 8, 0), ([[1]], {"shape": (128, 65)}, 65, 0),
    ([[1]], {"shape": (1, 9)}, 8, 0), ([[1]], {"cuda": False}, 8, 0), ([[1]], {"device": 1}, 8, 0),
    ([[1]], {"dtype": "float16"}, 8, 0)])
def test_expert_selection_hook_returns_results_with_incomplete_evidence(values, options, count, copies, selection_probe):
    tensor, probe, calls = selection_probe
    ids = tensor(values, **options)
    result = (object(), ids)
    with probe(count) as (expert, routing):
        assert expert(lambda: expert.select_experts(result)) is result
    assert calls == [result] and ids.copies == copies
    assert routing["expert_selection"]["calls"] == 1 and "routes_sha256" not in routing["expert_selection"]
    if values == [[3, 3]]:
        assert routing["token_counts"] == [0, 0, 0, 2, 0, 0, 0, 0]
    else:
        assert "token_counts" not in routing


def test_expert_selection_hook_propagates_original_model_error_once(selection_probe):
    _, probe, calls = selection_probe
    failure = RuntimeError("router failed")
    with probe() as (expert, routing), pytest.raises(RuntimeError, match="router failed") as failed:
        expert(lambda: expert.select_experts(failure))
    assert failed.value is failure and calls == [failure] and routing["expert_selection"] == {"calls": 1}


def test_expert_selection_hook_requires_the_sampled_layer_configured_top_k(selection_probe):
    tensor, probe, _ = selection_probe
    result = (None, tensor([[1], [4]]))
    for top_k in (1, 2, True):
        with probe(top_k=top_k) as (expert, routing):
            assert expert(lambda: expert.select_experts(result)) is result
        assert routing["token_counts"] == [0, 1, 0, 0, 1, 0, 0, 0]
        assert ("routes_sha256" in routing["expert_selection"]) == (type(top_k) is int and top_k == 1)


@pytest.mark.parametrize("defect,reason", [(None, None), ("wrong-job", "parallel_execution_unverified"),
    ("uuid", "parallel_execution_unverified"), ("stale-receipt", "parallel_execution_unverified"),
    ("activity-summary", "parallel_execution_unverified"), ("legacy-activity", None),
    ("expert-summary", "parallel_execution_unverified"), ("legacy-experts", None), ("legacy-histogram", None),
    ("legacy-histogram-edited", "parallel_execution_unverified"), ("legacy-histogram-mixed", "parallel_execution_unverified"),
    ("cache", "workload_mismatch"), ("model", "incomplete_measurements"), ("repeat", "same_layout"),
    ("memory", "configuration_mismatch"), ("rank-order", None), ("budget-pair", None),
    ("budget-peer", "parallel_execution_unverified"), ("budget-summary", "parallel_execution_unverified"),
    ("budget-input", "parallel_execution_unverified"), ("budget-runtime", "parallel_execution_unverified"),
    ("budget-gap", "parallel_execution_unverified"), ("budget-geometry", "configuration_mismatch")])
def test_ordinary_two_job_comparison_rechecks_raw_forward_for_different_layouts_on_identical_gpus(tmp_path, defect, reason):
    from pilot_infra import benchmark
    from pilot_infra.deployment_comparison import compare_runs, layout_difference, load_run
    from pilot_infra.service import InfraService
    from tests.test_inference_metrics import record_tp_test

    service = InfraService(tmp_path)
    jobs = []
    for number, cfg in enumerate(({"tensor_parallel_size": 4}, {"tensor_parallel_size": 2, "pipeline_parallel_size": 2, "pipeline_layers": [2, 2]})):
        chunked = (defect or "").startswith("budget-")
        if defect in ("repeat", "rank-order") or chunked:
            cfg = {"tensor_parallel_size": 4}
        if number and (defect in ("expert-summary", "legacy-experts") or (defect or "").startswith("legacy-histogram")):
            cfg = {**cfg, "enable_expert_parallel": True}
        value, model, image_asset, geometry = ordinary_scope(cfg)
        if chunked:
            value["serving"]["prefill_token_budget"] = 512 if number else 2048
            value["workload"]["input_lengths"] = [1537]
            image_asset["environment"]["cli_diagnostics"]["vllm_server_help"]["available_flags"] += ["--enable-chunked-prefill", "--max-num-batched-tokens"]
        if number and defect in ("rank-order", "budget-geometry"):
            value["gpu_ids"].reverse()
            geometry = compile_layout(cfg, [(value["machine_id"], i) for i in value["gpu_ids"]], model, image_asset)
        if number and defect == "memory":
            value["serving"]["mem_fraction_static"] += .01
        files = [{"path": "model.safetensors", "bytes": 100, "sha256": "a" * 64}, {"path": "tokenizer.json", "bytes": 8, "sha256": "b" * 64}]
        model["manifest"].update(digest=digest(files), files=files)
        model["manifest_digest"] = digest(files)
        image_asset.update(id=value["image_asset"], server_id=value["machine_id"], backend="docker", digest="sha256:" + "f"*64,
            stack_recipe={"architecture": "x86_64", "platform": "cuda", "engine": "vllm", "device_templates": [], "shared_devices": []})
        image_asset["runtime_fingerprint"] = {"schema_version": 1, "image_digest": image_asset["digest"], "runtime_sha256": "c"*64}
        devices = [{"index": i, "name": "fixture gpu", "uuid": "GPU-" + str(uuid.UUID(int=i+1)), "total_mib": 100, "driver": "1", "platform": "cuda"}
                   for i in value["gpu_ids"]]
        placement = {"template": {"plan": value, "limits": {"cpu_cores": 4, "memory_gib": 16, "disk_gib": 5}},
                     "model": model, "image": image_asset, "boot_id": "boot", "observation": {"server_id": value["machine_id"],
                     "accelerator_platform": "cuda", "identity": {"machine_fingerprint": "e" * 64}, "gpus": devices}}
        def adapt(plan, tested, launch, number=number, model=model, geometry=geometry, chunked=chunked):
            tested["identity"]["engine"] = launch["engine"] = "vllm"
            tested["protocol"] = "pilot-quality-smoke-v2+vllm-completions-matrix-v2"
            receipt = record_layout_probe(plan, geometry, tested, launch)
            raw = receipt["raw"]
            if defect == "legacy-activity" and not number:
                for worker in raw["workers"]:
                    for stage in worker["stages"]:
                        stage.pop("cuda_activity")
                receipt.update(raw_sha256=digest(raw), **verify_layout(plan, geometry, tested["candidate_digest"], receipt["sample"], raw))
            case, = tested["cases"]
            length, workload = case["input_length"], plan["workload"]
            payload = VLLMEngine.performance_payload(SimpleNamespace(model=model), length, workload)
            case["input_payload_digests"] = [digest(benchmark.payload(payload, length, workload, f"1:sample-{i}", 100)) for i in range(len(case["rows"]))]
            for row in [*case["warmup"], *case["rows"]]:
                usage = {"prompt_tokens": length, "completion_tokens": workload["max_new_tokens"]}
                row["cached_input_tokens"] = None
                if number and defect == "cache":
                    row["cached_input_tokens"] = 1
                    usage["prompt_tokens_details"] = {"cached_tokens": 1}
                row["events"] = [{"model": "other" if number and defect == "model" else model["id"], "id": uuid.uuid4().hex,
                                  "choices": [{"text": row["output"], "finish_reason": "length"}], "usage": usage}]
            if number and defect == "wrong-job":
                receipt["job_id"] = "d" * 32
            if number and defect == "uuid":
                raw["gpu_uuids"].reverse()
                receipt["raw_sha256"] = digest(raw)
            if number and defect == "stale-receipt":
                raw["workers"][0]["candidate_digest"] = "1" * 64
                receipt["raw_sha256"] = digest(raw)
            if number and defect == "activity-summary":
                receipt["ranks"][0]["phases"][0]["cuda_activity"]["active_ns"] += 1
            if number and defect == "expert-summary":
                receipt["expert_routing"][1]["assignments"] += 1
            if number and (defect == "legacy-experts" or (defect or "").startswith("legacy-histogram")):
                for worker in raw["workers"]:
                    if defect != "legacy-histogram-mixed" or worker["rank"] != 0:
                        for stage in worker["stages"]:
                            stage.pop("expert_selection")
                receipt["raw_sha256"] = digest(raw)
                if defect == "legacy-experts":
                    receipt.pop("expert_routing")
                else:
                    for summary in receipt["expert_routing"]:
                        for field in ("tokens", "top_k", "routes_sha256"):
                            summary.pop(field)
                    if defect == "legacy-histogram-edited":
                        receipt["expert_routing"][0]["assignments"] = float(receipt["expert_routing"][0]["assignments"])
            if number and chunked:
                if defect == "budget-summary":
                    receipt["prefill_measurement"]["prefill_chunk_lengths"] = [1537]
                if defect == "budget-peer":
                    raw["workers"][0]["stages"][0]["tp_collectives"]["all_reduce"] = [2, 4096, 4096]
                if defect == "budget-input":
                    raw["workers"][0]["stages"][0]["token_sha256"] = digest([1] * 512)
                if defect == "budget-runtime":
                    raw["workers"][0]["max_num_batched_tokens"] = 2048
                if defect == "budget-gap":
                    raw["workers"][0]["stages"][1]["start"] += 1
                receipt["raw_sha256"] = digest(raw)
        jobs.append(record_tp_test(service, value["gpu_ids"], placement=placement, transform_result=adapt))
    result = compare_runs(service, {"baseline_job_id": jobs[0], "candidate_job_id": jobs[1]})
    assert result["reason"] == reason, result
    if defect in ("repeat", "memory"):
        with service.store.db() as db:
            runs = [load_run(service, db, {"job_id": job}) for job in jobs]
            assert layout_difference(*runs, compare_recipes=True) == reason
    if reason is None:
        assert result["status"] == "paired_observation" and result["rank_execution_scope"] == "dedicated_forward_probe"
        assert result["rank_execution_verified"] and result["baseline"]["tp_size"] == 4
        if defect in ("legacy-experts", "legacy-histogram"):
            assert all(row["reason"] == "router_detail_missing" and "assignments" not in row for row in result["candidate"]["expert_routing"])
        if chunked:
            assert result["baseline"]["prefill_measurement"]["prefill_chunk_lengths"] == [1537]
            assert result["candidate"]["prefill_measurement"]["prefill_chunk_lengths"] == [512, 512, 512, 1]
            assert result["baseline"]["layout_sha256"] == result["candidate"]["layout_sha256"]
            return
        assert result["candidate"]["tp_size"] == (4 if defect == "rank-order" else 2)
        assert result["baseline"]["layout_sha256"] != result["candidate"]["layout_sha256"]
