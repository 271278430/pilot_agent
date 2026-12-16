import copy
import json
import uuid
from types import SimpleNamespace

import pytest

from pilot_infra.parallel_layout import compile_layout
from pilot_infra.resource_assessment import (
    GIB,
    check_capacity,
    mla_pcp_capacity,
    mla_pcp_rank_budgets,
    model_requirements,
)
from pilot_infra.store import digest


@pytest.fixture
def assets():
    config = {"model_type": "deepseek_v3", "architectures": ["DeepseekV3ForCausalLM"], "num_hidden_layers": 6,
              "max_position_embeddings": 32768, "num_attention_heads": 16, "kv_lora_rank": 512,
              "qk_rope_head_dim": 64, "torch_dtype": "bfloat16"}
    files = [{"path": name, "bytes": size, "sha256": digest([name, size])} for name, size in
             (("config.json", 500), ("tokenizer.json", 300), ("model.safetensors", GIB))]
    manifest = {"config": config, "digest": digest(files), "files": files, "bytes": sum(entry["bytes"] for entry in files)}
    model = {"server_id": "node", "manifest_digest": manifest["digest"], "manifest": manifest}
    flags = ["--tensor-parallel-size", "--prefill-context-parallel-size", "--block-size", "--worker-cls", "--enforce-eager",
             "--kv-cache-dtype", "--dtype", "--attention-backend", "--max-num-seqs", "--gpu-memory-utilization"]
    image = {"server_id": "node", "digest": "sha256:" + "a" * 64, "engine": "vllm", "platform": "cuda", "stack_recipe": {"attention_backends": ["flashmla"]},
             "environment": {"packages": {"vllm": "0.35.0"}, "probe_profile": "vllm_parallel",
                             "cli_checks": {"vllm_server_help": True},
                             "cli_diagnostics": {"vllm_server_help": {"status": "ok", "available_flags": flags}}}}
    return model, image


def test_dense_mla_cache_rounds_each_request_and_replicates_on_every_pcp_and_tp_rank(assets):
    model, image = assets
    for tp, pcp in ((1, 2), (2, 2), (1, 4)):
        layout = {"tensor_parallel_size": tp, "prefill_context_parallel_size": pcp}
        result = mla_pcp_capacity(model, image, 65, 2, layout, max_num_seqs=3)
        assert result["reserved_null_blocks"] == 1 and result["blocks_per_request"] == 2 and result["required_cache_blocks"] == 5
        assert result["cache_bytes_per_layer_token"] == 1152 and result["cache_bytes_per_block_per_rank"] == 6 * 64 * 1152
        assert result["required_kv_bytes_per_rank"] == 5 * 6 * 64 * 1152
        assert result["checkpoint_bytes_per_pcp_group"] == GIB and result["chunked_prefill_workspace_bytes_per_builder"] == 768 * 1152
        assert result["planning_static_mib_per_rank"] == (GIB + 5 * 6 * 64 * 1152 + 768 * 1152) * 1.1 / 1024**2
        assert result["planning_instance_mib_per_rank"] == result["planning_static_mib_per_rank"] + 2048
        assert result["missing_measurements"] == ["rank_weight_memory", "rank_non_kv_memory", "rank_cache_pool"]
        assert compile_layout(layout, [("node", i) for i in range(tp * pcp)], model, image)["world_size"] == tp * pcp
    assert not model_requirements(model, 65, 2)["known"]
    exact = mla_pcp_capacity(model, image, 64, 2, layout)
    assert exact["required_cache_blocks"] == 3 and exact["chunked_prefill_workspace_bytes_per_builder"] is None
    assert exact["chunked_prefill_workspace_upper_bound_bytes_per_builder"] == 65536 * 1152
    model["manifest"]["config"]["num_hidden_layers"] = 256
    assert mla_pcp_capacity(model, image, 64, 2, layout)["layers"] == 256
    model["manifest"]["config"]["num_hidden_layers"] = 257
    assert mla_pcp_capacity(model, image, 64, 2, layout) is None


@pytest.mark.parametrize("field,value", [
    ("kv_lora_rank", 256), ("qk_rope_head_dim", True), ("index_topk", 0), ("quantization_config", {"quant_method": "fp8"}),
    ("kv_cache_dtype", "fp8"), ("dtype", "float16"), ("sliding_window", 512), ("use_mla", False), ("text_config", {}),
    ("layer_types", ["sliding_attention"] * 6), ("vision_config", {}), ("num_attention_heads", True), ("max_position_embeddings", 32),
])
def test_unsupported_or_conflicting_mla_manifests_have_no_capacity(assets, field, value):
    model, image = assets
    model["manifest"]["config"][field] = value
    assert mla_pcp_capacity(model, image, 64, 1, {"tensor_parallel_size": 1, "prefill_context_parallel_size": 2}) is None


def test_mla_estimate_requires_the_original_assets_and_a_valid_frozen_layout(assets):
    model, image = assets
    layout = {"tensor_parallel_size": 1, "prefill_context_parallel_size": 2}
    for bad_model in ({**model, "basis": "historical"}, {**model, "manifest_digest": "1" * 64}, {**model, "manifest": {}},
                      {**model, "manifest": {**model["manifest"], "bytes": 123}}):
        assert mla_pcp_capacity(bad_model, image, 64, 1, layout) is None
    for bad_image in ({**image, "server_id": "other"}, {**image, "platform": "musa"}, {**image, "environment": {}}, {**image, "basis": "historical"}):
        assert mla_pcp_capacity(model, bad_image, 64, 1, layout) is None
    for bad_layout in ({"decode_context_parallel_size": 2}, {"pipeline_parallel_size": 2}, {"enable_expert_parallel": True}, {"tensor_parallel_size": True}):
        assert mla_pcp_capacity(model, image, 64, 1, {**layout, **bad_layout}) is None
    assert mla_pcp_capacity(model, image, 64, 1, layout, block_size=16) is None
    assert mla_pcp_capacity(model, image, 64, 3, layout, max_num_seqs=2) is None


def test_admission_checks_the_full_checkpoint_and_cache_budget_on_each_reviewed_device(assets):
    model, image = assets
    layout = {"tensor_parallel_size": 1, "prefill_context_parallel_size": 2}
    plan = {"machine_id": "node", "gpu_ids": [2, 5], "serving": {"parallel": layout, "disable_cuda_graph": True, "attention_backend": "flashmla",
            "context_length": 8193, "mem_fraction_static": 0.5}, "workload": {"concurrency": [1, 2]}}
    limits = {"cpu_cores": 2, "memory_gib": 2, "disk_gib": 1}
    observation = {"accelerator_platform": "cuda", "gpus": [{"index": i, "uuid": "GPU-" + str(uuid.UUID(int=i)), "platform": "cuda", "compute_capability": [9, 0],
                                                             "total_mib": 12000, "free_mib": 8000} for i in (2, 5)],
                   "cpu": {"affinity_cores": 4}, "memory": {"available_bytes": 3 * GIB}, "disks": [{"mount": "/node", "available_bytes": 2 * GIB}]}
    def check(target, selected=image):
        return check_capacity(observation, target, limits, model, "/node/root", "vllm", image=selected)
    assert check(plan)["mla_pcp_capacity"]["required_cache_blocks"] == 259
    with pytest.raises(ValueError, match="MLA"):
        check(plan, None)
    with pytest.raises(ValueError, match="MLA"):
        check({**plan, "gpu_ids": [2, 2]})
    with pytest.raises(ValueError, match="MLA"):
        check({**plan, "machine_id": "other"})
    with pytest.raises(ValueError, match="MLA"):
        check({**plan, "workload": {"concurrency": [17]}})
    with pytest.raises(ValueError, match="MLA"):
        check({**plan, "serving": {**plan["serving"], "attention_backend": "triton"}})
    observation["gpus"][1]["compute_capability"] = [10, 0]
    with pytest.raises(ValueError, match="MLA"):
        check(plan)
    observation["gpus"][1]["compute_capability"] = [9, 0]
    observation["gpus"][1].update(total_mib=5000, free_mib=5000)
    with pytest.raises(ValueError, match="GPU 5"):
        check(plan)
    ordinary = copy.deepcopy(model)
    ordinary["manifest"]["config"] = {"model_type": "qwen3", "num_hidden_layers": 6, "num_key_value_heads": 2, "hidden_size": 128, "num_attention_heads": 8}
    assert model_requirements(ordinary, 8193, 2)["known"]
    with pytest.raises(ValueError, match="MLA"):
        check_capacity(observation, plan, limits, ordinary, "/node/root", "vllm", image=image)


def test_rank_profiles_bind_the_pool_geometry_and_reject_a_short_or_contradictory_rank(assets):
    capacity = mla_pcp_capacity(*assets, 8193, 2, {"tensor_parallel_size": 1, "prefill_context_parallel_size": 2})
    needed = capacity["required_kv_bytes_per_rank"]
    blocks = capacity["required_cache_blocks"]
    rows = [{"rank": i, "pcp_rank": i, "pcp_group": [0, 1], "capacity": {"requested_memory": 2 * GIB,
             "model_memory_usage": GIB + i * 128, "peak_activation_memory": 1024, "available_kv_cache_memory_bytes": needed,
             "cache_num_blocks": blocks, "cache_block_size": 64, "cache_dtype": "torch.bfloat16"}} for i in range(2)]
    result = mla_pcp_rank_budgets(capacity, rows)
    assert [row["weight_bytes"] for row in result] == [GIB, GIB + 128]
    assert all(row["profiled_non_kv_bytes"] == 2 * GIB - needed and row["required_kv_bytes"] == row["allocated_kv_bytes"] == needed for row in result)
    for change in ({"cache_num_blocks": blocks - 1}, {"cache_num_blocks": blocks + 1}, {"cache_dtype": "torch.float16"}, {"cache_block_size": 16},
                   {"requested_memory": needed}, {"peak_activation_memory": True}, {"available_kv_cache_memory_bytes": needed - 1}):
        mutated = copy.deepcopy(rows)
        mutated[1]["capacity"].update(change)
        with pytest.raises(ValueError):
            mla_pcp_rank_budgets(capacity, mutated)
    for inventory in (rows[:1], [rows[0], rows[0]], [rows[0], {**rows[1], "pcp_group": [0, True]}]):
        with pytest.raises(ValueError):
            mla_pcp_rank_budgets(capacity, inventory)


@pytest.fixture
def pcp_review(tmp_path, monkeypatch, assets):
    from tests.test_deployment_advice import calibration_fleet

    domain, server, observation, model, image, resources = calibration_fleet(tmp_path, monkeypatch, [1, 3], platform="cuda")
    manifest, environment = assets[0]["manifest"], assets[1]["environment"]
    with domain.registry.db() as db:
        stack = image["stack_recipe"]
        stack.update(engine="vllm", platform="cuda", model_types=["deepseek_v3"], attention_backends=["flashmla"],
                     capabilities=["chat", "completions", "tensor_parallel"], image_probe_profile="vllm_parallel", minimum_driver="1.0", runtime_versions=[])
        db.execute("UPDATE fleet_stacks SET data=?", (json.dumps({"recipe": stack}),))
        for asset_id, key, value in ((model["id"], "manifest", manifest), (image["id"], "environment", {
                **environment, "python_path": stack["python_path"], "modules": {"vllm": True}})):
            item = json.loads(db.execute("SELECT data FROM fleet_assets WHERE id=?", (asset_id,)).fetchone()[0])
            item["prepared"][key] = value
            db.execute("UPDATE fleet_assets SET data=? WHERE id=?", (json.dumps(item), asset_id))
    for gpu in observation["gpus"]:
        gpu.update(uuid="GPU-" + str(uuid.UUID(int=gpu["index"])), total_mib=24000, free_mib=22500, driver="550.127.05", compute_capability=[9, 0])
    resources.observe({"server_id": server["id"]})
    query = {"model_asset": model["id"], "server_ids": [server["id"]], "context_length": 8192, "single_node_gpu_count": 2}
    candidate = domain.readiness(query, owner=True)["deployment_advice"]["preferred"]
    assert candidate and candidate["topology"] == "single_node_pcp"
    return resources, observation, candidate


@pytest.mark.pilot_scenario("resource_selection", workflow="hybrid_rank_evidence")
def test_pcp_review_binds_approved_capacity_and_physical_placement_through_activation_and_revoke(pcp_review):
    from pilot_infra.resource_service import VLLM_MLA_PCP_CAPACITY_RULE

    resources, observation, candidate = pcp_review
    proposal = resources.propose({"request_id": "pcp-review", **candidate["proposal_template"]}, "pcp-session")
    target = {"proposal_id": proposal["id"], "expected_digest": proposal["digest"]}
    assert proposal["mla_pcp_capacity"] == candidate["mla_pcp_capacity"] and proposal["capacity_rule"] == VLLM_MLA_PCP_CAPACITY_RULE
    cards = proposal["mla_pcp_placement"]["devices"]
    assert [card["gpu_id"] for card in cards] == proposal["plan"]["gpu_ids"] == [1, 3]
    assert [card["uuid"] for card in cards] == [gpu["uuid"] for gpu in observation["gpus"]]
    assert [card["compute_capability"] for card in cards] == [[9, 0], [9, 0]]
    for field in ("mla_pcp_placement", "mla_pcp_capacity"):
        with pytest.raises(ValueError, match="摘要不符"):
            resources.recheck({**proposal, field: {}})
    with pytest.raises(ValueError, match="MLA PCP"):
        resources.check_task({"plan": proposal["plan"]}, "start")
    observation["gpus"][1]["compute_capability"] = [9, 1]
    resources.observe({"server_id": proposal["server_id"]})
    with pytest.raises(ValueError, match="算力"):
        resources.decide({**target, "decision": "allowed-once"}, owner=True)
    observation["gpus"][1]["compute_capability"] = [9, 0]
    resources.observe({"server_id": proposal["server_id"]})
    resources.decide({**target, "decision": "allowed-once"}, owner=True)
    card1, card3 = observation["gpus"]
    card1["uuid"], card3["uuid"] = card3["uuid"], card1["uuid"]
    resources.observe({"server_id": proposal["server_id"]})
    with pytest.raises(ValueError, match="物理设备"):
        resources.activate(target, owner=True)
    assert not resources.store.list()
    card1["uuid"], card3["uuid"] = card3["uuid"], card1["uuid"]
    observation["gpus"].append({**card1, "index": 7, "uuid": "GPU-" + str(uuid.UUID(int=7)), "compute_capability": [8, 0]})
    resources.observe({"server_id": proposal["server_id"]})
    task = resources.activate(target, owner=True)["task"]
    grant = resources.check_task(task, "start")
    assert grant["mla_pcp_placement"] == proposal["mla_pcp_placement"]
    assert grant["mla_pcp_min_instance_mib"] == proposal["mla_pcp_capacity"]["planning_instance_mib_per_rank"]
    for changed in ({"mem_fraction_static": 0.05}, {"attention_backend": "auto"}, {"disable_cuda_graph": False}):
        with pytest.raises(ValueError, match="MLA PCP"):
            resources.check_task(task, "launch", {"serving": {**task["plan"]["serving"], **changed}})
    card1["compute_capability"] = [10, 0]
    resources.observe({"server_id": proposal["server_id"]})
    with pytest.raises(ValueError, match="MLA PCP"):
        resources.check_task(task, "launch")
    card1["compute_capability"] = [9, 0]
    resources.observe({"server_id": proposal["server_id"]})
    resources.dispatch("resource-revoke", "pcp-session", "owner", {"grant_id": grant["id"]})
    with pytest.raises(ValueError, match="撤销"):
        resources.check_task(task, "launch")
    assert resources.check_task(task, "stop") is None


@pytest.mark.parametrize("activated", [False, True])
def test_historical_pcp_approval_without_device_binding_cannot_activate_or_run(pcp_review, activated):
    from pilot_infra.deployment_comparison import approved_environment
    from pilot_infra.resource_contracts import PROPOSAL_SCOPE_FIELDS
    from pilot_infra.resource_service import VLLM_CAPACITY_RULE

    resources, _, candidate = pcp_review
    value = resources.propose({"request_id": "old-review", **candidate["proposal_template"]}, "old-session")
    target = {"proposal_id": value["id"], "expected_digest": value["digest"]}
    resources.decide({**target, "decision": "allowed-once"}, owner=True)
    task = resources.activate(target, owner=True)["task"] if activated else None
    with resources.store.db() as db:
        old = json.loads(db.execute("SELECT data FROM resource_proposals WHERE id=?", (value["id"],)).fetchone()[0])
        del old["mla_pcp_capacity"], old["mla_pcp_placement"]
        old["capacity_rule"] = VLLM_CAPACITY_RULE
        old["digest"] = digest({k: old[k] for k in PROPOSAL_SCOPE_FIELDS if k in old})
        db.execute("UPDATE resource_proposals SET data=? WHERE id=?", (json.dumps(old), value["id"]))
    if task:
        with pytest.raises(ValueError, match="approval_mismatch"), resources.store.db() as db:
            approved_environment(db, task["id"], task["plan"], resources.clock())
        with pytest.raises(ValueError, match="approval_mismatch"):
            resources.check_task(task, "launch")
    else:
        with pytest.raises(ValueError, match="容量预检规则已变化"):
            resources.activate({"proposal_id": value["id"], "expected_digest": old["digest"]}, owner=True)
        assert not resources.store.list()


@pytest.mark.parametrize("change", ["host_before_dispatch", "node_before_create", "node_before_start", "free_before_start", "unchanged"])
def test_pcp_job_and_node_check_the_approved_physical_cards_before_start(tmp_path, monkeypatch, pcp_review, change):
    from pilot_infra import fleet_worker, worker
    from pilot_infra.remote_engine import RemoteEngine
    from tests.test_pilot_infra import start

    resources, observation, candidate = pcp_review
    value = resources.propose({"request_id": "pcp-launch", **candidate["proposal_template"]}, "pcp-launch-session")
    target = {"proposal_id": value["id"], "expected_digest": value["digest"]}
    resources.decide({**target, "decision": "allowed-once"}, owner=True)
    task = start(resources.infra, resources.activate(target, owner=True)["task"])
    frozen = resources.infra.candidate(task, {"request_id": "freeze-pcp", "reason": "核验两张获批物理卡", "serving": task["plan"]["serving"]})
    job = resources.infra.submit(task, "launch", frozen["id"])
    requests = []
    def call(engine, action, args):
        if action == "probe":
            return {**engine.executor["probe"], "node_identity": engine.executor.get("node_identity")}
        if action == "lookup":
            return None
        if action == "submit":
            requests.append(args["request"])
            raise ValueError("Captured node submission")
        raise ValueError("No live node in this fixture")
    monkeypatch.setattr(RemoteEngine, "call", call)
    if change == "host_before_dispatch":
        observation["gpus"][1]["compute_capability"] = [9, 1]
    result = worker.run(tmp_path, job["job_id"])
    if change == "host_before_dispatch":
        assert not requests and "算力" in result["error"]
        return
    assert len(requests) == 1, result
    request, = requests
    reviewed = request["reviewed_mla_pcp_placement"]
    assert reviewed == value["mla_pcp_placement"] and request["mla_pcp_grant_id"] == task["plan"]["authorization_id"]
    root = tmp_path / "node"
    root.mkdir()
    effects = []
    def docker(args, **kwargs):
        effects.append(args[0])
        if args[:2] == ["image", "inspect"]:
            return SimpleNamespace(stdout=json.dumps([{"Id": request["image"]["digest"], "Config": {}}]))
        return SimpleNamespace(stdout="a" * 64)
    def command(args, **kwargs):
        if args[1] == "--query-compute-apps=gpu_uuid,pid":
            return SimpleNamespace(stdout="")
        rows = []
        for gpu in observation["gpus"]:
            index, uid = gpu["index"], gpu["uuid"]
            if change == "node_before_create" and index == 3:
                uid = "GPU-" + str(uuid.UUID(int=42))
            if args[1] == "--query-gpu=index,uuid,compute_cap,memory.total,memory.free":
                minor = 1 if change == "node_before_start" and "create" in effects and index == 3 else 0
                free = 3000 if change == "free_before_start" and "create" in effects and index == 3 else gpu["free_mib"]
                row = f"{index},{uid},9.{minor},{gpu['total_mib']},{free}"
            elif args[1] == "--query-gpu=index,uuid,memory.free":
                row = f"{index},{uid},{gpu['free_mib']}"
            else:
                assert args[1] == "--query-gpu=index,uuid"
                row = f"{index},{uid}"
            rows.append(row)
        return SimpleNamespace(stdout="\n".join(rows))
    monkeypatch.setattr(fleet_worker, "docker", docker)
    monkeypatch.setattr(fleet_worker, "command", command)
    monkeypatch.setattr(fleet_worker, "model_manifest", lambda *_a, **_kw: value["assets"]["model"]["manifest"])
    monkeypatch.setattr(fleet_worker, "identity", lambda: reviewed["machine_fingerprint"])
    monkeypatch.setattr(fleet_worker, "boot", lambda: request["boot_id"])
    monkeypatch.setattr(fleet_worker, "inspect", lambda _: None)
    monkeypatch.setattr(fleet_worker, "network_info", lambda _: None)
    monkeypatch.setattr(fleet_worker, "start_service_watchdog", lambda *_: {})
    monkeypatch.setattr(fleet_worker, "wait_for_model", lambda *_: {"started": True})
    if change == "unchanged":
        assert fleet_worker.create_service(root, request, job["job_id"]) == {"started": True}
        assert effects.count("start") == effects.count("create") == 1
    else:
        with pytest.raises(ValueError, match="MLA PCP"):
            fleet_worker.create_service(root, request, job["job_id"])
        assert "start" not in effects and ("create" in effects) == (change in {"node_before_start", "free_before_start"})
