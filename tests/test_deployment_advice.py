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


def test_deployment_comparison_uses_the_same_owner_contract_in_cli_and_domain(tmp_path, monkeypatch, capsys):
    from pilot_host.business_cli import main
    from pilot_infra.service import InfraService

    request = {"baseline_job_id": "a" * 32, "candidate_job_id": "b" * 32}
    service = InfraService(tmp_path)
    for role in ("infra-lead", "repo-expert", "infra-expert", "supervisor"):
        with pytest.raises(ValueError, match="Owner"):
            service.dispatch("compare-deployments", "", role, request)
    calls = []
    def compare(domain, args):
        calls.append((domain.root, args))
        return {"status": "not_comparable", "reason": "missing_measurements"}
    monkeypatch.setattr("pilot_infra.deployment_comparison.compare_runs", compare)
    value = service.dispatch("infra-compare-deployments", "", "owner", request)
    command = ["--root", str(tmp_path), "deployment", "compare", "--baseline-job", request["baseline_job_id"],
               "--candidate-job", request["candidate_job_id"]]
    main(command)
    assert json.loads(capsys.readouterr().out) == value
    assert calls == [(tmp_path, request)] * 2
    with pytest.raises(SystemExit):
        main([*command, "--task-id", "another-task"])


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


def test_single_node_template_can_be_approved_below_the_old_pid_default(fleet):
    service, servers, _, _, _ = fleet
    server = servers["node-0"]
    server["policy"]["max_pid_limit"] = 128
    choice = service.readiness({"server_ids": ["node-0"], "model_asset": "model-0"})["deployment_advice"]["preferred"]
    template = choice["proposal_template"]
    assert template["limits"]["pid_limit"] == 128
    service.infra.resources.within_policy(server, template["plan"], template["limits"])


@pytest.mark.parametrize(("engine", "context", "expected_input"), [
    ("sglang", 512, 462), ("vllm", 512, 464),
    ("sglang", 1024, 974), ("vllm", 1024, 976),
    ("sglang", 2048, 1024), ("vllm", 2048, 1024),
])
def test_proposed_fixed_output_load_respects_engine_headroom(fleet, engine, context, expected_input):
    service, _, _, _, images = fleet
    image = images[0]
    image["engine"] = image["stack_recipe"]["engine"] = engine
    image["environment"]["modules"] = {engine: True}
    result = service.readiness({"model_asset": "model-0", "server_ids": ["node-0"], "context_length": context})
    template = result["deployment_advice"]["preferred"]["proposal_template"]
    review = ResourceProposal.model_validate({"request_id": "context-headroom", **template})
    assert review.plan.workload.input_lengths == [expected_input]
    assert review.plan.workload.max_new_tokens == 48
    assert ("2 context tokens" in review.reason) == (engine == "sglang")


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
    return {"config": {"model_type": "fixture", "architectures": ["FixtureForGeneration"], "text_config": config},
            "files": files, "bytes": sum(sizes.values()), "digest": digest(files)}


def configure_hybrid(model, image):
    manifest = hybrid_manifest()
    model.update(manifest=manifest, manifest_digest=manifest["digest"])
    image["environment"]["probe_model"]["manifest_digest"] = manifest["digest"]
    return manifest


def test_hybrid_memory_report_surfaces_only_the_measurable_portion_of_the_requested_load(fleet):
    service, servers, _, models, images = fleet
    manifest = configure_hybrid(models[0], images[0])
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
    calibration = advice["calibration"]
    assert calibration["target_count"] == 1 and calibration["ready_for_execution"] is False
    assert calibration["required_measurements"] == ["linear_state_pool", "rank_device_mapping", "runtime_peak_memory"]
    assert calibration["phases"] == ["load", "warmup", "request"]
    assert calibration["targets"] == [{"server_id": "node-0", "model_asset": "model-0", "model_manifest_sha256": manifest["digest"],
        "image_asset": "image-0", "image_digest": images[0]["digest"], "engine": "sglang", "gpu_ids": [0],
        "observation_digest": "b" * 64, "context_length": 2048, "concurrency": 3}]
    assert service.readiness(args)["deployment_advice"]["calibration"] == calibration
    with service.store.db() as db:
        assert not db.execute("SELECT resource FROM locks").fetchall()
    servers["node-0"]["policy"]["mode"] = "observe"
    observing = service.readiness(args)["deployment_advice"]
    assert observing["hybrid_capacity"] == advice["hybrid_capacity"] and observing["preferred"] is None
    assert "review_policy" in observing["blocking_checks"] and observing["next_experiment"] == "verify_capacity"
    assert observing["calibration"]["targets"] == []


@pytest.mark.parametrize(("change", "check"), [
    ("busy", "no_available_devices"), ("lock", "no_available_devices"), ("low_memory", "verify_rank_capacity"),
    ("foreign_model", "verify_serving_image"), ("foreign_runtime", "verify_state_pool_collector"),
    ("incomplete_import", "verify_model_import"), ("stale", "refresh_observation"),
])
def test_calibration_requires_a_matching_collector_and_available_reviewable_devices(fleet, change, check):
    service, _, observations, models, images = fleet
    image, observation = images[0], observations["node-0"]
    configure_hybrid(models[0], image)
    if change == "busy":
        observation["gpu_processes"] = [{"gpu_uuid": "gpu-0"}]
    elif change == "lock":
        with service.store.db() as db:
            db.execute("INSERT INTO locks VALUES(?,?)", ("node-0:gpu:0", "another-run"))
    elif change == "low_memory":
        observation["gpus"][0]["free_mib"] = 6 * 1024
    elif change == "foreign_model":
        image["environment"]["probe_model"]["manifest_digest"] = "c" * 64
    elif change == "foreign_runtime":
        image["engine"] = image["stack_recipe"]["engine"] = "vllm"
        image["environment"]["modules"] = {"vllm": True}
    elif change == "incomplete_import":
        image["environment"]["cli_checks"]["sglang_model_class_import"] = False
    else:
        observation["received_at"] -= 1000
    advice = service.readiness({"model_asset": "model-0", "server_ids": ["node-0"]})["deployment_advice"]
    assert check in advice["blocking_checks"] and advice["calibration"]["targets"] == [] and advice["next_experiment"] == "verify_capacity"
    assert advice["preferred"] is None and not service.list()


def test_calibration_selects_the_smallest_supported_group_for_the_known_memory_floor(fleet):
    service, servers, observations, models, images = fleet
    configure_hybrid(models[0], images[0])
    gpu = observations["node-0"]["gpus"][0]
    gpu.update(name="fixture", free_mib=6500)
    observations["node-0"]["gpus"].append({**gpu, "index": 1, "uuid": "gpu-1"})
    servers["node-0"]["policy"]["approvable_gpu_ids"] = [0, 1]
    args = {"model_asset": "model-0", "server_ids": ["node-0"]}
    advice = service.readiness(args)["deployment_advice"]
    assert advice["calibration"]["targets"][0]["gpu_ids"] == [0, 1] and advice["preferred"] is None
    gpu["free_mib"] = 12000
    assert service.readiness(args)["deployment_advice"]["calibration"]["targets"][0]["gpu_ids"] == [0]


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
def ordinary_history_fixture(tmp_path, monkeypatch, defect=None):
    import json
    from copy import deepcopy

    from pilot_infra.deployment_history import attach_observations
    from pilot_infra.service import InfraService
    from tests.test_inference_metrics import record_tp_test

    infra = InfraService(tmp_path)
    job = record_tp_test(infra, [0], defect)
    with infra.store.db() as db:
        task = db.execute("SELECT task_id FROM operations WHERE id=?", (job,)).fetchone()[0]
        value = json.loads(db.execute("SELECT data FROM resource_proposals LIMIT 1").fetchone()[0])
        obs = json.loads(db.execute("SELECT data FROM resource_observations LIMIT 1").fetchone()[0])
        db.execute("UPDATE tasks SET state=json_set(state,'$.session_id',?) WHERE id=?", (task, task))
        db.execute("INSERT INTO bindings VALUES(?,?,?)", (task, task, "planning"))
    model, image = value["assets"]["model"], value["assets"]["image"]
    model["basis"] = "current"
    plan = value["plan"]
    server = plan["machine_id"]
    option = {"topology": "single_gpu", "engine": "sglang", "nodes": [{"server_id": server, "gpu_ids": [0],
              "image_asset": image["id"], "model_asset": model["id"]}],
              "proposal_template": {"plan": plan, "limits": value["limits"]}}
    executor = {"machine_identity": obs["identity"]["machine_fingerprint"], "probe": {"boot_id": "same-boot"}}
    servers = {server: {"enabled": True, "policy": {"mode": "review", "approvable_gpu_ids": [0], "max_pid_limit": 640}}}
    args = ({model["id"]: model}, {(server, image["id"]): image}, {server: obs}, {server: executor}, servers)
    def read(**scope):
        advice = {"preferred": deepcopy(option), "alternatives": []}
        attach_observations(infra, advice, *args, **scope)
        assert advice["preferred"]["proposal_template"] == option["proposal_template"]
        return advice["preferred"].get("observed_baseline")
    return infra, task, job, option, args, read


def test_recommendation_matches_verified_ordinary_job_in_trusted_scope(tmp_path, monkeypatch):
    _, task, job, _, _, read = ordinary_history_fixture(tmp_path, monkeypatch)
    result = read(owner=True)
    assert result["status"] == "measured" and result["task_id"] == task and result["job_id"] == job
    assert result["tp_size"] == 1 and result["quality"] == {"attempted": 4, "passed": 4}
    metrics, = result["cases"]
    assert metrics["attempted"] == metrics["successful"] == 2
    assert (metrics["ttft_p95_ms"], metrics["output_tokens_per_second"], metrics["gpu_seconds_per_success"]) == (120, 8, 1)
    assert result["ttft_target_met"] is False and len(result["evidence_sha256"]) == len(result["launch_evidence_sha256"]) == 64
    assert read(session_id=task) == result
    assert read() is read(session_id="another-session") is None


@pytest.mark.parametrize("change", ["weight", "runtime", "package", "card", "boot", "pid", "jit", "workload", "cpu", "page",
                                    "observing", "retired", "wrong_session", "adapter", "slo"])
def test_ordinary_recommendation_does_not_cross_changed_evidence_or_authority(tmp_path, monkeypatch, change):
    infra, task, _, option, args, read = ordinary_history_fixture(tmp_path, monkeypatch)
    models, images, obs, executors, servers = args
    node, = option["nodes"]
    server = node["server_id"]
    template = option["proposal_template"]
    image = images[(server, node["image_asset"])]
    if change == "weight":
        models[node["model_asset"]]["manifest"]["digest"] = "9" * 64
    elif change == "runtime":
        image["runtime_fingerprint"]["runtime_sha256"] = "d" * 64
    elif change == "package":
        image["environment"]["runtime_packages_sha256"] = "d" * 64
    elif change == "card":
        obs[server]["gpus"][0]["uuid"] = "other"
    elif change == "boot":
        executors[server]["probe"]["boot_id"] = "new-boot"
    elif change == "pid":
        template["limits"]["pid_limit"] = 512
    elif change == "cpu":
        template["limits"]["cpu_ids"] = [0]
    elif change == "jit":
        template["plan"]["serving"]["jit_compile_jobs"] = 1
    elif change == "page":
        template["plan"]["serving"]["page_size"] = 1
    elif change == "slo":
        template["plan"]["ttft_slo_ms"] = 200
    elif change == "observing":
        servers[server]["policy"]["mode"] = "observe"
    elif change == "retired":
        images.clear()
    elif change == "wrong_session":
        with infra.store.db() as db:
            db.execute("UPDATE bindings SET session_id='other' WHERE task_id=?", (task,))
    elif change == "adapter":
        monkeypatch.setattr("pilot_infra.deployment_history.DEFAULT_ADAPTER", "def custom(): pass")
    else:
        template["plan"]["workload"]["seed"] += 1
    assert read(session_id=task) is None


@pytest.mark.parametrize("defect,reason", [("tamper", "evidence_changed"), ("quality", "quality_failed"), ("tokens", "incomplete_measurements")])
def test_latest_unusable_ordinary_result_supersedes_an_older_measured_sample(tmp_path, monkeypatch, defect, reason):
    from tests.test_inference_metrics import record_tp_test

    infra, _, successful, _, _, read = ordinary_history_fixture(tmp_path, monkeypatch)
    assert read(owner=True)["job_id"] == successful
    latest = record_tp_test(infra, [0], defect)
    observed = read(owner=True)
    assert observed["job_id"] == latest and observed["status"] == "incomplete" and observed["reason"] == reason
    assert "cases" not in observed and "evidence_sha256" not in observed


def test_ordinary_history_keeps_its_latest_outcome_across_unrelated_fleet_activity(tmp_path, monkeypatch):
    import hashlib
    import uuid

    infra, task, job, _, _, read = ordinary_history_fixture(tmp_path, monkeypatch)
    with infra.store.db() as db:
        db.executemany("INSERT INTO operations VALUES(?,?,?,?,?)", [(uuid.uuid4().hex, "unrelated-task", "test", "completed", "{}")
                                                                    for _ in range(150)])
    assert read(owner=True)["job_id"] == job
    raw = json.dumps({"passed": False, "error": "fixture private detail"}).encode()
    checksum = hashlib.sha256(raw).hexdigest()
    with infra.store.db() as db:
        data = json.loads(db.execute("SELECT data FROM operations WHERE id=?", (job,)).fetchone()[0])
        data.update(result={"evidence_sha256": checksum}, started_epoch=12, ended_epoch=13)
        failed = uuid.uuid4().hex
        db.execute("INSERT INTO operations VALUES(?,?,?,?,?)", (failed, task, "test", "failed", json.dumps(data)))
    f = infra.store.path(task, f"jobs/{failed}/result.json")
    f.parent.mkdir()
    f.write_bytes(raw)
    result = read(owner=True)
    assert (result["job_id"], result["action"], result["reason"], result["evidence_sha256"]) == (failed, "test", "job_failed", checksum)
    assert "cases" not in result and "private" not in json.dumps(result)
    f.write_bytes(raw + b" ")
    assert read(owner=True)["reason"] == "evidence_changed"
    with infra.store.db() as db:
        db.executemany("INSERT INTO operations VALUES(?,?,?,?,?)", [(uuid.uuid4().hex, "unrelated-task", "launch", "failed", "{}")
                                                                    for _ in range(150)])
    assert read(owner=True)["job_id"] == failed and read(owner=True)["reason"] == "evidence_changed"


def test_ordinary_history_access_is_derived_by_the_host(monkeypatch, tmp_path):
    from pilot_infra.distributed_service import DistributedService
    from pilot_infra.service import InfraService

    infra = InfraService(tmp_path)
    monkeypatch.setattr(DistributedService, "readiness", lambda self, query, **scope: scope)
    assert infra.dispatch("infra-distributed-readiness", "", "owner", {}) == {"owner": True}
    assert infra.call_tool("distributed_readiness", "root", "infra-lead", {"owner": True}) == {"session_id": "root"}


def test_undispatched_stops_and_tests_leave_the_original_ordinary_measurement_eligible(tmp_path, monkeypatch):
    import uuid

    infra, task, job, _, _, read = ordinary_history_fixture(tmp_path, monkeypatch)
    with infra.store.db() as db:
        sequence = db.execute("SELECT rowid FROM operations WHERE id=?", (job,)).fetchone()[0]
        db.execute("UPDATE operations SET rowid=? WHERE id=?", (sequence + 1, job))
        db.execute("INSERT INTO operations(rowid,id,task_id,action,status,data) VALUES(?,?,?,?,?,?)",
                   (sequence, uuid.uuid4().hex, task, "stop", "failed", '{"dispatch_state":"not_started"}'))
        db.executemany("INSERT INTO operations VALUES(?,?,?,?,?)",
                       [(uuid.uuid4().hex, task, "test", "failed", '{"dispatch_state":"not_started"}') for _ in range(10)])
    assert read(owner=True)["job_id"] == job and read(owner=True)["status"] == "measured"


def test_dispatched_fleet_recommendation_recovers_the_original_approved_workload(fleet, monkeypatch):
    from tests.test_inference_metrics import record_tp_test

    service, servers, observations, models, images = fleet
    model, image = models[0], images[0]
    server = model["server_id"]
    observation = observations[server]
    observation["gpus"][0]["name"] = "MUSA fixture"
    executor = service.assets.executor(server)
    executor["probe"]["boot_id"] = "same-boot"
    files = [{"path": "model.safetensors", "bytes": 1024 ** 3, "sha256": "a" * 64},
             {"path": "tokenizer.json", "bytes": 1024, "sha256": "b" * 64}]
    model["manifest_digest"] = digest(files)
    model["manifest"].update(files=files, digest=digest(files))
    image["runtime_fingerprint"] = {"schema_version": 1, "image_digest": image["digest"], "runtime_sha256": "c" * 64}
    env = image["environment"]
    env["probe_model"]["manifest_digest"] = digest(files)
    env["probe_accelerator"] = "musa"
    env["modules"].update(dict.fromkeys(("sglang", "torch", "torch_musa"), True))
    env.setdefault("packages", {}).update(dict.fromkeys(("sglang", "torch", "torch_musa"), "1.0"))
    env["cli_checks"].update(sglang_runtime_import=True, sglang_model_class_import=True)
    monkeypatch.setattr("pilot_infra.distributed_service.DistributedService", lambda _: service)
    filters = {"server_ids": [server], "model_asset": model["id"], "context_length": 512, "concurrency": 1,
               "objective": "latency", "ttft_slo_ms": 100}
    def owner():
        return service.infra.dispatch("infra-distributed-readiness", "", "owner", filters)["deployment_advice"]["preferred"]
    selected = owner()
    assert "observed_baseline" not in selected
    job = record_tp_test(service, [0], placement={"template": selected["proposal_template"], "model": model,
                         "image": image, "observation": observation, "boot_id": executor["probe"]["boot_id"]})
    actual = owner()
    report = actual["observed_baseline"]
    assert actual["proposal_template"] == selected["proposal_template"] and actual["basis"] == "capacity_estimate"
    assert report["status"] == "measured" and report["job_id"] == job and report["model_manifest_sha256"] == digest(files)
    case, = report["cases"]
    assert (case["input_length"], case["expected_output_tokens"], case["attempted"], case["successful"]) == (462, 48, 4, 4)
    assert (case["ttft_p95_ms"], case["output_tokens_per_second"], case["gpu_seconds_per_success"]) == (120, 96, 0.5)
    agent = service.infra.call_tool("distributed_readiness", "other-root", "infra-lead", filters)
    assert "observed_baseline" not in agent["deployment_advice"]["preferred"]
    filters["ttft_slo_ms"] = 101
    assert "observed_baseline" not in owner()
    servers[server]["policy"]["mode"] = "observe"
    assert owner() is None
