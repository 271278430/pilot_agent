"""Behavioral authorization and machine decisions, without real GPU effects."""

import copy
import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import paramiko
import pytest

from pilot_infra.engine import model_manifest
from pilot_infra.resource_contracts import ResourceProposal
from pilot_infra.resource_probe import probe_program
from pilot_infra.resource_registry import ResourceVault, fingerprint
from pilot_infra.resource_service import ResourceService
from pilot_infra.resource_transport import ConnectionFailure, ResourceTransport
from pilot_infra.worker import run
from tests.test_pilot_infra import plan, setup, start


def fixture(root):
    infra = setup(root)
    path = root / "models/fixture"
    (path / "config.json").write_text(
        json.dumps(
            {
                "num_hidden_layers": 24,
                "num_key_value_heads": 8,
                "hidden_size": 1024,
                "num_attention_heads": 16,
            }
        )
    )
    assets_path = root / ".local/infra-assets.json"
    assets = json.loads(assets_path.read_text())
    assets["models"][0]["manifest_digest"] = model_manifest(path)["digest"]
    assets["images"][0]["platform"] = "cuda"
    assets_path.write_text(json.dumps(assets))
    observation = {
        "schema_version": 1,
        "scope": "whole-machine",
        "observed_at": time.time(),
        "identity": {"hostname": "fixture", "machine_fingerprint": "f" * 64},
        "accelerator_platform": "cuda",
        "cpu": {"affinity_cores": 32, "logical_cores": 64},
        "memory": {"available_bytes": 64 * 1024**3},
        "disks": [{"mount": str(root.anchor), "available_bytes": 128 * 1024**3}],
        "gpus": [
            {
                "index": n,
                "uuid": f"gpu-{n}",
                "name": "fixture A100",
                "platform": "cuda",
                "total_mib": 81920,
                "free_mib": 70000,
            }
            for n in range(8)
        ],
        "gpu_processes": [{"gpu_uuid": "gpu-0", "pid": 55, "owner": "other-user"}],
        "gpu_processes_known": True,
        "raw": {},
    }
    transport = SimpleNamespace(
        observe=lambda _: copy.deepcopy(observation), test=lambda _: {"ready": True}
    )
    resources = ResourceService(infra, transport)
    infra.resources = resources
    infra.assets.authority_validator = resources.validate_plan
    resources.observe({"server_id": "a100-server"})
    return infra, resources, observation


def proposal(resources, root="native-root", **changes):
    request = {
        "request_id": uuid.uuid4().hex,
        "plan": plan(),
        "reason": "基于整机观测申请有界验证任务",
        **changes,
    }
    return resources.propose(request, root)


def target(value):
    return {"proposal_id": value["id"], "expected_digest": value["digest"]}


def test_recommended_proposal_binds_originals_and_retries_without_selecting_new_assets(tmp_path):
    from pilot_infra.store import digest

    _, resources, _ = fixture(tmp_path)
    path = tmp_path / ".local/infra-assets.json"
    catalog = json.loads(path.read_text())
    model, image = catalog["models"][0], catalog["images"][0]
    model["fleet_asset_revision"], image["fleet_asset_revision"] = 2, 3
    path.write_text(json.dumps(catalog))
    evidence = {"model_manifest_sha256": model["manifest_digest"], "image_digest": image["digest"],
                "observation_digest": resources.latest(plan()["machine_id"])["digest"],
                "model_revision": 2, "image_revision": 3}
    request = {"request_id": "review-evidence", "plan": plan(), "reason": "Review the recommended deployment",
               "recommendation_evidence": evidence}
    value = resources.propose(request, "review-root")
    assert value["recommendation_evidence"] == evidence and value["status"] == "pending"
    assert resources.proposal(target(value), "review-root") == value
    hashes = {key: evidence[key] for key in ("model_manifest_sha256", "image_digest", "observation_digest")}
    by_content = resources.propose({**request, "request_id": "review-hashes", "recommendation_evidence": hashes}, "hashes-root")
    assert by_content["recommendation_evidence"] == hashes
    previous = {"request_id": "older-proposal", "plan": plan(), "reason": "Review the same assets manually"}
    manual = resources.propose(previous, "manual-root")
    expected_payload = ResourceProposal.model_validate(previous).model_dump(exclude={"recommendation_evidence"})
    assert manual["request_digest"] == digest(expected_payload) and "recommendation_evidence" not in manual
    resources.observe({"server_id": plan()["machine_id"]})
    image["digest"] = "sha256:"+"e"*64
    path.write_text(json.dumps(catalog))
    assert resources.propose(request, "review-root") == value
    assert resources.propose({**previous, "recommendation_evidence": None}, "manual-root") == manual
    with pytest.raises(ValueError, match="请求ID冲突"):
        resources.propose({**request, "recommendation_evidence": {**evidence, "image_digest": image["digest"]}}, "review-root")


@pytest.mark.parametrize("field", ["model_manifest_sha256", "image_digest", "observation_digest", "model_revision", "image_revision"])
def test_same_ids_with_changed_recommendation_evidence_cannot_create_a_proposal(tmp_path, field):
    _, resources, _ = fixture(tmp_path)
    path = tmp_path / ".local/infra-assets.json"
    catalog = json.loads(path.read_text())
    model, image = catalog["models"][0], catalog["images"][0]
    model["fleet_asset_revision"], image["fleet_asset_revision"] = 4, 6
    evidence = {"model_manifest_sha256": model["manifest_digest"], "image_digest": image["digest"],
                "observation_digest": resources.latest(plan()["machine_id"])["digest"],
                "model_revision": 4, "image_revision": 6}
    if field == "observation_digest":
        resources.observe({"server_id": plan()["machine_id"]})
    elif field == "model_manifest_sha256":
        model["manifest_digest"] = "a"*64
    elif field == "image_digest":
        image["digest"] = "sha256:"+"e"*64
    elif field == "model_revision":
        model["fleet_asset_revision"] += 1
    else:
        image["fleet_asset_revision"] += 1
    path.write_text(json.dumps(catalog))
    with pytest.raises(ValueError, match="推荐依据已变化.*"+field):
        proposal(resources, recommendation_evidence=evidence)
    assert not resources.context("native-root")


def approved(resources, value):
    resources.decide({**target(value), "decision": "allowed-once"}, owner=True)
    return resources.activate(target(value), owner=True)["task"]


def test_optional_pid_budget_is_strict_and_preserves_old_request_digests(tmp_path):
    from pilot_infra.resource_contracts import Authority, DeploymentResourceLimits, ResourceLimits

    for model, key in [(Authority, "max_pid_limit"), (DeploymentResourceLimits, "pid_limit")]:
        assert key not in model().model_dump()
        assert model(**{key: None}).model_dump() == model().model_dump()
        for limit in (64, 512, 1024):
            assert model(**{key: limit}).model_dump()[key] == limit
        for invalid in (63, 1025, 512.0, True, "512"):
            with pytest.raises(ValueError):
                model(**{key: invalid})
    with pytest.raises(ValueError):
        ResourceLimits(pid_limit=640)
    _, resources, _ = fixture(tmp_path)
    original = proposal(resources, request_id="old-deployment")
    assert "pid_limit" not in original["limits"]
    assert proposal(resources, request_id="old-deployment", limits={"pid_limit": None}) == original
    with pytest.raises(ValueError, match="请求ID冲突"):
        proposal(resources, request_id="old-deployment", limits={"pid_limit": 512})
    with pytest.raises(ValueError, match="pid_limit"):
        proposal(resources, root="larger", limits={"pid_limit": 513})


def test_pid_budget_requires_owner_ceiling_and_exact_ordinary_grant(tmp_path):
    infra, resources, _ = fixture(tmp_path)
    server_id = plan()["machine_id"]
    legacy = infra.create({"request_id": "baseline-pids", "plan": plan()})["task"]
    assert resources.check_task(legacy, "launch") is None
    def set_ceiling(limit):
        server = resources.registry.get(server_id)
        resources.registry.policy({"server_id": server_id, "expected_revision": server["revision"],
                                   "policy": {**server["policy"], "max_pid_limit": limit}})
        resources.observe({"server_id": server_id})
    set_ceiling(128)
    with pytest.raises(ValueError, match="pid_limit"):
        resources.check_task(legacy, "launch")
    with pytest.raises(ValueError, match="pid_limit"):
        proposal(resources)
    low = approved(resources, proposal(resources, root="low-budget", limits={"pid_limit": 128}))
    assert resources.check_task(low, "launch")["limits"]["pid_limit"] == 128
    set_ceiling(640)
    with pytest.raises(ValueError, match="版本变化"):
        resources.check_task(low, "launch")
    assert resources.check_task(legacy, "launch") is None
    with pytest.raises(ValueError, match="pid_limit"):
        proposal(resources, limits={"pid_limit": 641})
    value = proposal(resources, limits={"pid_limit": 640})
    task = approved(resources, value)
    grant = resources.check_task(task, "launch")
    assert value["limits"]["pid_limit"] == grant["limits"]["pid_limit"] == 640
    assert resources.execution_limits(task, grant) == grant["limits"]
    task = start(infra, task)
    with pytest.raises(ValueError, match="pid_limit"):
        infra.candidate(task, {"request_id": "pid-bypass", "reason": "通过候选更改部署参数",
                               "serving": {**task["plan"]["serving"], "pid_limit": 641}})


@pytest.mark.parametrize(("phase", "changed"), [("review", None), ("activate", 128), ("launch", None), ("launch", 64)])
def test_changed_or_missing_approved_pid_budget_prevents_execution(tmp_path, phase, changed):
    _, resources, _ = fixture(tmp_path)
    value = proposal(resources, limits={"pid_limit": 512})
    decision = {**target(value), "decision": "allowed-once"}
    if phase != "review":
        resources.decide(decision, owner=True)
    if phase == "launch":
        task = resources.activate(target(value), owner=True)["task"]
        table, key = "resource_grants", task["plan"]["authorization_id"]
    else:
        table, key = "resource_proposals", value["id"]
    with resources.store.db() as db:
        record = json.loads(db.execute(f"SELECT data FROM {table} WHERE id=?", (key,)).fetchone()[0])
        if changed is None:
            del record["limits"]["pid_limit"]
        else:
            record["limits"]["pid_limit"] = changed
        db.execute(f"UPDATE {table} SET data=? WHERE id=?", (json.dumps(record), key))
    if phase == "review":
        with pytest.raises(ValueError, match="摘要不符"):
            resources.decide(decision, owner=True)
    elif phase == "activate":
        with pytest.raises(ValueError, match="摘要不符"):
            resources.activate(target(value), owner=True)
    else:
        with pytest.raises(ValueError, match="配额与获批方案不符"):
            resources.check_task(task, "launch")
        assert resources.check_task(task, "stop") is None


def test_optional_container_cpu_ids_preserve_old_requests_and_validate_exact_ids(tmp_path):
    from pilot_infra.resource_contracts import DeploymentResourceLimits, ResourceLimits

    _, resources, _ = fixture(tmp_path)
    request = {"request_id": "original-cpu-quota", "plan": plan(), "reason": "Review the default CPU quota"}
    original = resources.propose(request, "default-cpus")
    assert original["limits"] == ResourceLimits().model_dump()
    assert resources.propose({**request, "limits": {"cpu_ids": None}}, "default-cpus") == original
    assert resources.propose({**request, "limits": {**original["limits"], "cpu_ids": None}}, "default-cpus") == original
    with pytest.raises(ValueError, match="请求ID冲突"):
        resources.propose({**request, "limits": {**original["limits"], "disk_gib": 6}}, "default-cpus")
    for ids in ([], [0, 0], [-1], [8192], [False], [1.0], ["1"], [0, 1, 2, 3, 4]):
        with pytest.raises(ValueError):
            DeploymentResourceLimits(cpu_ids=ids)
    with pytest.raises(ValueError):
        ResourceLimits(cpu_ids=[1])
    assert DeploymentResourceLimits(cpu_ids=[8191, 0]).model_dump()["cpu_ids"] == [0, 8191]
    with pytest.raises(ValueError, match="缺少完整的 CPU"):
        proposal(resources, limits={"cpu_ids": [1]})


def test_container_cpu_set_is_frozen_and_rechecked_at_review_activation_and_use(tmp_path):
    _, resources, observation = fixture(tmp_path)
    selected = [0, 1, 32, 33]
    node = {"server_id": plan()["machine_id"]}
    def refresh(ids):
        observation["cpu"].update(affinity_cores=len(ids), affinity_ids=ids)
        resources.observe(node)

    refresh(selected)
    assert resources.assessment(node)["cpu"]["affinity_ids"] == selected
    request = {"limits": {"cpu_cores": 4, "cpu_ids": selected[::-1]}, "request_id": "pinned-cpu-lease"}
    value = proposal(resources, **request)
    assert value["limits"]["cpu_ids"] == selected
    assert proposal(resources, request_id=request["request_id"], limits={**request["limits"], "cpu_ids": selected}) == value
    decision = {**target(value), "decision": "allowed-once"}
    refresh([0, 1, 31, 32])
    with pytest.raises(ValueError, match="超出当前观测"):
        resources.decide(decision, owner=True)
    refresh(selected)
    resources.decide(decision, owner=True)
    refresh([0, 1, 31, 32])
    with pytest.raises(ValueError, match="超出当前观测"):
        resources.activate(target(value), owner=True)
    refresh(selected)
    task = resources.activate(target(value), owner=True)["task"]
    resources.clock = lambda: time.time() + 601
    assert resources.check_task(task, "launch")["limits"]["cpu_ids"] == selected
    refresh([0, 1, 31, 32])
    with pytest.raises(ValueError, match="超出当前观测"):
        resources.check_task(task, "launch")
    assert resources.check_task(task, "stop") is None


@pytest.mark.parametrize("available,count", [([0, 0], 2), ([0], 2), ([0, True], 2), ([0, 1], True)])
def test_incomplete_affinity_observation_cannot_authorize_cpu_binding(tmp_path, available, count):
    _, resources, observation = fixture(tmp_path)
    observation["cpu"].update(affinity_cores=count, affinity_ids=available)
    resources.observe({"server_id": plan()["machine_id"]})
    with pytest.raises(ValueError, match="缺少完整的 CPU"):
        proposal(resources, limits={"cpu_ids": [0]})


def test_jit_jobs_are_optional_in_old_plans_and_bound_by_the_reviewed_cpu_allocation(tmp_path):
    from pilot_infra.contracts import ServingConfig

    infra, resources, _ = fixture(tmp_path)
    assert "jit_compile_jobs" not in plan()["serving"]
    for invalid in (True, 1.5, "1", 0, 5):
        with pytest.raises(ValueError):
            ServingConfig(jit_compile_jobs=invalid)
    proposed = plan()
    proposed["serving"]["jit_compile_jobs"] = 2
    with pytest.raises(ValueError, match="JIT"):
        proposal(resources, plan=proposed, limits={"cpu_cores": 1})
    proposed["serving"]["jit_compile_jobs"] = 1
    baseline_task = infra.create({"request_id": "jit-in-baseline", "plan": proposed})["task"]
    with pytest.raises(ValueError, match="JIT"):
        resources.check_task(baseline_task, "candidate", {"serving": {**proposed["serving"], "jit_compile_jobs": 2}})
    task = start(infra, approved(resources, proposal(resources, plan=proposed)))
    baseline = infra.call_tool("status", task["state"]["session_id"], "infra-lead", {})["baseline_candidate"]
    assert baseline["serving"]["jit_compile_jobs"] == 1
    for changed in (None, 2):
        with pytest.raises(ValueError, match="JIT"):
            infra.candidate(task, {**baseline, "serving": {**baseline["serving"], "jit_compile_jobs": changed}})
    assert infra.candidate(task, baseline)["serving"]["jit_compile_jobs"] == 1


@pytest.mark.parametrize("explicit", [False, True])
def test_page_size_is_frozen_for_reviewed_and_baseline_candidates(tmp_path, explicit):
    from pilot_infra.contracts import ServingConfig

    infra, resources, _ = fixture(tmp_path)
    for invalid in (0, 2, 64, True, 1.0, "1"):
        with pytest.raises(ValueError):
            ServingConfig(page_size=invalid)
    assert "page_size" not in ServingConfig(page_size=None).model_dump()
    proposed = plan()
    if explicit:
        proposed["serving"]["page_size"] = 1
    changed = {**proposed["serving"], "page_size": None if explicit else 1}
    original = infra.create({"request_id": "legacy-page-plan", "plan": proposed})["task"]
    with pytest.raises(ValueError, match="page_size"):
        resources.check_task(original, "candidate", {"serving": changed})
    task = start(infra, approved(resources, proposal(resources, plan=proposed)))
    baseline = infra.call_tool("status", task["state"]["session_id"], "infra-lead", {})["baseline_candidate"]
    assert ("page_size" in baseline["serving"]) is explicit
    with pytest.raises(ValueError, match="page_size"):
        infra.candidate(task, {**baseline, "serving": changed})
    candidate = infra.candidate(task, baseline)
    assert candidate["serving"] == task["plan"]["serving"]


def test_reviewed_start_and_resume_offer_one_executable_baseline_for_the_bound_root(tmp_path):
    infra, resources, _ = fixture(tmp_path)
    task = approved(resources, proposal(resources))
    session = task["state"]["session_id"]

    def status():
        return infra.call_tool("status", session, "infra-lead", {})

    def control(action):
        return infra.dispatch("infra-" + action, session, "owner", {
            "request_id": uuid.uuid4().hex, "expected_revision": infra.task(session)["revision"],
        })

    assert "baseline_candidate" not in status()
    control("start")
    template = status()["baseline_candidate"]
    assert template["serving"] == task["plan"]["serving"]
    assert "baseline_candidate" not in infra.call_tool("status", session, "infra-expert", {})
    context = infra.dispatch("infra-context", session, "infra-lead", {})["text"]
    facts = json.loads(context.split(": ", 1)[1])
    assert facts["baseline_candidate"] == template
    assert facts["authority"] == {"valid": True, "kind": "reviewed-proposal"}
    assert facts["current_acceptance"]["current"] is False
    control("pause")
    assert "baseline_candidate" not in status()
    control("resume")
    assert status()["baseline_candidate"] == template
    candidate = infra.call_tool("candidate", session, "infra-lead", template)
    assert candidate["model_asset"] == task["plan"]["model_asset"]
    assert candidate["image_asset"] == task["plan"]["image_asset"]
    assert infra.call_tool("candidate", session, "infra-lead", template)["id"] == candidate["id"]
    assert "baseline_candidate" not in status()
    job = infra.call_tool("launch", session, "infra-lead", {"candidate_id": candidate["id"]})
    assert status()["task"]["state"]["active_job"] == job["job_id"]


def test_changed_image_with_the_same_registration_withdraws_the_baseline_template(tmp_path):
    infra, resources, _ = fixture(tmp_path)
    task = start(infra, approved(resources, proposal(resources)))
    session = task["state"]["session_id"]
    template = infra.call_tool("status", session, "infra-lead", {})["baseline_candidate"]
    path = tmp_path / ".local/infra-assets.json"
    assets = json.loads(path.read_text())
    assets["images"][0]["digest"] = "sha256:" + "f" * 64
    path.write_text(json.dumps(assets))
    status = infra.call_tool("status", session, "infra-lead", {})
    assert not status["authority"]["valid"] and "baseline_candidate" not in status
    with pytest.raises(ValueError, match="已变化"):
        infra.call_tool("candidate", session, "infra-lead", template)


def test_model_resource_catalog_omits_connection_and_docker_configuration(tmp_path):
    _, resources, _ = fixture(tmp_path)
    resources.registry.save({
        "request_id": "private-connection-fixture", "server_id": "private-node",
        "label": "Private node", "enabled": True,
        "connection": {"transport": "ssh", "target": {
            "host": "private-host.invalid", "username": "private-user", "auth": "agent"},
            "prerequisite": "private-prerequisite"},
    })
    owner = resources.catalog(owner=True)
    model = resources.catalog("model-session", owner=False)
    original = next(row for row in owner["servers"] if row["id"] == "private-node")
    projected = next(row for row in model["servers"] if row["id"] == "private-node")
    assert original["connection"]["target"]["host"] == "private-host.invalid"
    assert "connection" not in projected and "docker" not in projected
    assert "distributed_networks" not in projected["policy"]
    encoded = json.dumps(model)
    assert all(secret not in encoded for secret in ("private-host.invalid", "private-user", "private-prerequisite"))


def test_observation_all_devices_does_not_grant_other_cards(tmp_path):
    infra, r, _ = fixture(tmp_path)
    analysis = r.assessment({"server_id": "a100-server", "model_asset": "fixture"})
    assert len(analysis["devices"]) == 8 and analysis["suggested_gpu_ids"] == [7]
    assert analysis["devices"][0]["processes"][0]["owner"] == "other-user"
    with pytest.raises(ValueError, match="可审批"):
        proposal(r, plan=plan(gpu_ids=[0]))
    assert not infra.store.list()


def test_selected_gpu_drivers_hold_through_assessment_approval_and_launch(tmp_path, monkeypatch):
    from tests.test_pilot_infra import FakeEngine

    infra, resources, observation = fixture(tmp_path)
    path = tmp_path / ".local/infra-assets.json"
    catalog = json.loads(path.read_text())
    image = catalog["images"][0]
    image["stack_recipe"] = {"minimum_driver": "535.1.0", "attention_backends": ["triton", "torch_native"]}
    path.write_text(json.dumps(catalog))
    server = resources.registry.get("a100-server")
    resources.registry.policy({"server_id": server["id"], "expected_revision": server["revision"],
                               "policy": {**server["policy"], "approvable_gpu_ids": [2, 4, 6]}})
    for gpu in observation["gpus"]:
        gpu["driver"] = "535.0"
    observation["gpus"][2].update(driver="535.1", free_mib=60000)
    observation["gpus"][4].update(name="another model", driver="540", total_mib=73728, free_mib=59000)
    def refresh():
        resources.observe({"server_id": server["id"]})
    refresh()
    advice = resources.assessment({"server_id": server["id"], "model_asset": "fixture"})
    assert advice["recommendation_ready"] and advice["suggested_gpu_ids"] == [2]
    with pytest.raises(ValueError, match="驱动"):
        proposal(resources, plan=plan(gpu_ids=[2, 6]))
    value = proposal(resources, plan=plan(gpu_ids=[2, 4]))
    observation["gpus"][4]["driver"] = None
    refresh()
    with pytest.raises(ValueError, match="驱动"):
        resources.decide({**target(value), "decision": "allowed-once"}, owner=True)
    observation["gpus"][4]["driver"] = "540"
    refresh()
    task = start(infra, approved(resources, value))
    candidate = infra.candidate(task, {"request_id": "select-ranks", "serving": task["plan"]["serving"], "reason": "review selected cards"})
    job = infra.submit(task, "launch", candidate["id"])
    observation["gpus"][4]["driver"] = "535.0"
    monkeypatch.setattr(ResourceTransport, "observe", lambda self, _: observation)
    class Engine(FakeEngine):
        def launch(self, cancelled):
            pytest.fail("Changed rank reached launch")
    Engine.image = image
    result = run(tmp_path, job["job_id"], Engine)
    assert not result["passed"] and "驱动" in str(result)


def test_capacity_recommendation_stays_within_policy_and_reports_whole_host_pressure(tmp_path):
    _, resources, observation = fixture(tmp_path)
    observation['disks'].append({'mount': '/tmp', 'total_bytes': 1000, 'available_bytes': 1})
    resources.observe({'server_id': 'a100-server'})
    result = resources.assessment({'server_id': 'a100-server', 'model_asset': 'fixture', 'context_length': 2048, 'concurrency': 2})
    assert result['recommendation_ready']
    assert result['suggested_gpu_ids'] == [7]
    assert result['suggested_limits']['cpu_cores'] <= result['policy']['max_cpu_cores']
    assert result['suggested_limits']['memory_gib'] <= result['policy']['max_memory_gib']
    assert result['suggested_serving']['context_length'] == 2048
    assert result['health_findings'][0]['scope'] == '/tmp'
    observation['gpus'][7]['free_mib'] = None
    resources.observe({'server_id': 'a100-server'})
    assert not resources.assessment({'server_id': 'a100-server', 'model_asset': 'fixture'})['recommendation_ready']


def test_hybrid_attention_does_not_turn_unknown_extra_state_into_capacity_approval(tmp_path):
    from pilot_infra.resource_assessment import model_requirements

    directory = tmp_path / "hybrid"
    directory.mkdir()
    (directory / "model.safetensors").write_bytes(b"fixture")
    (directory / "config.json").write_text(json.dumps({"model_type": "hybrid", "num_hidden_layers": 4,
        "num_key_value_heads": 2, "hidden_size": 64, "num_attention_heads": 4, "text_config": {
        "num_hidden_layers": 4, "num_key_value_heads": 2, "hidden_size": 64,
        "num_attention_heads": 4, "layer_types": ["linear_attention", "full_attention"]}}))
    result = model_requirements({"path": str(directory)}, 1024, 1)
    assert result["known"] is False and result["minimum_gpu_gib"] is None and "额外状态" in result["reason"]
    (directory / "config.json").write_text("[]")
    assert model_requirements({"path": str(directory)}, 1024, 1)["known"] is False


def _sglang_capacity_case(*, weight_gib=8, gpu_gib=24, count=1, fraction=0.6,
                          kv_heads=2, context=512, concurrency=1):
    model = {"server_id": "node", "path": "/model", "manifest": {
        "config": {"num_hidden_layers": 32, "num_key_value_heads": kv_heads, "hidden_size": 1024,
                   "num_attention_heads": 8, "head_dim": 128},
        "files": [{"path": "model.safetensors", "bytes": weight_gib * 1024**3}]}}
    gpu = {"platform": "cuda", "total_mib": gpu_gib * 1024, "free_mib": gpu_gib * 1024}
    observation = {"gpus": [{**gpu, "index": index} for index in range(count)],
                   "cpu": {"affinity_cores": 8}, "memory": {"available_bytes": 16 * 1024**3},
                   "disks": [{"mount": "/data", "available_bytes": 16 * 1024**3}]}
    plan = {"gpu_ids": list(range(count)), "serving": {"context_length": context, "mem_fraction_static": fraction},
            "workload": {"concurrency": [concurrency]}}
    limits = {"cpu_cores": 2, "memory_gib": 2, "disk_gib": 2}
    return observation, plan, limits, model


def test_hybrid_kv_geometry_is_partial_and_not_a_deployment_estimate():
    from pilot_infra.resource_assessment import model_requirements

    _, _, _, model = _sglang_capacity_case()
    geometry = dict(num_hidden_layers=60, num_attention_heads=32, num_key_value_heads=2,
                    hidden_size=4096, head_dim=256, layer_types=45 * ["linear_attention"] + 15 * ["full_attention"])
    model["manifest"]["config"] = {"text_config": geometry}
    result = model_requirements(model, 262144, 4)
    assert result["attention_geometry"] == {"full_attention_layers": 15, "linear_attention_layers": 45,
                                            "full_attention_kv_bytes_per_token_fp16": 30720}
    assert not result["known"] and result["kv_bytes"] is None and result["minimum_gpu_gib"] is None
    geometry["layer_types"].pop()
    assert "attention_geometry" not in model_requirements(model, 262144, 1)


def test_latent_cache_and_ambiguous_head_dimensions_do_not_use_dense_kv_formula():
    from pilot_infra.resource_assessment import model_requirements

    _, _, _, model = _sglang_capacity_case()
    config = model["manifest"]["config"]
    config["kv_lora_rank"] = 512
    result = model_requirements(model, 512, 1)
    assert not result["known"] and "MLA" in result["reason"]
    del config["kv_lora_rank"], config["head_dim"]
    config["hidden_size"] += 1
    assert not model_requirements(model, 512, 1)["known"]


@pytest.mark.parametrize("variant", ["text_only", "nested_only", "vision", "conflict", "separate_kv"])
def test_registered_text_geometry_is_separate_from_the_whole_model_budget(variant):
    from pilot_infra.resource_assessment import model_requirements

    _, _, _, model = _sglang_capacity_case()
    config = model["manifest"]["config"]
    nested = dict(config)
    if variant == "nested_only":
        config.clear()
    config["text_config"] = nested
    if variant == "vision":
        config["vision_config"] = {"hidden_size": 512}
    elif variant == "conflict":
        config["num_hidden_layers"] *= 2
    elif variant == "separate_kv":
        nested["v_head_dim"] = 96
    result = model_requirements(model, 512, 2)
    expected_kv = 2 * 32 * 2 * 128 * 2 * 512 * 2
    if variant == "text_only":
        assert result["known"] and result["kv_bytes"] == expected_kv and result["minimum_gpu_gib"] > 0
    else:
        assert not result["known"] and result["kv_bytes"] is None and result["minimum_gpu_gib"] is None
        assert result.get("text_kv_bytes_at_load_fp16") == (None if variant == "separate_kv" else expected_kv)


def test_engine_memory_budgets_include_weights_once_and_use_their_own_denominator():
    from pilot_infra.resource_assessment import check_capacity

    observation, plan, limits, model = _sglang_capacity_case()
    observation["gpus"][0]["free_mib"] = 18 * 1024
    assert check_capacity(observation, plan, limits, model, "/data/pilot", "sglang")["known"]
    assert check_capacity(observation, plan, limits, model, "/data/pilot", "vllm")["known"]
    plan["serving"]["mem_fraction_static"] = 0.25
    with pytest.raises(ValueError, match="vLLM 实例预算不足"):
        check_capacity(observation, plan, limits, model, "/data/pilot", "vllm")
    plan["serving"]["mem_fraction_static"] = 0.6
    observation["gpus"][0]["free_mib"] = 13 * 1024
    with pytest.raises(ValueError, match="可用显存不足"):
        check_capacity(observation, plan, limits, model, "/data/pilot", "vllm")


@pytest.mark.parametrize(("query_heads", "kv_heads"), [(6, 2), (12, 3)])
def test_sglang_estimate_rejects_attention_heads_that_do_not_fit_the_tp_group(query_heads, kv_heads):
    from pilot_infra.resource_assessment import check_capacity

    observation, plan, limits, model = _sglang_capacity_case(count=4, kv_heads=kv_heads)
    model["manifest"]["config"]["num_attention_heads"] = query_heads
    with pytest.raises(ValueError, match="查询头或 KV 头"):
        check_capacity(observation, plan, limits, model, "/data/pilot", "sglang")


def test_sglang_rejects_too_small_static_budget_or_dynamic_headroom():
    from pilot_infra.resource_assessment import check_capacity

    observation, plan, limits, model = _sglang_capacity_case(fraction=0.25)
    with pytest.raises(ValueError, match="静态显存预算不足"):
        check_capacity(observation, plan, limits, model, "/data/pilot", "sglang")
    plan["serving"]["mem_fraction_static"] = 0.95
    with pytest.raises(ValueError, match="动态显存余量不足"):
        check_capacity(observation, plan, limits, model, "/data/pilot", "sglang")


def test_resource_proposal_uses_the_selected_sglang_static_budget(tmp_path, monkeypatch):
    infra, resources, _ = fixture(tmp_path)
    _, _, _, model = _sglang_capacity_case()
    monkeypatch.setattr(resources, "snapshot_assets", lambda _: {"model": model, "image": {"engine": "sglang"}})
    value = plan()
    value["serving"]["mem_fraction_static"] = 0.05
    with pytest.raises(ValueError, match="静态显存预算不足"):
        proposal(resources, plan=value)
    assert not infra.store.list()


@pytest.mark.parametrize("fraction", [True, 0, 1, -0.1, float("nan")])
def test_sglang_rejects_invalid_static_fraction(fraction):
    from pilot_infra.resource_assessment import check_capacity

    observation, plan, limits, model = _sglang_capacity_case(fraction=fraction)
    with pytest.raises(ValueError, match="比例无效"):
        check_capacity(observation, plan, limits, model, "/data/pilot", "sglang")


def test_sglang_counts_replicated_kv_heads_on_each_device():
    from pilot_infra.resource_assessment import check_capacity

    observation, plan, limits, model = _sglang_capacity_case(weight_gib=4, gpu_gib=8, count=4,
        fraction=0.25, kv_heads=1, context=65536, concurrency=2)
    with pytest.raises(ValueError, match="静态显存预算不足"):
        check_capacity(observation, plan, limits, model, "/data/pilot", "sglang")


def test_dp_attention_does_not_shard_a_requests_kv_across_other_dp_groups():
    from pilot_infra.resource_assessment import check_capacity

    observation, plan, limits, model = _sglang_capacity_case(weight_gib=4, gpu_gib=8, count=4,
        fraction=0.55, kv_heads=4, context=65536, concurrency=2)
    assert check_capacity(observation, plan, limits, model, "/data/pilot", "sglang")["known"]
    with pytest.raises(ValueError, match="静态显存预算不足"):
        check_capacity(observation, plan, limits, model, "/data/pilot", "sglang", attention_tp_size=2)
    for invalid in (True, 0, 3, 8):
        with pytest.raises(ValueError, match="整除"):
            check_capacity(observation, plan, limits, model, "/data/pilot", "sglang", attention_tp_size=invalid)


def test_sglang_recommendation_accounts_for_weight_inside_static_budget():
    from pilot_infra.resource_assessment import assess, check_capacity

    observation, plan, limits, model = _sglang_capacity_case(weight_gib=6)
    observation.update(id="fixture-observation", gpu_processes_known=True, gpu_processes=[],
                       accelerator_platform="cuda")
    observation["gpus"][0]["uuid"] = "gpu-0"
    server = {"id": "node", "enabled": True, "connection": {"transport": "ssh"},
              "policy": {"mode": "review", "approvable_gpu_ids": [0], "operations": ["inference", "containers"],
                         "max_cpu_cores": 8, "max_memory_gib": 8, "max_disk_gib": 8, "max_duration_seconds": 3600}}
    model["id"] = "model"
    assets = {"models": [model], "images": [{"id": "image", "server_id": "node",
               "engine": "sglang", "platform": "cuda"}]}
    recommendation = assess(server, observation, assets, model_id="model", context=512, concurrency=1, root="/data/pilot")
    assert recommendation["recommendation_ready"]
    fraction = recommendation["suggested_serving"]["mem_fraction_static"]
    assert 0.18 < fraction <= 0.6
    plan["serving"]["mem_fraction_static"] = fraction
    assert check_capacity(observation, plan, limits, model, "/data/pilot", "sglang")["known"]
    large = {**observation, "gpus": [{**observation["gpus"][0], "total_mib": 256 * 1024, "free_mib": 256 * 1024}]}
    for limit in (0.05, 0.12):
        restricted = {**server, "policy": {**server["policy"], "max_deployment_memory_fraction": limit}}
        lower = assess(restricted, large, assets, model_id="model", context=512, concurrency=1, root="/data/pilot")
        assert lower["recommendation_ready"] and lower["suggested_serving"]["mem_fraction_static"] == limit
        assert check_capacity(large, {**plan, "serving": lower["suggested_serving"]}, limits, model, "/data/pilot", "sglang")["known"]
    assets["images"].append({"id": "vllm", "server_id": "node", "engine": "vllm", "platform": "cuda"})
    mixed = assess(server, observation, assets, model_id="model", context=512, concurrency=1, root="/data/pilot")
    assert mixed["recommendation_ready"]
    plan["serving"]["mem_fraction_static"] = mixed["suggested_serving"]["mem_fraction_static"]
    assert check_capacity(observation, plan, limits, model, "/data/pilot", "sglang")["known"]
    assert check_capacity(observation, plan, limits, model, "/data/pilot", "vllm")["known"]
    assets["images"] = [{"id": "sglang-nvidia", "server_id": "node", "engine": "sglang"}]
    for platform in ("cuda", "unknown"):
        observation["accelerator_platform"] = platform
        unknown = assess(server, observation, assets, model_id="model", context=512, concurrency=1, root="/data/pilot")
        assert unknown["engines"][0]["platform"] == "unknown"
        assert not unknown["engines"][0]["compatible"] and not unknown["recommendation_ready"]


@pytest.mark.parametrize("engine", ["sglang", "vllm"])
@pytest.mark.parametrize("approved_first", [False, True])
def test_old_capacity_review_cannot_authorize_new_execution(tmp_path, monkeypatch, approved_first, engine):
    _, resources, _ = fixture(tmp_path)
    snapshot = resources.snapshot_assets
    def frozen(plan):
        assets = snapshot(plan)
        assets["image"]["engine"] = engine
        return assets
    monkeypatch.setattr(resources, "snapshot_assets", frozen)
    value = proposal(resources)
    if approved_first:
        resources.decide({**target(value), "decision": "allowed-once"}, owner=True)
    with resources.store.db() as db:
        row = db.execute("SELECT data FROM resource_proposals WHERE id=?", (value["id"],)).fetchone()
        old = json.loads(row[0])
        old.pop("capacity_rule")
        db.execute("UPDATE resource_proposals SET data=? WHERE id=?", (json.dumps(old), value["id"]))
    with pytest.raises(ValueError, match="容量预检规则已变化"):
        if approved_first:
            resources.activate(target(value), owner=True)
        else:
            resources.decide({**target(value), "decision": "allowed-once"}, owner=True)
    assert not resources.infra.store.list()


def test_stale_observation_cannot_be_used_as_an_actionable_recommendation(tmp_path):
    _, resources, _ = fixture(tmp_path)
    resources.clock = lambda: time.time() + 601
    result = resources.assessment({"server_id": "a100-server", "model_asset": "fixture"})
    assert not result["recommendation_ready"]
    assert any("观测已过期" in item for item in result["limitations"])


def test_task_entry_readiness_respects_container_and_inference_permissions(tmp_path):
    infra, resources, _ = fixture(tmp_path)
    assert infra.assets.read()["ready"]
    server = resources.registry.get("a100-server")
    resources.registry.policy({"server_id": server["id"], "expected_revision": server["revision"],
                               "policy": {**server["policy"], "operations": ["inference"]}})
    assert not infra.assets.read()["ready"]
    server = resources.registry.get("a100-server")
    resources.registry.policy({"server_id": server["id"], "expected_revision": server["revision"],
                               "policy": {**server["policy"], "operations": ["inference", "containers"]}})
    assert infra.assets.read()["ready"]


def test_occupied_approved_device_is_rejected_for_exclusive_proposal(tmp_path):
    _, resources, observation = fixture(tmp_path)
    observation["gpu_processes"].append({"gpu_uuid": "gpu-7", "pid": 66, "owner": "other"})
    resources.observe({"server_id": "a100-server"})
    with pytest.raises(ValueError, match="已有业务占用"):
        proposal(resources)


def test_unknown_gpu_occupancy_never_becomes_a_free_device_or_proposal(tmp_path):
    _, resources, observation = fixture(tmp_path)
    observation["gpu_processes"] = []
    observation["gpu_processes_known"] = False
    resources.observe({"server_id": "a100-server"})
    result = resources.assessment({"server_id": "a100-server", "model_asset": "fixture"})
    assert not result["recommendation_ready"] and not result["suggested_gpu_ids"]
    assert any("占用未知" in item for item in result["limitations"])
    with pytest.raises(ValueError, match="占用未知"):
        proposal(resources)


@pytest.mark.parametrize("decision", ["rejected", "cancelled", "unavailable"])
def test_only_allowed_once_grants(tmp_path, decision):
    infra, r, _ = fixture(tmp_path)
    p = proposal(r)
    assert r.decide({**target(p), "decision": decision}, owner=True)["status"] == "denied"
    with pytest.raises(ValueError, match="未获"):
        r.activate(target(p), owner=True)
    with pytest.raises(ValueError, match="不能覆盖"):
        r.decide({**target(p), "decision": "allowed-once"}, owner=True)
    assert not infra.store.list()


def test_exact_authorization_is_idempotent_and_never_starts(tmp_path):
    infra, r, _ = fixture(tmp_path)
    p = proposal(r)
    with pytest.raises(ValueError, match="其他会话"):
        r.proposal(target(p), "different-root")
    with pytest.raises(ValueError, match="摘要"):
        r.decide({**target(p), "expected_digest": "0" * 64, "decision": "allowed-once"}, owner=True)
    t = approved(r, p)
    assert r.activate(target(p), owner=True)["task"]["id"] == t["id"]
    assert len(infra.store.list()) == 1 and t["state"]["status"] == "draft"
    assert t["state"]["session_id"] == "native-root" and not t["state"]["active_job"]
    assert r.check_task(t, "launch")["task_id"] == t["id"]
    forged = copy.deepcopy(t)
    forged["state"]["session_id"] = "other-session"
    with pytest.raises(ValueError, match="会话"):
        r.check_task(forged, "launch")
    with pytest.raises(ValueError, match="created only"):
        infra.create({"request_id": uuid.uuid4().hex, "plan": t["plan"]})
    stripped = {**t["plan"], "authorization_id": None}
    with pytest.raises(ValueError, match="移除授权"):
        infra.dispatch("infra-revise", t["state"]["session_id"], "owner", {"request_id": "strip-grant", "expected_revision": t["revision"], "plan": stripped})


def test_concurrent_activation_has_one_task_and_one_grant(tmp_path):
    infra, r, _ = fixture(tmp_path)
    p = proposal(r)
    r.decide({**target(p), "decision": "allowed-once"}, owner=True)
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(lambda _: r.activate(target(p), owner=True), range(2)))
    assert results[0]["task"]["id"] == results[1]["task"]["id"]
    with infra.store.db() as db:
        assert db.execute("SELECT count(*) FROM resource_grants").fetchone()[0] == 1


@pytest.mark.parametrize("change", ["expiry", "revoke", "policy", "assets", "plan"])
def test_invalid_authority_blocks_start_but_allows_cleanup(tmp_path, change):
    infra, r, _ = fixture(tmp_path)
    t = approved(r, proposal(r))
    if change == "expiry":
        r.clock = lambda: time.time() + 3600
    elif change == "revoke":
        r.revoke({"grant_id": t["plan"]["authorization_id"]})
    elif change == "policy":
        s = r.registry.get("a100-server")
        r.registry.policy(
            {
                "server_id": s["id"],
                "expected_revision": s["revision"],
                "policy": {**s["policy"], "mode": "observe"},
            }
        )
    elif change == "assets":
        path = tmp_path / ".local/infra-assets.json"
        assets = json.loads(path.read_text())
        assets["images"][0]["digest"] = "sha256:" + "f" * 64
        path.write_text(json.dumps(assets))
    else:
        t["plan"]["gpu_ids"] = [0]
    with pytest.raises(ValueError):
        r.check_task(t, "launch")
    assert r.check_task(t, "stop") is None
    if change != "plan":
        with pytest.raises(ValueError):
            start(infra, t)


def test_unknown_or_insufficient_capacity_and_stale_snapshot_fail_closed(tmp_path):
    _, r, observation = fixture(tmp_path)
    observation["gpus"][7]["free_mib"] = None
    r.observe({"server_id": "a100-server"})
    with pytest.raises(ValueError, match="未知"):
        proposal(r)
    observation["gpus"][7]["free_mib"] = 100
    r.observe({"server_id": "a100-server"})
    with pytest.raises(ValueError, match="不足"):
        proposal(r)
    observation["gpus"][7]["free_mib"] = 70000
    r.observe({"server_id": "a100-server"})
    r.clock = lambda: time.time() + 601
    with pytest.raises(ValueError, match="过期"):
        proposal(r)


@pytest.mark.parametrize("change", ["busy", "low_memory", "replaced_gpu", "replaced_node", "another_gpu"])
@pytest.mark.parametrize("approved_first", [False, True])
def test_review_and_activation_use_the_latest_observation_without_rebinding(tmp_path, change, approved_first):
    infra, resources, observation = fixture(tmp_path)
    scope = target(proposal(resources))
    decision = {**scope, "decision": "allowed-once"}
    if approved_first:
        resources.decide(decision, owner=True)
    if change == "busy":
        observation["gpu_processes"].append({"gpu_uuid": "gpu-7", "pid": 72})
    elif change == "low_memory":
        observation["gpus"][7]["free_mib"] = 100
    elif change == "replaced_gpu":
        observation["gpus"][7]["uuid"] = "new-physical-card"
    elif change == "replaced_node":
        observation["identity"]["machine_fingerprint"] = "b" * 64
    else:
        observation["gpus"][1]["free_mib"] = 100
    resources.observe({"server_id": "a100-server"})
    if change == "another_gpu":
        resources.decide(decision, owner=True)
        assert resources.activate(scope, owner=True)["task"]["id"]
    else:
        with pytest.raises(ValueError, match="占用|不足|物理设备已变化"):
            if approved_first:
                resources.activate(scope, owner=True)
            else:
                resources.decide(decision, owner=True)
        assert not infra.store.list()


def test_policy_expansion_is_not_execution_permission(tmp_path):
    infra, r, observation = fixture(tmp_path)
    server = r.registry.get("a100-server")
    r.registry.policy(
        {
            "server_id": server["id"],
            "expected_revision": server["revision"],
            "policy": {**server["policy"], "approvable_gpu_ids": [0, 7]},
        }
    )
    assert infra.assets.read()["machines"][0]["allowed_gpu_ids"] == [7]
    with pytest.raises(ValueError, match="quota"):
        infra.create({"request_id": uuid.uuid4().hex, "plan": plan(gpu_ids=[0])})
    observation["gpu_processes"] = []
    r.observe({"server_id": "a100-server"})
    t = approved(r, proposal(r, plan=plan(gpu_ids=[0])))
    assert r.check_task(t, "launch") and t["plan"]["gpu_ids"] == [0]


def test_owner_only_policy_secrets_and_decisions(tmp_path):
    infra, r, _ = fixture(tmp_path)
    for endpoint in (
        "resource-save",
        "resource-policy",
        "resource-secret",
        "resource-trust",
        "resource-decision",
        "resource-revoke",
    ):
        with pytest.raises(ValueError, match="所有者"):
            r.dispatch(endpoint, "native-root", "infra-lead", {})
    with pytest.raises(ValueError, match="审批桥"):
        r.dispatch("resource-native-decision", "native-root", "infra-lead", {})
    with pytest.raises(ValueError):
        ResourceProposal.model_validate(
            {"request_id": "test-proposal", "plan": plan(), "reason": "测试审批", "approved": True}
        )


def test_worker_rechecks_revoke_after_queue_and_settles_without_engine(tmp_path, monkeypatch):
    infra, r, _ = fixture(tmp_path)
    t = start(infra, approved(r, proposal(r)))
    candidate = infra.candidate(
        t,
        {
            "request_id": "reviewed-candidate",
            "serving": t["plan"]["serving"],
            "reason": "冻结获批方案",
        },
    )
    job = infra.submit(t, "launch", candidate["id"])
    r.revoke({"grant_id": t["plan"]["authorization_id"]})
    made = []
    result = run(tmp_path, job["job_id"], engine_factory=lambda *args: made.append(args))
    assert not made and not result["passed"]
    assert infra.store.operation(job["job_id"])["status"] == "failed"
    assert infra.store.get(t["id"])["state"]["active_job"] is None


@pytest.mark.parametrize("invalid", ["expiry", "revoke"])
def test_unattended_completed_service_gets_one_cleanup_job(tmp_path, invalid):
    infra, resources, _ = fixture(tmp_path)
    task = start(infra, approved(resources, proposal(resources)))
    candidate = infra.candidate(task, {"request_id": "lease-candidate", "serving": task["plan"]["serving"], "reason": "测试闲置服务到期清理"})
    infra.store.update(task["id"], status="completed", service_candidate=candidate["id"])
    if invalid == "expiry":
        resources.clock = lambda: time.time() + 3600
    else:
        resources.revoke({"grant_id": task["plan"]["authorization_id"]})
    first = infra.reconcile_authority()["tasks"]
    assert first[0]["status"] == "cleanup_submitted"
    operation = infra.store.operation(first[0]["job_id"])
    assert operation["action"] == "stop"
    infra.reconcile_authority()
    with infra.store.db() as db:
        assert db.execute("SELECT count(*) FROM operations").fetchone()[0] == 1
    # Failed cleanup requires owner review, not timer retries.
    infra.store.operation(operation["id"], "failed", error="identity requires review")
    again = infra.reconcile_authority()["tasks"]
    assert again[0]["status"] == "cleanup_requires_review"
    with infra.store.db() as db:
        assert db.execute("SELECT count(*) FROM operations").fetchone()[0] == 1


def test_valid_lease_keeps_service_and_unknown_job_never_replays(tmp_path):
    infra, resources, _ = fixture(tmp_path)
    task = start(infra, approved(resources, proposal(resources)))
    candidate = infra.candidate(task, {"request_id": "unknown-candidate", "serving": task["plan"]["serving"], "reason": "验证未知操作不能重放"})
    infra.store.update(task["id"], status="completed", service_candidate=candidate["id"])
    assert not infra.reconcile_authority()["tasks"]
    job = infra.submit(task, "stop", candidate["id"])
    infra.store.operation(job["job_id"], "unknown")
    resources.revoke({"grant_id": task["plan"]["authorization_id"]})
    assert infra.reconcile_authority()["tasks"][0]["status"] == "awaiting_worker_or_recovery"
    assert infra.store.operation(job["job_id"])["status"] == "unknown"


def test_revoked_cleanup_race_and_pre_dispatch_retry_are_bound_to_the_original_service(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    infra, resources, _ = fixture(tmp_path)
    task = start(infra, approved(resources, proposal(resources)))
    candidate = infra.candidate(task, {"request_id": "cleanup-recovery", "serving": task["plan"]["serving"], "reason": "验证授权到期和启动失败的恢复"})
    infra.store.update(task["id"], status="completed", service_candidate=candidate["id"])
    resources.revoke({"grant_id": task["plan"]["authorization_id"]})
    def unavailable(_task, job):
        infra.store.fail_worker_start(job, "spawn")
        raise OSError("fixture spawn failure")
    with monkeypatch.context() as patch:
        patch.setattr(infra, "start_worker", unavailable)
        with ThreadPoolExecutor(2) as pool:
            list(pool.map(lambda _: infra.reconcile_authority(), range(2)))
    first, = infra.store.operations(task["id"])
    assert first["data"]["dispatch_state"] == "not_started"
    assert infra.reconcile_authority()["tasks"][0]["status"] == "cleanup_retry_pending"
    with infra.store.db() as db:
        db.execute("UPDATE operations SET data=json_set(data,'$.ended_epoch',0) WHERE id=?", (first["id"],))
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(lambda _: infra.reconcile_authority(), range(2)))
    _, retry = infra.store.operations(task["id"])
    assert retry["action"] == "stop" and retry["data"]["candidate_id"] == candidate["id"]
    saved = infra.store.get(task["id"])["state"]
    assert saved["active_job"] == saved["authority_cleanup_job"] == retry["id"]


def test_ssh_unknown_fingerprint_never_submits_credentials(tmp_path, monkeypatch):
    key = paramiko.RSAKey.generate(1024)
    auth = []

    class Transport:
        def __init__(self, _):
            pass

        def close(self):
            pass

        def start_client(self, timeout):
            pass

        def get_remote_server_key(self):
            return key

        def auth_password(self, *args):
            auth.append(args)

    monkeypatch.setattr(
        "pilot_infra.resource_transport.socket.create_connection",
        lambda *args, **kw: SimpleNamespace(close=lambda: None),
    )
    monkeypatch.setattr("pilot_infra.resource_transport.paramiko.Transport", Transport)
    transport = ResourceTransport(tmp_path)
    server = {
        "connection": {
            "transport": "ssh",
            "jumps": [],
            "target": {
                "host": "fixture",
                "port": 22,
                "username": "owner",
                "auth": "password",
                "credential_ref": None,
                "fingerprint": None,
            },
        }
    }
    with pytest.raises(ConnectionFailure) as error:
        with transport.connect(server):
            pass
    assert error.value.result["fingerprint"] == fingerprint(key) and not auth


def test_vault_catalog_has_no_secret_and_fixed_probe_is_self_contained(tmp_path):
    vault = ResourceVault(tmp_path)
    stored = vault.put(
        {"label": "test credential", "kind": "password", "value": "private-fixture-password"}
    )
    assert vault.get(stored["credential_ref"], "password") == "private-fixture-password"
    assert "private-fixture-password" not in json.dumps(vault.catalog())
    assert (
        "private-fixture-password"
        not in next((tmp_path / ".local/resources/secrets").glob("*.json")).read_text()
    )
    compile(probe_program(), "probe", "exec")
