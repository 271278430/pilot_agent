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


def test_sglang_static_fraction_includes_weight_and_kv_without_double_counting():
    from pilot_infra.resource_assessment import check_capacity

    observation, plan, limits, model = _sglang_capacity_case()
    assert check_capacity(observation, plan, limits, model, "/data/pilot", "sglang")["known"]
    # Do not apply the newly verified semantics to other engines implicitly.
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


@pytest.mark.parametrize("approved_first", [False, True])
def test_old_sglang_capacity_review_cannot_authorize_new_execution(tmp_path, approved_first):
    _, resources, _ = fixture(tmp_path)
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
