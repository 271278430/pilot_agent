"""Permission, frozen checks and recovery failures cannot become business success."""

import copy
import json

import pytest

from pilot_infra.build_contracts import RecipeSave
from pilot_infra.build_validation import build_validation
from pilot_infra.network_service import NetworkPlan, NetworkService
from pilot_infra.node_authority import require_operation
from pilot_infra.resource_contracts import Authority, DockerAccess
from tests.test_build_validation import evidence


def test_legacy_permissions_do_not_implicitly_enable_network_or_profiling():
    server = {"enabled": True, "policy": Authority(mode="review").model_dump()}
    require_operation(server, "software")
    for name in ["network", "profiling"]:
        with pytest.raises(ValueError):
            require_operation(server, name)
    server["policy"]["operations"] = ["network"]
    require_operation(server, "network")
    with pytest.raises(ValueError):
        require_operation(server, "software")


def test_serving_respects_both_operation_switches_for_baseline_and_review(tmp_path):
    from tests.test_resource_authority import fixture, plan

    infra, resources, _ = fixture(tmp_path)
    task = infra.create({"request_id": "baseline-permission", "plan": plan()})["task"]
    limits = {"cpu_cores": 1, "memory_gib": 2, "disk_gib": 1, "duration_seconds": 600}
    for operations, missing in [(["inference"], "containers"), (["containers"], "inference")]:
        server = resources.registry.get("a100-server")
        server = resources.registry.policy(
            {"server_id": server["id"], "expected_revision": server["revision"],
             "policy": {**server["policy"], "operations": operations}}
        )
        with pytest.raises(ValueError, match=missing):
            resources.within_policy(server, task["plan"], limits)
        with pytest.raises(ValueError, match=missing):
            resources.check_task(task, "launch")
        assert resources.check_task(task, "stop") is None
    server = resources.registry.get("a100-server")
    resources.registry.policy(
        {"server_id": server["id"], "expected_revision": server["revision"],
         "policy": {**server["policy"], "operations": ["containers", "inference"]}}
    )
    assert resources.check_task(task, "launch") is None


def test_node_readiness_includes_serving_operation_permissions():
    import hashlib
    import time
    from pathlib import Path
    from types import SimpleNamespace

    from pilot_infra import fleet_worker
    from pilot_infra.asset_service import AssetService
    from pilot_infra.resource_registry import ResourceRegistry

    server = {
        "id": "node", "enabled": True, "revision": 1, "connection": {"transport": "local"},
        "last_node_check": {"server_revision": 1, "ready": True, "received_at": time.time(), "node_identity": "fixture-node",
                            "paths": {"root": {"ready": True, "path": "/data/pilot-node", "device": 42},
                                      "asset_root": {"ready": True, "path": "/data/pilot-node/assets", "device": 42}}},
        "policy": Authority(mode="review", approvable_gpu_ids=[0], operations=["inference"]).model_dump(),
    }
    service = object.__new__(AssetService)
    service.registry = SimpleNamespace(catalog=lambda: [server], operator_registration_supported=ResourceRegistry.operator_registration_supported)
    service.rows = lambda _: [{"server_id": "node", "status": "ready", "kind": k} for k in ("model", "image")]
    executor = {"server_id": "node", "server_revision": 1, "enabled": True, "node_identity": "fixture-node",
                "root": "/data/pilot-node", "asset_root": "/data/pilot-node/assets", "storage_devices": {"root": 42, "asset_root": 42}}
    service.executors = lambda: [executor]
    readiness = service.node_readiness()[0]
    assert not readiness["deployment_registered"]
    assert "尚未允许本任务容器" in readiness["reasons"]
    server["policy"]["operations"] = ["inference", "containers"]
    assert service.node_readiness()[0]["deployment_registered"]
    server["connection"]["transport"] = "ssh"
    assert not service.node_readiness()[0]["deployment_registered"]
    assert any("版本需更新" in item for item in service.node_readiness()[0]["reasons"])
    executor["probe"] = {"worker_sha256": hashlib.sha256(Path(fleet_worker.__file__).read_bytes()).hexdigest()}
    assert service.node_readiness()[0]["deployment_registered"]
    server["last_node_check"]["received_at"] -= 601
    stale = service.node_readiness()[0]
    assert not stale["node_check_current"] and not stale["deployment_registered"]
    server["last_node_check"]["received_at"] = time.time()
    executor["node_identity"] = "another-node"
    assert not service.node_readiness()[0]["node_check_current"]


def test_network_recommend_rechecks_the_registered_executor_directories():
    from types import SimpleNamespace

    service = object.__new__(NetworkService)
    service.registry = SimpleNamespace(get=lambda _: {"revision": 3})
    calls = []

    class Assets:
        def executor(self, server_id):
            if server_id == "node-b":
                raise ValueError("No executor")
            return {"root": "/data/pilot-a", "asset_root": "/data/pilot-a/assets"}

        def inspect_executor(self, args):
            calls.append(args)
            address = "10.0.0.1" if args["server_id"] == "node-a" else "10.0.0.2"
            return {"network_interfaces": [{"address": address, "prefixlen": 24}]}

    service.assets = Assets()
    assert service.recommend(["node-a", "node-b"])["available"] is True
    assert calls[0]["root"] == "/data/pilot-a" and calls[0]["asset_root"] == "/data/pilot-a/assets"
    assert "root" not in calls[1] and "asset_root" not in calls[1]


def test_remote_assessment_uses_its_executor_assets_and_unoccupied_devices():
    from pilot_infra.resource_assessment import assess

    server = {
        "id": "node-a", "enabled": True, "connection": {"transport": "ssh"},
        "policy": Authority(mode="review", approvable_gpu_ids=[0], operations=["inference", "containers"]).model_dump(),
    }
    model = {
        "id": "model-a", "path": "/mnt/data/model", "server_id": "node-a",
        "manifest": {"config": {"num_hidden_layers": 24, "num_key_value_heads": 8,
                                "hidden_size": 1024, "num_attention_heads": 16},
                     "files": [{"path": "model.safetensors", "bytes": 1024**3}]},
    }
    assets = {"models": [model], "images": [{"id": "image-a", "server_id": "node-a", "platform": "cuda", "engine": "sglang"}]}
    observation = {
        "id": "observation", "accelerator_platform": "cuda",
        "gpus": [{"index": 0, "uuid": "gpu-0", "free_mib": 70000, "total_mib": 80000}],
        "gpu_processes": [], "cpu": {"affinity_cores": 8},
        "gpu_processes_known": True,
        "memory": {"available_bytes": 32 * 1024**3},
        "disks": [{"mount": "/mnt/data", "available_bytes": 50 * 1024**3}],
    }
    result = assess(server, observation, assets, "model-a", root="/mnt/data/pilot-executor")
    assert result["executor_available"] and result["recommendation_ready"]
    assert result["suggested_gpu_ids"] == [0]
    observation["gpu_processes_known"] = False
    assert not assess(server, observation, assets, "model-a", root="/mnt/data/pilot")["recommendation_ready"]
    observation["gpu_processes_known"] = True
    assert not assess(server, observation, assets, "model-a", root=None)["recommendation_ready"]
    observation["gpu_processes"] = [{"gpu_uuid": "gpu-0"}]
    assert not assess(server, observation, assets, "model-a", root="/mnt/data/pilot")["suggested_gpu_ids"]
    observation["gpu_processes"] = []
    model["server_id"] = "node-b"
    assert not assess(server, observation, assets, "model-a", root="/mnt/data/pilot")["recommendation_ready"]
    model["server_id"] = "node-a"
    server["policy"]["operations"] = ["inference"]
    assert not assess(server, observation, assets, "model-a", root="/mnt/data/pilot")["recommendation_ready"]


def test_docker_access_separates_encrypted_reference_from_connection_and_jobs():
    with pytest.raises(ValueError):
        DockerAccess(mode="sudo_password")
    with pytest.raises(ValueError):
        DockerAccess(mode="direct", credential_ref="secret-" + "a" * 32)
    access = DockerAccess(mode="sudo_password", credential_ref="secret-" + "a" * 32)
    assert "password" not in access.model_dump()


def operator():
    import hashlib

    from pilot_infra.build_worker import RUNNER
    from pilot_infra.software_templates import RMS_CHECK, material

    task = evidence()
    task.update(kind="operator", validation_template="rmsnorm_cuda",
                validation_python="/usr/bin/python3", validation_timeout=120, gpu_execution=True,
                pipeline_stages=["operator_validation"],
                checks_manifest={name: hashlib.sha256(value.encode()).hexdigest() for name, value in {
                    "verify.py": RMS_CHECK, "runner.py": RUNNER,
                    "steps.json": json.dumps(material("rmsnorm_cuda", "/usr/bin/python3")["steps"], ensure_ascii=False),
                    "policy.json": json.dumps({"timeout": 120, "gpu_execution": True}, ensure_ascii=False),
                }.items()})
    result = task["results"][0]
    result["steps"] = [{"stage": "operator_validation", "exit_code": 0}]
    result.update(
        gpu_execution=True, checks_manifest=task["checks_manifest"], checks_unchanged=True
    )
    cases = [
        {
            "shape": list(shape),
            "dtype": dtype,
            "max_abs_error": 0.0,
            "tolerance": 0.003 if dtype == "torch.float16" else 0.00003,
        }
        for shape in [(1, 32), (17, 137), (256, 1024), (2048, 4096)]
        for dtype in ["torch.float16", "torch.float32"]
    ]
    result["business_evidence"] = {
        "protocol": "pilot-rmsnorm-cuda-v2",
        "correctness_passed": True,
        "extra_cases": ["noncontiguous", "custom_eps"],
        "cases": cases,
        "speedup": 2.0,
        "baseline_ms": 2.0,
        "candidate_ms": 1.0,
        "timing_method": "cuda_events_alternating_20",
        "benchmark_shape": [2048, 4096],
        "benchmark_dtype": "torch.float16",
        "timings_ms": [[2.0, 1.0]] * 20,
    }
    return task


def test_operator_requires_actual_gpu_all_cases_and_consistent_finite_timings():
    task = operator()
    assert build_validation(task)["operator_performance"] == "improved"
    task["results"][0]["business_evidence"]["speedup"] = 100.0
    assert build_validation(task)["operator_performance"] == "not_validated"
    task = operator()
    task["results"][0]["business_evidence"]["cases"][1] = copy.deepcopy(
        task["results"][0]["business_evidence"]["cases"][0]
    )
    assert build_validation(task)["gpu_numerical"] == "not_validated"
    task = operator()
    task["results"][0]["checks_unchanged"] = False
    assert build_validation(task)["pipeline"] == "unverified"


def test_network_partial_bootstrap_is_in_compensation_scope(tmp_path, monkeypatch):
    service = NetworkService(tmp_path)
    task = {
        "id": "a" * 32,
        "plan": {
            "peers": [
                {"server_id": "a", "address": "10.0.0.1", "port": 23181},
                {"server_id": "b", "address": "10.0.0.2", "port": 23181},
            ],
            "duration_seconds": 30,
            "rounds": 1,
            "payload_bytes": 1024,
        },
        "status": "draft",
        "scopes": [
            {"server": {"id": key, "policy": {"max_duration_seconds": 60}}, "port": 23181}
            for key in ["a", "b"]
        ],
        "results": [],
        "restored": False,
    }
    with service.store.db() as db:
        db.execute(
            "INSERT INTO network_tasks VALUES(?,?,?)", (task["id"], "fixture", json.dumps(task))
        )
    calls = []

    class Remote:
        def admit(self):
            pass

        def bootstrap(self):
            raise TimeoutError("created before lost reply")

        def call(self, action, args):
            calls.append(action)
            return {"restored": True}

    monkeypatch.setattr(service, "peer", lambda *a: Remote())
    result = service.run(task["id"])
    assert result["passed"] is False and result["restored"] and calls == ["cleanup"]
    with service.store.db() as db:
        assert not db.execute("SELECT * FROM locks").fetchall()
    with pytest.raises(ValueError, match="不得重放"):
        service.run(task["id"])


@pytest.mark.parametrize("change", ["disabled", "epoch", "root", "unknown_cleanup", "archive_failed"])
def test_network_probes_claim_only_the_reviewed_executors(tmp_path, monkeypatch, change):
    import sqlite3

    from pilot_infra.network_service import RegisteredNetwork

    service = NetworkService(tmp_path)
    peers = []
    with service.registry.db() as db:
        for index, key in enumerate(("west", "east"), 1):
            address = f"192.0.2.{index}"
            server = {"id": key, "enabled": True, "policy": {"mode": "review", "operations": ["network"],
                      "network_ports": [23181], "max_duration_seconds": 60},
                      "last_node_check": {"network_interfaces": [{"address": address}]}}
            executor = {"enabled": True, "server_revision": 1, "root": "/data/pilot", "node_identity": key,
                        "probe": {"executor_epoch": str(index) * 32}}
            db.execute("INSERT INTO servers VALUES(?,1,?)", (key, json.dumps(server)))
            db.execute("INSERT INTO fleet_executors VALUES(?,?)", (key, json.dumps(executor)))
            peers.append({"server_id": key, "address": address})
    task = service.create({"request_id": "reviewed-pair", "title": "Network probe", "peers": peers})
    current = service.assets.executor("east")
    if change == "epoch":
        current["probe"]["executor_epoch"] = "f" * 32
    elif change == "root":
        current["root"] += "-new"
    elif change == "disabled":
        current["enabled"] = False
    else:
        current["cleanup"] = {"status": "unknown" if change == "unknown_cleanup" else "archive_failed"}
    with service.registry.db() as db:
        db.execute("UPDATE fleet_executors SET data=? WHERE server_id='east'", (json.dumps(current),))

    admit = RegisteredNetwork.admit
    def admit_while_claiming(peer):
        blocker = sqlite3.connect(service.store.database, timeout=0)
        try:
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                blocker.execute("BEGIN IMMEDIATE")
        finally:
            blocker.close()
        return admit(peer)

    dispatched = []
    monkeypatch.setattr(RegisteredNetwork, "admit", admit_while_claiming)
    monkeypatch.setattr(RegisteredNetwork, "bootstrap", lambda peer: dispatched.append(peer.server["id"]))
    monkeypatch.setattr(RegisteredNetwork, "call", lambda peer, action, args: {"ready": True})
    if change == "archive_failed":
        result = service.run(task["id"])
        assert result["passed"] and result["restored"] and dispatched == ["west", "east"]
    else:
        with pytest.raises(ValueError, match="执行器"):
            service.run(task["id"])
        assert service.get(task["id"])["status"] == "draft" and not dispatched
    with service.store.db() as db:
        assert not db.execute("SELECT 1 FROM locks WHERE task_id=?", (task["id"],)).fetchone()


@pytest.mark.parametrize(("reviewed", "installed"), [(None, None), ("a" * 32, "a" * 32), ("a" * 32, "b" * 32), (None, "b" * 32)])
def test_workspace_creation_checks_the_installed_executor_before_writing(tmp_path, reviewed, installed):
    import hashlib
    import subprocess
    import sys
    from pathlib import Path
    from types import SimpleNamespace

    from pilot_infra.network_service import RegisteredNetwork

    marker = {"owner_namespace": "fixture"}
    if installed is not None:
        marker["executor_epoch"] = installed
    (tmp_path / "pilot-executor.json").write_text(json.dumps(marker))
    (tmp_path / "worker.py").write_bytes(b"fixture")
    probe = {"worker_sha256": hashlib.sha256(b"fixture").hexdigest()}
    if reviewed is not None:
        probe["executor_epoch"] = reviewed
    executor = {"root": str(tmp_path), "owner_namespace": "fixture", "probe": probe}
    scope = {"executor": executor, "server": {}, "worker_sha256": hashlib.sha256(Path(RegisteredNetwork.worker_file).read_bytes()).hexdigest()}
    peer = RegisteredNetwork(tmp_path, {"node_scope": scope}, "probe")
    peer.admit = lambda: []

    def exchange(server, command, payload):
        result = subprocess.run([sys.executable, *command[1:]], input=json.dumps(payload), text=True, capture_output=True, timeout=10)
        if result.returncode:
            raise ValueError(result.stderr)
        return json.loads(result.stdout)

    peer.transport = SimpleNamespace(exchange=exchange)
    if reviewed == installed:
        assert peer.bootstrap()["prepared"] and Path(peer.directory, "lease.json").is_file()
    else:
        with pytest.raises(ValueError, match="Executor changed after review"):
            peer.bootstrap()
        assert not Path(peer.directory).exists()


def test_pd_recipe_requires_ready_model_contract_and_network_nodes_are_distinct():
    with pytest.raises(ValueError):
        RecipeSave(
            recipe={
                "id": "pd",
                "label": "PD验证",
                "server_id": "node",
                "image_digest": "sha256:" + "a" * 64,
                "template": "pd_vllm_shared",
            }
        )
    with pytest.raises(ValueError):
        NetworkPlan(
            request_id="fixture-request",
            title="网络验证",
            peers=[{"server_id": "a", "address": "10.0.0.1"}] * 2,
        )


def test_device_recommendation_skips_occupied_unknown_and_disabled_executor(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from pilot_infra.resource_registry import ResourceRegistry
    from tests.test_build_workbench import service as build_fixture

    builds = build_fixture(tmp_path)
    registry = ResourceRegistry(tmp_path)
    server = registry.policy(
        {
            "server_id": "fixture-server",
            "expected_revision": 1,
            "policy": Authority(mode="review", approvable_gpu_ids=[0, 1, 4]).model_dump(),
        }
    )
    with registry.db() as db:
        executor = json.loads(db.execute("SELECT data FROM fleet_executors").fetchone()[0])
        executor["server_revision"] = server["revision"]
        db.execute("UPDATE fleet_executors SET data=?", (json.dumps(executor),))
    builds.save_profile(
        {
            "recipe": {
                "id": "cuda-case",
                "label": "CUDA案例",
                "server_id": "fixture-server",
                "image_digest": "sha256:" + "d" * 64,
                "template": "rmsnorm_cuda",
            }
        }
    )
    observation = {
        "accelerator_platform": "cuda",
        "gpus": [
            {"index": 0, "uuid": "busy", "free_mib": 8000},
            {"index": 1, "uuid": "free", "free_mib": 8000},
            {"index": 4, "uuid": "unknown", "free_mib": None},
        ],
        "gpu_processes": [{"gpu_uuid": "busy"}],
        "gpu_processes_known": True,
    }
    monkeypatch.setattr(
        "pilot_infra.fleet_transport.FleetTransport",
        lambda _: SimpleNamespace(transport=SimpleNamespace(observe=lambda _: observation)),
    )
    result = builds.recommend({"profile_id": "cuda-case"})
    assert result["available"] and result["gpu_ids"] == [1]
    observation["gpu_processes_known"] = False
    result = builds.recommend({"profile_id": "cuda-case"})
    assert not result["available"] and any("占用未知" in r for r in result["reasons"])
    observation["gpu_processes_known"] = True
    with registry.db() as db:
        executor["enabled"] = False
        db.execute("UPDATE fleet_executors SET data=?", (json.dumps(executor),))
    assert not builds.recommend({"profile_id": "cuda-case"})["available"]


def test_complete_candidate_source_survives_remote_cleanup_and_rejects_archive_drift(tmp_path):
    import base64
    import io
    import tarfile

    from tests.test_build_workbench import plan, service

    builds = service(tmp_path)
    task = builds.create(plan())
    builds.prepare(task["id"])
    builds.freeze(task["id"])
    assert builds.cleanup(task["id"])["restored"]
    payload = builds.export_source({"task_id": task["id"], "candidate_id": "c1"}, downloading=True)
    with tarfile.open(fileobj=io.BytesIO(base64.b64decode(payload["data"])), mode="r:gz") as bundle:
        assert bundle.extractfile("core.py").read() == b"original"
    candidate = builds.task(task["id"])["candidates"][0]
    (tmp_path / candidate["source_archive"]).write_bytes(b"tampered")
    with pytest.raises(ValueError, match="变化"):
        builds.export_source({"task_id": task["id"], "candidate_id": "c1"}, downloading=True)
