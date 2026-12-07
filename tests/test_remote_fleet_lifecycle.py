"""Lifecycle effects are owned, bounded and recoverable; scripted GPU reads."""

import copy
import hashlib
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import fleet_worker as worker
from pilot_infra.remote_engine import RemoteEngine


@pytest.mark.parametrize(("cores", "expected"), [(2, "1"), (8, "4")])
def test_launch_bounds_each_rank_blas_threads_to_the_cpu_allocation(tmp_path, monkeypatch, cores, expected):
    """The saved launch contract must constrain pools before any container is created."""
    task, op = uuid.uuid4().hex, uuid.uuid4().hex
    image_id = "sha256:" + "a" * 64
    request = {
        "task_id": task, "gpu_ids": [0, 1], "deadline": time.time() + 60,
        "recipe": {"platform": "cuda", "engine": "sglang", "attention_backends": ["torch_native"]},
        "candidate": {"id": "fixture", "digest": "candidate", "image_digest": image_id,
                      "model_manifest_digest": "manifest", "serving": {"attention_backend": "torch_native",
                      "context_length": 512, "mem_fraction_static": 0.2, "disable_cuda_graph": True}},
        "image": {"digest": image_id, "environment": {}},
        "model": {"id": "model", "path": "/fixture/model"},
        "limits": {"cpu_cores": cores, "memory_gib": 8},
    }
    effects = []

    def docker(args, **kwargs):
        effects.append(args)
        assert args[:2] == ["image", "inspect"]
        return SimpleNamespace(stdout=json.dumps([{"Id": image_id}]))

    def command(args, **kwargs):
        if "--query-compute-apps=gpu_uuid,pid" in args:
            return SimpleNamespace(stdout="")
        if "--query-gpu=index,uuid,memory.free" in args:
            return SimpleNamespace(stdout="0, GPU-0, 32000\n1, GPU-1, 32000\n")
        return SimpleNamespace(stdout="0, GPU-0\n1, GPU-1\n")

    class Captured(Exception):
        pass

    records = []

    def capture(_path, value):
        records.append(value)
        raise Captured

    def manifest(_path, *, check_cancelled):
        assert callable(check_cancelled)
        return {"digest": "manifest", "bytes": 1024}

    monkeypatch.setattr(worker, "docker", docker)
    monkeypatch.setattr(worker, "command", command)
    monkeypatch.setattr(worker, "model_manifest", manifest)
    monkeypatch.setattr(worker, "inspect", lambda _name: None)
    monkeypatch.setattr(worker, "network_info", lambda _name: None)
    monkeypatch.setattr(worker, "identity", lambda: "machine")
    monkeypatch.setattr(worker, "boot", lambda: "boot")
    monkeypatch.setattr(worker, "atomic", capture)
    with pytest.raises(Captured):
        worker.launch(tmp_path.resolve(), request, op)
    assert {name: records[0]["environment"][name] for name in
            ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS")} == {
                "OMP_NUM_THREADS": expected, "OPENBLAS_NUM_THREADS": expected, "MKL_NUM_THREADS": expected}
    assert records[0]["environment"]["TORCH_EXTENSIONS_DIR"] == "/jit/torch_extensions"
    assert records[0]["environment"]["HOME"] == "/jit"
    assert records[0]["environment"]["XDG_CACHE_HOME"] == "/jit/cache"
    assert records[0]["environment"]["MAX_JOBS"] == str(min(cores, 4))
    assert len(effects) == 1


def test_compensating_stop_uses_distinct_stable_id_and_original_deadline(monkeypatch):
    engine = object.__new__(RemoteEngine)
    engine.task = {
        "id": uuid.uuid4().hex,
        "_operation_id": uuid.uuid4().hex,
        "plan": {"gpu_ids": [7]},
        "state": {"deadline_epoch": time.time() + 60},
    }
    engine.candidate = {"digest": "fixture"}
    engine.model = {"id": "model"}
    engine.image = {"stack_recipe": {}}
    engine.executor = {"machine_identity": "fixture", "probe": {
        "worker_sha256": hashlib.sha256(Path(worker.__file__).read_bytes()).hexdigest()
    }}
    engine.limits = lambda: {}
    jobs, submits = {}, []

    def call(action, payload):
        if action == "probe":
            return {"boot_id": "boot", "worker_sha256": engine.executor["probe"]["worker_sha256"]}
        op = payload["operation_id"]
        if action == "lookup":
            return jobs.get(op)
        if action == "submit":
            submits.append(copy.deepcopy(payload))
            jobs[op] = {
                "request": payload["request"],
                "status": "completed",
                "result": {"passed": True},
            }
        return jobs[op]

    engine.call = call
    engine.operation("launch")
    engine.operation("stop", extra={"expected_launch": "a" * 32})
    engine.operation("stop", extra={"expected_launch": "a" * 32})
    assert len(submits) == 2 and submits[0]["operation_id"] != submits[1]["operation_id"]
    assert submits[1]["request"]["action"] == "stop"
    assert submits[1]["request"]["expected_launch"] == "a" * 32


def test_stop_binds_cleanup_to_the_observed_launch_and_checks_worker(monkeypatch):
    engine = object.__new__(RemoteEngine)
    old = uuid.uuid4().hex
    engine.task = {"id": uuid.uuid4().hex}
    engine.executor = {"probe": {"worker_sha256": hashlib.sha256(Path(worker.__file__).read_bytes()).hexdigest()}}
    calls = []
    def call(action, payload):
        calls.append((action, payload))
        if action == "probe":
            return {"worker_sha256": engine.executor["probe"]["worker_sha256"]}
        if action == "identity":
            return {"passed": True, "launch_operation": old}
        if action == "cancel":
            return {}
        raise AssertionError(action)
    engine.call = call
    engine.operation = lambda action, **kwargs: {"action": action, **kwargs}
    assert engine.stop() == {"action": "stop", "extra": {"expected_launch": old}}
    assert calls == [("probe", {}), ("identity", {"task_id": engine.task["id"]}),
                     ("cancel", {"operation_id": old})]
    calls.clear()
    engine.call = lambda action, payload: (calls.append(action) or {"worker_sha256": "changed"})
    with pytest.raises(ValueError, match="执行器身份变化"):
        engine.stop()
    assert calls == ["probe"]


def contract(root, monkeypatch):
    task = uuid.uuid4().hex
    labels = {"pilot.infra.task": task, "pilot.infra.launch": uuid.uuid4().hex}
    record = {
        "name": "pilot-owned",
        "labels": labels,
        "container_id": "container",
        "image": "image",
        "machine_identity": "machine",
        "boot_id": "boot",
        "command": [
            "python3",
            "-c",
            worker.LEASE_SUPERVISOR,
            "deadline",
            "python3",
            "-m",
            "sglang.launch_server",
        ],
        "memory_bytes": 1024,
        "cpu_nanos": 2000000000,
        "deadline": time.time() + 60,
        "model_path": "/model-source",
        "platform": "cuda",
        "devices": ["GPU-7"],
        "gpu_ids": [7],
        "candidate_digest": "candidate",
        "model_manifest": "manifest",
        "engine": "sglang",
        "network": "private-net",
        "network_id": "network",
        "watchdog": {"pid": 99},
        "environment": {"CUDA_VISIBLE_DEVICES": "GPU-7", "HF_HUB_OFFLINE": "1"},
        "resources": [],
    }
    worker.atomic(worker.state_path(root, task), record)
    obj = {
        "Id": "container",
        "Image": "image",
        "State": {"Running": True, "StartedAt": "start"},
        "Config": {
            "Labels": labels,
            "User": "65534:65534",
            "Entrypoint": ["python3"],
            "Cmd": record["command"][1:],
            "Env": [k + "=" + v for k, v in record["environment"].items()],
        },
        "HostConfig": {
            "ReadonlyRootfs": True,
            "Privileged": False,
            "CapDrop": ["ALL"],
            "SecurityOpt": ["no-new-privileges"],
            "Memory": 1024,
            "MemorySwap": 1024,
            "NanoCpus": 2000000000,
            "PidsLimit": 512,
            "NetworkMode": "private-net",
            "DeviceRequests": [{"Count": 0, "DeviceIDs": ["GPU-7"]}],
        },
        "Mounts": [
            {"Type": "bind", "Source": "/model-source", "Destination": "/model", "RW": False}
        ],
        "NetworkSettings": {
            "Ports": {"30000/tcp": [{"HostIp": "127.0.0.1", "HostPort": "1234"}]},
            "Networks": {"private-net": {}},
        },
    }
    network = {"Id": "network", "Internal": True, "Labels": labels, "Containers": {"container": {}}}
    monkeypatch.setattr(worker, "identity", lambda: "machine")
    monkeypatch.setattr(worker, "boot", lambda: "boot")
    monkeypatch.setattr(worker, "alive", lambda r: bool(r))
    monkeypatch.setattr(worker, "inspect", lambda _: obj)
    monkeypatch.setattr(worker, "network_info", lambda _: network)
    return task, obj, record, network


@pytest.mark.parametrize(
    "field", ["env", "security", "pids", "gpu", "groups", "mount", "network", "watchdog"]
)
def test_live_identity_rejects_contract_drift(tmp_path, monkeypatch, field):
    task, obj, record, network = contract(tmp_path, monkeypatch)
    assert worker.service_identity(tmp_path, task)["passed"]
    if field == "env":
        obj["Config"]["Env"] = ["CUDA_VISIBLE_DEVICES=7"]
    elif field == "security":
        obj["HostConfig"]["SecurityOpt"] = []
    elif field == "pids":
        obj["HostConfig"]["PidsLimit"] = -1
    elif field == "gpu":
        obj["HostConfig"]["DeviceRequests"][0]["DeviceIDs"] = ["GPU-0"]
    elif field == "groups":
        obj["HostConfig"]["GroupAdd"] = ["0"]
    elif field == "mount":
        obj["Mounts"].append(
            {"Type": "bind", "Source": "/etc", "Destination": "/foreign", "RW": False}
        )
    elif field == "network":
        network["Containers"]["foreign"] = {}
    else:
        monkeypatch.setattr(worker, "alive", lambda _: False)
    assert not worker.service_identity(tmp_path, task)["passed"]


def test_musa_container_identity_checks_render_device_and_group(tmp_path, monkeypatch):
    task, obj, record, _ = contract(tmp_path, monkeypatch)
    record.update(platform="musa", devices=["/dev/mtgpu.1", "/dev/dri/renderD129"], device_groups=[109])
    worker.atomic(worker.state_path(tmp_path, task), record)
    obj["HostConfig"]["DeviceRequests"] = []
    obj["HostConfig"]["Devices"] = [
        {"PathOnHost": path, "PathInContainer": path, "CgroupPermissions": "rw"}
        for path in record["devices"]
    ]
    obj["HostConfig"]["GroupAdd"] = ["109"]
    assert worker.service_identity(tmp_path, task)["passed"]
    obj["HostConfig"]["Devices"].pop()
    assert not worker.service_identity(tmp_path, task)["passed"]


def test_foreign_network_is_not_removed(tmp_path, monkeypatch):
    task, _, record, network = contract(tmp_path, monkeypatch)
    monkeypatch.setattr(worker, "inspect", lambda _: None)
    network["Id"] = "replacement"
    calls = []
    monkeypatch.setattr(worker, "docker", lambda args, **_: calls.append(args))
    with pytest.raises(ValueError, match="Foreign/replaced network"):
        worker.stop_service(tmp_path, task)
    assert not calls


@pytest.mark.skipif(os.name == "nt", reason="Linux container PID1 lease supervisor")
def test_pid1_lease_exits_without_any_external_controller(tmp_path):
    started = time.monotonic()
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            worker.LEASE_SUPERVISOR,
            str(time.time() + 0.4),
            sys.executable,
            "-c",
            "import time;time.sleep(60)",
        ],
        timeout=7,
    )
    assert result.returncode != 0 and time.monotonic() - started < 7


def test_dead_model_operation_can_be_explicitly_reconciled(tmp_path, monkeypatch):
    op = uuid.uuid4().hex
    worker.atomic(
        worker.journal(tmp_path, op),
        {
            "status": "unknown",
            "operation_id": op,
            "request": {"action": "asset_prepare", "kind": "model"},
            "pid": 99,
        },
    )
    monkeypatch.setattr(worker, "alive", lambda _: False)
    assert worker.dispatch(tmp_path, "reconcile", {"operation_id": op})["status"] == "failed"
    monkeypatch.setattr(worker, "alive", lambda _: True)
    with pytest.raises(ValueError, match="still alive"):
        worker.dispatch(tmp_path, "reconcile", {"operation_id": op})
