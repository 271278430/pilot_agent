"""Lifecycle effects are owned, bounded and recoverable; scripted GPU reads."""

import base64
import copy
import hashlib
import json
import multiprocessing
import os
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import fleet_worker as worker
from pilot_infra.calibration_evidence import (
    calibration_scope,
    checked_calibration,
    failure_log_summary,
)
from pilot_infra.remote_engine import RemoteEngine, launch_cgroup_receipt


def use_node_file_locks(patch):
    if os.name == "nt":
        import msvcrt

        def lock_file(stream, _mode):
            stream.seek(0)
            msvcrt.locking(stream.fileno(), msvcrt.LK_LOCK, 1)

        patch.setattr(worker, "fcntl", SimpleNamespace(flock=lock_file, LOCK_EX=1))


@pytest.fixture
def node_file_locks(monkeypatch):
    use_node_file_locks(monkeypatch)


@pytest.mark.parametrize(("value", "changed", "expected"), [
    (1, None, 1), (64, None, 64), (True, None, None), (1.0, None, None), ("1", None, None),
    (None, None, None), (1, "id", None), (1, "start", None), (1, "stopped", None),
])
def test_sglang_server_info_observes_an_integer_on_the_same_container(monkeypatch, value, changed, expected):
    obj = {"Id": "original", "State": {"StartedAt": "start", "Running": True}}
    current = {"Id": "replacement" if changed == "id" else "original",
               "State": {"StartedAt": "new" if changed == "start" else "start", "Running": changed != "stopped"}}
    routes = []
    class Connection:
        def __init__(self, address, port, timeout):
            assert (address, port, timeout) == ("127.0.0.1", 17900, 3)
        def request(self, method, route):
            assert method == "GET"
            routes.append(route)
        def getresponse(self):
            return SimpleNamespace(status=404 if len(routes) == 1 else 200,
                                   read=lambda limit: json.dumps({"page_size": value}).encode()[:limit])
        def close(self):
            pass
    monkeypatch.setattr(worker.http.client, "HTTPConnection", Connection)
    if changed:
        with pytest.raises(RuntimeError, match="Container changed"):
            worker.read_effective_page_size("127.0.0.1", 17900, obj, lambda: current)
    else:
        assert worker.read_effective_page_size("127.0.0.1", 17900, obj, lambda: current) == expected
    assert routes == ["/server_info", "/get_server_info"]


@pytest.mark.parametrize(("value", "checked", "passed"), [
    (1, True, True), (None, None, False), (64, True, False), (True, True, False),
    (1.0, True, False), (1, 1, False), (1, False, False),
])
def test_remote_launch_and_current_identity_require_effective_page_receipt(value, checked, passed):
    engine = object.__new__(RemoteEngine)
    engine.task = {"id": "task"}
    engine.candidate = {"digest": "cand", "serving": {"page_size": 1}}
    engine.image, engine.model = {"digest": "image"}, {"manifest_digest": "weights"}
    engine.limits = lambda: {}
    engine.registered_identity = lambda: True
    receipt = {"config_digest": "cand", "image": "image", "model_manifest": "weights", "passed": True}
    if checked is not None:
        receipt.update(effective_page_size=value, checks={"page_size": checked})
    engine.call = lambda *_: dict(receipt)
    engine.operation = lambda *_: {"passed": True, "identity": dict(receipt)}
    assert engine.verify_identity(ready=False)["passed"] is passed
    if passed:
        assert engine.launch()["identity"] == receipt
    else:
        with pytest.raises(ValueError, match="page_size"):
            engine.launch()


def test_node_rejects_unapproved_or_wrong_engine_page_size_before_inspection(tmp_path, monkeypatch):
    monkeypatch.setattr(worker, "docker", lambda *_: pytest.fail("unexpected Docker operation"))
    payload = {"task_id": "task", "recipe": {"engine": "sglang"}, "image": {"environment": {}},
               "candidate": {"serving": {"page_size": 1}}, "limits": {}}
    for approved, engine in [(None, "sglang"), (True, "sglang"), (1, "vllm")]:
        payload["recipe"]["engine"] = engine
        with pytest.raises(ValueError, match="page_size"):
            worker.launch(tmp_path, {**payload, "reviewed_page_size": approved}, "launch")


@pytest.mark.parametrize(("selected", "approved", "engine"), [
    ("sequential", None, "sglang"), (None, "sequential", "sglang"),
    ("sequential", "sequential", "vllm"), ("custom", "custom", "sglang"),
])
def test_weight_load_policy_fails_before_opening_docker(tmp_path, monkeypatch, selected, approved, engine):
    monkeypatch.setattr(worker, "docker", lambda *_: pytest.fail("unreviewed Docker operation"))
    request = {"task_id": "task", "limits": {}, "image": {"environment": {}}, "recipe": {"engine": engine},
               "candidate": {"serving": {"weight_load_mode": selected}}, "reviewed_weight_load_mode": approved}
    with pytest.raises(ValueError, match="[Ww]eight load"):
        worker.launch(tmp_path, request, "launch")


@pytest.mark.parametrize(("limit", "grant", "distributed", "engine"), [
    (640, None, False, "sglang"), (640, "invalid", False, "vllm"), (640, "a" * 32, True, "sglang"),
    (None, "a" * 32, False, "sglang"), (640, "a" * 32, False, "other"), (640.0, "a" * 32, False, "sglang"),
])
def test_node_rejects_unreviewed_or_misplaced_pid_budget_before_inspection(tmp_path, monkeypatch, limit, grant, distributed, engine):
    monkeypatch.setattr(worker, "docker", lambda *_: pytest.fail("unexpected Docker operation"))
    request = {"task_id": "task", "limits": {}, "recipe": {"engine": engine}}
    if limit is not None:
        request["limits"]["pid_limit"] = limit
    if grant is not None:
        request["pid_limit_grant_id"] = grant
    if distributed:
        request["distributed_run"] = {"run": "other"}
    with pytest.raises(ValueError, match="pid_limit"):
        worker.launch(tmp_path, request, "launch")


@pytest.mark.parametrize(("limit", "effective", "checked", "passed"), [
    (None, None, None, True), (None, 512, True, False), (512, None, None, False),
    (640, 640, True, True), (640, 512, True, False), (640, True, True, False),
    (640, 640.0, True, False), (640, 640, 1, False), (640, 640, False, False),
])
def test_remote_pid_acceptance_matches_current_and_historical_proof(limit, effective, checked, passed):
    engine = object.__new__(RemoteEngine)
    engine.task, engine.candidate = {"id": "task"}, {"digest": "candidate", "serving": {}}
    engine.image, engine.model = {"digest": "image"}, {"manifest_digest": "weights", "path": "/weights"}
    engine.limits = lambda: {} if limit is None else {"pid_limit": limit}
    engine.registered_identity = lambda: True
    receipt = {"config_digest": "candidate", "image": "image", "model_manifest": "weights", "passed": True}
    if checked is not None:
        receipt.update(effective_pid_limit=effective, checks={"pid_limit": checked})
    engine.call = lambda action, _: {"digest": "weights"} if action == "manifest" else dict(receipt)
    engine.operation = lambda *_: {"passed": True, "identity": dict(receipt)}
    assert engine.verify_identity()["passed"] is passed
    assert engine.live_acceptance(receipt) is passed
    if passed:
        assert engine.launch()["identity"] == receipt
    else:
        with pytest.raises(ValueError, match="pid_limit"):
            engine.launch()


@pytest.mark.parametrize(("cpus", "jobs", "checked", "expected"), [
    ([0, 1], 1, True, True),
    ([False, 1], 1, True, False),
    ([0, True], 1, True, False),
    ([0, 1.0], 1, True, False),
    ([0, 1], True, True, False),
    ([0, 1], 1.0, True, False),
    ([0, 1], 1, 1, False),
])
def test_remote_identity_requires_exact_types_for_approved_cpu_settings(cpus, jobs, checked, expected):
    engine = object.__new__(RemoteEngine)
    engine.task = {"id": "task"}
    engine.candidate = {"digest": "candidate", "serving": {"jit_compile_jobs": 1}}
    engine.model = {"manifest_digest": "weights", "path": "/model"}
    engine.image = {"digest": "image"}
    engine.limits = lambda: {"cpu_ids": [0, 1]}
    engine.registered_identity = lambda: True
    calls = []

    def call(action, payload):
        calls.append(action)
        if action == "identity":
            return {"passed": True, "config_digest": "candidate", "image": "image", "model_manifest": "weights",
                    "effective_cpu_ids": cpus, "jit_compile_jobs": jobs, "checks": {"cpu_set": checked}}
        assert action == "manifest" and payload == {"path": "/model"}
        return {"digest": "weights"}

    engine.call = call
    assert engine.verify_identity()["passed"] is expected
    assert calls == (["identity", "manifest"] if expected else ["identity"])


@pytest.mark.parametrize(("cores", "expected", "jobs"), [(2, "1", None), (8, "4", None), (4, "2", 1)])
@pytest.mark.parametrize("calibration", [False, True])
@pytest.mark.parametrize("serial_load", [False, True])
def test_launch_bounds_each_rank_blas_threads_to_the_cpu_allocation(tmp_path, monkeypatch, node_file_locks, cores, expected, jobs, calibration, serial_load):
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
    if serial_load:
        request["candidate"]["serving"]["weight_load_mode"] = request["reviewed_weight_load_mode"] = "sequential"
    if jobs is not None:
        request["candidate"]["serving"]["jit_compile_jobs"] = jobs
        request["candidate"]["serving"]["page_size"] = 1
        request["reviewed_page_size"] = 1
        request["limits"]["cpu_ids"] = [0, 1, 32, 33]
        request["limits"]["pid_limit"] = 640
        request["pid_limit_grant_id"] = uuid.uuid4().hex
        request["machine_identity"], request["boot_id"] = "e" * 64, "00000000-0000-4000-8000-000000000001"
        request["deployment_pid_binding"] = {"docker_parent": "system.slice", "machine_identity": request["machine_identity"],
                                             "boot_id": request["boot_id"], "cgroup_device": 8, "ancestor_inodes": [3, 1]}
        monkeypatch.setattr(worker.os, "sched_getaffinity", lambda _: set(range(64)), raising=False)
    if calibration:
        request.update(action="calibrate", workload={"input_tokens": 128, "concurrency": 1, "output_tokens": 8})
        request["candidate"].update(id="c1", digest="b" * 64, kind="capacity_calibration")
        request["limits"]["disk_gib"] = 0.2
        request["image"]["backend"] = "docker"
    effects = []

    def docker(args, **kwargs):
        effects.append(args)
        if args[:2] == ["image", "inspect"]:
            return SimpleNamespace(stdout=json.dumps([{"Id": image_id, "Config": {}}]))
        if args[:2] == ["network", "create"]:
            return SimpleNamespace(stdout="network")
        assert args[0] == "create"
        raise Captured

    def command(args, **kwargs):
        if "--query-compute-apps=gpu_uuid,pid" in args:
            return SimpleNamespace(stdout="")
        if "--query-gpu=index,uuid,memory.free" in args:
            return SimpleNamespace(stdout="0, GPU-0, 32000\n1, GPU-1, 32000\n")
        return SimpleNamespace(stdout="0, GPU-0\n1, GPU-1\n")

    class Captured(Exception):
        pass

    records = []

    writes = []
    def capture(path, value):
        writes.append((path.name, "watchdog" in value))
        if "environment" in value:
            records.append(copy.deepcopy(value))

    def manifest(_path, *, check_cancelled):
        assert callable(check_cancelled)
        return {"digest": "manifest", "bytes": 1024}

    monkeypatch.setattr(worker, "docker", docker)
    monkeypatch.setattr(worker, "command", command)
    monkeypatch.setattr(worker, "model_manifest", manifest)
    monkeypatch.setattr(worker, "inspect", lambda _name: None)
    monkeypatch.setattr(worker, "network_info", lambda _name: None)
    monkeypatch.setattr(worker, "identity", lambda: request.get("machine_identity", "machine"))
    monkeypatch.setattr(worker, "boot", lambda: request.get("boot_id", "boot"))
    monkeypatch.setattr(worker, "atomic", capture)
    monkeypatch.setattr(worker.subprocess, "Popen", lambda *_a, **_kw: SimpleNamespace(pid=42))
    read_text = Path.read_text
    monkeypatch.setattr(Path, "read_text", lambda path, *a, **kw: "42 (watch) S " + "0 " * 20
                        if path.as_posix() == "/proc/42/stat" else read_text(path, *a, **kw))
    with pytest.raises(Captured):
        worker.launch(tmp_path.resolve(), request, op)
    assert {name: records[0]["environment"][name] for name in
            ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS")} == {
                "OMP_NUM_THREADS": expected, "OPENBLAS_NUM_THREADS": expected, "MKL_NUM_THREADS": expected}
    assert records[0]["environment"]["TORCH_EXTENSIONS_DIR"] == "/jit/torch_extensions"
    assert records[0]["environment"]["HOME"] == "/jit"
    assert records[0]["environment"]["XDG_CACHE_HOME"] == "/jit/cache"
    assert records[0]["environment"]["MAX_JOBS"] == str(jobs or min(cores, 4))
    assert records[0].get("jit_compile_jobs") == jobs
    if calibration:
        assert writes[:4] == [(task + ".json", False), (task + ".json", True), ("cuda-0.json", False), ("cuda-1.json", False)]
        args = effects[-1]
        assert args[args.index("--network") + 1] == "none" and "-p" not in args
        assert all("network" != line[0] for line in effects)
        assert "--no-healthcheck" in args and args[args.index("--log-driver") + 1] == "local"
        assert {args[n + 1] for n, arg in enumerate(args) if arg == "--log-opt"} == {"max-size=512k", "max-file=1", "compress=false"}
        command = records[0]["command"]
        assert "sglang.launch_server" not in command and "0.0.0.0" not in command
        assert worker.CALIBRATION_RUNNER in command and worker.LEASE_SUPERVISOR in command
        settings, load, run = json.loads(command[-1])
        assert load == request["workload"] and run == op and settings["tp_size"] == 2
        assert settings.get("page_size") == (1 if jobs is not None else None)
        assert settings.get("model_loader_extra_config") == ('{"enable_multithread_load":false}' if serial_load else None)
    else:
        assert ("--page-size" in records[0]["command"]) is (jobs is not None)
        command = records[0]["command"]
        assert ("--model-loader-extra-config" in command) is serial_load
        if serial_load:
            assert json.loads(command[command.index("--model-loader-extra-config") + 1]) == {"enable_multithread_load": False}
    if jobs is not None and not calibration:
        args = records[0]["command"]
        assert records[0]["page_size"] == 1 and args[args.index("--page-size") + 1] == "1"
    assert records[0].get("cpu_ids") == request["limits"].get("cpu_ids")
    assert records[0].get("pid_limit") == request["limits"].get("pid_limit")
    assert records[0].get("deployment_pid_binding") == request.get("deployment_pid_binding")
    if jobs is not None:
        assert effects[-1][effects[-1].index("--cgroup-parent") + 1] == "system.slice"
    else:
        assert "--cgroup-parent" not in effects[-1]
    assert effects[-1][effects[-1].index("--pids-limit") + 1] == ("640" if jobs is not None else "512")


@pytest.mark.parametrize("pids", [None, 640])
def test_compensating_stop_uses_distinct_stable_id_and_original_deadline(monkeypatch, pids):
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
    engine.limits = lambda: {} if pids is None else {"pid_limit": pids}
    if pids is not None:
        engine.task["_deployment_pid_binding"] = {"docker_parent": "system.slice", "ancestor_inodes": [123, 1],
                                                   "cgroup_device": 9, "boot_id": "boot", "machine_identity": "fixture"}
    engine.task["plan"]["authorization_id"] = uuid.uuid4().hex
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
    launch = submits[0]["request"]
    assert launch.get("pid_limit_grant_id") == (engine.task["plan"]["authorization_id"] if pids is not None else None)
    assert launch["limits"].get("pid_limit") == pids and "pid_limit_grant_id" not in submits[1]["request"]
    assert launch.get("deployment_pid_binding") == engine.task.get("_deployment_pid_binding")
    assert "deployment_pid_binding" not in submits[1]["request"]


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


@pytest.fixture
def failed_calibration(tmp_path, monkeypatch, node_file_locks):
    task, obj, record, _ = contract(tmp_path, monkeypatch)
    operation = record["labels"]["pilot.infra.launch"]
    request = {"action": "calibrate", "task_id": task, "candidate": {"id": "sample", "digest": "a" * 64},
               "boot_id": "boot", "machine_identity": "machine", "gpu_ids": [7], "recipe": {"platform": "cuda"}, "deadline": time.time() + 60}
    record.update(kind="capacity_calibration", container_id="b" * 64, network=None,
                  labels=worker.launch_labels(tmp_path, task, request["candidate"]["digest"], operation),
                  candidate_digest=request["candidate"]["digest"], space=worker.calibration_space({"disk_gib": 0.2, "memory_gib": 1}))
    obj.update(Id=record["container_id"], NetworkSettings={"Ports": None}, State={"Running": False, "Status": "exited", "ExitCode": 137,
                                                                                  "OOMKilled": True, "StartedAt": "first-start"})
    obj["Config"]["Labels"] = dict(record["labels"])
    obj["HostConfig"].update(NetworkMode="none", Runtime="runc", IpcMode="private", Tmpfs=record["space"]["tmpfs"], ShmSize=record["space"]["shm"],
                             LogConfig={"Type": "local", "Config": {"max-size": "512k", "max-file": "1", "compress": "false"}})
    worker.atomic(worker.state_path(tmp_path, task), record)
    row = {"operation_id": operation, "request_digest": worker.digest(request), "request": request, "status": "submitted", "pid": 88}
    worker.atomic(worker.journal(tmp_path, operation), row)
    worker.atomic(tmp_path / "pilot-executor.json", {"executor_epoch": "c" * 32})
    return request, row, record, obj


def run_fixture_watchdog(root, task, operation, waiting=None):
    container_file = root / "fixture-container.json"
    def inspect(_name):
        return json.loads(container_file.read_bytes()) if container_file.is_file() else None
    def docker(args, **_options):
        obj = inspect(None)
        assert obj and args[-1] == obj["Id"]
        if args[0] == "logs":
            return SimpleNamespace(returncode=0, stdout="", stderr="model diagnostics")
        if args[0] == "stop":
            obj["State"]["Running"] = False
            worker.atomic(container_file, obj)
        elif args[0] == "rm":
            assert not obj["State"]["Running"]
            container_file.unlink()
        else:
            raise AssertionError(args)

    with pytest.MonkeyPatch.context() as patch:
        use_node_file_locks(patch)
        wall_clock = time.time
        deadline = json.loads(worker.state_path(root, task).read_bytes())["deadline"]
        patch.setattr(worker.time, "time", lambda: deadline + 1 if (root / "fixture-expired").exists() else wall_clock())
        patch.setattr(worker, "identity", lambda: "machine")
        patch.setattr(worker, "boot", lambda: "boot")
        patch.setattr(worker, "alive", lambda row: bool(row))
        patch.setattr(worker, "inspect", inspect)
        patch.setattr(worker, "docker", docker)
        if waiting is not None:
            lock = worker.mutation_lock
            def announce_lock(root):
                waiting.set()
                return lock(root)
            patch.setattr(worker, "mutation_lock", announce_lock)
        worker.watch_service(root, task, operation)


@pytest.mark.parametrize("claimed", [0, 1])
def test_calibration_watchdog_precedes_and_reconciles_partial_device_claims(tmp_path, monkeypatch, node_file_locks, claimed):
    task, op, image = uuid.uuid4().hex, uuid.uuid4().hex, "sha256:" + "a" * 64
    request = {"task_id": task, "action": "calibrate", "gpu_ids": [0, 1], "workload": {"input_tokens": 16, "output_tokens": 8, "concurrency": 1},
               "machine_identity": "machine", "boot_id": "boot", "deadline": time.time() + 60,
               "recipe": {"platform": "cuda", "engine": "sglang", "attention_backends": ["torch_native"]},
               "candidate": {"id": "c1", "kind": "capacity_calibration", "digest": "b" * 64, "image_digest": image, "model_manifest_digest": "m",
                             "serving": {"attention_backend": "torch_native", "context_length": 512, "mem_fraction_static": 0.2, "disable_cuda_graph": True}},
               "model": {"path": "/fixture"}, "image": {"digest": image, "backend": "docker", "environment": {}},
               "limits": {"cpu_cores": 2, "memory_gib": 2, "disk_gib": 0.2}}
    row = {"operation_id": op, "request": request, "request_digest": worker.digest(request), "status": "submitted", "pid": 88}
    worker.atomic(worker.journal(tmp_path, op), row)
    state = worker.state_path(tmp_path, task)
    own, foreign = (tmp_path / "locks" / ("cuda-" + str(i) + ".json") for i in [0, 1])
    other = {"task_id": uuid.uuid4().hex, "operation_id": uuid.uuid4().hex}
    context = multiprocessing.get_context("spawn")
    waiting = context.Event()
    watcher = context.Process(target=run_fixture_watchdog, args=(tmp_path, task, op, waiting))
    class WorkerExited(BaseException):
        pass
    atomic = worker.atomic
    def write(path, value, **kwargs):
        atomic(path, value, **kwargs)
        if path == (own if claimed else state) and (claimed or value.get("watchdog")):
            assert json.loads(state.read_bytes())["watchdog"]["pid"] == watcher.pid
            assert own.exists() is bool(claimed) and not foreign.exists()
            worker.path_in(tmp_path, "operations/" + op + ".cancel").touch()
            assert waiting.wait(5) and not json.loads(state.read_bytes()).get("stopped")
            atomic(foreign, other)
            raise WorkerExited
    def start(root, task_id, operation):
        assert (root, task_id, operation) == (tmp_path, task, op)
        assert json.loads(state.read_bytes())["resources"] == ["cuda-0", "cuda-1"] and not own.exists() and not foreign.exists()
        watcher.start()
        return {"pid": watcher.pid, "boot_id": "boot", "start_ticks": "fixture"}
    def docker(args, **_):
        assert args == ["image", "inspect", image]
        return SimpleNamespace(stdout=json.dumps([{"Id": image, "Config": {}}]))
    def command(args, **_):
        return SimpleNamespace(stdout="" if "compute-apps" in args[1] else "0, GPU-0, 32000\n1, GPU-1, 32000")
    monkeypatch.setattr(worker, "identity", lambda: "machine")
    monkeypatch.setattr(worker, "boot", lambda: "boot")
    monkeypatch.setattr(worker, "alive", lambda _: True)
    monkeypatch.setattr(worker, "inspect", lambda _: None)
    monkeypatch.setattr(worker, "model_manifest", lambda *_a, **_kw: {"digest": "m", "bytes": 1024})
    monkeypatch.setattr(worker, "command", command)
    monkeypatch.setattr(worker, "docker", docker)
    monkeypatch.setattr(worker, "atomic", write)
    monkeypatch.setattr(worker, "start_service_watchdog", start)
    try:
        with pytest.raises(WorkerExited):
            worker.run_operation(tmp_path, op)
        watcher.join(8)
        assert watcher.exitcode == 0 and json.loads(state.read_bytes())["stopped"]
        assert not own.exists() and json.loads(foreign.read_bytes()) == other
    finally:
        if watcher.is_alive():
            watcher.terminate()
            watcher.join(5)
    monkeypatch.setattr(worker, "atomic", atomic)
    disputed = {**request, "gpu_ids": [2, 3]}
    other_op = uuid.uuid4().hex
    for stopped in (False, True):
        original = {**json.loads(state.read_bytes()), "stopped": stopped}
        atomic(state, original)
        atomic(worker.journal(tmp_path, other_op), {**row, "operation_id": other_op, "request": disputed, "request_digest": worker.digest(disputed)})
        worker.run_operation(tmp_path, other_op)
        rejected = json.loads(worker.journal(tmp_path, other_op).read_bytes())
        assert rejected["status"] == "failed" and rejected["cleanup_confirmed"] and rejected["error_type"] == "ServiceAlreadyOwned"
        assert json.loads(state.read_bytes()) == original and json.loads(foreign.read_bytes()) == other
    monkeypatch.setattr(worker, "alive", lambda _: False)
    recovered = worker.dispatch(tmp_path, "recover_calibration", {"operation_id": op, "request_sha256": row["request_digest"]})
    assert recovered["status"] == "cancelled" and recovered["cleanup_confirmed"] and json.loads(foreign.read_bytes()) == other


@pytest.mark.parametrize("trigger", ["cancel", "deadline"])
def test_node_watchdog_reclaims_original_while_calibration_worker_is_blocked(tmp_path, monkeypatch, failed_calibration, trigger):
    request, row, record, obj = failed_calibration
    task, op, container = request["task_id"], row["operation_id"], record["container_id"]
    request.update(gpu_uuids=["GPU-7"], workload={"input_tokens": 16, "output_tokens": 8, "concurrency": 1})
    record["deadline"] = request["deadline"]
    row["request_digest"] = worker.digest(request)
    worker.atomic(worker.journal(tmp_path, op), row)
    record["resources"] = ["cuda-7", "cuda-8"]
    worker.atomic(worker.state_path(tmp_path, task), record)
    own_claim, other_claim = (tmp_path / "locks" / (name + ".json") for name in record["resources"])
    worker.atomic(own_claim, {"task_id": task, "operation_id": op})
    foreign = {"task_id": uuid.uuid4().hex, "operation_id": uuid.uuid4().hex}
    worker.atomic(other_claim, foreign)
    container_file = tmp_path / "fixture-container.json"
    obj["State"].update(Running=False, Status="created")
    worker.atomic(container_file, obj)
    observed, resume = threading.Event(), threading.Event()
    def sample(*_):
        observed.set()
        assert resume.wait(25)
        return {"container_id": container, "started_at": "first-start"}, {"observed_at": time.time()}
    def docker(args, **_):
        if args == ["start", container]:
            obj["State"].update(Running=True, Status="running", OOMKilled=False)
            worker.atomic(container_file, obj)
        else:
            assert args[0] == "exec" and args[1] == container and not container_file.exists()
            return SimpleNamespace(returncode=1, stdout="")
    monkeypatch.setattr(worker, "create_service", lambda *_: record)
    monkeypatch.setattr(worker, "inspect", lambda _: json.loads(container_file.read_bytes()) if container_file.is_file() else None)
    monkeypatch.setattr(worker, "docker", docker)
    monkeypatch.setattr(worker, "calibration_idle", lambda *_: [8192])
    monkeypatch.setattr(worker.CalibrationMemorySampler, "__enter__", lambda sampler: sampler)
    monkeypatch.setattr(worker, "startup_cgroup_sample", sample)
    expired = tmp_path / "fixture-expired"
    wall_clock = time.time
    monkeypatch.setattr(worker.time, "time", lambda: request["deadline"] + 1 if expired.exists() else wall_clock())
    runner = threading.Thread(target=worker.run_operation, args=(tmp_path, op))
    watcher = multiprocessing.get_context("spawn").Process(target=run_fixture_watchdog, args=(tmp_path, task, op))
    runner.start()
    try:
        assert observed.wait(5)
        assert worker.dispatch(tmp_path, "submit", {"operation_id": op, "request": request})["status"] == "running"
        with pytest.raises(ValueError, match="different effects"):
            worker.dispatch(tmp_path, "submit", {"operation_id": op, "request": {**request, "gpu_ids": [8]}})
        recovery = {"operation_id": op, "request_sha256": row["request_digest"]}
        if trigger == "cancel":
            with pytest.raises(ValueError, match="is stopping"):
                worker.dispatch(tmp_path, "recover_calibration", recovery)
        else:
            expired.touch()
        watcher.start()
        watcher.join(8)
        assert watcher.exitcode == 0 and runner.is_alive()
        assert not own_claim.exists() and not container_file.exists()
        assert json.loads(other_claim.read_bytes()) == foreign
        assert json.loads(worker.state_path(tmp_path, task).read_bytes())["stopped"]
        assert json.loads(worker.journal(tmp_path, op).read_bytes())["failure_log"]["status"] == "captured"
        assert (tmp_path / "operations" / (op + ".cancel")).exists() is (trigger == "cancel")
    finally:
        resume.set()
        runner.join(8)
        if watcher.is_alive():
            watcher.terminate()
            watcher.join(5)
    assert not runner.is_alive()
    recovered = worker.dispatch(tmp_path, "recover_calibration", {**recovery, "include_failure_log": True})
    assert recovered["status"] == "cancelled" and recovered["cleanup_confirmed"]
    assert recovered["failure_archive"]["container_id"] == container and not recovered.get("startup_cgroup_v2")


@pytest.mark.parametrize("reconciled", [False, True])
def test_dead_calibration_status_preserves_concurrent_failure_receipt(tmp_path, monkeypatch, failed_calibration, reconciled):
    _, row, _, _ = failed_calibration
    path = worker.journal(tmp_path, row["operation_id"])
    checkpoint = {**row, "failure_log": {"status": "captured", "sha256": "a" * 64}}
    if reconciled:
        checkpoint.update(status="cancelled", cleanup_confirmed=True)
    def absent(receipt):
        if "failure_log" not in receipt:
            worker.atomic(path, checkpoint)
        return False
    monkeypatch.setattr(worker, "alive", absent)
    status = worker.dispatch(tmp_path, "status", {"operation_id": row["operation_id"]})
    assert status["status"] == ("cancelled" if reconciled else "unknown")
    assert json.loads(path.read_bytes()) == status and status["failure_log"] == checkpoint["failure_log"]


@pytest.mark.parametrize("mode", ["exit", "empty", "running", "expired_watchdog", "recovery", "docker_failure", "foreign", "restart", "changed_state"])
def test_node_reclaims_calibration_and_only_explicit_recovery_returns_original_private_log(tmp_path, monkeypatch, failed_calibration, mode):
    request, row, record, obj = failed_calibration
    op, task, container = row["operation_id"], request["task_id"], record["container_id"]
    state = worker.state_path(tmp_path, task)
    journal = worker.journal(tmp_path, op)
    running = mode in {"running", "expired_watchdog"}
    if running:
        obj["State"].update(Running=True, Status="running", OOMKilled=False, ExitCode=0)
    if mode == "foreign":
        obj["Config"]["Labels"]["pilot.infra.launch"] = "d" * 32
    if mode == "expired_watchdog":
        record["deadline"] = 0
        worker.atomic(state, record)
        assert not worker.calibration_container(obj, record)
    stdout = "" if mode == "empty" else "界" * 7000
    stderr = "" if mode == "empty" else "x" * 17000 + "private model diagnostic"
    actions = []

    def docker(args, **options):
        actions.append(args[0])
        if args == ["logs", container]:
            assert options == {"check": False, "encoding": "utf-8", "errors": "replace", "timeout": 8}
            if mode == "restart":
                obj["State"]["StartedAt"] = "later-start"
            if mode == "changed_state":
                worker.atomic(state, {**record, "updated": True})
            return SimpleNamespace(returncode=int(mode == "docker_failure"), stdout=stdout, stderr=stderr)
        if args == ["stop", "--time", "10", container]:
            obj["State"]["Running"] = False
        elif args == ["rm", container]:
            obj.clear()
        else:
            pytest.fail("Unexpected Docker action " + str(args))

    def fail(*_):
        raise ValueError("Node Docker operation failed (exit 1): private model diagnostic")

    monkeypatch.setattr(worker, "docker", docker)
    monkeypatch.setattr(worker, "perform", fail)
    assert worker.dispatch(tmp_path, "logs", {"task_id": task}) == {"text": ""}
    payload = {"operation_id": op, "request_sha256": row["request_digest"]}
    if mode == "expired_watchdog":
        worker.watch_service(tmp_path, task, op)
    if mode in {"recovery", "expired_watchdog"}:
        monkeypatch.setattr(worker, "alive", lambda receipt: "pilot.infra.launch" in receipt)
        public = worker.dispatch(tmp_path, "recover_calibration", payload)
        assert public["status"] == "cancelled"
    else:
        worker.run_operation(tmp_path, op)
        public = json.loads(journal.read_bytes())
        assert public["error"] == "Node Docker operation failed (exit 1)"
    if mode == "foreign":
        assert not actions and public["status"] == "unknown" and not public.get("cleanup_confirmed")
        assert not json.loads(state.read_bytes()).get("stopped")
        assert public["failure_log"] == {"status": "unavailable"}
        return
    assert actions == ["logs", *(["stop"] if running else []), "rm"]
    assert public["cleanup_confirmed"] and json.loads(state.read_bytes())["stopped"]
    assert worker.dispatch(tmp_path, "recover_calibration", payload) == public
    assert worker.dispatch(tmp_path, "recover_calibration", {**payload, "include_failure_log": "true"}) == public
    assert worker.dispatch(tmp_path, "lookup", payload) == public
    assert worker.dispatch(tmp_path, "export", {})["operations"] == [public]
    assert "failure_archive" not in public and "private model diagnostic" not in json.dumps(public)
    private = worker.dispatch(tmp_path, "recover_calibration", {**payload, "include_failure_log": True})
    path = journal.with_suffix(".failure")
    if mode in {"restart", "changed_state", "docker_failure"}:
        assert private == public and private["failure_log"] == {"status": "unavailable"} and not path.exists()
        return
    archive = private["failure_archive"]
    assert json.loads(path.read_bytes()) == archive
    if os.name == "posix":
        assert path.stat().st_mode & 0o077 == 0
    assert public["failure_log"] == {"status": "captured", "sha256": worker.digest(archive)}
    assert archive == {"task_id": task, "node_operation_id": op, "node_request_sha256": worker.digest(request),
                       "candidate_digest": record["candidate_digest"], "machine_identity": "machine", "boot_id": "boot",
                       "container_id": container, "started_at": "first-start", "container_state": "running" if running else "exited",
                       "exit_code": None if running else 137, "oom_killed": not running,
                       **{k: {"tail_b64": base64.b64encode(data[-16384:]).decode("ascii"), "tail_bytes": min(len(data), 16384), "limited": len(data) > 16384}
                          for k, data in (("stdout", stdout.encode()), ("stderr", stderr.encode()))}}
    binding = {"task_id": task, "operation_id": op, "request_sha256": row["request_digest"], "candidate_digest": record["candidate_digest"],
               "scope": {"machine_identity": request["machine_identity"], "boot_id": request["boot_id"]}}
    summary = failure_log_summary(archive, binding, public["failure_log"]["sha256"])
    assert summary["oom_killed"] is (not running) and "private model diagnostic" not in json.dumps(summary)
    for changed in [json.dumps({**archive, "started_at": "replacement"}).encode(), b"x" * 65537, None]:
        if changed is None:
            path.unlink()
        else:
            path.write_bytes(changed)
        reply = worker.dispatch(tmp_path, "recover_calibration", {**payload, "include_failure_log": True})
        assert reply == {**public, "failure_log": {"status": "unavailable"}}


def test_remote_profile_only_reads_the_approved_generation_and_reclaims_after_expiry(tmp_path, monkeypatch):
    task, obj, record, _ = contract(tmp_path, monkeypatch)
    launch = record["labels"]["pilot.infra.launch"]
    record.update(profile_grant_id="c" * 32, container_id="a" * 64, candidate_digest="b" * 64,
                  labels=worker.launch_labels(tmp_path, task, "b" * 64, launch))
    obj.update(Id=record["container_id"])
    obj["Config"]["Labels"] = record["labels"]
    obj["HostConfig"]["Tmpfs"] = {"/pilot-profile": worker.PROFILE_MOUNT}
    worker.atomic(worker.state_path(tmp_path, task), record)
    worker.atomic(tmp_path / "pilot-executor.json", {"executor_epoch": "e" * 32})
    monkeypatch.setattr(worker, "fcntl", SimpleNamespace(flock=lambda *_: None, LOCK_EX=1))
    scope = {"task_id": task, "job_id": "d" * 32, "candidate_digest": record["candidate_digest"], "container_id": obj["Id"],
             "started_at": obj["State"]["StartedAt"], "launch_operation": launch, "machine_identity": "machine", "boot_id": "boot",
             "grant_id": record["profile_grant_id"], "worker_sha256": worker.sha(Path(worker.__file__)), "executor_epoch": "e" * 32}
    calls = []
    def docker(args, **options):
        assert args[:6] == ["exec", obj["Id"], "python3", "-I", "-B", "-c"] and args[6] == worker.PROFILE_FILES
        op = args[7]
        calls.append(op)
        return SimpleNamespace(returncode=0, stdout=json.dumps({"prepare": [1, 2], "manifest": [], "cleanup": True}[op]))
    monkeypatch.setattr(worker, "docker", docker)
    def perform(op, target=scope, **extras):
        return worker.dispatch(tmp_path, "service_profile", {"op": op, "scope": target, **extras})
    assert perform("prepare")["value"] is True
    for key in ("started_at", "executor_epoch", "container_id", "grant_id", "candidate_digest"):
        with pytest.raises(ValueError):
            perform("manifest", {**scope, key: "f" * len(scope[key])})
    with pytest.raises(ValueError, match="already exists"):
        perform("prepare")
    with pytest.raises(ValueError, match="Invalid"):
        perform("read", index=0, offset=-1)
    assert perform("manifest") == {"scope": scope, "op": "manifest", "value": []}
    def timeout(*args, **kwargs):
        raise subprocess.TimeoutExpired("private arguments", 20)
    with monkeypatch.context() as patch:
        patch.setattr(worker, "docker", timeout)
        with pytest.raises(ValueError, match="^Original profile file operation timed out$"):
            perform("manifest")
    record["deadline"] = 0
    worker.atomic(worker.state_path(tmp_path, task), record)
    with pytest.raises(ValueError):
        perform("manifest")
    assert perform("cleanup")["value"] is True and perform("cleanup")["value"] is True
    assert calls == ["prepare", "manifest", "cleanup"]


@pytest.mark.skipif(os.name != "posix", reason="Linux container uses directory descriptors")
def test_node_trace_reader_preserves_bytes_and_refuses_links(tmp_path):
    program = worker.PROFILE_FILES.replace("os.open('/pilot-profile',with_mount)", "os.open(" + repr(str(tmp_path)) + ",with_mount)")
    job = "b" * 32
    def run(op, anchor=None, index=0, offset=0):
        result = subprocess.run([sys.executable, "-I", "-B", "-c", program, op, job, json.dumps(anchor), str(index), str(offset)],
                                capture_output=True, text=True, timeout=5)
        return json.loads(result.stdout) if result.returncode == 0 else None
    original = run("prepare")
    content = b"z" * (512 * 1024 + 37)
    native = tmp_path / job / "private-hostname.trace.json"
    native.write_bytes(content)
    assert run("manifest", original) == [{"file": "rank-00.json", "bytes": len(content), "sha256": hashlib.sha256(content).hexdigest()}]
    assert base64.b64decode(run("read", original, offset=512 << 10)) == content[512 << 10:]
    assert run("manifest", [0, 0]) is None
    os.link(native, native.with_name("link.json"))
    assert run("manifest", original) is None
    assert run("cleanup", original) is True and not (tmp_path / job).exists()


def calibration_rank_evidence(gpu_ids, gpu_uuids, container_id, operation_id):
    platform = "musa" if gpu_uuids[0].startswith("musa-") else "cuda"
    visible = ",".join(str(i) for i in range(len(gpu_ids))) if platform == "musa" else ",".join(gpu_uuids)
    init = {"pid": 1, "host_pid": 3500, "pid_ns": 4500, "start_ticks": 100}
    markers, rows = [], []
    for rank, uid in enumerate(gpu_uuids):
        process = {"pid": 20 + rank, "pid_ns": init["pid_ns"], "start_ticks": 110 + rank}
        markers.append({**process, "operation_id": operation_id, "rank": rank, "local_gpu": rank})
        rows.append({**process, "host_pid": 3600 + rank, "visible_devices": visible, "memory_mib": {uid: 4096}})
    sample = {"init": init, "devices": [list(pair) for pair in zip(gpu_ids, gpu_uuids, strict=True)], "processes": rows}
    return {"method": "sglang_tp_residency_v1", "platform": platform, "operation_id": operation_id, "container_id": container_id,
            "markers": markers, "samples": {phase: json.loads(json.dumps(sample)) for phase in ("loaded", "warmed")}}


def accounting_checkpoint(monkeypatch, residency, uuids, origin, phase_end, peaks, *, denied=False, capture=worker.calibration_accounting_sample):
    processes = {next(iter(p['memory_mib'])): p for p in residency['processes']}
    devices = {}
    for uid, peak in zip(uuids, peaks, strict=True):
        pid = processes[uid]['host_pid']
        devices[uid] = f'''<gpu><uuid>{uid}</uuid><product_architecture>Ampere</product_architecture><accounting_mode>Enabled</accounting_mode>
          <gpu_virtualization_mode><virtualization_mode>None</virtualization_mode></gpu_virtualization_mode><mig_mode><current_mig>Disabled</current_mig></mig_mode>
          <accounted_processes><accounted_process_info><pid>9999</pid><is_running>0</is_running><max_memory_usage>32768 MiB</max_memory_usage></accounted_process_info>
          <accounted_process_info><pid>{pid}</pid><is_running>1</is_running><max_memory_usage>{peak} MiB</max_memory_usage></accounted_process_info></accounted_processes></gpu>'''
    def query(argv, *, timeout):
        assert argv[:-1] == ['nvidia-smi', '-q', '-x', '-i'] and 0 < timeout <= 4
        if denied:
            raise PermissionError('accounting query denied')
        return SimpleNamespace(stdout='<nvidia_smi_log>' + devices[argv[-1]] + '</nvidia_smi_log>')
    identities = {p['host_pid']: {k: p[k] for k in ('pid', 'host_pid', 'start_ticks', 'pid_ns')} for p in processes.values()}
    times = iter([origin + phase_end + 10, origin + phase_end + 20])
    with monkeypatch.context() as patch:
        patch.setattr(worker, 'command', query)
        patch.setattr(worker, 'calibration_process', lambda path: identities[int(path.name)])
        patch.setattr(worker.time, 'monotonic_ns', lambda: next(times))
        return capture(residency, uuids, origin)


def calibration_pool_evidence(ranks):
    def tensor(marker, width, dtype, storage):
        device = [ranks["platform"], marker["local_gpu"]]
        return {"device": device, "shape": [30, 128, width], "stride": [128 * width, width, 1],
                "dtype": dtype, "offset": 0, "storage": storage}
    conv_width, ssm_width = 256 // len(ranks["markers"]), 8192 // len(ranks["markers"])
    rows = [{**m, "pool": {"layers": 30, "slots": 127, "conv": [tensor(m, conv_width, "bfloat16", 0)],
             "ssm": tensor(m, ssm_width, "float32", 1), "storages": [30 * 128 * conv_width * 2, 30 * 128 * ssm_width * 4]}}
            for m in ranks["markers"]]
    for row in rows:
        bind_pool_file(row, ranks)
    return rows


def bind_pool_file(row, ranks):
    data = json.dumps({k: v for k, v in row.items() if k != "fd_samples"}, sort_keys=True, separators=(",", ":")).encode()
    process = next(p for p in ranks["samples"]["loaded"]["processes"] if p["pid"] == row["pid"])
    live = {"dev": 1, "ino": 900 + row["rank"], "seals": 15, "size": len(data), "sha256": hashlib.sha256(data).hexdigest(),
            "host_pid": process["host_pid"]}
    row["fd_samples"] = {phase: live.copy() for phase in ("loaded", "warmed")}


def pool_phase_sample(rows, phase):
    return {row["fd_samples"][phase]["host_pid"]: ({k: v for k, v in row.items() if k != "fd_samples"}, row["fd_samples"][phase])
            for row in rows}


@pytest.mark.parametrize("change", ["flat", "page_major", "missing", "duplicate", "other_job", "wrong_pid", "wrong_device",
                                    "wrong_slots", "unused_storage", "overlap", "other_allocation", "noncontiguous", "over_residency",
                                    "replaced_fd", "mutable_fd", "other_owner", "wrong_digest"])
def test_state_pool_attribution_replays_tensor_storage_and_process_identity(change):
    ids, uuids, op, container = [3, 1], ["musa-3", "musa-1"], "b" * 32, "a" * 64
    ranks = calibration_rank_evidence(ids, uuids, container, op)
    layout = worker.calibration_rank_mapping(ranks, ids, uuids, container, op)
    pools = calibration_pool_evidence(ranks)
    first, second = pools
    pool = first["pool"]
    conv, ssm = pool["conv"][0], pool["ssm"]
    if change in {"page_major", "overlap"}:
        storage = sum(pool["storages"])
        pool["storages"] = [storage]
        conv["stride"] = [128, storage // (128 * 2), 1]
        ssm.update(stride=[4096, storage // (128 * 4), 1], offset=30 * 128 * 2 // 4, storage=0)
        if change == "overlap":
            ssm["offset"] -= 1
    elif change == "missing":
        pools.pop()
    elif change == "duplicate":
        pools[1] = first
    elif change == "other_job":
        first["operation_id"] = "c" * 32
    elif change == "wrong_pid":
        first["pid"] = second["pid"]
    elif change == "wrong_device":
        conv["device"] = ["musa", 1]
    elif change == "wrong_slots":
        pool["slots"] += 1
    elif change == "unused_storage":
        pool["storages"][0] += 1
    elif change == "other_allocation":
        pool["storages"].append(10)
    elif change == "noncontiguous":
        ssm["stride"][-1] = 0
    elif change == "over_residency":
        pool["storages"][0] = 4200 * 2**20
    bind_pool_file(first, ranks)
    if change == "replaced_fd":
        first["fd_samples"]["warmed"]["ino"] += 1
    elif change == "mutable_fd":
        for snapshot in first["fd_samples"].values():
            snapshot["seals"] = 7
    elif change == "other_owner":
        for snapshot in first["fd_samples"].values():
            snapshot["host_pid"] = 999
    elif change == "wrong_digest":
        for snapshot in first["fd_samples"].values():
            snapshot["sha256"] = "b" * 64
    pools.reverse()
    samples = {phase: pool_phase_sample(pools, phase) for phase in ("loaded", "warmed")}
    captured = worker.calibration_pool_receipt(samples, ranks, ids, uuids, [65536, 65536])
    if change not in {"flat", "page_major"}:
        assert captured is None
        with pytest.raises(ValueError):
            worker.rank_state_pool(pools, layout, ranks, uuids, [65536, 65536])
        return
    assert captured == pools
    result = worker.rank_state_pool(captured, layout, ranks, uuids, [65536, 65536])
    assert [(row["rank"], row["gpu_id"]) for row in result] == [(0, 3), (1, 1)]
    assert result[0] == {"rank": 0, "gpu_id": 3, "slots": 127, "layers": 30, "conv_bytes": 983040, "ssm_bytes": 62914560,
                         "storage_bytes": 63897600, "conv_dtypes": ["bfloat16"], "ssm_dtype": "float32"}


@pytest.mark.parametrize("change", ["valid", "rank_swap", "repeated_rank", "wrong_gpu", "host_pid_reuse", "new_start", "other_namespace",
                                    "other_container", "other_job", "ambiguous_memory", "replaced_gpu", "wrong_visibility",
                                    "duplicate_process", "other_pid", "other_init", "missing_stage", "unapproved_gpu", "bool_id",
                                    "cuda_per_process", "wrong_single_uuid", "wrong_local_ordinal"])
def test_rank_mapping_recomputes_two_live_snapshots_for_the_reviewed_physical_cards(change):
    ids, uids, container, op = [3, 1], ["GPU-3", "GPU-1"], "a" * 64, "b" * 32
    raw = calibration_rank_evidence(ids, uids, container, op)
    raw["markers"].reverse()
    loaded, warmed = raw["samples"]["loaded"], raw["samples"]["warmed"]
    row = warmed["processes"][0]
    if change == "rank_swap":
        for marker in raw["markers"]:
            marker.update(rank=1 - marker["rank"], local_gpu=1 - marker["local_gpu"])
    elif change == "repeated_rank":
        raw["markers"][0].update(rank=0, local_gpu=0)
    elif change == "wrong_gpu":
        row["memory_mib"] = {uids[1]: 4096}
    elif change == "host_pid_reuse":
        row["host_pid"] += 100
    elif change == "new_start":
        row["start_ticks"] += 2
    elif change == "other_namespace":
        row["pid_ns"] += 7
    elif change == "other_container":
        raw["container_id"] = "c" * 64
    elif change == "other_job":
        raw["markers"][0]["operation_id"] = "c" * 32
    elif change == "ambiguous_memory":
        row["memory_mib"][uids[1]] = 4000
    elif change == "replaced_gpu":
        loaded["devices"][0][1] = "GPU-other"
    elif change == "wrong_visibility":
        row["visible_devices"] = ",".join(reversed(uids))
    elif change == "duplicate_process":
        warmed["processes"][1] = row
    elif change == "other_pid":
        raw["markers"][0]["pid"] += 100
    elif change == "other_init":
        warmed["init"]["start_ticks"] -= 2
    elif change == "missing_stage":
        del raw["samples"]["loaded"]
    elif change == "unapproved_gpu":
        row["memory_mib"]["GPU-other"] = 10
    elif change == "bool_id":
        warmed["devices"][1][0] = True
    elif change in {"cuda_per_process", "wrong_single_uuid", "wrong_local_ordinal"}:
        for marker in raw["markers"]:
            marker["local_gpu"] = 0
        for sample in (loaded, warmed):
            for proc, uid in zip(sample["processes"], uids, strict=True):
                proc["visible_devices"] = uid
        if change == "wrong_single_uuid":
            row["visible_devices"] = uids[1]
        elif change == "wrong_local_ordinal":
            raw["markers"][0]["local_gpu"] = 1
    else:
        row["memory_mib"][uids[1]] = 64
        warmed["processes"].reverse()
    mapping = worker.calibration_rank_mapping(raw, ids, uids, container, op)
    assert mapping == ([{"rank": 0, "gpu_id": 3}, {"rank": 1, "gpu_id": 1}] if change in {"valid", "cuda_per_process"} else None)


@pytest.mark.parametrize("platform", ["cuda", "musa"])
def test_rank_capture_joins_vendor_memory_to_the_live_container_process(tmp_path, monkeypatch, platform):
    ids, container, op = [3, 1], "a" * 64, "b" * 32
    uids = ["musa-03:00.0", "musa-01:00.0"] if platform == "musa" else ["GPU-3", "GPU-1"]
    raw = calibration_rank_evidence(ids, uids, container, op)
    model = raw["samples"]["loaded"]
    namespace = tmp_path / "namespace"
    namespace.touch()
    variable = "MUSA_VISIBLE_DEVICES" if platform == "musa" else "CUDA_VISIBLE_DEVICES"
    for row in [model["init"], *model["processes"]]:
        proc = tmp_path / str(row["host_pid"])
        (proc / "ns").mkdir(parents=True)
        (proc / "ns/pid").hardlink_to(namespace)
        (proc / "stat").write_text(f"{row['host_pid']} (scheduler TP) S " + "0 " * 18 + str(row["start_ticks"]))
        (proc / "status").write_bytes(f"NSpid:\t{row['host_pid']}\t{row['pid']}\n".encode())
        if "visible_devices" in row:
            (proc / "environ").write_bytes(("UNRELATED=value\0" + variable + "=" + row["visible_devices"] + "\0").encode())
        row["pid_ns"] = namespace.stat().st_ino
    for marker in raw["markers"]:
        marker["pid_ns"] = namespace.stat().st_ino
    vendor = [
        "1 S5000 | 01:00.0 | 5% 8192MiB(32000MiB)\n3 S5000 | 03:00.0 | 2% 4096MiB(32000MiB)\n"
        "Processes:\n1 3601 sglang 4096MiB\n3 3600 sglang 4096MiB",
        "1, GPU-1\n3, GPU-3", "GPU-1, 3601, 4096\nGPU-3, 3600, 4096",
    ]
    def command(args, **_):
        return SimpleNamespace(stdout=vendor[0 if platform == "musa" else 2 if "compute-apps" in args[1] else 1])
    def docker(args, **_):
        assert args == ["top", container, "-eo", "pid"]
        return SimpleNamespace(stdout="PID\n3500\n3601\n3600\n")
    monkeypatch.setattr(worker, "command", command)
    monkeypatch.setattr(worker, "docker", docker)
    record = {"container_id": container, "gpu_ids": ids, "platform": platform}
    obj = {"Id": container, "State": {"Pid": model["init"]["host_pid"]}}
    samples = {phase: worker.calibration_rank_sample(obj, record, uids, proc=tmp_path) for phase in ("loaded", "warmed")}
    log = "\n".join("PILOT_TP_RANK " + json.dumps(marker) for marker in raw["markers"])
    result = worker.calibration_rank_receipt(log, samples, record, uids, op)
    assert worker.calibration_rank_mapping(result, ids, uids, container, op) == [{"rank": 0, "gpu_id": 3}, {"rank": 1, "gpu_id": 1}]
    assert result["samples"]["loaded"]["processes"][0]["host_pid"] == 3601
    assert worker.calibration_rank_receipt(log + "\n" + log, samples, record, uids, op) is None
    assert worker.calibration_rank_receipt(log.replace("PILOT_TP_RANK ", "PILOT_TP_RANK {"), samples, record, uids, op) is None
    vendor[0] += "\n1 999 other 1MiB"
    vendor[2] += "\nGPU-1, 999, 1"
    assert worker.calibration_rank_sample(obj, record, uids, proc=tmp_path) is None


@pytest.mark.parametrize("change", ["valid", "foreign", "changed_process", "conflicting_pid", "other_container", "extra_marker",
                                    "missing_marker", "bad_marker", "duplicate_host", "foreign_device", "permission_denied", "holder_changed",
                                    "rotated_markers", "missing_scheduler", "helper_exited", "variable_absent", "variable_duplicate",
                                    "environment_large", "variable_non_ascii", "variable_outside", "environment_unterminated", "exited_during_read"])
@pytest.mark.parametrize("platform", ["cuda", "musa"])
def test_auxiliary_gpu_processes_require_two_owned_samples_and_distinct_live_scheduler_markers(monkeypatch, change, platform):
    ids, container, op = [3, 1], "a" * 64, "b" * 32
    uids = ["musa-03", "musa-01"] if platform == "musa" else ["GPU-3", "GPU-1"]
    raw = calibration_rank_evidence(ids, uids, container, op)
    sample = raw["samples"]["loaded"]
    init, ranks = sample["init"], sample["processes"]
    helpers = [{**init, "pid": 40 + i, "host_pid": 3700 + i, "start_ticks": 211 + i} for i in range(2)]
    identities = {p["host_pid"]: {k: p[k] for k in init} for p in [init, *ranks, *helpers]}
    memory = {p["host_pid"]: p["memory_mib"] for p in ranks}
    memory.update({p["host_pid"]: dict.fromkeys(uids, 48) for p in helpers})
    if change == "foreign":
        memory[9900] = {uids[0]: 3}
    elif change == "missing_scheduler":
        del memory[ranks[1]["host_pid"]]
    logs = raw["markers"].copy()
    if change == "extra_marker":
        logs.append(logs[0])
    elif change == "missing_marker":
        logs.pop()
    elif change == "bad_marker":
        logs[0] = {**logs[0], "start_ticks": 999}
    log = "\n".join("PILOT_TP_RANK " + json.dumps(m) for m in logs)
    reads = []
    def docker(args, **kw):
        if args == ["logs", container]:
            return SimpleNamespace(stdout=log)
        assert args == ["top", container, "-eo", "pid"]
        reads.append(1)
        pids = [p for p in identities if change != "holder_changed" or len(reads) != 2 or p != helpers[0]["host_pid"]]
        return SimpleNamespace(stdout="PID\n" + "\n".join(map(str, pids)))
    def environment(path, *args):
        assert int(path.parent.name) in {p["host_pid"] for p in ranks}
        if change == "permission_denied":
            raise PermissionError
        if change == "exited_during_read":
            raise FileNotFoundError
        import io
        key, value = (b"MUSA_VISIBLE_DEVICES=", b"0,1") if platform == "musa" else (b"CUDA_VISIBLE_DEVICES=", b"GPU-3,GPU-1")
        normal = key + value + b"\0"
        entries = {"variable_absent": b"\0" * 32, "variable_duplicate": normal * 2, "environment_large": normal + b"\0" * 65536,
                   "variable_non_ascii": key + b"\xff\0", "variable_outside": key + b"3,8\0", "environment_unterminated": normal[:-1]}
        return io.BytesIO(entries.get(change, normal))
    monkeypatch.setattr(worker, "docker", docker)
    monkeypatch.setattr(worker, "calibration_process", lambda path: identities[int(path.name)])
    monkeypatch.setattr(worker, "calibration_process_memory", lambda _: (dict(zip(ids, uids, strict=True)), memory))
    monkeypatch.setattr(worker.Path, "open", environment)
    record = {"container_id": container, "platform": platform, "gpu_ids": ids}
    diagnostic, samples = {}, {}
    for phase in ("loaded", "warmed"):
        if phase == "warmed" and change == "helper_exited":
            del memory[helpers[0]["host_pid"]]
            del identities[helpers[0]["host_pid"]]
        samples[phase] = worker.calibration_rank_sample({"Id": container, "State": {"Pid": init["host_pid"]}}, record, uids, op, diagnostic)
        if samples[phase] is None:
            assert diagnostic["reason"] == {"foreign": "unattributed_resident", "extra_marker": "scheduler_markers", "missing_marker": "scheduler_markers",
                "bad_marker": "process_generation", "permission_denied": "visibility_denied", "holder_changed": "process_generation",
                "missing_scheduler": "scheduler_residency", "variable_absent": "visibility_absent", "variable_duplicate": "visibility_duplicate",
                "environment_large": "visibility_limit", "variable_non_ascii": "visibility_invalid", "variable_outside": "visibility_invalid",
                "environment_unterminated": "visibility_invalid", "exited_during_read": "process_generation"}[change]
            assert set(diagnostic) <= {"reason", "residents", "marker_count"}
            return
    original = worker.calibration_rank_receipt(log, samples, record, uids, op)
    assert original["method"] == "sglang_tp_residency_v2" and all(len(s["processes"]) == 2 for s in samples.values())
    assert [len(s["auxiliary_processes"]) for s in samples.values()] == [2, 1 if change == "helper_exited" else 2]
    helper = samples["warmed"]["auxiliary_processes"][0]
    if change == "changed_process":
        helper["start_ticks"] += 1
    elif change == "conflicting_pid":
        helper["pid"] = ranks[0]["pid"]
    elif change == "duplicate_host":
        helper["host_pid"] = ranks[0]["host_pid"]
    elif change == "foreign_device":
        helper["memory_mib"] = {"musa-foreign": 1}
    elif change == "other_container":
        samples["warmed"]["container_id"] = "f" * 64
    elif change == "rotated_markers":
        swapped = [{**marker, "rank": 1 - marker["rank"], "local_gpu": 1 - marker["local_gpu"]} for marker in logs]
        samples["warmed"]["markers_sha256"] = worker.digest(sorted(swapped, key=lambda marker: marker["rank"]))
    layout = worker.calibration_rank_mapping(original, ids, uids, container, op)
    if change in {"valid", "helper_exited"}:
        assert layout == [{"rank": 0, "gpu_id": 3}, {"rank": 1, "gpu_id": 1}]
        assert len(worker.rank_state_pool(calibration_pool_evidence(original), layout, original, uids, [32000, 32000])) == 2
    else:
        assert layout is None


@pytest.mark.parametrize("case", ["supported", "different_version", "different_runtime", "shadowed_package", "legacy_job"])
def test_pinned_calibration_preserves_scheduler_environment_before_first_import(tmp_path, case):
    library = tmp_path / "installed"
    package = library / "setproctitle"
    package.mkdir(parents=True)
    module = "import os\nfirst_import = os.environ.get('SPT_NOENV')\n"
    (package / "__init__.py").write_text(module)
    (library / "sitecustomize.py").write_text("import setproctitle\n")
    version = "1.3.7" if case == "different_version" else "1.3.8"
    metadata = library / f"setproctitle-{version}.dist-info"
    metadata.mkdir()
    (metadata / "METADATA").write_text(f"Metadata-Version: 2.1\nName: setproctitle\nVersion: {version}\n")
    roots = [str(library)]
    if case == "shadowed_package":
        shadow = tmp_path / "shadow" / "setproctitle"
        shadow.mkdir(parents=True)
        (shadow / "__init__.py").write_text(module)
        roots.insert(0, str(shadow.parent))
    environment = {**os.environ, "PYTHONPATH": os.pathsep.join(roots), "PYTHONDONTWRITEBYTECODE": "1"}
    environment.pop("SPT_NOENV", None)
    profile = {"torch_musa_runtime": "different" if case == "different_runtime" else "2.9.0.post1+0217ad8"}
    args = [{}, {}, "operation"] + ([] if case == "legacy_job" else [profile])
    script = "import setproctitle;print('first_import',setproctitle.first_import)"
    boot = worker.CALIBRATION_BOOT.replace("/tmp/pilot-calibration.py", (tmp_path / "guest.py").as_posix())
    reply = subprocess.run([sys.executable, "-B", "-c", boot, script, json.dumps(args)], cwd=tmp_path,
                           env=environment, capture_output=True, text=True, check=True, timeout=20)
    assert reply.stdout.strip() == ("first_import 1" if case == "supported" else "first_import None")


@pytest.mark.parametrize("actual_rank,actual_gpu,expected", [(1, 1, True), (0, 1, False), (1, 0, False)])
@pytest.mark.parametrize("lazy", [False, True])
def test_calibration_scheduler_emits_native_rank_only_at_matching_ready_handshake(tmp_path, monkeypatch, actual_rank, actual_gpu, expected, lazy):
    init, emitted = [], []
    server = SimpleNamespace(device="musa")
    op = "b" * 32
    proc = tmp_path / "self"
    (proc / "ns").mkdir(parents=True)
    (proc / "ns/pid").touch()
    (proc / "stat").write_text("12 (real scheduler) S " + "0 " * 18 + "301")
    def scheduler(server_args, tp_rank, gpu_id, pipe_writer):
        pipe_writer.send({"status": "starting"})
        assert not emitted
        pipe_writer.send({"status": "ready"})
        return 42
    class Engine:
        run_scheduler_process_func = staticmethod(scheduler)
    program = {"__name__": "calibration"}
    exec(worker.CALIBRATION_RUNNER, program)
    program["Path"] = lambda _: proc
    program["os"] = SimpleNamespace(getpid=lambda: 12, write=lambda fd, data: emitted.append(data))
    monkeypatch.setitem(sys.modules, "sglang.srt.managers.scheduler", SimpleNamespace(run_scheduler_process=scheduler))
    monkeypatch.setitem(sys.modules, "sglang.srt.distributed.parallel_state", SimpleNamespace(get_tensor_model_parallel_rank=lambda: actual_rank))
    device_module = SimpleNamespace(current_device=lambda: actual_gpu)
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(get_device_module=lambda device: device_module))
    class LazyImport:
        def __init__(self, module_name, class_name):
            self.module_name, self.class_name = module_name, class_name

        def __getattr__(self, name):
            return getattr(Engine, name)

    monkeypatch.setitem(sys.modules, "sglang.utils", SimpleNamespace(LazyImport=LazyImport))
    monkeypatch.setitem(sys.modules, "sglang.srt.entrypoints.engine", SimpleNamespace(Engine=Engine))
    exported = LazyImport("sglang.srt.entrypoints.engine", "Engine") if lazy else Engine
    other = LazyImport("vendor.engine", "Engine")
    assert program["observed_engine"](other, op) is other
    engine = program["observed_engine"](exported, op)
    assert issubclass(engine, Engine)
    assert engine.run_scheduler_process_func(server, 1, 1, SimpleNamespace(send=init.append)) == 42
    assert init == [{"status": "starting"}, {"status": "ready"}]
    assert bool(emitted) is expected
    if expected:
        marker = json.loads(emitted[0].decode().removeprefix("PILOT_TP_RANK "))
        assert marker == {"operation_id": op, "rank": 1, "local_gpu": 1, "pid": 12, "pid_ns": (proc/"ns/pid").stat().st_ino,
                          "start_ticks": 301}


@pytest.mark.skipif(not os.environ.get("PILOT_TEST_MUSA29_SOURCE"), reason="The frozen vendor SGLang image sources are unavailable")
def test_released_musa_engine_forwards_tp2_schedulers_and_the_original_ready_pipe(monkeypatch):
    import ast
    import importlib
    from contextlib import nullcontext

    source = Path(os.environ["PILOT_TEST_MUSA29_SOURCE"]) / "sglang"
    def original(path, sha):
        content = (source / path).read_bytes()
        assert hashlib.sha256(content).hexdigest() == sha
        return ast.parse(content).body
    def execute(nodes):
        tree = ast.parse("from __future__ import annotations")
        tree.body.extend(nodes)
        exec(compile(tree, "pinned-sglang-release", "exec"), scope)

    class Completed(Exception):
        pass
    def noop(*args, **kwargs):
        pass
    ready, identities = [], []
    def process(target, args):
        def start():
            target(*args)
            if len(ready) == 2:
                raise Completed
        return SimpleNamespace(start=start)

    class Scheduler:
        def __init__(self, server, ports, gpu, tp, *args):
            self.gpu_id, self.tp_rank = gpu, tp
            self.max_total_num_tokens, self.max_req_input_len = 512, 462
            self.metrics_reporter, self.gracefully_exit = SimpleNamespace(_shutdown_fpm=noop), False
            scope["_TP"] = SimpleNamespace(rank_in_group=tp)
        run_event_loop = noop

    scope = {"importlib": importlib, "load_plugins": noop, "logger": SimpleNamespace(info=noop), "atexit": SimpleNamespace(register=noop),
             "init_tokenizer_manager": noop, "run_detokenizer_process": noop, "configure_logger": noop, "_set_envs_and_config": noop, "_set_gc": noop,
             "ServerArgs": SimpleNamespace, "PortArgs": SimpleNamespace(init_new=noop), "maybe_reindex_device_id": nullcontext,
             "TorchMemorySaverAdapter": SimpleNamespace(create=lambda **kw: SimpleNamespace(configure_subprocess=nullcontext)),
             "numa_utils": SimpleNamespace(configure_subprocess=lambda *args: nullcontext()), "configure_scheduler_process": noop,
             "mp": SimpleNamespace(Pipe=lambda **kw: (None, SimpleNamespace(send=ready.append)), Process=process),
             "Scheduler": Scheduler, "psutil": SimpleNamespace(Process=lambda: SimpleNamespace(parent=noop)), "_ENABLE_PDMUX_P_TP": False}
    execute(n for n in original("srt/distributed/parallel_state.py", "08353ecfa6b69c37aa8bfa787c9fcb6ebb527fabd9bdbbadc1458cee79898229")
            if getattr(n, "name", None) in {"get_tp_group", "get_tensor_model_parallel_rank"})
    schedulers = original("srt/managers/scheduler.py", "6fc7d30533f16ab617ca7c6cc45dcbd49fdfc586ba58476fbcc9227e1010e2e1")
    scheduler = next(n for n in schedulers if isinstance(n, ast.ClassDef) and n.name == "Scheduler")
    execute(n for n in scheduler.body if getattr(n, "name", None) == "get_init_info")
    Scheduler.get_init_info = scope["get_init_info"]
    execute(n for n in schedulers if getattr(n, "name", None) == "run_scheduler_process")
    engine_source = original("srt/entrypoints/engine.py", "3fc01012d5e06050767573a31ea6a5b07447e88136d23cb7fd8454743dac1db4")
    execute(n for n in engine_source if getattr(n, "name", None) in {"_calculate_rank_ranges", "_compute_parallelism_ranks"})
    engine = next(n for n in engine_source if isinstance(n, ast.ClassDef) and n.name == "Engine")
    engine.bases = []
    engine.body = [n for n in engine.body if isinstance(n, ast.AnnAssign) or getattr(n, "name", None) in {"__init__", "_launch_subprocesses", "_launch_scheduler_processes"}]
    execute([engine])
    scope["Engine"].shutdown = noop
    execute(n for n in original("utils.py", "bc572d5377e80f44684224412a371cdd11862548d5799d86b522aa6951740072") if getattr(n, "name", None) == "LazyImport")
    monkeypatch.setitem(sys.modules, "sglang.utils", SimpleNamespace(LazyImport=scope["LazyImport"]))
    monkeypatch.setitem(sys.modules, "sglang.srt.entrypoints.engine", SimpleNamespace(Engine=scope["Engine"]))
    monkeypatch.setitem(sys.modules, "sglang.srt.managers.scheduler", SimpleNamespace(run_scheduler_process=scope["run_scheduler_process"]))
    execute(n for n in original("__init__.py", "ffda05a78218ed47a7fad82a86c8a1068ac6549cb0ddecf9959fe8752034b9c8")
            if isinstance(n, ast.Assign) and any(getattr(t, "id", None) == "Engine" for t in n.targets))
    program = {"__name__": "calibration"}
    exec(worker.CALIBRATION_RUNNER, program)
    def emit(operation, server, rank, gpu, owner, observer):
        identities.append((rank, gpu, owner.tp_rank, owner.gpu_id, scope["get_tensor_model_parallel_rank"]()))
    program["emit_rank"] = emit
    settings = SimpleNamespace(dp_size=1, tp_size=2, nnodes=1, pp_size=1, node_rank=0, base_gpu_id=0, gpu_id_step=1, ep_join_mode="none",
                               enable_dp_attention=False, attn_cp_size=1, moe_dp_size=1, ep_size=1, enable_memory_saver=False, enable_trace=False,
                               remote_instance_weight_loader_start_seed_via_transfer_engine=False, check_server_args=noop,
                               reasoning_parser=None, tool_call_parser=None)
    with pytest.raises(Completed):
        program["observed_engine"](scope["Engine"], "a" * 32)(server_args=settings)
    assert identities == [(0, 0, 0, 0, 0), (1, 1, 1, 1, 1)] and [reply["status"] for reply in ready] == ["ready", "ready"]


@pytest.mark.parametrize("mode", ["standard", "legacy", "extended", "wrong_device", "other_worker", "wrong_parallel_state",
                                  "cuda_native", "cuda_async", "unapproved_version"])
def test_frozen_scheduler_observes_live_model_state_before_notifying_engine(monkeypatch, mode):
    from dataclasses import dataclass

    class MambaPool:
        @dataclass
        class State:
            conv: list
            temporal: object
            replay: object = None

    class Tensor:
        layout = "strided"
        ndim = 3
        def __init__(self, width, dtype, itemsize, address):
            self.shape = (30, 128, width)
            self.stride = lambda: (128 * width, width, 1)
            self.dtype = "torch." + dtype
            self.device = SimpleNamespace(type="cuda", index=0)
            self.storage_offset = lambda: 0
            self.untyped_storage = lambda: SimpleNamespace(data_ptr=lambda: address, nbytes=lambda: 30 * 128 * width * itemsize)
    pool = MambaPool()
    pool.size, pool.num_mamba_layers = 127, 30
    pool.mamba_cache = MambaPool.State([Tensor(256, "bfloat16", 2, 100)], Tensor(8192, "float32", 4, 200))
    if mode == "wrong_device":
        pool.mamba_cache.temporal.device.index = 1
    if mode == "extended":
        pool.mamba_cache.replay = object()
    requests = SimpleNamespace(mamba_pool=pool)
    runner = SimpleNamespace(req_to_token_pool=object() if mode == "other_worker" else requests)
    def run_scheduler_process(server_args, tp_rank, gpu_id, pipe_writer):
        parallel = {"tp_rank": tp_rank, "gpu_id": gpu_id + int(mode == "wrong_parallel_state")}
        scheduler = SimpleNamespace(req_to_token_pool=requests, tp_worker=SimpleNamespace(model_runner=runner),
                                    **(parallel if mode == "legacy" else {"ps": SimpleNamespace(**parallel)}))
        assert scheduler.req_to_token_pool.mamba_pool is pool
        pipe_writer.send({"status": "ready"})
    program = {"__name__": "calibration"}
    exec(worker.CALIBRATION_RUNNER, program)
    monkeypatch.setitem(sys.modules, "sglang.srt.managers.scheduler", SimpleNamespace(run_scheduler_process=run_scheduler_process))
    monkeypatch.setitem(sys.modules, "sglang.srt.distributed.parallel_state", SimpleNamespace(get_tensor_model_parallel_rank=lambda: 0))
    monkeypatch.setitem(sys.modules, "sglang.srt.mem_cache.memory_pool", SimpleNamespace(MambaPool=MambaPool))
    allocator = SimpleNamespace(get_allocator_backend=lambda: "cudaMallocAsync" if mode == "cuda_async" else "native")
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(is_tensor=lambda t: isinstance(t, Tensor), strided="strided",
                        cuda=SimpleNamespace(memory=allocator), version=SimpleNamespace(cuda="12.8", hip=None),
                        get_device_module=lambda d: SimpleNamespace(current_device=lambda: 0)))
    monkeypatch.setattr("importlib.metadata.version", lambda name: "0.5.16" if mode == "unapproved_version" else "0.5.17")
    class Proc:
        def __truediv__(self, _):
            return self
        def stat(self):
            return SimpleNamespace(st_ino=4500)
        def read_text(self):
            return "20 (Scheduler) S " + "0 " * 18 + "110"
    program["Path"] = lambda _: Proc()
    written, allocations, ready = [], [], []
    program["os"] = SimpleNamespace(getpid=lambda: 20, write=lambda fd, data: written.append(data))
    program["state_pool_fd"] = lambda marker, data: allocations.append({**marker, "pool": data})
    observed = []
    program["allocator_checkpoints"] = lambda marker, memory, *_: observed.append((marker["rank"], marker["local_gpu"], memory))
    measure = mode in {"cuda_native", "cuda_async", "unapproved_version"}
    program["observed_scheduler"]("b" * 32, SimpleNamespace(device="cuda"), 0, 0, SimpleNamespace(send=ready.append),
                                  measure_allocator=measure)
    assert observed == ([(0, 0, allocator)] if mode == "cuda_native" else [])
    assert ready == [{"status": "ready"}] and len(written) == 1
    assert bool(allocations) == (mode in {"standard", "legacy"} or measure)
    if allocations:
        original = calibration_pool_evidence(calibration_rank_evidence([3], ["GPU-3"], "a" * 64, "b" * 32))[0]
        assert allocations[0] == {k: v for k, v in original.items() if k != "fd_samples"}


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Linux sealed memfd and procfs")
@pytest.mark.parametrize("kind", ["state_pool", "allocator"])
def test_calibration_reads_only_the_sealed_file_owned_by_the_live_process(monkeypatch, kind):
    operation = "a" * 32
    program = {"__name__": "calibration"}
    exec(worker.CALIBRATION_RUNNER, program)
    ranks = calibration_rank_evidence([3], ["GPU-3"], "b" * 64, operation)
    row = calibration_pool_evidence(ranks)[0]
    marker = {k: v for k, v in row.items() if k not in {"fd_samples", "pool"}}
    if kind == "state_pool":
        data = {**marker, "pool": row["pool"]}
        kernel_fd = program["state_pool_fd"](marker, row["pool"])
        read = worker.calibration_pool_sample
    else:
        data = {**marker, "phase": "generated", "clock_ns": 12, "time_namespace": "time:[12]", "stats": {"reserved_bytes.all.peak": 1024}}
        def name(op):
            return "pilot-allocator-" + op + "-generated"
        kernel_fd = program["sealed_reading"](name(operation), data)
        def read(snapshot, op):
            return worker.calibration_memfd_sample(snapshot, name(op))
    try:
        with pytest.raises(PermissionError):
            os.write(kernel_fd, b"x")
        pid = os.getpid()
        snapshot = ranks["samples"]["loaded"]
        snapshot["processes"][0]["host_pid"] = pid
        identity = {k: snapshot["processes"][0][k] for k in ("host_pid", "pid", "pid_ns", "start_ticks")}
        monkeypatch.setattr(worker, "calibration_process", lambda _: identity)
        observed = read(snapshot, operation)
        assert observed[pid][0] == data
        assert observed[pid][1]["ino"] == os.fstat(kernel_fd).st_ino and observed[pid][1]["seals"] & 15 == 15
        assert read(snapshot, "c" * 32) is None
        duplicate = os.dup(kernel_fd)
        try:
            assert read(snapshot, operation) is None
        finally:
            os.close(duplicate)
    finally:
        os.close(kernel_fd)


@pytest.mark.parametrize("invalid", [False, True])
def test_calibration_program_checks_exact_token_batch_and_shuts_down(monkeypatch, capsys, invalid):
    checkpoints, batches, closed = [], [], []
    class FakeSGLang:
        def __init__(self, **settings):
            assert settings == {"model_path": "/model", "dtype": "bfloat16", "skip_tokenizer_init": True, "tp_size": 2, "log_level": "info"}

        def generate(self, *, input_ids, sampling_params):
            batches.append(input_ids)
            length = sampling_params["max_new_tokens"]
            return [{"meta_info": {"prompt_tokens": len(ids), "completion_tokens": length},
                     "output_ids": [2] * (length - int(invalid and len(batches) == 2))} for ids in input_ids]

        def shutdown(self):
            closed.append(True)

    program = {"__name__": "calibration"}
    exec(worker.CALIBRATION_RUNNER, program)
    program["checkpoint"] = checkpoints.append
    monkeypatch.setitem(sys.modules, "sglang", SimpleNamespace(Engine=FakeSGLang))
    workload = {"concurrency": 2, "input_tokens": 32, "output_tokens": 8}
    op = uuid.uuid4().hex
    monkeypatch.setattr(sys, "argv", ["calibrate", json.dumps([{"tp_size": 2}, workload, op])])
    if invalid:
        with pytest.raises(ValueError, match="token counts"):
            program["run"]()
        assert checkpoints == ["loaded", "warmed"] and not capsys.readouterr().out
    else:
        program["run"]()
        assert checkpoints == list(worker.CALIBRATION_PHASES)
        windows, marker = capsys.readouterr().out.splitlines()
        _, windows = json.loads(windows.removeprefix("PILOT_MEMORY_" + op + " "))
        times = [point for phase in worker.CALIBRATION_PHASES for point in windows[phase]]
        assert times == sorted(times) and all(type(point) is int for point in times)
        marker = marker.removeprefix("PILOT_CALIBRATION_" + op + " ")
        assert len(json.loads(marker)) == 2
    assert [len(ids) for ids in batches[1]] == [32, 32] and batches[1][0] != batches[1][1]
    assert closed == [True]


@pytest.mark.parametrize("mode", ["success", "ranked", "allocator", "allocator_missing", "musa_allocator", "musa_source_changed", "accounting", "accounting_disabled", "accounting_denied",
                                  "port", "volume", "compressed_log", "expired", "replacement", "cancel_during_sample", "timed_out"])
def test_node_calibration_observes_stages_in_an_unpublished_scoped_container(tmp_path, monkeypatch, node_file_locks, mode):
    task, obj, record, _ = contract(tmp_path, monkeypatch)
    op, container = record["labels"]["pilot.infra.launch"], "a" * 64
    shape = {"concurrency": 1, "input_tokens": 16, "output_tokens": 8}
    serving = {"context_length": 512}
    req = {"action": "calibrate", "task_id": task, "candidate": {"kind": "capacity_calibration", "digest": record["candidate_digest"],
           "model_manifest_digest": record["model_manifest"], "image_digest": record["image"], "serving": serving},
           "deadline": time.time() + 60, "workload": shape, "gpu_ids": record["gpu_ids"], "gpu_uuids": ["GPU-7"], "min_free_mib": 4096,
           "boot_id": "boot", "machine_identity": "machine", "recipe": {"platform": "cuda"}, "gpu_total_mib": [20000], "calibration_schema": 3}
    musa = mode in {"musa_allocator", "musa_source_changed"}
    accounting = mode in {"accounting", "accounting_disabled", "accounting_denied"}
    collect_allocator = accounting or musa or mode in {"allocator", "allocator_missing"}
    ranked = collect_allocator or mode == "ranked"
    if collect_allocator:
        req["calibration_schema"] = 6 if accounting else 4
    if musa:
        req.update(calibration_schema=5, gpu_uuids=["musa-06:00.0"], recipe={"platform":"musa"},
                   allocator_profile=worker.musa_allocator_profile({"sglang":"0.5.17", "torch":"2.13.0", "torch_musa":"2.13.0.post1"}))
        record.update(platform="musa", devices=["/dev/mtgpu.7","/dev/mtgpu_ctl"], environment={"MUSA_VISIBLE_DEVICES":"0","HF_HUB_OFFLINE":"1"})
        obj["HostConfig"].update(DeviceRequests=[], Devices=[{"PathOnHost":p, "PathInContainer":p, "CgroupPermissions":"rw"} for p in record["devices"]])
        obj["Config"]["Env"] = [k+"="+v for k,v in record["environment"].items()]
    space = worker.calibration_space({"disk_gib": 0.2, "memory_gib": 1})
    assert space["shm"] * 2 + 2 * 1024**2 <= 0.2 * 1024**3
    record.update(container_id=container, network=None, kind="capacity_calibration", space=space)
    worker.atomic(worker.state_path(tmp_path, task), record)
    obj.update(Id=container, State={"Running": False, "Status": "created"}, NetworkSettings={"Ports": None})
    obj["HostConfig"].update(NetworkMode="none", Runtime="runc", IpcMode="private", Tmpfs=space["tmpfs"], ShmSize=space["shm"],
                             LogConfig={"Type": "local", "Config": {"max-size": "512k", "max-file": "1", "compress": "false"}})
    if mode == "compressed_log":
        obj["HostConfig"]["LogConfig"]["Config"]["compress"] = "true"
    if mode == "port":
        obj["HostConfig"]["PortBindings"] = {"30000/tcp": [{"HostIp": "127.0.0.1"}]}
    if mode == "volume":
        obj["Mounts"].append({"Type": "volume", "Destination": "/data", "RW": True})
    phases, effects = [], []
    sampled = []
    clock = [1000.0]
    rank_evidence = calibration_rank_evidence(record["gpu_ids"], req["gpu_uuids"], container, op)
    pool_line = "[2026-01-01 12:00:00] Mamba Cache is allocated. max_mamba_cache_size: 127, conv_state size: 0.00GB, ssm_state size: 0.12GB"

    def docker(args, **kwargs):
        effects.append(args)
        if args == ["start", container]:
            obj["State"].update(Running=True, Status="running")
            if mode == "replacement":
                obj["Id"] = "b" * 64
        elif args[0] == "exec" and args[-1] in worker.CALIBRATION_PHASES:
            phases.append(args[-1])
            if args[-1] == "generated":
                obj["State"].update(Running=False, Status="exited", ExitCode=0)
        elif args[0] == "exec":
            if len(phases) == 2 and mode == "timed_out":
                clock[0] += 101
            return SimpleNamespace(stdout=worker.CALIBRATION_PHASES[len(phases)], returncode=0)
        elif args == ["logs", container]:
            rank_line = "PILOT_TP_RANK " + json.dumps(rank_evidence["markers"][0]) + "\n" if ranked else ""
            return SimpleNamespace(stdout=rank_line + pool_line + "\nPILOT_CALIBRATION_" + op + " " + json.dumps(["d" * 64]) + "\n")
        elif args == ["rm", container]:
            obj.clear()
        else:
            pytest.fail("Unexpected Docker action " + str(args))

    monkeypatch.setattr(worker, "docker", docker)
    monkeypatch.setattr(worker, "command", lambda cmd, **_: SimpleNamespace(stdout="" if "compute-apps" in cmd[1] else "7, GPU-7, 20000"))
    if musa:
        monkeypatch.setattr(worker, "command", lambda cmd, **_: SimpleNamespace(stdout="7 S5000 | 06:00.0 | 0% 0MiB(20000MiB)\nProcesses:\nNo running processes found"))
    def sample(*args):
        phase = worker.CALIBRATION_PHASES[len(phases)]
        sampled.append(phase)
        return rank_evidence["samples"]["warmed" if phase == "generated" else phase]
    if ranked or mode == "cancel_during_sample":
        monkeypatch.setattr(worker, "calibration_rank_sample", sample)
    if ranked:
        monkeypatch.setattr(worker, "calibration_pool_sample", lambda *args: pool_phase_sample(calibration_pool_evidence(rank_evidence), sampled[-1]))
    if collect_allocator:
        trace = {"source": "mthreads-gmi" if musa else "nvidia-smi", "operation_id": op, "container_id": container, "gpu_ids": req["gpu_ids"],
                 "gpu_uuids": req["gpu_uuids"], "time_namespace": "time:[12]", "interval_ms": 500, "samples": [],
                 "elapsed_ns": 9_000_000, "windows_ns": {p: [1_000_000 * (3*i+1), 1_000_000 * (3*i+2)] for i, p in enumerate(worker.CALIBRATION_PHASES)}}
        origin = 11_000_000_000
        def trace_window(sampler, log):
            sampler.origin = origin
            return trace
        def read_allocator(residency, name):
            phase = sampled[-1]
            assert name == "pilot-allocator-" + op + "-" + phase
            if mode == "allocator_missing" and phase == "warmed":
                return None
            reading = {**rank_evidence["markers"][0], "phase": phase, "time_namespace": trace["time_namespace"],
                       "clock_ns": origin + trace["windows_ns"][phase][1] + 1, "stats": {
                       "allocated_bytes.all.current": 8, "reserved_bytes.all.current": 12, "allocated_bytes.all.peak": 15, "reserved_bytes.all.peak": 24}}
            if musa:
                reading["allocator"] = dict(req["allocator_profile"])
                if mode == "musa_source_changed" and phase == "generated":
                    reading["allocator"]["memory_sha256"] = "1"*64
            content = json.dumps(reading, sort_keys=True, separators=(",", ":")).encode()
            pid = residency["processes"][0]["host_pid"]
            return {pid: (reading, {"host_pid": pid, "dev": 2, "ino": len(sampled), "seals": 15,
                                    "size": len(content), "sha256": hashlib.sha256(content).hexdigest()})}
        monkeypatch.setattr(worker.CalibrationMemorySampler, "trace", trace_window)
        monkeypatch.setattr(worker, "calibration_memfd_sample", read_allocator)
        if accounting:
            read_mode = worker.calibration_accounting_mode
            def mode_before_start(uuids, clock_origin):
                def query(argv, *, timeout):
                    assert argv == ['nvidia-smi', '--query-gpu=uuid,accounting.mode', '--format=csv,noheader'] and timeout == 2
                    state = 'Disabled' if mode == 'accounting_disabled' else 'Enabled'
                    return SimpleNamespace(stdout=f'GPU-7, {state}\nGPU-other, Disabled')
                with monkeypatch.context() as patch:
                    patch.setattr(worker, 'command', query)
                    patch.setattr(worker.time, 'monotonic_ns', lambda: clock_origin + 1)
                    return read_mode(uuids, clock_origin)
            def capture(residency, uuids, clock_origin):
                assert mode != 'accounting_disabled'
                phase = sampled[-1]
                return accounting_checkpoint(monkeypatch, residency, uuids, clock_origin, trace['windows_ns'][phase][1], [4800 + len(phases)],
                                             denied=mode == 'accounting_denied' and phase == 'generated')
            monkeypatch.setattr(worker, 'calibration_accounting_sample', capture)
            monkeypatch.setattr(worker, 'calibration_accounting_mode', mode_before_start)
            monkeypatch.setattr(worker.CalibrationMemorySampler, '__enter__', lambda sampler: sampler)
    monkeypatch.setattr(worker, "cancelled", lambda *args: mode == "expired" or mode == "cancel_during_sample" and len(sampled) == 2)
    monkeypatch.setattr(worker.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(worker, "calibration_memory", lambda *_, **kwargs: ([1234], [18766]) if len(phases) == 0 else None)
    monkeypatch.setattr(worker.time, "sleep", lambda _: None)
    if mode != "success" and not ranked:
        with pytest.raises((ValueError, InterruptedError)):
            worker.run_calibration(tmp_path, req, op, record)
        if mode in {"cancel_during_sample", "timed_out"}:
            assert phases == (["loaded"] if mode == "cancel_during_sample" else ["loaded", "warmed"])
        else:
            assert effects == ([["start", container]] if mode == "replacement" else [])
        return
    result = worker.run_calibration(tmp_path, req, op, record)
    assert phases == list(worker.CALIBRATION_PHASES) and effects[-1] == ["rm", container] and not obj
    row = {"request": req, "operation_id": op, "request_digest": worker.digest(req), "boot_id": "boot", "status": "completed", "result": result}
    binding = {"task_id": task, "operation_id": op, "request_sha256": row["request_digest"], "candidate_digest": record["candidate_digest"],
               "scope": {"boot_id": "boot", "machine_identity": "machine"}}
    verified = checked_calibration(row, binding)
    assert verified["cleanup_confirmed"] and not verified["capacity_verified"]
    if collect_allocator:
        assert sampled == list(worker.CALIBRATION_PHASES)
        summary = verified["observations"]["rank_allocator_high_water"]
        assert ("rank_allocator_high_water" in verified["missing_measurements"]) == (mode in {"allocator_missing", "musa_source_changed"})
        assert "phase_memory_peaks" in verified["missing_measurements"]
        if mode in {"allocator", "musa_allocator"} or accounting:
            assert summary["ranks"][0]["checkpoints"]["warmed"]["reserved_peak_bytes"] == 24
            assert summary["source"] == f'torch_{record["platform"]}_native_allocator'
        else:
            assert summary is None
        if accounting:
            reading = verified['observations']['rank_driver_high_water']
            assert ('rank_driver_high_water' in verified['missing_measurements']) == (mode != 'accounting')
            if mode == 'accounting':
                assert reading['ranks'][0]['checkpoints']['generated']['max_used_mib'] == 4802
            else:
                assert reading is None
        return
    assert verified["observations"]["state_pool_log"]["rows"][0]["slots"] == 127
    gaps = {"phase_memory_peaks", "phase_memory_samples", "device_memory_samples"}
    if mode == "ranked":
        assert result["rank_evidence"] == rank_evidence
        assert "rank_diagnostic" not in verified
        assert verified["observations"]["rank_device_mapping"] == [{"rank": 0, "gpu_id": 7}]
        assert verified["observations"]["rank_state_pool"][0]["gpu_id"] == 7
        with pytest.raises(ValueError, match="differ from the engine"):
            checked_calibration({**row, "result": {**result, "pool_log_lines": pool_line.replace("127", "128") + "\n"}}, binding)
    else:
        assert result["rank_evidence"] is None
        diagnostic = verified["rank_diagnostic"]
        assert diagnostic == {"expected_ranks": 1, "marker_count": 0, "markers_match": False,
                              "checkpoints": {phase: {"reason": "container_identity"} for phase in ("loaded", "warmed")}}
        for invalid in [{"expected_ranks": 2}, {"markers_match": True}, {"marker_count": -1},
                        {"checkpoints": {**diagnostic["checkpoints"], "warmed": {"reason": "sampled", "marker_count": 0, "residents": 2}}},
                        {"checkpoints": {**diagnostic["checkpoints"], "loaded": {"reason": "inspection_denied", "host_pid": 369}}}]:
            with pytest.raises(ValueError, match="diagnostic"):
                checked_calibration({**row, "result": {**result, "rank_diagnostic": {**diagnostic, **invalid}}}, binding)
        gaps.update({"rank_device_mapping", "rank_state_pool"})
    assert set(verified["missing_measurements"]) == gaps
    previous_request = {k: v for k, v in req.items() if k != "calibration_schema"}
    previous_digest = worker.digest(previous_request)
    old_value = {k: v for k, v in result.items() if k not in {"pool_evidence", "rank_diagnostic"}}
    with pytest.raises(ValueError, match="trace envelope"):
        checked_calibration({**row, "result": old_value}, binding)
    previous = checked_calibration({**row, "request": previous_request, "request_digest": previous_digest,
                                    "result": {**old_value, "node_request_sha256": previous_digest}},
                                   {**binding, "request_sha256": previous_digest})
    assert "rank_state_pool" not in previous["observations"]
    old_request = {k: v for k, v in previous_request.items() if k != "gpu_total_mib"}
    old_digest = worker.digest(old_request)
    old_value = {k: v for k, v in old_value.items() if k not in {"memory_trace", "rank_evidence"}}
    legacy = checked_calibration({**row, "request": old_request, "request_digest": old_digest,
                                  "result": {**old_value, "node_request_sha256": old_digest}}, {**binding, "request_sha256": old_digest})
    assert set(legacy["missing_measurements"]) == {"device_memory_samples", "rank_device_mapping", "phase_memory_peaks"}
    with pytest.raises(ValueError, match="trace envelope"):
        checked_calibration({**row, "result": old_value}, binding)
    for field, value in [("workload", {}), ("container_id", "wrong"), ("cleanup_confirmed", False), ("gpu_ids", [True])]:
        with pytest.raises(ValueError):
            checked_calibration({**row, "result": {**result, field: value}}, binding)
    missing = checked_calibration({**row, "result": {**result, "pool_log_lines": pool_line.replace("Cache", "cache")}}, binding)
    assert ("state_pool_allocation" in missing["missing_measurements"]) == (mode != "ranked")
    assert missing["observations"]["state_pool_log"] is None


@pytest.mark.parametrize("platform", ["cuda", "musa"])
@pytest.mark.parametrize("change", ["ok", "floor", "uuid", "busy", "unknown"])
def test_calibration_rechecks_current_device_identity_floor_and_processes(monkeypatch, platform, change):
    device = "GPU-9" if platform == "cuda" else "musa-06:00.0"
    floor = 9000 if change != "floor" else 20001
    req = {"gpu_uuids": ["replacement" if change == "uuid" else device], "min_free_mib": floor}

    def command(cmd, **_):
        if platform == "musa":
            processes = "9 123 sglang 128MiB" if change == "busy" else "No running processes found"
            out = "9 S5000 | 06:00.0 | 0% 0MiB(20000MiB)\nProcesses:\n" + ("" if change == "unknown" else processes)
        elif "compute-apps" in cmd[1]:
            out = "GPU-9, 123" if change == "busy" else "unrecognized" if change == "unknown" else ""
        else:
            out = "9, GPU-9, 20000"
        return SimpleNamespace(stdout=out)
    monkeypatch.setattr(worker, "command", command)
    if change == "ok":
        assert worker.calibration_idle({"platform": platform, "gpu_ids": [9]}, req) == [20000]
    else:
        with pytest.raises(ValueError):
            worker.calibration_idle({"platform": platform, "gpu_ids": [9]}, req)


def test_calibration_recovery_fences_late_submission_and_checks_request_identity(tmp_path, monkeypatch):
    monkeypatch.setattr(worker, "fcntl", SimpleNamespace(flock=lambda *_: None, LOCK_EX=1))
    op = uuid.uuid4().hex
    request = {"action": "calibrate"}
    payload = {"operation_id": op, "request_sha256": worker.digest(request)}
    assert worker.dispatch(tmp_path, "recover_calibration", payload)["status"] == "absent"
    with pytest.raises(ValueError, match="fenced"):
        worker.dispatch(tmp_path, "submit", {"operation_id": op, "request": request})
    row = {"operation_id": op, "request": request, "request_digest": worker.digest(request), "status": "cancelled", "cleanup_confirmed": True}
    worker.atomic(worker.journal(tmp_path, op), row)
    assert worker.dispatch(tmp_path, "recover_calibration", payload) == row
    with pytest.raises(ValueError, match="different operation"):
        worker.dispatch(tmp_path, "recover_calibration", {**payload, "request_sha256": "1" * 64})
    probe = {"root": "/node", "machine_identity": "machine", "node_identity": "node", "worker_sha256": "code", "executor_epoch": "epoch", "boot_id": "boot"}
    executor = {**probe, "probe": probe}
    with pytest.raises(ValueError, match="registration"):
        calibration_scope(executor, {**probe, "boot_id": "restarted"})
    assert calibration_scope(executor, {**probe, "boot_id": "restarted"}, recovering=True)["boot_id"] == "restarted"


@pytest.mark.parametrize("platform", ["cuda", "musa"])
def test_calibration_samples_track_frozen_physical_cards_in_authorized_order(monkeypatch, platform):
    if platform == "cuda":
        ids = ["GPU-3", "GPU-1"]
        lines = ["1, GPU-1, 100, 700", "3, GPU-3, 700, 100"]
    else:
        ids = ["musa-03:00.0", "musa-01:00.0"]
        lines = ["1 S5000 | 01:00.0 | 0% 700MiB(800MiB)", "3 S5000 | 03:00.0 | 0% 100MiB(800MiB)"]
    monkeypatch.setattr(worker, "command", lambda cmd, *, timeout: SimpleNamespace(stdout="\n".join(lines)))
    assert worker.calibration_memory(platform, [3, 1], ids) == ([700, 100], [100, 700])
    assert worker.calibration_memory(platform, [3, 1], ids[::-1]) is None
    lines.append(lines[0])
    assert worker.calibration_memory(platform, [3, 1], ids) is None
    lines.clear()
    assert worker.calibration_memory(platform, [3, 1], ids) is None


def test_calibration_uses_only_device_reads_inside_engine_phase_windows():
    ms = 1_000_000
    ids, uuids, op, container = [3, 1], ["GPU-3", "GPU-1"], "a" * 32, "b" * 64
    windows = {"loaded": [10, 3010], "warmed": [4010, 4540], "generated": [5000, 6200]}
    samples = [[1, 21, [9999, 9999]], [550, 570, [100, 5000]], [1080, 1100, [4500, 150]],
               [1610, 1640, None], [2200, 2220, [350, 1500]], [3001, 3025, [9999, 9999]],
               [4200, 4210, None], [4950, 5100, [9999, 9999]], [6000, 6010, [90, 220]]]
    trace = {"source": "nvidia-smi", "time_namespace": "time:[42]", "interval_ms": 500, "elapsed_ns": 7000 * ms,
             "gpu_ids": ids, "gpu_uuids": uuids, "operation_id": op, "container_id": container,
             "windows_ns": {k: [s * ms, e * ms] for k, (s, e) in windows.items()},
             "samples": [[s * ms, e * ms, v] for s, e, v in samples]}
    result = worker.calibration_memory_windows(trace, ids, uuids, op, container)
    assert result == {
        "loaded": {"window_ms": 3000, "sample_count": 3, "failed_samples": 1, "max_gap_ms": 1140, "sampled_max_used_mib": [4500, 5000]},
        "warmed": {"window_ms": 530, "sample_count": 0, "failed_samples": 1, "max_gap_ms": 530, "sampled_max_used_mib": None},
        "generated": {"window_ms": 1200, "sample_count": 1, "failed_samples": 0, "max_gap_ms": 1010, "sampled_max_used_mib": [90, 220]}}
    for changed in [
        {"gpu_ids": [1, 3]}, {"gpu_uuids": uuids[::-1]}, {"gpu_ids": [3, True]}, {"source": "mthreads-gmi"},
        {"operation_id": "old"}, {"container_id": "other"}, {"time_namespace": None},
        {"windows_ns": {**trace["windows_ns"], "warmed": trace["windows_ns"]["loaded"]}},
        {"elapsed_ns": 100_000 * ms, "windows_ns": {**trace["windows_ns"], "generated": [5000 * ms, 96_000 * ms]}},
        {"samples": trace["samples"][::-1]}, {"samples": [[0, 1, [1]]]}, {"samples": [[0, 1, [True, 2]]]},
        {"samples": [[0, 1, [1, 2]]] * (worker.CALIBRATION_SAMPLE_LIMIT + 1)}, {"interval_ms": 0},
    ]:
        with pytest.raises(ValueError):
            worker.calibration_memory_windows({**trace, **changed}, ids, uuids, op, container)


def test_calibration_memory_sampler_retires_and_matches_single_runner_clock(monkeypatch, capsys):
    counter = [0]
    def memory(*args, timeout):
        assert 0 < timeout <= 2
        return [1000 - counter[0]], [counter[0]]
    monkeypatch.setattr(worker, "calibration_memory", memory)
    monkeypatch.setattr(worker.os, "readlink", lambda _: "time:[42]")
    monkeypatch.setattr(worker.time, "monotonic_ns", time.perf_counter_ns)
    record = {"platform": "cuda", "gpu_ids": [1], "container_id": "b" * 64}
    request = {"gpu_uuids": ["GPU-1"], "deadline": time.time() + 30}
    op = "a" * 32
    def observe(used):
        start = time.monotonic_ns() - sampler.origin
        counter[0] = used
        end = time.monotonic() + 5
        while time.monotonic() < end:
            if sampler.rows and sampler.rows[-1][0] >= start and sampler.rows[-1][2] == [used]:
                return
            time.sleep(0.01)
        pytest.fail("Sampler did not observe the active engine phase")

    class SGLang:
        def __init__(self, **_):
            observe(500)

        def generate(self, *, input_ids, sampling_params):
            count = sampling_params["max_new_tokens"]
            observe(600 if count == 1 else 700)
            return [{"output_ids": [3] * count, "meta_info": {"prompt_tokens": len(ids), "completion_tokens": count}} for ids in input_ids]

        def shutdown(self):
            pass

    program = {"__name__": "calibration"}
    exec(worker.CALIBRATION_RUNNER, program)
    program["checkpoint"] = lambda phase: None
    monkeypatch.setitem(sys.modules, "sglang", SimpleNamespace(Engine=SGLang))
    monkeypatch.setattr(sys, "argv", ["calibrate", json.dumps([{"tp_size": 1}, {"concurrency": 1, "input_tokens": 16, "output_tokens": 8}, op])])
    with worker.CalibrationMemorySampler(record, request, op) as sampler:
        program["run"]()
    assert not sampler.thread.is_alive()
    marker = capsys.readouterr().out
    trace = sampler.trace(marker)
    phases = worker.calibration_memory_windows(trace, [1], ["GPU-1"], op, record["container_id"])
    assert [phases[p]["sampled_max_used_mib"] for p in worker.CALIBRATION_PHASES] == [[500], [600], [700]]
    for log in ["", marker + "\n" + marker, marker.replace("time:[42]", "time:[43]"), marker.replace(op, "c" * 32)]:
        assert sampler.trace(log) is None


def test_calibration_cleanup_preserves_uncertain_create_then_reclaims_matching_container(tmp_path, monkeypatch):
    task, obj, record, _ = contract(tmp_path, monkeypatch)
    op = record["labels"]["pilot.infra.launch"]
    record.pop("container_id")
    record.update(kind="capacity_calibration", create_attempted=True, network=None, resources=["cuda-7"])
    worker.atomic(worker.state_path(tmp_path, task), record)
    claim = worker.path_in(tmp_path, "locks/cuda-7.json")
    worker.atomic(claim, {"task_id": task, "operation_id": op})
    monkeypatch.setattr(worker, "inspect", lambda _: None)
    with pytest.raises(ValueError, match="no acknowledgement"):
        worker.stop_service(tmp_path, task, expected_launch=op)
    assert claim.exists() and not json.loads(worker.state_path(tmp_path, task).read_text()).get("stopped")
    obj.update(Id="b" * 64, State={"Running": False})
    obj["Image"] = "foreign"
    monkeypatch.setattr(worker, "inspect", lambda _: obj)
    with pytest.raises(ValueError, match="original command"):
        worker.stop_service(tmp_path, task, expected_launch=op)
    obj["Image"] = record["image"]
    def remove(args):
        saved = json.loads(worker.state_path(tmp_path, task).read_text())
        assert args == ["rm", "b" * 64] and saved["container_id"] == "b" * 64
        obj.clear()
    monkeypatch.setattr(worker, "docker", remove)
    assert worker.stop_service(tmp_path, task, expected_launch=op)["passed"] and not claim.exists()


@pytest.mark.parametrize("changed_boot", [False, True])
def test_remote_calibration_records_intent_before_dispatch_and_cancels_original_job(monkeypatch, changed_boot):
    digest = hashlib.sha256(Path(worker.__file__).read_bytes()).hexdigest()
    probe = {"root": "/scope", "worker_sha256": digest, "boot_id": "boot", "machine_identity": "machine",
             "node_identity": "hardware", "executor_epoch": "epoch"}
    engine = object.__new__(RemoteEngine)
    engine.executor = {**probe, "probe": probe}
    effects = []
    engine.task = {"id": uuid.uuid4().hex, "_operation_id": uuid.uuid4().hex, "state": {"deadline_epoch": time.time() + 60},
                   "plan": {"kind": "capacity_calibration", "gpu_ids": [7], "workload": {"input_lengths": [128], "concurrency": [1],
                            "max_new_tokens": 8, "requests_per_case": 1, "timeout_seconds": 90}},
                   "_bind_calibration": lambda value: effects.append(("bind", value))}
    engine.model = {"manifest_digest": "m"}
    engine.candidate = {"digest": "f" * 64}
    engine.image = {"backend": "docker", "engine": "sglang", "stack_recipe": {}}
    engine.registered_identity = lambda: True
    engine.limits = lambda: {}
    cancelled = []

    def call(action, value):
        effects.append((action, value))
        if action == "probe":
            return {**probe, "boot_id": "changed" if changed_boot else "boot"}
        if action == "lookup":
            return None
        if action == "status":
            return {"status": "cancelled", "error": "original cancelled"} if cancelled else {"status": "running"}
        if action == "cancel":
            cancelled.append(value["operation_id"])
        return {}
    monkeypatch.setattr(time, "sleep", lambda _: None)
    engine.call = call
    with pytest.raises(ValueError, match="registration|original cancelled"):
        engine.calibrate(lambda: True, gpu_uuids=["GPU-7"], min_free_mib=4000)
    if changed_boot:
        assert [action for action, _ in effects] == ["probe", "lookup"]
        return
    assert [action for action, _ in effects] == ["probe", "lookup", "bind", "submit", "status", "cancel", "status"]
    binding, submission = effects[2][1], effects[3][1]
    assert cancelled == [submission["operation_id"]] == [binding["operation_id"]]
    assert binding["request_sha256"] == worker.digest(submission["request"])
    assert submission["request"]["action"] == "calibrate" and submission["request"]["min_free_mib"] == 4000
    for platform, old_schema in (("musa", 3), ("cuda", 3), ("cuda", 4)):
        engine.image["stack_recipe"] = {"platform":platform}
        engine.image["environment"] = {"packages":{"sglang":"0.5.17", "torch":"2.13.0", "torch_musa":"2.13.0.post1"}}
        device_uuid = "musa-06:00.0" if platform == "musa" else "GPU-7"
        old = {**submission["request"], "gpu_uuids":[device_uuid], "gpu_total_mib":[20000], "image":engine.image,
               "recipe":engine.image["stack_recipe"], "calibration_schema":old_schema}
        previous = {"operation_id":submission["operation_id"], "request":old, "request_digest":worker.digest(old), "status":"cancelled"}
        def lookup(action, value, previous=previous):
            if action == "lookup":
                effects.append((action, value))
                return previous
            return call(action, value)
        engine.call = lookup
        effects.clear()
        with pytest.raises(ValueError, match="original cancelled"):
            engine.calibrate(lambda:True, gpu_uuids=[device_uuid], min_free_mib=4000, gpu_total_mib=[20000])
        assert [action for action, _ in effects] == ["probe","lookup","bind","status"]
        assert effects[2][1]["request_sha256"] == previous["request_digest"]


@pytest.mark.parametrize(
    "field", ["env", "security", "pids", "gpu", "groups", "mount", "network", "watchdog"]
)
def test_live_identity_rejects_contract_drift(tmp_path, monkeypatch, field):
    task, obj, record, network = contract(tmp_path, monkeypatch)
    checked = worker.service_identity(tmp_path, task)
    assert checked["passed"] and checked["cuda_visible_devices_sha256"] == worker.digest(["GPU-7"])
    assert checked["cuda_driver_binding_sha256"] == worker.cuda_driver_binding("nvidia", [])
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


@pytest.fixture
def startup_node(tmp_path, monkeypatch):
    task, obj, receipt, network = contract(tmp_path, monkeypatch)
    op = receipt["labels"]["pilot.infra.launch"]
    labels = worker.launch_labels(tmp_path, task, "a" * 64, op)
    cid = "b" * 64
    receipt.update(container_id=cid, labels=labels, candidate_digest="a" * 64)
    obj.update(Id=cid)
    obj["State"]["Pid"] = 42
    obj["Config"]["Labels"] = dict(labels)
    network.update(Labels=dict(labels), Containers={cid: {}})
    worker.atomic(worker.state_path(tmp_path, task), receipt)
    request = {"action": "launch", "task_id": task, "candidate": {"digest": "a" * 64},
               "boot_id": "boot", "machine_identity": "machine", "deadline": time.time() + 60}
    journal = worker.journal(tmp_path, op)
    worker.atomic(journal, {"operation_id": op, "request": request, "request_digest": worker.digest(request),
                            "pid": 1, "boot_id": request["boot_id"], "status": "running"})
    proc, cgroups = tmp_path / "proc", tmp_path / "cgroup"
    process = proc / "42"
    process.mkdir(parents=True)
    (process / "stat").write_text("42 (init (x)) S " + "0 " * 18 + "12345")
    relative = f"system.slice/docker-{cid}.scope"
    (process / "cgroup").write_text(f"0::/{relative}\n")
    leaf = cgroups / relative
    leaf.mkdir(parents=True)
    (cgroups / "cgroup.controllers").write_text("pids memory")
    (leaf.parent / "pids.events").write_text("max 99")
    (leaf.parent / "memory.events").write_text("oom_kill 98")
    (leaf / "pids.current").write_text("4")
    (leaf / "pids.max").write_text("max")
    (leaf / "pids.events").write_text("max 0")
    (leaf / "memory.events").write_text("oom 0\noom_kill 0")
    sample = worker.startup_cgroup_sample
    monkeypatch.setattr(worker, "startup_cgroup_sample", lambda obj, record: sample(obj, record, proc=proc, cgroups=cgroups))
    return SimpleNamespace(task=task, op=op, obj=obj, receipt=receipt, journal=journal, leaf=leaf,
                           process=process, cgroups=cgroups)


def test_explicit_cpu_set_is_bounded_by_quota_and_the_current_node(monkeypatch):
    monkeypatch.setattr(worker.os, "sched_getaffinity", lambda _: {0, 1, 32, 33}, raising=False)
    assert worker.cpu_set_args({"cpu_cores": 4}) == []
    assert worker.cpu_set_args({"cpu_cores": 4, "cpu_ids": [0, 1, 32, 33]}) == ["--cpuset-cpus", "0-1,32-33"]
    for cpus in ([], [1, 0], [1, 1], [0, 1, 32, 33, 34], [2], [False], [-1]):
        with pytest.raises(ValueError, match="CPU set"):
            worker.cpu_set_args({"cpu_cores": 4, "cpu_ids": cpus})


@pytest.mark.parametrize("defect", [None, "daemon", "kernel", "different_container", "missing"])
def test_cpu_set_identity_uses_the_effective_container_leaf(tmp_path, startup_node, monkeypatch, defect):
    node = startup_node
    node.receipt["cpu_ids"] = [0, 1, 32, 33]
    worker.atomic(worker.state_path(tmp_path, node.task), node.receipt)
    node.obj["HostConfig"]["CpusetCpus"] = "0-3" if defect == "daemon" else "0,1,32,33"
    if defect != "missing":
        (node.leaf / "cpuset.cpus.effective").write_text("0-1" if defect == "kernel" else "0-1,32-33")
    if defect == "different_container":
        (node.process / "cgroup").write_text("0::/unrelated")
    read_ids = worker.container_cpu_ids
    monkeypatch.setattr(worker, "container_cpu_ids", lambda obj: read_ids(obj, proc=node.process.parent, cgroups=node.cgroups))
    identity = worker.service_identity(tmp_path, node.task)
    assert identity["checks"]["cpu_set"] is (defect is None)
    assert identity["effective_cpu_ids"] == (None if defect else [0, 1, 32, 33])


@pytest.mark.parametrize("defect", [
    None, "docker", "docker-float", "missing", "unlimited", "parent", "wrong-leaf", "replacement",
    "restarted", "different-init", "reused-init", "changed-cgroup", "current-float",
])
def test_pid_budget_reads_the_bound_container_leaf_and_rechecks_its_identity(tmp_path, startup_node, monkeypatch, defect):
    node = startup_node
    node.receipt["pid_limit"] = 640
    worker.atomic(worker.state_path(tmp_path, node.task), node.receipt)
    node.obj["HostConfig"]["PidsLimit"] = {"docker": 512, "docker-float": 640.0}.get(defect, 640)
    counter = node.leaf / "pids.max"
    counter.write_text({"unlimited": "max", "parent": "512"}.get(defect, "640"))
    (node.leaf.parent / "pids.max").write_text("640")
    if defect == "missing":
        counter.unlink()
    if defect == "wrong-leaf":
        (node.process / "cgroup").write_text("0::/system.slice")
    read_limit = worker.container_pid_limit
    def read(obj, inspect_current):
        def current():
            live = copy.deepcopy(inspect_current())
            if defect == "replacement":
                live["Id"] = "c" * 64
            elif defect == "restarted":
                live["State"]["StartedAt"] = "later"
            elif defect == "current-float":
                live["HostConfig"]["PidsLimit"] = 640.0
            elif defect == "different-init":
                other = node.process.with_name("43")
                other.mkdir()
                (other / "cgroup").write_text((node.process / "cgroup").read_text())
                (other / "stat").write_text((node.process / "stat").read_text().replace("42 (", "43 ("))
                live["State"]["Pid"] = 43
            elif defect == "reused-init":
                (node.process / "stat").write_text("42 (init) S " + "0 " * 18 + "12346")
            elif defect == "changed-cgroup":
                node.leaf.rename(node.leaf.with_name("old-leaf"))
                node.leaf.mkdir()
                (node.leaf / "pids.max").write_text("640")
            return live
        return read_limit(obj, current, proc=node.process.parent, cgroups=node.cgroups)
    monkeypatch.setattr(worker, "container_pid_limit", read)
    identity = worker.service_identity(tmp_path, node.task)
    assert identity["passed"] is (defect is None)
    assert identity["checks"]["pid_limit"] is (defect is None)
    assert identity["effective_pid_limit"] == (None if defect else 640)


def test_started_container_must_resolve_to_approved_parent_on_host(startup_node):
    node = startup_node
    node.obj["HostConfig"].update(CgroupParent="system.slice", PidsLimit=740)
    (node.leaf / "pids.max").write_text("740")
    binding = {"docker_parent": "system.slice", "cgroup_device": node.leaf.stat().st_dev,
               "ancestor_inodes": [node.leaf.parent.stat().st_ino, node.cgroups.stat().st_ino]}
    def effective(proof):
        return worker.container_pid_limit(node.obj, lambda: copy.deepcopy(node.obj), binding=proof,
                                          proc=node.process.parent, cgroups=node.cgroups)
    assert effective(binding) == 740
    assert effective({**binding, "ancestor_inodes": list(reversed(binding["ancestor_inodes"]))}) is None
    assert effective({**binding, "docker_parent": "user.slice"}) is None
    assert effective({**binding, "cgroup_device": binding["cgroup_device"] + 1}) is None


def test_legacy_node_pid_limit_requires_only_the_original_docker_check(tmp_path, startup_node, monkeypatch):
    node = startup_node
    monkeypatch.setattr(worker, "container_pid_limit", lambda *_: pytest.fail("unexpected cgroup read"))
    for daemon_value in (512, 512.0, 640, None):
        node.obj["HostConfig"]["PidsLimit"] = daemon_value
        result = worker.service_identity(tmp_path, node.task)
        assert result["passed"] is (type(daemon_value) is int and daemon_value == 512)
        assert "effective_pid_limit" not in result and "pid_limit" not in result["checks"]


@pytest.mark.parametrize("defect", [None, "reset", "different_container", "different_root", "same_time"])
def test_calibration_failure_preserves_only_bound_container_event_deltas(tmp_path, startup_node, monkeypatch, node_file_locks, defect):
    from pilot_infra.calibration_evidence import failure_log_summary

    node = startup_node
    row = json.loads(node.journal.read_text())
    request = {**row["request"], "action": "calibrate"}
    worker.atomic(node.journal, {**row, "request": request, "request_digest": worker.digest(request)})
    record = {**node.receipt, "kind": "capacity_calibration"}
    worker.atomic(worker.state_path(tmp_path, node.task), record)
    for value in (2, 1 if defect == "reset" else 5):
        (node.leaf / "pids.events.local").write_text(f"max {value}")
        worker.archive_startup_cgroup(tmp_path, node.obj, record)
    saved = json.loads(node.journal.read_text())
    window = saved["startup_cgroup_v2"]
    assert window["sample_count"] == 2
    window["latest"]["observed_at"] = window["first"]["observed_at"] + (0 if defect == "same_time" else 1)
    worker.atomic(node.journal, saved)
    node.obj["State"].update(Status="exited", Running=False, ExitCode=1, OOMKilled=False)
    monkeypatch.setattr(worker, "calibration_container", lambda obj, record, after_execution: obj["Id"] == record["container_id"])
    monkeypatch.setattr(worker, "docker", lambda *a, **kw: SimpleNamespace(stdout="", stderr="ninja: build stopped: subcommand failed.", returncode=0))
    descriptor = worker.calibration_failure_log(tmp_path, request, node.op, record)
    archive = json.loads((tmp_path / "operations" / (node.op + ".failure")).read_bytes())
    assert descriptor["sha256"] == worker.digest(archive)
    binding = {"scope": {"machine_identity": request["machine_identity"], "boot_id": request["boot_id"], "root": str(tmp_path)},
               "task_id": node.task, "operation_id": node.op, "request_sha256": worker.digest(request), "candidate_digest": record["candidate_digest"]}
    if defect == "different_container":
        archive["container_id"] = "a" * 64
    if defect == "different_root":
        binding["scope"]["root"] += "-other"
    summary = failure_log_summary(archive, binding, worker.digest(archive))
    assert summary["failure_layer"] == "compilation"
    assert summary.get("cgroup_events") == (None if defect else {"pids.events.local.max": 3, "sample_count": 2})
    assert "pid_limit_window" not in summary
    for sample, value in (("first", 3), ("latest", 2 if defect == "reset" else 4)):
        counters = archive["cgroup_window"][sample]["counters"]
        counters["pids.events.local"] = None
        counters["pids.events"] = {"max": value}
    sampled = failure_log_summary(archive, binding, worker.digest(archive))
    assert ("pid_limit_window" in sampled) is (defect is None)
    if not defect:
        assert (sampled["pid_limit_window"]["first"], sampled["pid_limit_window"]["last"]) == (3, 4)


@pytest.mark.parametrize("status", ["completed", "failed"])
def test_startup_cgroup_records_only_bound_samples_and_keeps_first_and_latest(tmp_path, startup_node, status):
    node = startup_node
    assert worker.service_identity(tmp_path, node.task)["passed"]
    assert "startup_cgroup_v2" not in json.loads(node.journal.read_text())
    assert worker.service_identity(tmp_path, node.task, startup_receipt=node.receipt)["passed"]
    first = json.loads(node.journal.read_text())["startup_cgroup_v2"]
    assert first["sample_count"] == 1 and first["first"] == first["latest"]
    assert first["binding"] == {"container_id": node.obj["Id"], "started_at": "start", "init_pid": 42,
                                "init_start_ticks": 12345, "path": "/system.slice/" + node.leaf.name,
                                "device": node.leaf.stat().st_dev, "inode": node.leaf.stat().st_ino}
    assert first["labels"] == node.obj["Config"]["Labels"] and first["boot_id"] == "boot"
    assert first["first"]["counters"] == {"pids.current": 4, "pids.max": "max", "pids.events": {"max": 0},
        "pids.peak": None, "pids.events.local": None, "memory.events": {"oom": 0, "oom_kill": 0}, "memory.events.local": None}
    (node.leaf / "pids.current").write_text("511")
    (node.leaf / "pids.max").write_text("512")
    (node.leaf / "pids.peak").write_text("512")
    (node.leaf / "pids.events").write_text("max 5")
    (node.leaf / "pids.events.local").write_text("max 3")
    (node.leaf / "memory.events.local").write_text("oom_kill 1\nprivate_host_marker 89")
    identity = worker.service_identity(tmp_path, node.task, startup_receipt=node.receipt)
    row = json.loads(node.journal.read_bytes())
    second = row["startup_cgroup_v2"]
    assert second["sample_count"] == 2 and second["first"] == first["first"]
    assert second["latest"]["counters"] == {"pids.current": 511, "pids.max": 512, "pids.peak": 512,
        "pids.events": {"max": 5}, "pids.events.local": {"max": 3},
        "memory.events": {"oom": 0, "oom_kill": 0}, "memory.events.local": {"oom_kill": 1, "private_host_marker": 89}}
    row.update(status=status, result={"identity": identity} if status == "completed" else None)
    worker.atomic(node.journal, row)
    stored = worker.dispatch(tmp_path, "lookup", {"operation_id": node.op})
    display = launch_cgroup_receipt(stored, node.op, row["request"], str(tmp_path))
    assert display["sample_count"] == 2
    assert display["first"]["counters"]["pids.events"] == {"max": 0}
    assert display["latest"]["counters"]["pids.events"] == {"max": 5}
    assert display["latest"]["counters"]["memory.events.local"] == {"oom_kill": 1}
    assert not any(field in json.dumps(display) for field in ("container_id", "init_pid", "private_host_marker", "system.slice"))


@pytest.mark.parametrize("change", [
    "root_group", "v1", "ancestor", "other_leaf", "parent_traversal", "duplicate", "other_container", "other_candidate",
    "other_task", "other_launch", "wrong_request_digest", "boot", "absent_pid", "zombie", "pid_reused",
    "cgroup_replaced", "process_moved_during_read", "container_restart", "exited", "no_observable_counters",
])
def test_cgroup_unprovable_ownership_never_overwrites_latest_valid_sample(tmp_path, startup_node, monkeypatch, change):
    node = startup_node
    worker.archive_startup_cgroup(tmp_path, node.obj, node.receipt)
    original = json.loads(node.journal.read_text())["startup_cgroup_v2"]
    member = node.process / "cgroup"
    if change in {"root_group", "ancestor", "other_leaf", "parent_traversal", "duplicate", "v1"}:
        group = member.read_text().strip()
        member.write_text({"root_group": "0::/", "ancestor": "0::/system.slice", "other_leaf": "0::/docker/" + "c" * 64,
                           "parent_traversal": "0::/foo/../" + node.leaf.name, "duplicate": group + "\n" + group,
                           "v1": "2:pids:" + group[3:]}[change])
    elif change == "other_container":
        node.obj["Id"] = "c" * 64
    elif change in {"other_candidate", "other_task", "other_launch"}:
        node.obj["Config"]["Labels"]["pilot.infra." + change.removeprefix("other_")] = "d" * 64
    elif change == "wrong_request_digest":
        worker.atomic(node.journal, {**json.loads(node.journal.read_text()), "request_digest": "c" * 64})
    elif change == "boot":
        node.receipt["boot_id"] = "different-boot"
    elif change == "absent_pid":
        node.obj["State"]["Pid"] = None
    elif change == "zombie":
        (node.process / "stat").write_text((node.process / "stat").read_text().replace(" S ", " Z "))
    elif change == "pid_reused":
        (node.process / "stat").write_text((node.process / "stat").read_text().replace("12345", "54321"))
    elif change == "cgroup_replaced":
        node.leaf.rename(node.leaf.with_name("removed-leaf"))
        node.leaf.mkdir()
        (node.leaf / "pids.events").write_text("max 15")
    elif change == "process_moved_during_read":
        original_counter = worker.cgroup_counter
        def moved(path):
            member.write_text("0::/other")
            return original_counter(path)
        monkeypatch.setattr(worker, "cgroup_counter", moved)
    elif change == "container_restart":
        node.obj["State"]["StartedAt"] = "restarted"
    elif change == "exited":
        node.obj["State"].update(Pid=0, Running=False)
    elif change == "no_observable_counters":
        for path in node.leaf.iterdir():
            path.unlink()
    worker.archive_startup_cgroup(tmp_path, node.obj, node.receipt)
    assert json.loads(node.journal.read_text())["startup_cgroup_v2"] == original


@pytest.mark.parametrize("value", ["", "-1", "9" * 21, " " * 4097, "max -1", "max 1\nmax 2"])
def test_startup_cgroup_marks_broken_counters_unknown(tmp_path, startup_node, value):
    node = startup_node
    (node.leaf / "pids.events").write_text(value)
    worker.archive_startup_cgroup(tmp_path, node.obj, node.receipt)
    counters = json.loads(node.journal.read_text())["startup_cgroup_v2"]["latest"]["counters"]
    assert counters["pids.events"] is None and counters["pids.current"] == 4


def test_cgroupfs_leaf_and_missing_memory_controller_keep_pid_observation(tmp_path, startup_node):
    node = startup_node
    leaf = node.cgroups / "docker" / node.obj["Id"]
    leaf.parent.mkdir()
    node.leaf.rename(leaf)
    (leaf / "memory.events").unlink()
    (node.process / "cgroup").write_text("0::/docker/" + node.obj["Id"])
    worker.archive_startup_cgroup(tmp_path, node.obj, node.receipt)
    latest = json.loads(node.journal.read_text())["startup_cgroup_v2"]
    assert latest["binding"]["path"] == "/docker/" + node.obj["Id"]
    assert latest["latest"]["counters"]["pids.current"] == 4
    assert latest["latest"]["counters"]["memory.events"] is None


@pytest.mark.parametrize("replacement", [False, True])
def test_readiness_polls_reuse_inspect_and_throttle_bound_sampling(tmp_path, startup_node, monkeypatch, replacement):
    node = startup_node
    polls, inspections = [], []
    def inspect(name):
        inspections.append(name)
        return node.obj
    class ReadinessConnection:
        def __init__(self, host, port, timeout):
            assert (host, port, timeout) == ("127.0.0.1", 1234, 3)
        def request(self, method, path):
            polls.append((method, path))
        def getresponse(self):
            if replacement and len(polls) == 1:
                new_op = uuid.uuid4().hex
                new = copy.deepcopy(node.receipt)
                new["labels"]["pilot.infra.launch"] = new_op
                node.obj["Config"]["Labels"]["pilot.infra.launch"] = new_op
                worker.network_info(new["network"])["Labels"]["pilot.infra.launch"] = new_op
                worker.atomic(worker.state_path(tmp_path, node.task), new)
            (node.leaf / "pids.current").write_text(str(len(polls) + 5))
            return SimpleNamespace(status=200 if len(polls) == 3 else 503, read=lambda: b'{"data":[{"id":"model"}]}')
        def close(self):
            pass
    monkeypatch.setattr(worker, "inspect", inspect)
    monkeypatch.setattr(worker, "time", SimpleNamespace(time=time.time, monotonic=lambda: [0, 0.5, 2.1][len(polls)], sleep=lambda _: None))
    monkeypatch.setattr(worker.http.client, "HTTPConnection", ReadinessConnection)
    request = {**json.loads(node.journal.read_text())["request"], "model": {"id": "model"}}
    if replacement:
        with pytest.raises(ValueError, match="launch contract"):
            worker.wait_for_model(tmp_path, request, node.op, node.receipt)
    else:
        assert worker.wait_for_model(tmp_path, request, node.op, node.receipt)["passed"]
    assert polls == [("GET", "/v1/models")] * (1 if replacement else 3)
    assert inspections == [node.receipt["name"]] * (2 if replacement else 3)
    row = json.loads(node.journal.read_text())["startup_cgroup_v2"]
    assert row["sample_count"] == (1 if replacement else 2)
    assert row["first"]["counters"]["pids.current"] == 4
    assert row["latest"]["counters"]["pids.current"] == (4 if replacement else 7)


@pytest.mark.parametrize(("scenario", "attempts"), [("delayed", 2), ("wrong", 1), ("changed", 1), ("expired", 1)])
def test_reviewed_page_waits_for_scheduler_inside_the_same_launch_lease(tmp_path, startup_node, monkeypatch, scenario, attempts):
    node = startup_node
    record = {**node.receipt, "page_size": 1}
    record["command"] = [*record["command"], "--page-size", "1"]
    node.obj["Config"]["Cmd"] = record["command"][1:]
    worker.atomic(worker.state_path(tmp_path, node.task), record)
    request = {**json.loads(node.journal.read_text())["request"], "model": {"id": "model"}}
    routes = []
    class Connection:
        def __init__(self, *_args, **_kwargs):
            pass
        def request(self, method, route):
            assert method == "GET" and len(routes) < attempts * 2
            routes.append(route)
        def getresponse(self):
            if routes[-1] == "/v1/models":
                return SimpleNamespace(status=200, read=lambda: b'{"data":[{"id":"model"}]}')
            assert routes[-1] == "/server_info"
            if scenario == "changed":
                node.obj["State"]["StartedAt"] = "new-start"
            if scenario == "expired" or scenario == "delayed" and routes.count("/server_info") == 1:
                return SimpleNamespace(status=503)
            return SimpleNamespace(status=200, read=lambda _: b'{"page_size":64}' if scenario == "wrong" else b'{"page_size":1}')
        def close(self):
            pass
    monkeypatch.setattr(worker.http.client, "HTTPConnection", Connection)
    monkeypatch.setattr(worker, "inspect", lambda _: copy.deepcopy(node.obj))
    monkeypatch.setattr(worker.time, "sleep", lambda _: None)
    monkeypatch.setattr(worker, "cancelled", lambda *_: bool(routes) and scenario == "expired")
    if scenario == "delayed":
        result = worker.wait_for_model(tmp_path, request, node.op, record)
        assert result["identity"]["checks"]["page_size"] is True and result["identity"]["effective_page_size"] == 1
    else:
        with pytest.raises(InterruptedError if scenario == "expired" else RuntimeError):
            worker.wait_for_model(tmp_path, request, node.op, record)
    assert routes == ["/v1/models", "/server_info"] * attempts


def test_merged_docker_output_keeps_sudo_input_redacted(monkeypatch):
    script = "import os, sys; value=sys.stdin.buffer.readline().strip(); os.write(1, value); os.write(2, value)"
    monkeypatch.setattr(worker, "docker_access", lambda: ([sys.executable, "-c", script], "test-only"))
    result = worker.docker([], merge_streams=True)
    assert result.stdout == "[REDACTED][REDACTED]" and result.stderr is None


@pytest.mark.parametrize("log,cleanup_fails", [
    ("mixed", False), ("stderr", False), ("utf8", False), ("read_failed", False), ("inspect_failed", False),
    ("foreign_id", False), ("wrong_candidate", False), ("unbound_intent", False), ("stderr", True), ("read_failed", True),
])
def test_failed_node_launch_archives_sample_and_attempts_cleanup_independently(tmp_path, startup_node, monkeypatch, log, cleanup_fails):
    node = startup_node
    worker.atomic(node.journal, {**json.loads(node.journal.read_text()), "status": "submitted"})
    monkeypatch.setattr(worker, "fcntl", SimpleNamespace(flock=lambda *_: None, LOCK_EX=1))
    calls = []
    def perform(*_):
        assert worker.service_identity(tmp_path, node.task, startup_receipt=node.receipt)["passed"]
        node.obj["State"].update(Running=False, Pid=0)
        if log == "foreign_id":
            node.obj["Id"] = "c" * 64
        elif log == "wrong_candidate":
            node.obj["Config"]["Labels"]["pilot.infra.candidate"] = "d" * 64
        elif log == "unbound_intent":
            altered = {**node.receipt, "labels": {**node.receipt["labels"], "pilot.infra.task": "d" * 32}}
            worker.atomic(worker.state_path(tmp_path, node.task), altered)
        elif log == "inspect_failed":
            monkeypatch.setattr(worker, "inspect", lambda _: (_ for _ in ()).throw(OSError("Docker read failed")))
        raise ValueError("startup failed")
    def stop(root, task, expected_launch):
        calls.append((root, task, expected_launch))
        if cleanup_fails or log in {"foreign_id", "wrong_candidate"}:
            raise ValueError("cleanup unconfirmed")
        return {"passed": True}
    text = {"mixed": "import os; os.write(1, b'A' * 20100); os.write(2, b'err'); os.write(1, b'end')",
            "stderr": "import os; os.write(2, b'compiler stderr')",
            "utf8": "import os; os.write(2, bytes.fromhex('e99499e8afaf'))",
            "read_failed": "import sys; print('daemon diagnostic', file=sys.stderr); sys.exit(1)"}
    monkeypatch.setattr(worker, "perform", perform)
    monkeypatch.setattr(worker, "stop_service", stop)
    monkeypatch.setattr(worker, "docker_access", lambda: ([sys.executable, "-c", text[log]], None))
    worker.run_operation(tmp_path, node.op)
    row = worker.dispatch(tmp_path, "lookup", {"operation_id": node.op})
    assert calls == ([] if log == "unbound_intent" else [(tmp_path, node.task, node.op)])
    assert row["error"] == "startup failed"
    assert row["startup_cgroup_v2"]["latest"]["counters"]["pids.current"] == 4
    projected = launch_cgroup_receipt(row, node.op, row["request"], str(tmp_path))
    assert projected["node_request_sha256"] == row["request_digest"] and projected["sample_count"] == 1
    assert projected["first"] == projected["latest"] and projected["latest"]["counters"]["pids.current"] == 4
    assert "binding" not in projected and "labels" not in projected
    assert row["status"] == ("unknown" if cleanup_fails or log in {"foreign_id", "wrong_candidate", "unbound_intent"} else "failed")
    if log in {"stderr", "mixed", "utf8"}:
        assert row["engine_log"] == {"stderr": "compiler stderr", "mixed": "A" * 19994 + "errend", "utf8": "错误"}[log]
        assert "engine_log_error" not in row
    elif log == "unbound_intent":
        assert row["cleanup_error"] == "ValueError" and "engine_log" not in row
    else:
        assert row.get("engine_log_error") in {"OSError", "ValueError"} and "engine_log" not in row
