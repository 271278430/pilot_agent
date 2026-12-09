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
from pilot_infra.calibration_evidence import calibration_scope, checked_calibration
from pilot_infra.remote_engine import RemoteEngine, launch_cgroup_receipt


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
def test_launch_bounds_each_rank_blas_threads_to_the_cpu_allocation(tmp_path, monkeypatch, cores, expected, jobs, calibration):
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
    if jobs is not None:
        request["candidate"]["serving"]["jit_compile_jobs"] = jobs
        request["candidate"]["serving"]["page_size"] = 1
        request["reviewed_page_size"] = 1
        request["limits"]["cpu_ids"] = [0, 1, 32, 33]
        request["limits"]["pid_limit"] = 640
        request["pid_limit_grant_id"] = uuid.uuid4().hex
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

    def capture(_path, value):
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
    monkeypatch.setattr(worker, "identity", lambda: "machine")
    monkeypatch.setattr(worker, "boot", lambda: "boot")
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
        args = effects[-1]
        assert args[args.index("--network") + 1] == "none" and "-p" not in args
        assert all("network" != line[0] for line in effects)
        assert "--no-healthcheck" in args and args[args.index("--log-driver") + 1] == "local"
        command = records[0]["command"]
        assert "sglang.launch_server" not in command and "0.0.0.0" not in command
        assert worker.CALIBRATION_RUNNER in command and worker.LEASE_SUPERVISOR in command
        settings, load, run = json.loads(command[-1])
        assert load == request["workload"] and run == op and settings["tp_size"] == 2
        assert settings.get("page_size") == (1 if jobs is not None else None)
    else:
        assert ("--page-size" in records[0]["command"]) is (jobs is not None)
    if jobs is not None and not calibration:
        args = records[0]["command"]
        assert records[0]["page_size"] == 1 and args[args.index("--page-size") + 1] == "1"
    assert records[0].get("cpu_ids") == request["limits"].get("cpu_ids")
    assert records[0].get("pid_limit") == request["limits"].get("pid_limit")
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
        marker = capsys.readouterr().out.strip().removeprefix("PILOT_CALIBRATION_" + op + " ")
        assert len(json.loads(marker)) == 2
    assert [len(ids) for ids in batches[1]] == [32, 32] and batches[1][0] != batches[1][1]
    assert closed == [True]


@pytest.mark.parametrize("mode", ["success", "port", "volume", "expired", "replacement"])
def test_node_calibration_observes_stages_in_an_unpublished_scoped_container(tmp_path, monkeypatch, mode):
    task, obj, record, _ = contract(tmp_path, monkeypatch)
    op, container = record["labels"]["pilot.infra.launch"], "a" * 64
    shape = {"concurrency": 1, "input_tokens": 16, "output_tokens": 8}
    serving = {"context_length": 512}
    req = {"action": "calibrate", "task_id": task, "candidate": {"kind": "capacity_calibration", "digest": record["candidate_digest"],
           "model_manifest_digest": record["model_manifest"], "image_digest": record["image"], "serving": serving},
           "deadline": time.time() + 60, "workload": shape, "gpu_ids": record["gpu_ids"], "gpu_uuids": ["GPU-7"], "min_free_mib": 4096,
           "boot_id": "boot", "machine_identity": "machine"}
    space = worker.calibration_space({"disk_gib": 0.2, "memory_gib": 1})
    assert space["shm"] * 2 + 2 * 1024**2 <= 0.2 * 1024**3
    record.update(container_id=container, network=None, kind="capacity_calibration", space=space)
    worker.atomic(worker.state_path(tmp_path, task), record)
    obj.update(Id=container, State={"Running": False, "Status": "created"}, NetworkSettings={"Ports": None})
    obj["HostConfig"].update(NetworkMode="none", Runtime="runc", IpcMode="private", Tmpfs=space["tmpfs"], ShmSize=space["shm"],
                             LogConfig={"Type": "local", "Config": {"max-size": "512k", "max-file": "1"}})
    if mode == "port":
        obj["HostConfig"]["PortBindings"] = {"30000/tcp": [{"HostIp": "127.0.0.1"}]}
    if mode == "volume":
        obj["Mounts"].append({"Type": "volume", "Destination": "/data", "RW": True})
    phases, effects = [], []
    pool_line = "[2026-01-01 12:00:00] Mamba Cache is allocated. max_mamba_cache_size: 80, conv_state size: 0.30GB, ssm_state size: 2.50GB"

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
            return SimpleNamespace(stdout=worker.CALIBRATION_PHASES[len(phases)], returncode=0)
        elif args == ["logs", container]:
            return SimpleNamespace(stdout=pool_line + "\nPILOT_CALIBRATION_" + op + " " + json.dumps(["d" * 64]) + "\n")
        elif args == ["rm", container]:
            obj.clear()
        else:
            pytest.fail("Unexpected Docker action " + str(args))

    monkeypatch.setattr(worker, "docker", docker)
    monkeypatch.setattr(worker, "command", lambda cmd, **_: SimpleNamespace(stdout="" if "compute-apps" in cmd[1] else "7, GPU-7, 20000"))
    monkeypatch.setattr(worker, "cancelled", lambda *args: mode == "expired")
    monkeypatch.setattr(worker, "calibration_memory", lambda *_: [1234] if len(phases) == 0 else None)
    monkeypatch.setattr(worker.time, "sleep", lambda _: None)
    if mode != "success":
        with pytest.raises((ValueError, InterruptedError)):
            worker.run_calibration(tmp_path, req, op, record)
        assert effects == ([["start", container]] if mode == "replacement" else [])
        return
    result = worker.run_calibration(tmp_path, req, op, record)
    assert phases == list(worker.CALIBRATION_PHASES) and effects[-1] == ["rm", container] and not obj
    row = {"request": req, "operation_id": op, "request_digest": worker.digest(req), "boot_id": "boot", "status": "completed", "result": result}
    binding = {"task_id": task, "operation_id": op, "request_sha256": row["request_digest"], "candidate_digest": record["candidate_digest"],
               "scope": {"boot_id": "boot", "machine_identity": "machine"}}
    verified = checked_calibration(row, binding)
    assert verified["cleanup_confirmed"] and not verified["capacity_verified"]
    assert verified["observations"]["state_pool_log"]["rows"][0]["slots"] == 80
    assert set(verified["missing_measurements"]) == {"rank_device_mapping", "phase_memory_peaks", "device_memory_samples"}
    for field, value in [("workload", {}), ("container_id", "wrong"), ("cleanup_confirmed", False), ("gpu_ids", [True])]:
        with pytest.raises(ValueError):
            checked_calibration({**row, "result": {**result, field: value}}, binding)
    missing = checked_calibration({**row, "result": {**result, "pool_log_lines": pool_line.replace("Cache", "cache")}}, binding)
    assert "state_pool_allocation" in missing["missing_measurements"] and missing["observations"]["state_pool_log"] is None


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


def test_legacy_node_pid_limit_requires_only_the_original_docker_check(tmp_path, startup_node, monkeypatch):
    node = startup_node
    monkeypatch.setattr(worker, "container_pid_limit", lambda *_: pytest.fail("unexpected cgroup read"))
    for daemon_value in (512, 512.0, 640, None):
        node.obj["HostConfig"]["PidsLimit"] = daemon_value
        result = worker.service_identity(tmp_path, node.task)
        assert result["passed"] is (type(daemon_value) is int and daemon_value == 512)
        assert "effective_pid_limit" not in result and "pid_limit" not in result["checks"]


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
