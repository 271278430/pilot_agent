import copy
import hashlib
import json
import uuid
from pathlib import Path
from unittest.mock import Mock

import pytest

from pilot_infra.remote_engine import RemoteEngine, launch_cgroup_receipt, node_operation_id
from pilot_infra.store import digest
from pilot_infra.worker import run
from tests.test_pilot_infra import FakeEngine, create, setup, start


@pytest.mark.parametrize("change", ["valid", "not_oom", "running", "restarting", "foreign", "different_id", "different_start",
                                    "missing_start", "missing_end", "missing_oom", "bad_code", "reversed", "calibration"])
def test_service_exit_fields_require_one_owned_terminated_generation(tmp_path, change):
    from pilot_infra.fleet_worker import launch_labels, service_exit_receipt

    task, launch, candidate, cid = "c" * 32, "a" * 32, "e" * 64, "b" * 64
    start_at, finish_at = "2026-12-01T00:00:00.000000001Z", "2026-12-01T00:00:00.000000002Z"
    labels = launch_labels(tmp_path, task, candidate, launch)
    record = {"labels": labels, "container_id": cid, "service_started_at": start_at, "candidate_digest": candidate,
              "machine_identity": "machine", "boot_id": "boot", "image": "image"}
    state = {"Running": False, "Paused": False, "Restarting": False, "Status": "exited", "ExitCode": 247,
             "StartedAt": start_at, "FinishedAt": finish_at, "OOMKilled": change != "not_oom", "Error": "private sentinel"}
    obj = {"Config": {"Labels": dict(labels)}, "Id": cid, "Image": "image", "State": state}
    if change == "foreign":
        obj["Config"]["Labels"]["pilot.infra.task"] = "d" * 32
    if change == "different_id":
        obj["Id"] = "d" * 64
    if change == "missing_start":
        del record["service_started_at"]
    if change == "calibration":
        record["kind"] = "capacity_calibration"
    state.update({"running": {"Status": "running"}, "restarting": {"Restarting": True}, "different_start": {"StartedAt": finish_at},
                  "missing_end": {"FinishedAt": None}, "missing_oom": {"OOMKilled": None}, "bad_code": {"ExitCode": True},
                  "reversed": {"FinishedAt": start_at.replace("001Z", "000Z")}}.get(change, {}))
    result = service_exit_receipt(tmp_path, task, record, obj)
    if change in {"valid", "not_oom"}:
        assert result["state"] == {"started_at": start_at, "finished_at": finish_at, "oom_killed": change == "valid", "exit_code": 247}
        assert result["launch_operation"] == launch and result["container_id"] == cid and "sentinel" not in json.dumps(result)
    else:
        assert result is None


@pytest.mark.parametrize("already_exited", [True, False])
def test_node_exit_evidence_survives_removal_without_collecting_a_cleanup_induced_exit(tmp_path, monkeypatch, already_exited):
    from pilot_infra import fleet_worker as node

    task, launch, candidate, cid = "c" * 32, "a" * 32, "e" * 64, "b" * 64
    started, finished = "2026-12-01T01:00:03.723456789Z", "2026-12-01T01:00:07.123456789Z"
    scope = {"task_id": task, "launch_operation": launch, "candidate_digest": candidate}
    record = {"name": "test", "candidate_digest": candidate, "labels": node.launch_labels(tmp_path, task, candidate, launch),
              "resources": [], "container_id": cid, "image": "image", "machine_identity": "machine", "boot_id": "boot"}
    live = {"container_id": cid, "config_digest": candidate, "launch_operation": launch, "passed": True,
            "started_at": started, "address": "fixture", "port": 30000}
    conn = Mock()
    conn.getresponse.return_value.status = 200
    conn.getresponse.return_value.read.return_value = b'{"data":[{"id":"model"}]}'
    monkeypatch.setattr(node, "cancelled", lambda *_: False)
    monkeypatch.setattr(node, "service_identity", lambda *args, **kwargs: live)
    monkeypatch.setattr(node.http.client, "HTTPConnection", lambda *args, **kwargs: conn)
    monkeypatch.setattr(node, "identity", lambda: "machine")
    monkeypatch.setattr(node, "boot", lambda: "boot")
    node.atomic(node.state_path(tmp_path, task), record)
    request = {"task_id": task, "deadline": 1, "model": {"id": "model"}}
    assert node.wait_for_model(tmp_path, request, launch, record)["passed"]
    assert json.loads(node.state_path(tmp_path, task).read_bytes())["service_started_at"] == started
    state = {"Running": not already_exited, "Restarting": False, "Paused": False, "Status": "exited" if already_exited else "running",
             "StartedAt": started, "FinishedAt": finished, "ExitCode": 247, "OOMKilled": True}
    obj = {"Id": cid, "Image": "image", "Config": {"Labels": record["labels"]}, "State": state}
    monkeypatch.setattr(node, "inspect", lambda name: obj or None)

    def docker(args, **kwargs):
        if args[0] == "stop":
            state.update(Status="exited", Running=False, ExitCode=137, OOMKilled=False)
        if args[0] == "rm":
            obj.clear()

    monkeypatch.setattr(node, "docker", docker)
    before = node.dispatch(tmp_path, "service_exit", scope)["receipt"]
    assert node.stop_service(tmp_path, task, expected_launch=launch)["stopped"]
    assert not obj and node.dispatch(tmp_path, "service_exit", scope)["receipt"] == before
    if already_exited:
        assert before["state"] == {"started_at": started, "finished_at": finished, "exit_code": 247, "oom_killed": True}
        assert node.dispatch(tmp_path, "service_exit", {**scope, "launch_operation": "d" * 32})["receipt"] is None
        monkeypatch.setattr(node, "boot", lambda: "different")
        assert node.dispatch(tmp_path, "service_exit", scope)["receipt"] is None
    else:
        assert before is None


@pytest.mark.parametrize("deep_workspace", [False, True])
def test_launch_failure_keeps_original_log_after_container_cleanup(tmp_path, deep_workspace):
    if deep_workspace:
        tmp_path = tmp_path / ("w" * max(1, 137 - len(str(tmp_path))))
        tmp_path.mkdir()
    service = setup(tmp_path)
    task = start(service, create(service))
    candidate = service.candidate(
        task,
        {
            "request_id": "failed-log-candidate",
            "serving": task["plan"]["serving"],
            "reason": "原始启动故障不能被清理结果覆盖",
        },
    )
    job = service.submit(task, "launch", candidate["id"])

    class FailingEngine(FakeEngine):
        stopped = False

        def launch(self, cancelled):
            raise RuntimeError("warmup failed")

        def stop(self):
            self.stopped = True

        def logs(self):
            return (
                "Container absent" if self.stopped else "ROOT CAUSE: missing compiler before warmup"
            )

    result = run(tmp_path, job["job_id"], engine_factory=FailingEngine)
    assert not result["passed"] and result["error"] == "warmup failed"
    assert (
        service.store.path(task["id"], f"jobs/{job['job_id']}/engine.log").read_text()
        == "ROOT CAUSE: missing compiler before warmup"
    )
    assert service.store.operation(job["job_id"])["status"] == "failed"
    finding = service.dispatch("infra-optimization-inspect", "", "owner", {"task_id": task["id"]})["diagnostics"][0]
    assert finding["job_id"] == job["job_id"] and finding["finding"] == "compilation"
    assert finding["next_check"] == "verify_pinned_build_toolchain"
    service.store.path(task["id"], f"jobs/{job['job_id']}/engine.log").write_text("CUDA out of memory")
    changed = service.dispatch("infra-optimization-inspect", "", "owner", {"task_id": task["id"]})["diagnostics"][0]
    assert changed["finding"] == "unverified" and changed["reason"] == "failure_log_changed"


def remote_failure(action):
    engine = object.__new__(RemoteEngine)
    engine.task = {"id": uuid.uuid4().hex, "_operation_id": uuid.uuid4().hex}
    engine.candidate = {"id": "c1", "digest": "a" * 64}
    request = {"action": action, "task_id": engine.task["id"], "candidate": dict(engine.candidate)}
    operation = uuid.uuid5(uuid.NAMESPACE_URL, f"pilot:{engine.task['_operation_id']}:{action}").hex
    row = {"operation_id": operation, "request": request, "status": "failed", "request_digest": digest(request)}
    return engine, request, row


@pytest.mark.parametrize("reply", [None, [], "unavailable", {}, {"receipt": None}, {"receipt": []}])
def test_missing_node_exit_receipt_is_unavailable(reply):
    engine, _, row = remote_failure("launch")
    engine.call = Mock(return_value=reply)
    assert engine.service_exit(row["operation_id"]) is None
    engine.call.assert_called_once_with("service_exit", {"task_id": engine.task["id"], "launch_operation": row["operation_id"],
                                                        "candidate_digest": engine.candidate["digest"]})


@pytest.mark.parametrize("action", ["launch", "rollback", "stop"])
def test_original_node_log_is_bound_to_host_action_and_has_a_text_tail_limit(action):
    engine, _, row = remote_failure("launch" if action == "rollback" else action)
    engine.call = Mock(return_value=row)
    for log in ["start\n" + "错" * 16300 + "\nend", "discard-prefix" + "错" * 20000]:
        row["engine_log"] = log
        assert engine.failure_logs(action) == log[-20000:]
    assert all(call.args == ("lookup", {"operation_id": row["operation_id"]}) for call in engine.call.call_args_list)


@pytest.mark.parametrize("defect", ["host_id", "short_id", "other_operation", "other_task", "other_action", "other_candidate",
                                   "other_digest", "request_digest", "not_failed", "invalid_log"])
def test_mismatched_failure_journal_never_reads_a_different_container(defect):
    engine, request, row = remote_failure("launch")
    row["engine_log"] = "log from another operation"
    if defect == "host_id":
        engine.task["_operation_id"] = "../worker"
    if defect in {"short_id", "other_operation"}:
        row["operation_id"] = row["operation_id"][:8] if defect == "short_id" else uuid.uuid4().hex
    if defect == "other_task":
        request["task_id"] = uuid.uuid4().hex
    if defect == "other_action":
        request["action"] = "stop"
    if defect in {"other_candidate", "other_digest"}:
        request["candidate"]["id" if defect == "other_candidate" else "digest"] = "changed"
    row["request_digest"] = digest(request) if defect != "request_digest" else "0" * 64
    if defect == "not_failed":
        row["status"] = "completed"
    if defect == "invalid_log":
        row["engine_log"] = {"text": "foreign"}
    engine.call = Mock(return_value=row)
    with pytest.raises(ValueError):
        engine.failure_logs("launch")
    assert all(call.args[0] == "lookup" for call in engine.call.call_args_list)


@pytest.mark.parametrize("scenario", ["old_worker", "old_journal", "not_submitted", "original_stop", "unbound_stop", "replaced_before", "replaced_during"])
def test_missing_archived_log_uses_only_the_same_original_live_instance(scenario):
    action = "stop" if scenario in {"original_stop", "unbound_stop"} else "launch"
    engine, request, row = remote_failure(action)
    expected = row["operation_id"] if action == "launch" else uuid.uuid4().hex
    if scenario == "original_stop":
        request["expected_launch"] = expected
    row.pop("request_digest")
    live = {"container_id": "b" * 64, "started_at": "start", "launch_operation": expected,
            "config_digest": engine.candidate["digest"], "checks": dict.fromkeys(("labels", "container", "node"), True)}
    def call(method, payload):
        if method == "lookup":
            if scenario == "old_worker":
                raise ValueError("Unsupported node request")
            return None if scenario == "not_submitted" else row
        if method == "identity":
            return {**live, "launch_operation": uuid.uuid4().hex} if scenario == "replaced_before" else live
        assert method == "logs"
        if scenario == "replaced_during":
            live["started_at"] = "different-start"
        return {"text": "original container text"}
    engine.call = Mock(side_effect=call)
    if scenario == "replaced_during":
        with pytest.raises(ValueError, match="changed"):
            engine.failure_logs(action)
    elif scenario in {"replaced_before", "unbound_stop"}:
        assert engine.failure_logs(action) is None
        assert "logs" not in [call.args[0] for call in engine.call.call_args_list]
    else:
        assert engine.failure_logs(action) == "original container text"
        assert [call.args[0] for call in engine.call.call_args_list] == ["lookup", "identity", "logs", "identity"]


@pytest.mark.parametrize("mode", ["archived", "mismatched", "late_archive"])
def test_failed_remote_worker_preserves_bound_archive_for_web_and_cleans_up_even_if_log_unavailable(tmp_path, monkeypatch, mode):
    service = setup(tmp_path)
    task = start(service, create(service))
    candidate = service.candidate(task, {"request_id": "remote-launch-failure", "serving": task["plan"]["serving"], "reason": "保留启动失败日志"})
    job = service.submit(task, "launch", candidate["id"])["job_id"]
    node_id = uuid.uuid5(uuid.NAMESPACE_URL, f"pilot:{job}:launch").hex
    log = "rank failed\n" + "x" * 16000 + "\noriginal cause\n"
    cleaned = []

    class FailingRemote(FakeEngine):
        failure_logs = RemoteEngine.failure_logs
        def __init__(self, registry, owner, frozen):
            self.task, self.candidate = owner, frozen
        def launch(self, cancelled):
            raise RuntimeError("engine failed to initialize")
        def call(self, action, payload):
            if mode == "late_archive" and not cleaned:
                if action == "identity":
                    return {"passed": False, "error": "No node launch intent"}
                assert action == "lookup"
                return None
            assert action == "lookup" and payload == {"operation_id": node_id}
            return {"operation_id": node_id, "status": "failed", "engine_log": log, "request": {
                "task_id": uuid.uuid4().hex if mode == "mismatched" else task["id"], "candidate": candidate, "action": "launch"}}
        def stop(self):
            cleaned.append(True)
        def logs(self):
            raise AssertionError("Archived launch must not read current container logs")

    monkeypatch.setattr("pilot_infra.worker.machine_probe", lambda: {})
    result = run(tmp_path, job, engine_factory=FailingRemote)
    assert cleaned == [True] and result["error"] == "engine failed to initialize"
    assert service.store.operation(job)["status"] == "failed" and service.store.get(task["id"])["state"]["active_job"] is None
    path = f"jobs/{job}/engine.log"
    evidence = service.evidence(task, {"path": path})
    expected = "Original engine log unavailable" if mode == "mismatched" else log
    assert evidence["text"] == expected and evidence["sha256"] == hashlib.sha256(expected.encode()).hexdigest()


def node_startup_row(operation, request, status="failed"):
    container = "b" * 64
    labels = {"pilot.node.root": digest("/runtime"), "pilot.infra.task": request["task_id"],
              "pilot.infra.candidate": request["candidate"]["digest"], "pilot.infra.launch": operation}
    binding = {"container_id": container, "started_at": "original-start", "init_pid": 32, "init_start_ticks": 123,
               "path": f"/system.slice/docker-{container}.scope", "device": 24, "inode": 456}
    first = {"observed_at": 500.0, "counters": {"pids.current": 8, "pids.max": "max", "pids.peak": None,
              "pids.events": {"max": 0}, "memory.events": {"oom": 0}}}
    latest = {"observed_at": 502.0, "counters": {"pids.current": 501, "pids.max": 512, "pids.peak": 512,
              "pids.events": {"max": 3, "private_pid_key": 25}, "pids.events.local": {"max": 1},
              "memory.events": {"oom": 0, "oom_kill": 0, "private_mem_key": 36}, "memory.events.local": {"private_only": 45}}}
    return {"operation_id": operation, "request": copy.deepcopy(request), "request_digest": digest(request), "status": status,
            "boot_id": request["boot_id"], "error": "linker EAGAIN", "engine_log": "linker stderr",
            "result": {"passed": True, "identity": {"passed": True, "container_id": container,
            "started_at": binding["started_at"], "boot_id": request["boot_id"], "machine_identity": request["machine_identity"],
            "launch_operation": operation, "config_digest": request["candidate"]["digest"]}},
            "startup_cgroup_v2": {"labels": labels, "boot_id": request["boot_id"], "binding": binding,
                                  "sample_count": 2, "first": first, "latest": latest}}


@pytest.mark.parametrize(("path", "value"), [
    ("operation_id", "other-op"), ("request_digest", "a" * 64), ("request.candidate.id", "c2"), ("status", "running"), ("boot_id", "other-boot"),
    ("labels:pilot.node.root", "other-root"), ("labels:pilot.infra.task", "other-task"),
    ("labels:pilot.infra.candidate", "other-config"), ("labels:pilot.infra.launch", "other-launch"),
    ("startup_cgroup_v2.boot_id", "new-boot"), ("binding.container_id", "short-id"), ("binding.init_pid", False),
    ("binding.path", "/system.slice"), ("binding.path", "/../" + "b" * 64), ("result.identity.started_at", "other-start"),
    ("result.identity.machine_identity", "other-node"), ("startup_cgroup_v2.sample_count", False),
    ("startup_cgroup_v2.sample_count", 1), ("counters:pids.events.local", {"max": True}), ("counters:pids.current", -1),
    ("counters:pids.peak", "max"), ("counters:pids.events", {"max": 10**20}), ("first.counters", {}),
    ("latest.observed_at", float("nan")), ("startup_cgroup_v2", None), ("result", []),
])
def test_host_omits_unbound_or_invalid_startup_diagnostics(path, value):
    engine, request, base = remote_failure("launch")
    operation = base["operation_id"]
    request.update(boot_id="boot", machine_identity="node")
    row = node_startup_row(operation, request, status="completed")
    archive = row["startup_cgroup_v2"]
    if ":" in path:
        source, key = path.split(":")
        target = archive["labels"] if source == "labels" else archive["latest"]["counters"]
    else:
        *parents, key = path.split(".")
        target = archive if parents and parents[0] in {"binding", "first", "latest"} else row
        for parent in parents:
            target = target[parent]
    target[key] = value
    assert launch_cgroup_receipt(row, node_operation_id(engine.task["_operation_id"], "launch"), request, "/runtime") is None


@pytest.mark.parametrize("status", ["completed", "failed", "cancelled", "unknown", "late", "legacy"])
def test_launch_job_archives_bound_startup_counters_visible_to_agent_and_web(tmp_path, monkeypatch, status):
    from pilot_infra import fleet_worker

    service = setup(tmp_path)
    task = start(service, create(service))
    candidate = service.candidate(task, {"request_id": "startup-receipt", "serving": task["plan"]["serving"], "reason": "核对启动限制"})
    job = service.submit(task, "launch", candidate["id"])["job_id"]
    op = node_operation_id(job, "launch")
    calls = []

    class NodeFixture(FakeEngine):
        failure_logs = RemoteEngine.failure_logs
        check_baseline_executor = RemoteEngine.check_baseline_executor

        def __init__(self, registry, owner, frozen):
            self.task, self.candidate = owner, frozen
            self.executor = {"root": "/runtime", "machine_identity": "node",
                             "probe": {"worker_sha256": hashlib.sha256(Path(fleet_worker.__file__).read_bytes()).hexdigest()}}
            self.image, self.model = {"stack_recipe": {}}, {"id": "model"}

        def limits(self):
            return {}

        def launch(self, cancelled):
            return RemoteEngine.operation(self, "launch", cancelled)

        def call(self, method, payload):
            calls.append(method)
            if method == "probe":
                return {"boot_id": "boot"}
            assert payload["operation_id"] == op
            if method == "submit":
                self.row = node_startup_row(op, payload["request"], "failed" if status in {"legacy", "late"} else status)
                if status == "legacy":
                    self.row.pop("startup_cgroup_v2")
            elif method == "status":
                if status == "late":
                    raise OSError("status connection closed")
                return self.row
            elif method == "lookup":
                return getattr(self, "row", None)

    monkeypatch.setattr("pilot_infra.fleet_transport.worker_current", lambda _: True)
    monkeypatch.setattr("pilot_infra.worker.machine_probe", lambda: {})
    result = run(tmp_path, job, engine_factory=NodeFixture)
    assert calls == ["probe", "lookup", "submit", "status"] + ([] if status == "completed" else ["lookup"])
    if status == "completed":
        assert result["passed"] and result["identity"]["launch_operation"] == op
    else:
        assert not result["passed"] and result["error"] == ("status connection closed" if status == "late" else "linker EAGAIN")
    saved = result["startup_cgroup_v2"]
    if status == "legacy":
        assert saved is None
    else:
        assert set(saved) == {"node_operation_id", "node_request_sha256", "sample_count", "first", "latest"}
        assert saved["node_operation_id"] == op and saved["sample_count"] == 2
        assert saved["first"]["counters"]["pids.max"] == "max" and saved["first"]["counters"]["pids.peak"] is None
        assert saved["latest"]["counters"]["pids.events"] == {"max": 3}
        assert saved["latest"]["counters"]["pids.events.local"] == {"max": 1}
        assert saved["latest"]["counters"]["memory.events"] == {"oom": 0, "oom_kill": 0}
        assert saved["latest"]["counters"]["memory.events.local"] is None
        assert all(key not in json.dumps(saved) for key in ("private_", "boot_id", "container_id", "init_pid", "init_start_ticks",
                   "device", "inode", "system.slice", "original-start", "b" * 64))
    query = {"path": f"jobs/{job}/result.json"}
    raw = service.evidence(task, query)
    summary = service.call_tool("evidence", "session-" + task["id"], "infra-lead", query)
    settled = service.store.operation(job)["data"]["result"]
    assert summary["sha256"] == raw["sha256"] == settled["evidence_sha256"]
    assert summary["result"]["startup_cgroup_v2"] == json.loads(raw["text"])["startup_cgroup_v2"] == saved
    view = service.call_tool("status", "session-" + task["id"], "infra-lead", {})
    event = next(e["data"] for e in view["events"] if e["kind"] == "job_settled")
    assert event["id"] == job and event["result"]["startup_cgroup_v2"] == saved
