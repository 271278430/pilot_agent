"""Experimental node-fence invariants; no Docker or GPU side effects."""

import json
import os
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import fleet_worker as worker

fcntl = pytest.importorskip("fcntl")


@pytest.fixture
def node(tmp_path):
    root = tmp_path / "pilot-executor"
    root.mkdir()
    epoch = uuid.uuid4().hex
    (root / "pilot-executor.json").write_text(json.dumps({"executor_epoch": epoch, "machine_identity": worker.identity()}))
    scope = {"run_id": uuid.uuid4().hex, "task_id": uuid.uuid4().hex,
             "executor_epoch": epoch, "scope_digest": "a" * 64}
    payload = {"action": "launch", "task_id": scope["task_id"], "distributed_run": scope,
               "machine_identity": worker.identity(), "boot_id": worker.boot(), "deadline": time.time() + 60}
    return root, scope, payload


def fake_spawn(monkeypatch):
    monkeypatch.setattr(worker.subprocess, "Popen", lambda *_a, **_k: SimpleNamespace(pid=os.getpid()))


def test_fence_before_submission_rejects_effects_and_survives_retry(node):
    root, scope, payload = node
    receipt = worker.dispatch(root, "fence_distributed", {"scope": scope})
    assert receipt["fenced"] and receipt["restored"] is False
    assert worker.dispatch(root, "fence_distributed", {"scope": scope}) == receipt
    with pytest.raises(ValueError, match="fenced"):
        worker.dispatch(root, "submit", {"operation_id": uuid.uuid4().hex, "request": payload})
    assert not (root / "operations").exists()


def test_one_run_never_creates_a_second_operation(node, monkeypatch):
    root, scope, payload = node
    fake_spawn(monkeypatch)
    op = uuid.uuid4().hex
    first = worker.dispatch(root, "submit", {"operation_id": op, "request": payload})
    assert worker.dispatch(root, "submit", {"operation_id": op, "request": payload}) == first
    with pytest.raises(ValueError, match="different operation"):
        worker.dispatch(root, "submit", {"operation_id": uuid.uuid4().hex, "request": payload})
    with pytest.raises(ValueError, match="different effects"):
        worker.dispatch(root, "submit", {"operation_id": op, "request": {**payload, "deadline": payload["deadline"] + 1}})
    worker.dispatch(root, "fence_distributed", {"scope": scope})
    with pytest.raises(ValueError, match="fenced"):
        worker.dispatch(root, "submit", {"operation_id": op, "request": payload})
    assert worker.dispatch(root, "lookup", {"operation_id": op})["operation_id"] == op


def test_recreated_executor_rejects_old_epoch(node):
    root, scope, payload = node
    worker.dispatch(root, "fence_distributed", {"scope": scope})
    (root / "pilot-executor.json").write_text(json.dumps({"executor_epoch": uuid.uuid4().hex}))
    with pytest.raises(ValueError, match="epoch"):
        worker.dispatch(root, "fence_distributed", {"scope": scope})
    with pytest.raises(ValueError, match="epoch"):
        worker.dispatch(root, "submit", {"operation_id": uuid.uuid4().hex, "request": payload})


def test_wrong_task_or_scope_cannot_borrow_fence(node):
    root, scope, payload = node
    worker.dispatch(root, "fence_distributed", {"scope": scope})
    with pytest.raises(ValueError, match="conflicts"):
        worker.dispatch(root, "fence_distributed", {"scope": {**scope, "scope_digest": "b" * 64}})
    changed = {**payload, "task_id": uuid.uuid4().hex}
    with pytest.raises(ValueError, match="does not match"):
        worker.dispatch(root, "submit", {"operation_id": uuid.uuid4().hex, "request": changed})


def test_fence_while_queued_prevents_worker_effect(node, monkeypatch):
    root, scope, payload = node
    fake_spawn(monkeypatch)
    op = uuid.uuid4().hex
    effects = []
    monkeypatch.setattr(worker, "perform", lambda *_: effects.append("launched"))
    with (root / "node-mutation.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        worker.dispatch(root, "submit", {"operation_id": op, "request": payload})
        thread = threading.Thread(target=worker.run_operation, args=(root, op))
        thread.start()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and json.loads(worker.journal(root, op).read_text())["status"] != "running":
            time.sleep(.01)
        assert json.loads(worker.journal(root, op).read_text())["status"] == "running"
        receipt = worker.dispatch(root, "fence_distributed", {"scope": scope})
        assert receipt["restored"] is False
        fcntl.flock(lock, fcntl.LOCK_UN)
    thread.join(timeout=5)
    assert not thread.is_alive() and not effects
    assert json.loads(worker.journal(root, op).read_text())["status"] == "cancelled"


def test_fence_during_running_does_not_claim_cleanup(node, monkeypatch):
    root, scope, payload = node
    fake_spawn(monkeypatch)
    op = uuid.uuid4().hex
    entered = threading.Event()

    def perform(root, request, operation_id):
        entered.set()
        for _ in range(500):
            if worker.cancelled(root, operation_id, request["deadline"]):
                raise InterruptedError("fenced")
            time.sleep(.01)
        raise TimeoutError("fence not observed")

    monkeypatch.setattr(worker, "perform", perform)
    worker.dispatch(root, "submit", {"operation_id": op, "request": payload})
    thread = threading.Thread(target=worker.run_operation, args=(root, op))
    thread.start()
    assert entered.wait(5)
    receipt = worker.dispatch(root, "fence_distributed", {"scope": scope})
    assert receipt["fenced"] and receipt["restored"] is False
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert json.loads(worker.journal(root, op).read_text())["status"] == "cancelled"


def test_real_worker_waiting_for_lock_observes_durable_fence(node):
    root, scope, payload = node
    op = uuid.uuid4().hex
    with (root / "node-mutation.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        row = worker.dispatch(root, "submit", {"operation_id": op, "request": payload})
        try:
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                current = json.loads(worker.journal(root, op).read_text())
                if current["status"] == "running":
                    break
                time.sleep(.01)
            assert current["status"] == "running" and worker.alive(row)
            assert worker.dispatch(root, "fence_distributed", {"scope": scope})["restored"] is False
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        current = json.loads(worker.journal(root, op).read_text())
        if current["status"] not in {"running", "submitted"}:
            break
        time.sleep(.01)
    assert current["status"] == "cancelled"
    os.waitpid(row["pid"], 0)
    assert not (root / "services").exists()
    with pytest.raises(ValueError, match="fenced"):
        worker.dispatch(root, "submit", {"operation_id": uuid.uuid4().hex, "request": payload})


def test_fence_survives_owned_worker_crash_without_claiming_cleanup(node):
    import signal

    root, scope, payload = node
    op = uuid.uuid4().hex
    with (root / "node-mutation.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        row = worker.dispatch(root, "submit", {"operation_id": op, "request": payload})
        try:
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                current = json.loads(worker.journal(root, op).read_text())
                if current["status"] == "running":
                    break
                time.sleep(.01)
            assert current["status"] == "running" and worker.alive(row)
            receipt = worker.dispatch(root, "fence_distributed", {"scope": scope})
            assert receipt["fenced"] and receipt["restored"] is False
            cmd = Path(f"/proc/{row['pid']}/cmdline").read_bytes().split(b"\0")
            assert str(Path(worker.__file__)).encode() in cmd and op.encode() in cmd
            assert worker.alive(row)
            os.kill(row["pid"], signal.SIGKILL)
            os.waitpid(row["pid"], 0)
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)
    assert worker.dispatch(root, "status", {"operation_id": op})["status"] == "unknown"
    assert worker.dispatch(root, "fence_distributed", {"scope": scope})["restored"] is False
    with pytest.raises(ValueError, match="fenced"):
        worker.dispatch(root, "submit", {"operation_id": uuid.uuid4().hex, "request": payload})


def test_fence_releases_worker_if_submission_died_before_pid_was_recorded(node):
    root, scope, payload = node
    op = uuid.uuid4().hex
    worker.atomic(worker.journal(root, op), {"operation_id": op, "request": payload,
                  "request_digest": worker.digest(payload), "status": "submitted", "boot_id": worker.boot()})
    worker.dispatch(root, "fence_distributed", {"scope": scope})
    thread = threading.Thread(target=worker.run_operation, args=(root, op), daemon=True)
    thread.start()
    thread.join(timeout=1)
    assert not thread.is_alive(), "worker must not wait forever for a dead submitter"
    assert json.loads(worker.journal(root, op).read_text())["status"] == "cancelled"
    assert not (root / "services").exists()


def test_fence_retry_syncs_a_marker_left_after_directory_sync_failure(node, monkeypatch):
    root, scope, _payload = node
    original = worker.sync_directory
    calls = []
    def fail_first_marker_sync(path):
        calls.append(path)
        if path.name == "distributed-fences":
            raise OSError("fixture fsync failure")
        return original(path)
    monkeypatch.setattr(worker, "sync_directory", fail_first_marker_sync)
    with pytest.raises(OSError, match="fsync"):
        worker.dispatch(root, "fence_distributed", {"scope": scope})
    assert worker.distributed_marker(root, scope).exists()
    calls.clear()
    monkeypatch.setattr(worker, "sync_directory", lambda path: (calls.append(path), original(path))[1])
    result = worker.dispatch(root, "fence_distributed", {"scope": scope})
    assert result["fenced"] and result["restored"] is False
    assert worker.distributed_marker(root, scope).parent in calls


def test_empty_fenced_run_proves_no_effect_and_rejects_late_submit(node):
    root, scope, payload = node
    with pytest.raises(ValueError, match="not been fenced"):
        worker.dispatch(root, "fenced_empty", {"scope": scope})
    worker.dispatch(root, "fence_distributed", {"scope": scope})
    result = worker.dispatch(root, "fenced_empty", {"scope": scope})
    assert result["fenced"] and result["restored"] and result["run_id"] == scope["run_id"]
    with pytest.raises(ValueError, match="fenced"):
        worker.dispatch(root, "submit", {"operation_id": uuid.uuid4().hex, "request": payload})


def test_fenced_run_with_submission_or_foreign_task_state_is_never_certified_empty(node, monkeypatch):
    root, scope, payload = node
    fake_spawn(monkeypatch)
    worker.dispatch(root, "submit", {"operation_id": uuid.uuid4().hex, "request": payload})
    worker.dispatch(root, "fence_distributed", {"scope": scope})
    assert worker.dispatch(root, "fenced_empty", {"scope": scope})["restored"] is False


def test_fenced_run_with_owned_lock_but_no_journal_is_not_certified_empty(node):
    root, scope, _payload = node
    worker.dispatch(root, "fence_distributed", {"scope": scope})
    worker.atomic(root / "locks" / "fixture.json", {"task_id": scope["task_id"]})
    assert worker.dispatch(root, "fenced_empty", {"scope": scope})["restored"] is False


def test_empty_check_never_certifies_an_unsynced_tombstone(node, monkeypatch):
    root, scope, _payload = node
    worker.dispatch(root, "fence_distributed", {"scope": scope})
    def fail_sync(_path):
        raise OSError("fixture fsync failure")
    monkeypatch.setattr(worker, "sync_directory", fail_sync)
    with pytest.raises(OSError, match="fsync"):
        worker.dispatch(root, "fenced_empty", {"scope": scope})


def test_stale_watchdog_does_not_stop_a_replacement_while_waiting_for_the_lock(node, monkeypatch):
    root, scope, _payload = node
    old, new = uuid.uuid4().hex, uuid.uuid4().hex
    state = worker.state_path(root, scope["task_id"])
    first = {"name": "first", "labels": {"pilot.infra.launch": old}, "deadline": time.time() + 60}
    worker.atomic(state, first)
    observed = threading.Event()
    def cancelled(_root, operation_id, _deadline):
        assert operation_id == old
        observed.set()
        return True
    monkeypatch.setattr(worker, "cancelled", cancelled)
    monkeypatch.setattr(worker, "inspect", lambda *_: pytest.fail("replacement must not be inspected"))
    monkeypatch.setattr(worker, "docker", lambda *_a, **_k: pytest.fail("replacement must not be stopped"))
    with (root / "node-mutation.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        thread = threading.Thread(target=worker.watch_service, args=(root, scope["task_id"], old))
        thread.start()
        assert observed.wait(5)
        replacement = {"name": "replacement", "labels": {"pilot.infra.launch": new}, "deadline": time.time() + 60}
        worker.atomic(state, replacement)
        fcntl.flock(lock, fcntl.LOCK_UN)
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert json.loads(state.read_text()) == replacement


def test_stop_rejects_a_replaced_launch_before_docker_access(node, monkeypatch):
    root, scope, _payload = node
    old, new = uuid.uuid4().hex, uuid.uuid4().hex
    state = worker.state_path(root, scope["task_id"])
    worker.atomic(state, {"name": "replacement", "labels": {"pilot.infra.launch": new}, "resources": []})
    monkeypatch.setattr(worker, "inspect", lambda *_: pytest.fail("replacement must not be inspected"))
    with pytest.raises(ValueError, match="launch changed"):
        worker.stop_service(root, scope["task_id"], expected_launch=old)


def test_queued_stop_requires_the_original_launch_and_cannot_stop_a_replacement(node, monkeypatch):
    root, scope, _payload = node
    old, new = uuid.uuid4().hex, uuid.uuid4().hex
    state = worker.state_path(root, scope["task_id"])
    worker.atomic(state, {"name": "replacement", "labels": {"pilot.infra.launch": new}, "resources": []})
    monkeypatch.setattr(worker, "inspect", lambda *_: pytest.fail("replacement must not be inspected"))
    for expected in (None, "invalid"):
        with pytest.raises(ValueError, match="identify the original"):
            worker.perform(root, {"action": "stop", "task_id": scope["task_id"], "expected_launch": expected}, old)
    for expected in ("", old):
        with pytest.raises(ValueError, match="launch changed"):
            worker.perform(root, {"action": "stop", "task_id": scope["task_id"], "expected_launch": expected}, old)


def completed_run(node, monkeypatch):
    root, scope, payload = node
    op = uuid.uuid4().hex
    worker.atomic(worker.journal(root, op), {"operation_id": op, "status": "completed",
                  "pid": 1234, "start_ticks": "1", "boot_id": worker.boot(),
                  "request_digest": worker.digest(payload), "request": payload})
    labels = {"pilot.infra.task": scope["task_id"], "pilot.infra.launch": op}
    service = {"name": "owned", "labels": labels, "container_id": "owned-id", "network": "owned-net",
               "network_id": "owned-net-id", "machine_identity": worker.identity(), "boot_id": worker.boot(),
               "resources": ["fixture"], "watchdog": {"pid": 1235, "start_ticks": "2", "boot_id": worker.boot()}}
    worker.atomic(worker.state_path(root, scope["task_id"]), service)
    worker.atomic(root / "locks/fixture.json", {"task_id": scope["task_id"], "operation_id": op})
    worker.dispatch(root, "fence_distributed", {"scope": scope})
    monkeypatch.setattr(worker, "recorded_process_state", lambda _: "ended")
    objects = {"container": {"Id": "owned-id", "Config": {"Labels": labels}},
               "network": {"Id": "owned-net-id", "Labels": labels, "Containers": {}}}
    calls = []
    monkeypatch.setattr(worker, "inspect", lambda _name: objects["container"])
    monkeypatch.setattr(worker, "network_info", lambda _name: objects["network"])
    def docker(args, **_kwargs):
        calls.append(args)
        if args[0] == "rm":
            objects["container"] = None
        if args[:2] == ["network", "rm"]:
            objects["network"] = None
        return SimpleNamespace(stdout="", returncode=0)
    monkeypatch.setattr(worker, "docker", docker)
    return root, scope, op, service, objects, calls


def test_fenced_completed_launch_cleans_owned_effects_then_confirms_restoration(node, monkeypatch):
    root, scope, op, _service, objects, calls = completed_run(node, monkeypatch)
    receipt = worker.dispatch(root, "fenced_settle", {"scope": scope})
    assert receipt["fenced"] and receipt["restored"] and receipt["run_id"] == scope["run_id"]
    assert objects == {"container": None, "network": None}
    assert calls == [["stop", "--time", "10", "owned-id"], ["rm", "owned-id"],
                     ["network", "rm", "owned-net-id"]]
    assert not (root / "locks/fixture.json").exists()
    assert json.loads(worker.state_path(root, scope["task_id"]).read_text())["stopped"]
    assert worker.dispatch(root, "fenced_settle", {"scope": scope})["restored"]
    with pytest.raises(ValueError, match="fenced"):
        worker.dispatch(root, "submit", {"operation_id": op, "request": node[2]})


@pytest.mark.parametrize("case", ["running", "failed", "cancelled", "unknown", "live_worker",
                                   "unknown_worker", "missing_watchdog", "foreign_operation", "changed_request"])
def test_fenced_settlement_retains_unknown_when_original_effect_is_unproved(node, monkeypatch, case):
    root, scope, op, service, _objects, calls = completed_run(node, monkeypatch)
    path = worker.journal(root, op)
    row = json.loads(path.read_text())
    if case in {"running", "failed", "cancelled", "unknown"}:
        row["status"] = case
        worker.atomic(path, row)
    elif case in {"live_worker", "unknown_worker"}:
        monkeypatch.setattr(worker, "recorded_process_state", lambda _: "alive" if case == "live_worker" else "unknown")
    elif case == "missing_watchdog":
        service.pop("watchdog")
        worker.atomic(worker.state_path(root, scope["task_id"]), service)
        monkeypatch.setattr(worker, "recorded_process_state", lambda record: "ended" if record else "unknown")
    elif case == "changed_request":
        row["request"]["deadline"] += 1
        worker.atomic(path, row)
    else:
        service["labels"]["pilot.infra.launch"] = uuid.uuid4().hex
        worker.atomic(worker.state_path(root, scope["task_id"]), service)
    assert worker.dispatch(root, "fenced_settle", {"scope": scope})["restored"] is False
    assert not calls and (root / "locks/fixture.json").exists()


def test_recorded_process_state_distinguishes_alive_exited_and_unreadable(monkeypatch):
    proc = Path("/proc") / str(os.getpid()) / "stat"
    fields = proc.read_text().rsplit(")", 1)[1].split()
    record = {"pid": os.getpid(), "start_ticks": fields[19], "boot_id": worker.boot()}
    assert worker.recorded_process_state(record) == "alive"
    assert worker.recorded_process_state({**record, "start_ticks": str(int(fields[19]) + 1)}) == "ended"
    assert worker.recorded_process_state({**record, "boot_id": "changed"}) == "unknown"
    original = Path.read_text
    def denied(path, *args, **kwargs):
        if path == proc:
            raise PermissionError("not observable")
        return original(path, *args, **kwargs)
    monkeypatch.setattr(Path, "read_text", denied)
    assert worker.recorded_process_state(record) == "unknown"
