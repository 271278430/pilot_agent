import json
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from pydantic import ValidationError

from pilot_infra.service import DEFAULT_ADAPTER
from pilot_infra.worker import run
from tests.test_pilot_infra import FakeEngine
from tests.test_resource_authority import approved, fixture, proposal

ACTION = "launch-reviewed-baseline"


@pytest.fixture
def deployment(tmp_path):
    service, resources, _ = fixture(tmp_path)
    task = approved(resources, proposal(resources))
    return service, task, {"request_id": "launch-original", "expected_revision": task["revision"]}


def launch(service, task, request):
    return service.dispatch(ACTION, task["state"]["session_id"], "owner", request)


def test_reviewed_workflow_freezes_one_launch_and_separately_tests_and_stops(deployment, monkeypatch):
    service, task, request = deployment
    session = task["state"]["session_id"]
    assert ACTION in service.actions(task) and ACTION not in service.model_view(task)["actions"]
    with ThreadPoolExecutor(max_workers=4) as pool:
        jobs = {receipt["job_id"] for receipt in pool.map(lambda _: launch(service, task, request), range(4))}
    job, = jobs
    with pytest.raises(ValueError, match="revision"):
        launch(service, task, {**request, "request_id": "simultaneous-click"})
    current = service.store.get(task["id"])
    candidate, = current["state"]["candidates"]
    assert current["state"]["execution_mode"] == "owner_baseline"
    assert candidate["serving"] == task["plan"]["serving"] and "engine_source" not in candidate
    assert service.store.path(task["id"], "candidates/c1/adapter.py").read_bytes() == DEFAULT_ADAPTER.encode()
    assert service.store.path(task["id"], "candidates/c1/candidate.json").is_file()
    with pytest.raises(ValueError, match="manual control"):
        service.call_tool("candidate", session, "infra-lead", {})
    monkeypatch.setattr("pilot_infra.worker.machine_probe", lambda: {"scope": "whole-machine", "scripted": True})
    assert run(service.root, job, FakeEngine)["identity"]["passed"]
    view = service.view(service.store.get(task["id"]))
    assert view["task"]["state"]["status"] == "paused" and "test-current-service" in view["actions"]
    assert ACTION not in view["actions"] and launch(service, task, request) == {"job_id": job, "status": "completed"}
    independent = service.dispatch("test-current-service", session, "owner", {"candidate_id": "c1", "launch_job_id": job})
    assert run(service.root, independent["job_id"], FakeEngine, lambda *_: {})["passed"]
    view = service.control(task["id"], "stop_service", {"request_id": "stop-owned-baseline", "expected_revision": current["revision"]})
    assert run(service.root, view["task"]["state"]["active_job"], FakeEngine)["stopped"] == "c1"
    with service.store.db() as db:
        assert not db.execute("SELECT 1 FROM locks WHERE task_id=?", (task["id"],)).fetchone()


@pytest.mark.parametrize("change", ["role", "child", "extra", "revision", "custom", "revoked", "expired", "drift", "existing", "plain"])
def test_baseline_rejects_changed_authority_and_inputs(deployment, change):
    service, task, request = deployment
    session, role = task["state"]["session_id"], "owner"
    if change == "role":
        role = "infra-lead"
    elif change == "child":
        session = "other-session"
        with service.store.db() as db:
            db.execute("INSERT INTO bindings VALUES(?,?,?)", (session, task["id"], "expert"))
    elif change == "extra":
        request["gpu_ids"] = [0]
    elif change == "revision":
        request["expected_revision"] += 1
    elif change == "custom":
        (service.workspace(task) / "adapter.py").write_bytes(b"def build_options(): return {'option': 1}")
        assert ACTION not in service.actions(task)
    elif change == "existing":
        service.store.update(task["id"], candidates=[{"id": "c1"}])
    elif change == "plain":
        from tests.test_pilot_infra import create

        task = create(service)
        session = task["state"]["session_id"]
    else:
        with service.store.db() as db:
            if change == "drift":
                db.execute("UPDATE tasks SET plan=json_set(plan,'$.serving.context_length',256) WHERE id=?", (task["id"],))
            else:
                key, value = ("revoked", 1) if change == "revoked" else ("expires_at", 0)
                db.execute("UPDATE resource_grants SET data=json_set(data,?,?) WHERE task_id=?", ("$." + key, value, task["id"]))
    with pytest.raises((ValueError, ValidationError)):
        service.dispatch(ACTION, session, role, request)
    assert not service.store.operations(task["id"])


def test_baseline_retry_only_after_proven_no_dispatch(deployment):
    service, task, request = deployment
    first = launch(service, task, request)["job_id"]
    service.store.fail_worker_start(first, "spawn")
    assert launch(service, task, request) == {"job_id": first, "status": "failed"}
    current = service.store.get(task["id"])
    assert current["state"]["status"] == "paused" and ACTION in service.actions(current)
    second = launch(service, current, {"request_id": "new-reviewed-attempt", "expected_revision": current["revision"]})["job_id"]
    assert first != second and len(service.store.get(task["id"])["state"]["candidates"]) == 1
    assert len(service.store.operations(task["id"])) == 2


def test_baseline_retry_preserves_changed_frozen_evidence(deployment):
    service, task, request = deployment
    job = launch(service, task, request)["job_id"]
    service.store.fail_worker_start(job, "spawn")
    path = service.store.path(task["id"], "candidates/c1/adapter.py")
    path.write_bytes(b"changed since the launch was recorded")
    with pytest.raises(ValueError, match="获批基线"):
        launch(service, task, {"request_id": "review-retry", "expected_revision": task["revision"] + 1})
    assert len(service.store.operations(task["id"])) == 1 and path.read_bytes().startswith(b"changed")


def test_unknown_baseline_keeps_lock_and_retries_recovery_under_original_identity(deployment):
    service, task, request = deployment
    job = launch(service, task, request)["job_id"]
    service.store.reconcile_worker(job, missing=True)
    current = service.store.get(task["id"])
    assert ACTION not in service.actions(current) and "recover" in service.actions(current)
    assert launch(service, task, request) == {"job_id": job, "status": "unknown"}
    observed = []
    class Engine(FakeEngine):
        def __init__(self, registry, scope, candidate):
            super().__init__(registry, scope, candidate)
            observed.append(scope["_operation_id"])

        def stop(self):
            if len(observed) == 1:
                raise ValueError("Node is offline")

    service.engine_factory = Engine
    decision = {"request_id": "recover-original", "expected_revision": current["revision"]}
    with pytest.raises(ValueError, match="offline"):
        service.control(task["id"], "recover", decision)
    with service.store.db() as db:
        assert db.execute("SELECT 1 FROM locks WHERE task_id=?", (task["id"],)).fetchone()
    for _ in range(2):
        view = service.control(task["id"], "recover", decision)
        assert not view["task"]["state"].get("active_job") and ACTION not in view["actions"]
    assert observed == [job, job] and service.store.operation(job)["data"]["result"]["cleanup_confirmed"]


def test_baseline_preserves_the_running_agents_deadline(deployment):
    service, task, request = deployment
    deadline = time.time() + 60
    service.store.update(task["id"], status="paused", execution_mode="agent", deadline_epoch=deadline)
    assert launch(service, task, request)["status"] == "submitted"
    assert service.store.get(task["id"])["state"]["deadline_epoch"] == deadline


def test_cli_launches_through_authenticated_host(tmp_path, monkeypatch):
    from pilot_host.business_cli import main

    payload = {"session_id": "original", "request_id": "baseline-request", "expected_revision": 2}
    request = tmp_path / "launch.json"
    request.write_text(json.dumps(payload))
    calls = []
    monkeypatch.setattr("pilot_host.owner_rpc.owner_request", lambda *args, **kwargs: calls.append(args) or {"job_id": "job"})
    main(["--root", str(tmp_path), "deployment", "launch-baseline", "--file", str(request)])
    assert calls == [(tmp_path, "pilot-infra-api", ACTION, payload)]


@pytest.mark.parametrize("case", ["recorded", "mismatch", "before_expiry", "after_expiry", "changed_worker"])
def test_remote_recovery_targets_only_the_original_generation(case):
    from pilot_infra.remote_engine import RemoteEngine, node_operation_id

    engine = object.__new__(RemoteEngine)
    job, worker = "a" * 32, "b" * 64
    engine.task = {"id": "original", "_operation_id": job, "_baseline_worker_sha256": worker,
                   "_execution_deadline_epoch": time.time() + (-30 if case == "after_expiry" else 30)}
    engine.executor = {"probe": {"worker_sha256": worker}}
    engine.candidate = {"digest": "c" * 64}
    operations = []
    def call(action, payload):
        if action == "probe":
            return {"worker_sha256": "changed" if case == "changed_worker" else worker}
        assert payload == {"operation_id": node_operation_id(job, "launch")}
        operations.append(action)
        if case in {"before_expiry", "after_expiry"}:
            return None
        return {"request": {"task_id": "foreign" if case == "mismatch" else "original", "action": "launch", "candidate": engine.candidate}}

    engine.call = call
    engine.operation = lambda action, extra: operations.append((action, extra))
    if case in {"mismatch", "before_expiry", "changed_worker"}:
        with pytest.raises(ValueError):
            engine.recover_reviewed_launch()
        assert operations == ([] if case == "changed_worker" else ["lookup"])
    else:
        engine.recover_reviewed_launch()
        assert operations == (["lookup", "cancel"] if case == "recorded" else ["lookup"]) + [
            ("stop", {"expected_launch": node_operation_id(job, "launch")})]
