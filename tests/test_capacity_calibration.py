"""Exercise approved fixed calibration Jobs from planning through cleanup and scoped reuse."""

import json
from concurrent.futures import ThreadPoolExecutor

import pytest

from pilot_infra import worker
from pilot_infra.fleet_transport import FleetTransport
from pilot_infra.store import digest
from tests import test_deployment_advice

reviewable_calibration = test_deployment_advice.reviewable_calibration


@pytest.fixture
def calibration(reviewable_calibration):
    domain, _, observation, _, _, _ = reviewable_calibration
    service = domain.infra
    session = "capacity-review"
    template = test_deployment_advice.calibration_template(domain, context_length=512, concurrency=1)
    proposal = service.call_tool("resource_propose", session, "infra-lead", {"request_id": "proposal-1", **template})
    target = {"proposal_id": proposal["id"], "expected_digest": proposal["digest"]}
    service.dispatch("resource-native-decision", session, "native-approval", {**target, "decision": "allowed-once"})
    task = service.call_tool("resource_execute", session, "infra-lead", target)["task"]
    return domain, session, task, observation


@pytest.fixture
def calibration_node(monkeypatch):
    jobs, calls = {}, []
    def call(self, server, executor, action, payload):
        calls.append(action)
        if action == "probe":
            return {**executor["probe"], **{k: executor[k] for k in ("machine_identity", "node_identity", "root")}}
        operation = payload["operation_id"]
        if action == "lookup":
            return jobs.get(operation)
        if action == "submit":
            assert operation not in jobs
            req = payload["request"]
            assert req["action"] == "calibrate"
            candidate = req["candidate"]
            samples = {k: [4096] * len(req["gpu_ids"]) for k in ("before_start", "loaded", "warmed", "generated")}
            result = {"passed": True, "cleanup_confirmed": True, "capacity_verified": False,
                      "node_operation_id": operation, "node_request_sha256": digest(req),
                      "task_id": req["task_id"], "candidate_digest": candidate["digest"], "boot_id": req["boot_id"],
                      "model_manifest_sha256": candidate["model_manifest_digest"], "image_digest": candidate["image_digest"],
                      "machine_identity": req["machine_identity"], "gpu_ids": req["gpu_ids"], "container_id": "c" * 64,
                      "workload": req["workload"], "observations": {"device_free_mib": samples,
                          "output_token_sha256": [digest(index) for index in range(req["workload"]["concurrency"])]}}
            jobs[operation] = {"operation_id": operation, "request": req, "request_digest": digest(req), "result": result,
                               "status": "completed", "boot_id": req["boot_id"]}
        if action in {"submit", "status", "recover_calibration"}:
            return jobs[operation]
        pytest.fail(f"Unexpected node action {action}")
    monkeypatch.setattr(FleetTransport, "call", call)
    return calls


def start(service, task):
    return service.control(task["id"], "start", {"expected_revision": task["revision"], "request_id": "start-calibration"})


def test_owner_start_runs_once_and_only_matching_readiness_recalls_evidence(calibration, calibration_node, capsys):
    from pilot_host.business_cli import main

    domain, session, task, _ = calibration
    service = domain.infra
    with ThreadPoolExecutor(max_workers=2) as pool:
        starts = list(pool.map(lambda _: start(service, task)["task"], range(2)))
    job = starts[0]["state"]["active_job"]
    assert job and starts[1]["state"]["active_job"] == job
    assert len(service.store.operations(task["id"])) == 1
    with pytest.raises(ValueError, match="fixed Job"):
        service.call_tool("launch", session, "infra-lead", {"candidate_id": "c1"})
    result = worker.run(domain.root, job)
    assert result.get("passed") is True, result
    assert calibration_node.count("submit") == 1
    completed = service.dispatch("view", session, "owner", {})
    assert completed["task"]["state"]["status"] == "completed" and "resume" not in completed["actions"]
    assert completed["current_acceptance"]["current"] is False and completed["service_candidate"] is None
    report = service.dispatch("report", session, "owner", {})
    main(["--root", str(domain.root), "deployment", "calibration-status", "--task-id", task["id"]])
    assert json.loads(capsys.readouterr().out)["outcome"] == report
    evidence = service.call_tool("evidence", session, "infra-lead", {"path": report["evidence"]})
    assert report["job_id"] == job and report["cleanup_confirmed"] and report["capacity_verified"] is False
    assert evidence["sha256"] == report["evidence_sha256"]
    with service.store.db() as db:
        assert not db.execute("SELECT 1 FROM locks WHERE task_id=?", (task["id"],)).fetchone()
    query = {"server_ids": ["node-0"], "model_asset": "model-0", "context_length": 512, "concurrency": 1}
    def advice(session_id=None, owner=False):
        view = domain.readiness(query, owner=owner, session_id=session_id)["deployment_advice"]
        assert view["preferred"] is None
        return view["calibration"]["targets"][0].get("calibration_observation")
    summary = advice(owner=True)
    assert summary and summary["job_id"] == job and summary["observations"]["completed_sequences"] == 1
    assert {"phase_memory_peaks", "rank_device_mapping"} <= set(summary["missing_measurements"])
    assert advice(session) == summary and advice("other-root") is None
    assert not start(service, task)["task"]["state"]["active_job"]
    query["context_length"] = 1024
    assert advice(owner=True) is None
    query["context_length"] = 512
    path = service.store.path(task["id"], report["evidence"])
    path.write_text(json.dumps({**result, "capacity_verified": True}), encoding="utf-8")
    assert advice(owner=True) is None
    with pytest.raises(ValueError, match="evidence_changed"):
        service.dispatch("report", session, "owner", {})


def test_fresh_gpu_occupancy_after_start_prevents_node_submission(calibration, calibration_node):
    domain, _, task, observation = calibration
    job = start(domain.infra, task)["task"]["state"]["active_job"]
    observation["gpu_processes"] = [{"gpu_uuid": observation["gpus"][0]["uuid"], "pid": 4000}]
    result = worker.run(domain.root, job)
    assert not result["passed"] and result["cleanup_confirmed"] and "submit" not in calibration_node
    assert domain.infra.store.get(task["id"])["state"]["status"] == "failed"


def test_new_observation_invalidates_the_start_button(calibration):
    domain, session, _, _ = calibration
    domain.infra.resources.observe({"server_id": "node-0"})
    view = domain.infra.dispatch("view", session, "owner", {})
    assert "start" not in view["actions"] and not view["authority"]["valid"] and view["authority"]["reason"]


def test_host_dispatch_failure_retains_reviewable_original_job(calibration, monkeypatch):
    domain, session, task, _ = calibration
    service = domain.infra
    service.spawn_jobs = True
    def unavailable(*args, **kwargs):
        raise OSError("fixture unavailable")
    monkeypatch.setattr("pilot_infra.service.subprocess.Popen", unavailable)
    with pytest.raises(OSError, match="fixture unavailable"):
        start(service, task)
    report = service.dispatch("report", session, "owner", {})
    assert report["job_id"] and not report["passed"] and report["dispatch_state"] == "not_started"
    assert report["dispatch_stage"] == "spawn" and report["error"] and "evidence" not in report
    assert start(service, task)["task"]["state"]["outcome"] == report


def test_recovery_after_revocation_only_accepts_cleanup(calibration, calibration_node, monkeypatch):
    domain, session, task, _ = calibration
    service = domain.infra
    job = start(service, task)["task"]["state"]["active_job"]
    online = FleetTransport.call
    def disconnected(transport, server, executor, action, payload):
        if action in {"status", "recover_calibration"}:
            raise OSError("fixture disconnected")
        return online(transport, server, executor, action, payload)
    monkeypatch.setattr(FleetTransport, "call", disconnected)
    worker.run(domain.root, job)
    assert service.store.operation(job)["status"] == "unknown"
    service.resources.revoke({"grant_id": task["plan"]["authorization_id"]})
    monkeypatch.setattr(FleetTransport, "call", online)
    review = service.dispatch("view", session, "owner", {})
    recovered = service.control(task["id"], "recover", {"expected_revision": review["task"]["revision"],
                                                        "request_id": "recover-after-revoke"})
    report = recovered["task"]["state"]["outcome"]
    assert report["cleanup_confirmed"] and report["job_id"] == job and not report["passed"]
    assert service.store.operation(job)["status"] == "cancelled" and calibration_node.count("submit") == 1


def test_lost_host_worker_reconciles_original_job_without_replay(calibration, monkeypatch):
    domain, session, task, _ = calibration
    service = domain.infra
    job = start(service, task)["task"]["state"]["active_job"]
    service.store.reconcile_worker(job, missing=True)
    view = service.dispatch("view", session, "owner", {})
    assert "recover" in view["actions"] and "resume" not in view["actions"]
    with service.store.db() as db:
        assert db.execute("SELECT 1 FROM locks WHERE task_id=?", (task["id"],)).fetchone()
    original = worker.recover_calibration
    def unavailable(*args):
        raise ValueError("node unavailable")
    monkeypatch.setattr(worker, "recover_calibration", unavailable)
    control = {"expected_revision": view["task"]["revision"], "request_id": "recover-original"}
    with pytest.raises(ValueError, match="unavailable"):
        service.control(task["id"], "recover", control)
    assert service.store.operation(job)["status"] == "unknown"
    monkeypatch.setattr(worker, "recover_calibration", original)
    recovered = service.control(task["id"], "recover", control)["task"]["state"]
    assert recovered["status"] == "failed" and recovered["active_job"] is None
    assert recovered["outcome"]["job_id"] == job and recovered["outcome"]["cleanup_confirmed"]
    assert service.control(task["id"], "recover", control)["task"]["state"]["outcome"] == recovered["outcome"]
    assert len(service.store.operations(task["id"])) == 1


def test_process_start_id_tracks_the_lifetime_of_a_real_child():
    import os
    import subprocess
    import sys

    from repopilot.environment import process_running, process_start_id

    if os.name != "nt" and not sys.platform.startswith("linux"):
        pytest.skip("Native process creation identity is available on Windows and Linux")
    child = subprocess.Popen([sys.executable, "-c", "import sys; sys.stdin.read()"], stdin=subprocess.PIPE,
                             creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
    try:
        identity = process_start_id(child.pid)
        assert identity and process_running(child.pid, identity)
        assert not process_running(child.pid, "previous-process-at-the-same-pid")
    finally:
        child.communicate(input=b"", timeout=10)
    assert not process_running(child.pid, identity)


def test_reused_calibration_worker_and_recovery_pids_do_not_hold_the_job(calibration):
    import os
    import sys

    from repopilot.environment import process_start_id

    if os.name != "nt" and not sys.platform.startswith("linux"):
        pytest.skip("Native process creation identity is available on Windows and Linux")
    domain, _, task, _ = calibration
    service, store, pid = domain.infra, domain.store, os.getpid()
    job = start(service, task)["task"]["state"]["active_job"]
    store.record_worker(job, pid)
    live = process_start_id(pid)
    assert live and store.operation(job)["data"]["worker_start_id"] == live
    store.start_operation(job, worker_pid=pid)
    store.reconcile_worker(job, missing=True, expected_worker=("submitted", None, None))
    with store.db() as db:
        db.execute("UPDATE operations SET data=json_set(data,'$.submitted_epoch',0) WHERE id=?", (job,))
    assert service.reconcile(task["id"])["state"]["status"] == "running"
    with store.db() as db:
        db.execute("UPDATE operations SET data=json_set(data,'$.worker_start_id','previous-worker',"
                   "'$.recovery_pid',?,'$.recovery_start_id','previous-owner') WHERE id=?", (pid, job))
    assert service.reconcile(task["id"])["state"]["status"] == "paused"
    with store.calibration_recovery(task["id"], job) as original:
        assert original["status"] == "unknown" and original["data"]["recovery_start_id"] == live
        with pytest.raises(ValueError, match="still running"), store.calibration_recovery(task["id"], job):
            pytest.fail("Two live recoveries claimed the original Job")
    after = store.operation(job)
    assert after["status"] == "unknown" and "recovery_pid" not in after["data"] and "recovery_start_id" not in after["data"]


def test_linux_process_identity_checks_boot_ticks_and_zombies(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from repopilot import environment

    boot, stat = tmp_path / "boot", tmp_path / "stat"
    files = {"/proc/sys/kernel/random/boot_id": boot, "/proc/41/stat": stat}
    monkeypatch.setattr(environment, "Path", files.__getitem__)
    monkeypatch.setattr(environment, "os", SimpleNamespace(name="posix"))
    monkeypatch.setattr(environment, "sys", SimpleNamespace(platform="linux"))
    boot.write_text("first-boot")
    row = "41 (worker (name)) " + " ".join(["S", *(["0"] * 18), "563", "0"])
    stat.write_text(row)
    first = environment.process_start_id(41)
    assert first == "linux:first-boot:563" and environment.process_running(41, first)
    boot.write_text("second-boot")
    assert not environment.process_running(41, first)
    boot.write_text("first-boot")
    stat.write_text(row.replace("563", "564"))
    assert not environment.process_running(41, first)
    stat.write_text(row.replace(" S ", " Z "))
    assert not environment.process_running(41, first)
