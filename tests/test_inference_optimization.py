import hashlib
import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from types import SimpleNamespace

import pytest

from pilot_infra.inference_optimization import OptimizationService
from pilot_infra.service import InfraService
from tests.test_inference_metrics import record_tp_test


def test_agent_tool_schemas_expose_only_session_scoped_optimization_operations():
    from pilot_infra.inference_optimization import OptimizationInspect, OptimizationPrepare
    from pilot_infra.presets import ROLES, tools

    for role in ROLES:
        options = {entry["name"]: entry["parameters"] for entry in tools(role)}
        if "infra_optimization_inspect" in options:
            assert "profile_job_id" in options["infra_optimization_inspect"] and "operator_build_task_id" not in options["infra_optimization_inspect"]
        if "infra_optimization_prepare" in options:
            assert "operator_build" not in options["infra_optimization_prepare"]["factor"]["enum"]
            assert "speculative_algorithm" in options["infra_optimization_prepare"]["factor"]["enum"]
    assert "operator_build_task_id" in OptimizationInspect.model_fields
    assert "operator_build" in OptimizationPrepare.model_json_schema()["properties"]["factor"]["enum"]


def prepare_lab(root, monkeypatch, placement=None, *, ttft_slo_ms=100, cache_disabled=None):
    service = InfraService(root, spawn_jobs=False)
    settings = {"disable_cuda_graph": True, "max_running_requests": 8}
    if cache_disabled is not None:
        settings["disable_radix_cache"] = cache_disabled
    if placement:
        settings["speculative_algorithm"] = "disabled"
        settings["ngram_runtime"] = {"page_size": 1, "disable_overlap_schedule": False}
    baseline = record_tp_test(service, [1, 4], runtime_settings=settings, placement=placement, ttft_slo_ms=ttft_slo_ms)
    tid = service.store.operation(baseline)["task_id"]
    with service.store.db() as db:
        assets = json.loads(db.execute("SELECT data FROM resource_proposals WHERE json_extract(data,'$.task_id')=?", (tid,)).fetchone()[0])["assets"]
        state = json.loads(db.execute("SELECT state FROM tasks WHERE id=?", (tid,)).fetchone()[0])
        state.update(session_id="session-lab", active_job=None, status="running", service_candidate="c1",
                     repairs=0, deadline_epoch=time.time() + 600, max_tokens=1000, budget_revision=1)
        db.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(state), tid))
        db.execute("INSERT INTO bindings VALUES(?,?,?)", ("session-lab", tid, "execution"))
    monkeypatch.setattr(service.resources, "check_task", lambda *args, **kwargs: {"limits": {}})
    monkeypatch.setattr(service.assets, "validate", lambda plan: ({}, assets["model"], assets["image"]))
    req = {"request_id": "opt-request", "task_id": tid, "baseline_job_id": baseline, "factor": "max_running_requests",
           "value": 4, "objective": "ttft_p95_ms", "minimum_gain_pct": 10.0, "gpu_hour_price": 2.0}
    return service, req


def settle(service, report, stage, *, ttft=30, defect=None, cached_tokens=None):
    store = service.store
    tid, job = report["task_id"], report["jobs"][stage]
    baseline = store.path(tid, "jobs/" + report["baseline_job_id"])
    offset = {"launch": 12, "test": 20, "confirm": 34, "rollback": 50, "rollback_test": 65}[stage]
    task = store.get(tid)
    cid = report["baseline_candidate"] if stage.startswith("rollback") else report["candidate_id"]
    candidate = next(c for c in task["state"]["candidates"] if c["id"] == cid)
    launch = report["jobs"]["rollback" if stage.startswith("rollback") else "launch"]
    original = json.loads((baseline / "result.json").read_bytes())
    identity = {**original["identity"], "container_id": launch, "config_digest": candidate["digest"],
                "launch_operation": uuid.uuid5(uuid.NAMESPACE_URL, "pilot:" + launch + ":launch").hex}
    measured = stage not in {"launch", "rollback"}
    raw = {"identity": identity}
    if measured:
        raw = {**original, "identity": identity, "candidate_id": cid, "candidate_digest": candidate["digest"],
               "job_id": job, "observed_at": offset + 10,
               "runtime_settings": {"disable_cuda_graph": True, "max_running_requests": 8 if stage == "rollback_test" else 4}}
        if defect == "default":
            raw["runtime_settings"]["max_running_requests"] = 8
        if report["factor"] == "disable_radix_cache":
            raw["runtime_settings"] = original["runtime_settings"].copy()
            if stage != "rollback_test":
                raw["runtime_settings"]["disable_radix_cache"] = report["value"]
        for case in raw["cases"]:
            if defect == "slower_batch":
                case["elapsed_seconds"] *= 1.25
            for row in [*case["warmup"], *case["rows"]]:
                row["ttft_ms"] = ttft
            if cached_tokens is not None:
                for group, counts in zip(("warmup", "rows"), cached_tokens, strict=True):
                    for row, count in zip(case[group], counts, strict=True):
                        row["cached_input_tokens"] = row["events"][-1]["meta_info"]["cached_tokens"] = count
        for row in [*raw["quality"], *(r for case in raw["cases"] for r in [*case["warmup"], *case["rows"]])]:
            row["started_at"] += offset
            row["finished_at"] += offset
            row["client_request_id"] = uuid.uuid4().hex
            for event in row["events"]:
                (event["meta_info"] if "meta_info" in event else event)["id"] = uuid.uuid4().hex
        if report["factor"] == "speculative_algorithm":
            from pilot_infra.speculative_decoding import probe_payload

            enabled = stage != "rollback_test"
            raw["runtime_settings"].update(max_running_requests=8, speculative_algorithm="NGRAM" if enabled else "disabled")
            raw["runtime_settings"]["ngram_runtime"] = {"page_size": 1, "disable_overlap_schedule": defect == "scheduler_changed"}
            if enabled:
                nonce = uuid.uuid4().hex
                meta = {"id": nonce, "finish_reason": {"type": "length"}, "prompt_tokens": 32, "completion_tokens": 32,
                        "spec_num_correct_drafts": 12, "spec_num_proposed_drafts": 285, "spec_verify_ct": 19,
                        "spec_accept_rate": 12 / 285}
                if defect == "different_request":
                    meta["id"] = uuid.uuid4().hex
                for case in raw["cases"]:
                    for row in case["rows"]:
                        row["events"][-1]["meta_info"].update(finish_reason={"type": "length"}, spec_num_correct_drafts=3,
                            spec_num_proposed_drafts=60, spec_verify_ct=4, spec_accept_rate=0.05)
                if defect == "untested_workload":
                    del raw["cases"][0]["rows"][0]["events"][-1]["meta_info"]["spec_verify_ct"]
                raw["gates"]["speculative_decoding"] = True
                raw["speculative_probe"] = {"protocol": "sglang-0.5.17-ngram16", "job_id": job, "container_id": launch,
                    "candidate_digest": candidate["digest"], "payload": probe_payload(nonce), "sample": {"ok": True, "output": "sample",
                    "client_request_id": nonce, "started_at": offset + 8, "finished_at": offset + 9, "input_tokens": 32,
                    "output_tokens": 32, "events": [{"text": "sample", "meta_info": meta}]}}
    target = store.path(tid, "jobs/" + job)
    target.mkdir(parents=True)
    (target / "probe.json").write_bytes((baseline / "probe.json").read_bytes())
    blob = json.dumps(raw).encode()
    (target / "result.json").write_bytes(blob)
    saved = {"evidence_sha256": hashlib.sha256(blob).hexdigest()}
    store.operation(job, "completed", result=saved, started_epoch=offset, ended_epoch=offset + (11 if measured else 1))
    store.update(tid, active_job=None, service_candidate=cid, experiments=task["state"]["experiments"] + ([saved] if measured else []))


def delivery_evidence(service, tid, job, raw):
    from pilot_infra.worker import compact

    content = json.dumps(raw).encode()
    service.store.path(tid, "jobs/" + job + "/result.json").write_bytes(content)
    public = {**compact(raw), "evidence_sha256": hashlib.sha256(content).hexdigest()}
    assert "speculative_probe" not in public
    service.store.operation(job, "completed", result=public)
    service.engine_factory = lambda *_: SimpleNamespace(verify_identity=lambda: raw["identity"])
    return service.store.update(tid, experiments=[*service.store.get(tid)["state"]["experiments"][:-1], public])


@pytest.mark.parametrize("outcome", ["gain", "no_gain", "setting_not_applied", "holdout_regression"])
def test_optimization_deploy_retest_and_restore(tmp_path, monkeypatch, outcome):
    service, args = prepare_lab(tmp_path, monkeypatch)
    domain = OptimizationService(service)
    session = {"session_id": "session-lab"}
    prepared = domain.dispatch("prepare", args, **session)
    assert prepared["status"] == "prepared" and domain.dispatch("prepare", args, **session) == prepared
    with pytest.raises(ValueError, match="changed_request"):
        domain.dispatch("prepare", {**args, "minimum_gain_pct": 20}, **session)
    ref = {"experiment_id": prepared["experiment_id"], "task_id": args["task_id"]}
    def advance():
        return domain.dispatch("advance", ref, **session)
    launch = advance()
    assert advance()["jobs"] == launch["jobs"] and launch["status"] == "launch_pending"
    settle(service, launch, "launch")
    measured = advance()
    assert measured["status"] == "test_pending"
    settle(service, measured, "test", ttft=60 if outcome == "no_gain" else 30,
           defect="default" if outcome == "setting_not_applied" else None)
    if outcome in {"gain", "holdout_regression"}:
        assert domain.dispatch("inspect", ref, **session)["status"] == "confirm_required"
        holdout = advance()
        settle(service, holdout, "confirm", ttft=30 if outcome == "gain" else 80)
    if outcome == "gain":
        accepted = advance()
        assert accepted["status"] == "accepted" and accepted["assessment"]["cases"][0]["gain_pct"] == pytest.approx(40)
        assert accepted["capacity_validation"]["cases"][0]["absolute_error_pct"] == 0
    else:
        restore = advance()
        assert restore["status"] == "rollback_pending"
        settle(service, restore, "rollback")
        check = advance()
        assert check["status"] == "rollback_test_pending"
        settle(service, check, "rollback_test", ttft=50)
        assert advance()["status"] == "restored"
        assert service.store.get(args["task_id"])["state"]["service_candidate"] == "c1"
    result = service.store.path(args["task_id"], "jobs/" + args["baseline_job_id"] + "/result.json")
    result.write_bytes(result.read_bytes() + b" ")
    assert advance()["status"] == "review_required"
    assert domain.dispatch("inspect", {"task_id": args["task_id"]}, owner=True)["experiments"][0]["reason"] == "evidence_changed"


@pytest.mark.parametrize("warmup,measured,matched", [
    ([0, 8], [4, 12], True),
    ([0, 8], [12, 4], False),
    ([8, 0], [4, 12], False),
    ([0, 8], [0, 0], False),
])
def test_prefix_cache_optimization_rechecks_holdout_before_delivery(tmp_path, monkeypatch, warmup, measured, matched):
    service, args = prepare_lab(tmp_path, monkeypatch, cache_disabled=True)
    domain = OptimizationService(service)
    report = domain.dispatch("prepare", {**args, "factor": "disable_radix_cache", "value": False}, owner=True)
    ref = {"experiment_id": report["experiment_id"], "task_id": args["task_id"]}
    for stage, counts in (("launch", None), ("test", ([0, 8], [4, 12])), ("confirm", (warmup, measured))):
        report = domain.dispatch("advance", ref, owner=True)
        assert report["status"] == stage + "_pending"
        settle(service, report, stage, cached_tokens=counts)
    report = domain.dispatch("inspect", ref, owner=True)
    assert report["status"] == ("accepted" if matched else "rollback_required")
    assert report["assessment"]["cases"][0]["candidate_cached_input_tokens"] == {"warmup": warmup, "measured": measured}
    assert report["initial_assessment"]["cases"][0]["candidate_cached_input_tokens"] == {"warmup": [0, 8], "measured": [4, 12]}
    assert report["assessment"]["cases"][0]["baseline_cached_input_tokens"] == {"warmup": [0, 0], "measured": [0, 0]}
    job = report["jobs"]["confirm"]
    assert (report["initial_assessment"]["job_id"], report["assessment"]["job_id"]) == (report["jobs"]["test"], job)
    raw = json.loads(service.store.path(args["task_id"], "jobs/" + job + "/result.json").read_bytes())
    current = delivery_evidence(service, args["task_id"], job, raw)
    if matched:
        assert report["capacity_validation"]["holdout_job_id"] == service.verified_acceptance(current)[2]["job_id"] == job
        return
    assert report["reason"] == "holdout_cache_conditions_changed" and "capacity_validation" not in report
    with pytest.raises(ValueError, match="holdout_cache_conditions_changed"):
        service.verified_acceptance(current)
    for stage in ("rollback", "rollback_test"):
        report = domain.dispatch("advance", ref, owner=True)
        assert report["status"] == stage + "_pending"
        settle(service, report, stage, ttft=50)
    restored = domain.dispatch("inspect", ref, owner=True)
    assert restored["status"] == "restored" and restored["rollback_reason"] == "holdout_cache_conditions_changed"


@pytest.mark.parametrize("tolerance,slo,ttft,expected,reason", [
    (None, None, 30, False, "rollback_objective_regression"),
    (19, 100, 30, False, "rollback_objective_regression"),
    (20, None, 30, True, None),
    (20, 100, 120, False, "rollback_ttft_slo_unmet"),
])
def test_rollback_requires_independent_recovery_of_the_frozen_objective(tmp_path, monkeypatch, tolerance, slo, ttft, expected, reason):
    service, args = prepare_lab(tmp_path, monkeypatch, ttft_slo_ms=slo)
    args["objective"] = "output_tokens_per_second"
    if tolerance is not None:
        args["maximum_rollback_regression_pct"] = tolerance
    domain = OptimizationService(service)
    report = domain.dispatch("prepare", args, owner=True)
    ref = {"experiment_id": report["experiment_id"], "task_id": args["task_id"]}
    for stage in ("launch", "test", "rollback", "rollback_test"):
        report = domain.dispatch("advance", ref, owner=True)
        assert report["status"] == stage + "_pending"
        settle(service, report, stage, ttft=ttft, defect="slower_batch" if stage == "rollback_test" else None)
    report = domain.dispatch("inspect", ref, owner=True)
    assert report["status"] == ("restored" if expected else "restoration_failed")
    assert report.get("reason") == reason
    result = report["restoration"]
    assert result["configuration_verified"] and result["objective_recovered"] is (tolerance == 20)
    assert result["maximum_rollback_regression_pct"] == (tolerance or 0)
    assert result["cases"][0]["gain_pct"] == pytest.approx(-20)
    assert result["ttft_target_met"] is (None if slo is None else ttft <= slo)
    job = report["jobs"]["rollback_test"]
    raw = json.loads(service.store.path(args["task_id"], "jobs/" + job + "/result.json").read_bytes())
    current = delivery_evidence(service, args["task_id"], job, raw)
    if expected:
        assert service.verified_acceptance(current)[2]["job_id"] == job
    else:
        with pytest.raises(ValueError, match=reason):
            service.verified_acceptance(current)


def test_scope_grant_and_concurrent_retry(tmp_path, monkeypatch):
    service, req = prepare_lab(tmp_path, monkeypatch)
    domain = OptimizationService(service)
    with pytest.raises(ValueError):
        domain.dispatch("prepare", req, session_id="other")
    service.store.update(req["task_id"], execution_mode="manual")
    with pytest.raises(ValueError, match="manual_control"):
        domain.dispatch("prepare", req, session_id="session-lab")
    with pytest.raises(ValueError, match="setting_type_mismatch"):
        domain.dispatch("prepare", {**req, "value": True}, owner=True)
    report = domain.dispatch("prepare", req, owner=True)
    ref = {key: report[key] for key in ("task_id", "experiment_id")}
    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(domain.dispatch, "advance", ref, owner=True) for _ in range(2)]
        results = [f.result() for f in futures]
    assert len({r["jobs"]["launch"] for r in results}) == 1
    assert len(service.store.get(req["task_id"])["state"]["candidates"]) == 2
    assert results[0]["allocation"]["status"] == "open"
    job = results[0]["jobs"]["launch"]
    service.store.operation(job, "unknown")
    assert domain.dispatch("advance", ref, owner=True)["status"] == "review_required"


def test_allocation_records_release_and_preserves_existing_locks(tmp_path):
    service = InfraService(tmp_path, spawn_jobs=False)
    from pilot_infra.inference_optimization import allocation
    from tests.test_pilot_infra import plan

    task = {"id": "a" * 32, "plan": plan(gpu_ids=[1, 2])}
    service.store.acquire(task)
    service.store.acquire(task)
    with service.store.db() as db:
        assert allocation(service.store, db, task["id"])["intervals"] == 2
        db.execute("UPDATE gpu_reservations SET acquired=acquired-60 WHERE task_id=?", (task["id"],))
    service.store.release(task["id"])
    with service.store.db() as db:
        info = allocation(service.store, db, task["id"], 3)
    assert info["status"] == "settled" and info["cost"] == pytest.approx(.1, abs=.005)


def test_online_allocation_follows_assigned_attempts_and_keeps_uncertain_outcomes(tmp_path):
    from pilot_infra.inference_optimization import allocation
    from pilot_infra.serving_control import ServingControl
    from tests.test_pilot_infra import plan

    service = InfraService(tmp_path, spawn_jobs=False)
    task = {"id": "a" * 32, "plan": plan(gpu_ids=[1])}
    service.store.acquire(task)
    ServingControl(service)
    with service.store.db() as db:
        db.executemany("""
            INSERT INTO serving_requests(service_id,request_id,fingerprint,status,created,deadline,pid,attempt_id,task_id,ended,quality)
            VALUES('service',?,'fingerprint',?,1,30,7,?,?,?,?)
            """, [("r1", "succeeded", "a1", task["id"], 10, 0), ("r2", "failed", "a2", task["id"], 11, 0),
                  ("r3", "running", "a3", task["id"], None, None), ("other", "succeeded", "a4", "elsewhere", 14, 1),
                  ("queued", "rejected", None, None, 15, None)])
        stats = allocation(service.store, db, task["id"])["online_requests"]
        assert stats == {"assigned": 3, "succeeded": 1, "unsuccessful": 1, "unresolved": 1, "quality_checked": 1,
                         "quality_passed": 0, "gpu_seconds_per_success": None}
        db.execute("UPDATE serving_requests SET status='unknown',ended=17 WHERE request_id='r3'")
    service.store.release(task["id"])
    with service.store.db() as db:
        db.execute("UPDATE gpu_reservations SET acquired=released-120 WHERE task_id=?", (task["id"],))
        assert allocation(service.store, db, task["id"])["online_requests"]["gpu_seconds_per_success"] is None
        db.execute("UPDATE serving_requests SET status='succeeded',quality=1 WHERE request_id='r3'")
        info = allocation(service.store, db, task["id"])
        assert info["online_requests"] == {"assigned": 3, "succeeded": 2, "unsuccessful": 1, "unresolved": 0,
                                          "quality_checked": 2, "quality_passed": 1, "gpu_seconds_per_success": 60}
        assert info["cost"] is None and info["measured_requests"]["attempted"] == 0


@pytest.mark.parametrize("defect", ["none", "missing_gpu", "lost_window", "overlap", "wrong_node", "legacy", "invalid_topology", "unreserved_call"])
def test_two_node_allocation_rechecks_each_gpu_reservation(tmp_path, defect):
    from pilot_infra.inference_optimization import serving_allocation
    from pilot_infra.serving_control import ServingControl

    infra = InfraService(tmp_path, spawn_jobs=False)
    ServingControl(infra)
    task = "a" * 32
    nodes = [{"server_id": "first", "gpu_ids": [0]}, {"server_id": "second", "gpu_ids": [0]}]
    frozen = {"task_id": task, "gpus": 2, "allocated_nodes": nodes}
    with infra.store.db() as db:
        for _ in range(2):
            for node in nodes:
                db.execute("INSERT INTO locks VALUES(?,?)", (node["server_id"] + ":gpu:0", task))
            opened = serving_allocation(db, frozen)
            assert opened["status"] == "open" and opened["gpu_seconds"] is None
            db.execute("DELETE FROM locks WHERE task_id=?", (task,))
        db.execute("UPDATE gpu_reservations SET acquired=10,released=20 WHERE rowid<=2")
        db.execute("UPDATE gpu_reservations SET acquired=30,released=40 WHERE rowid>2")
        if defect == "missing_gpu":
            db.execute("DELETE FROM gpu_reservations WHERE resource='first:gpu:0'")
        elif defect == "lost_window":
            db.execute("DELETE FROM gpu_reservations WHERE rowid=3")
        elif defect == "overlap":
            db.execute("UPDATE gpu_reservations SET acquired=15 WHERE rowid=3")
        elif defect == "wrong_node":
            nodes[0]["server_id"] = "another"
        elif defect == "legacy":
            db.execute("UPDATE gpu_reservations SET acquired=NULL WHERE rowid=1")
        elif defect == "invalid_topology":
            frozen["allocated_nodes"] = None
        elif defect == "unreserved_call":
            db.execute("""INSERT INTO serving_requests(service_id,request_id,fingerprint,status,created,deadline,pid,attempt_id,task_id,started,ended)
                          VALUES('chat','between','sample','succeeded',22,30,1,'first',?,22,23)""", (task,))
        result = serving_allocation(db, frozen)
    assert result["status"] == ("settled" if defect == "none" else "unmeasured")
    assert result["gpu_seconds"] == (40 if defect == "none" else None)
    assert result["online_requests"]["gpu_seconds_per_success"] is None


def test_owner_reopens_delivered_deployment_and_online_fence(tmp_path, monkeypatch):
    service, req = prepare_lab(tmp_path, monkeypatch)
    task = service.store.get(req["task_id"])
    saved = {"job": req["baseline_job_id"], "passed": True}
    service.store.update(task["id"], status="completed", outcome=saved)
    service.store.acquire(task)
    concurrent_review = Barrier(2)
    def accepted(*args):
        concurrent_review.wait(10)
        return None, None, {"job_id": req["baseline_job_id"]}, None, object()
    monkeypatch.setattr(service, "verified_acceptance", accepted)
    domain = OptimizationService(service)
    with pytest.raises(ValueError, match="valid_owner_lease"):
        domain.dispatch("prepare", req, session_id="session-lab")
    with ThreadPoolExecutor(2) as pool:
        calls = [pool.submit(domain.dispatch, "prepare", req, owner=True) for _ in range(2)]
        proposal = calls[0].result()
        assert calls[1].result() == proposal
    task = service.store.get(task["id"])
    assert task["state"]["status"] == "running" and task["state"]["outcome_history"] == [saved]
    assert task["state"]["execution_mode"] == "manual" and task["state"]["owner_optimization_id"] == proposal["experiment_id"]
    assert proposal["initiator"] == "owner"
    with service.store.db() as db:
        db.execute("CREATE TABLE serving_members(task_id TEXT,phase TEXT)")
        db.execute("INSERT INTO serving_members VALUES(?,'draining')", (task["id"],))
    with pytest.raises(ValueError, match="独立候选"):
        service.submit(task, "launch", "c1")
    with pytest.raises(ValueError):
        domain.dispatch("advance", {"task_id": task["id"], "experiment_id": proposal["experiment_id"]}, owner=True)
    assert len(service.store.operations(task["id"])) == 2


@pytest.mark.pilot_scenario("online_optimization", workflow="tuning_canary_rollback")
@pytest.mark.parametrize("defect", [None, "pause", "cancel", "expired", "revoked", "deadline", "unlocked", "online", "pending", "foreign", "stopped"])
def test_legacy_owner_idle_recovery_uses_original_experiment_and_lease(tmp_path, monkeypatch, defect):
    from pilot_infra.contracts import IDLE_PAUSE_REASON

    service, req = prepare_lab(tmp_path, monkeypatch)
    domain = OptimizationService(service)
    tid = req["task_id"]
    report = domain.dispatch("prepare", req, owner=True)
    ref = {k: report[k] for k in ("task_id", "experiment_id")}
    task = service.store.get(tid)
    service.store.acquire(task)
    state = {"phase": "optimization", "status": "paused", "error": IDLE_PAUSE_REASON, "execution_mode": "agent", "owner_optimization_id": None,
             "outcome_history": [{"passed": True, "current_candidate": "c1"}]}
    if defect in {"pause", "cancel"}:
        state.update(phase=defect, status="cancelled" if defect == "cancel" else "paused")
    if defect == "deadline":
        state["deadline_epoch"] = time.time() - 1
    if defect == "stopped":
        state["authority_stop_reason"] = "expired"
    service.store.update(tid, **state)
    with service.store.db() as db:
        db.execute("UPDATE optimization_experiments SET state=json_remove(state,'$.initiator') WHERE id=?", (ref["experiment_id"],))
        grant = json.loads(db.execute("SELECT data FROM resource_grants WHERE task_id=?", (tid,)).fetchone()[0])
        grant.update(expires_at=time.time() + (-1 if defect == "expired" else 300), revoked=defect == "revoked")
        db.execute("UPDATE resource_grants SET data=? WHERE task_id=?", (json.dumps(grant), tid))
        if defect == "unlocked":
            db.execute("DELETE FROM locks WHERE task_id=?", (tid,))
        elif defect == "online":
            db.execute("CREATE TABLE serving_members(task_id TEXT,phase TEXT)")
            db.execute("INSERT INTO serving_members VALUES(?,'draining')", (tid,))
        elif defect == "pending":
            db.execute("INSERT INTO operations VALUES(?,?,'test','unknown','{}')", (uuid.uuid4().hex, tid))
        elif defect == "foreign":
            db.execute("INSERT INTO optimization_experiments SELECT ?,task_id,?,config,state FROM optimization_experiments WHERE id=?",
                       (uuid.uuid4().hex, "other", ref["experiment_id"]))
    monkeypatch.setattr(service.resources, "check_task", lambda *args, **kwargs: grant)
    assert bool(domain.dispatch("inspect", ref, owner=True).get("owner_idle_recovery")) == (defect is None)
    assert not service.store.get(tid)["state"].get("owner_optimization_id")
    if defect:
        with pytest.raises(ValueError):
            domain.dispatch("advance", ref, owner=True)
        assert not service.store.get(tid)["state"].get("owner_optimization_id")
    else:
        with ThreadPoolExecutor(2) as pool:
            calls = [pool.submit(domain.dispatch, "advance", ref, owner=True) for _ in range(2)]
            jobs = [call.result()["jobs"] for call in calls]
        assert jobs[0] == jobs[1] and list(jobs[0]) == ["launch"]
        assert len([e for e in service.store.events(tid) if e["kind"] == "owner_optimization_recovered"]) == 1
        assert domain.dispatch("inspect", ref, owner=True)["initiator"] == "owner"
        assert service.store.get(tid)["state"]["owner_optimization_id"] == ref["experiment_id"]


def test_owner_handoff_preserves_experiment_initiator_and_prevents_parallel_mutation(tmp_path, monkeypatch):
    service, req = prepare_lab(tmp_path, monkeypatch)
    tid = req["task_id"]
    session = "session-lab"
    domain = OptimizationService(service)
    monkeypatch.setattr(service, "view", lambda task, **_: {"task": task})
    prepared = domain.dispatch("prepare", req, owner=True)
    eid = prepared["experiment_id"]
    scope, ref = {"experiment_id": eid}, {"task_id": tid, "experiment_id": eid}
    with pytest.raises(ValueError, match="Current Owner"):
        service.dispatch("infra-engine-agent", session, "owner", {"experiment_id": "f" * 32})
    with pytest.raises(ValueError, match="manual_control"):
        domain.dispatch("advance", ref, session_id=session)
    transferred = service.dispatch("infra-engine-agent", session, "owner", scope)["task"]["state"]
    assert transferred["execution_mode"] == "agent" and "owner_optimization_id" not in transferred
    assert domain.dispatch("prepare", req, session_id=session)["initiator"] == "owner"
    with pytest.raises(ValueError, match="existing_experiment"):
        domain.dispatch("prepare", {**req, "request_id": "competing-trial"}, owner=True)
    assert domain.dispatch("advance", ref, owner=True)["status"] == "launch_pending"
    assert service.store.get(tid)["state"]["execution_mode"] == "agent"


def test_owner_inspecting_or_advancing_agents_experiment_keeps_agent_control(tmp_path, monkeypatch):
    service, req = prepare_lab(tmp_path, monkeypatch)
    service.store.update(req["task_id"], execution_mode="agent", phase="optimization", outcome_history=[{"passed": True}])
    domain = OptimizationService(service)
    report = domain.dispatch("prepare", req, session_id="session-lab")
    ref = {k: report[k] for k in ("task_id", "experiment_id")}
    assert domain.dispatch("prepare", req, owner=True)["initiator"] == "agent"
    assert not domain.dispatch("inspect", ref, owner=True).get("owner_idle_recovery")
    launch = domain.dispatch("advance", ref, owner=True)
    assert launch["status"] == "launch_pending" and launch["initiator"] == "agent"
    assert domain.dispatch("advance", ref, session_id="session-lab")["jobs"] == launch["jobs"]
    state = service.store.get(req["task_id"])["state"]
    assert state["execution_mode"] == "agent" and not state.get("owner_optimization_id")


def test_scheduler_flags_and_burst_limits():
    from pilot_infra.contracts import Workload
    from pilot_infra.fleet_worker import scheduler_args

    settings = {"max_running_requests": 8, "chunked_prefill_size": 256, "disable_radix_cache": True}
    assert scheduler_args(settings, "sglang") == ["--max-running-requests", "8", "--chunked-prefill-size", "256", "--disable-radix-cache"]
    with pytest.raises(ValueError):
        scheduler_args(settings, "vllm")
    assert "burst_interval_ms" not in Workload().model_dump()
    with pytest.raises(ValueError):
        Workload(concurrency=[2], requests_per_case=2, burst_interval_ms=20)


def cuda_ngram_placement(root):
    service = InfraService(root)
    record_tp_test(service, [1, 4], runtime_settings={"max_running_requests": 8})
    with service.store.db() as db:
        proposal, observation = map(json.loads, db.execute("SELECT p.data,o.data FROM resource_proposals p JOIN resource_observations o "
            "ON o.id=json_extract(p.data,'$.observation_id')").fetchone())
    assets = proposal["assets"]
    image = assets["image"]
    image["platform"] = image["stack_recipe"]["platform"] = observation["accelerator_platform"] = "cuda"
    proposal["plan"]["serving"]["max_running_requests"] = 8
    image["environment"]["packages"]["sglang"] = "0.5.17"
    image["environment"]["cli_checks"].update(sglang_ngram=True, sglang_server_help=True)
    image["environment"]["cli_diagnostics"] = {"sglang_server_help": {"status": "ok",
        "available_flags": ["--speculative-algorithm", "--speculative-num-draft-tokens"]}}
    for gpu in observation["gpus"]:
        gpu.update(platform="cuda", name="CUDA fixture", uuid="GPU-" + str(uuid.UUID(int=gpu["index"] + 1)))
    return {**assets, "observation": observation, "template": proposal, "boot_id": "same-boot"}


@pytest.mark.parametrize("defect", [None, "different_request", "untested_workload", "scheduler_changed", "missing_probe"])
def test_ngram_experiment_requires_an_image_probe_and_independent_counters_through_confirmation_or_restore(tmp_path, monkeypatch, defect):
    placement = cuda_ngram_placement(tmp_path / "source")
    if defect == "missing_probe":
        del placement["image"]["environment"]["cli_checks"]["sglang_ngram"]
    service, args = prepare_lab(tmp_path / "experiment", monkeypatch, placement)
    args.update(factor="speculative_algorithm", value="NGRAM")
    domain = OptimizationService(service)
    session = {"session_id": "session-lab"}
    if defect == "missing_probe":
        with pytest.raises(ValueError, match="ngram_site_unverified"):
            domain.dispatch("prepare", args, **session)
        return
    saved = domain.dispatch("prepare", args, **session)
    assert saved["status"] == "prepared"
    scope = {"experiment_id": saved["experiment_id"], "task_id": saved["task_id"]}
    def advance():
        return domain.dispatch("advance", scope, **session)
    launch = advance()
    assert service.store.get(args["task_id"])["state"]["candidates"][-1]["serving"]["speculative_algorithm"] == "NGRAM"
    settle(service, launch, "launch")
    settle(service, advance(), "test", defect=defect)
    reviewed = domain.dispatch("inspect", scope, **session)
    if defect:
        reason = "other_runtime_settings_changed" if defect == "scheduler_changed" else "speculative_request_unverified"
        assert reviewed["status"] == "rollback_required" and reviewed["reason"] == reason
        settle(service, advance(), "rollback")
        settle(service, advance(), "rollback_test")
        assert advance()["status"] == "restored"
        return
    assert reviewed["status"] == "confirm_required", reviewed
    settle(service, advance(), "confirm")
    accepted = advance()
    assert accepted["status"] == "accepted", accepted
    a, b = (accepted[k]["speculative_decoding"] for k in ("initial_assessment", "assessment"))
    assert a["request_id"] != b["request_id"]
    assert b == {**a, "request_id": b["request_id"]} == {"request_id": b["request_id"], "proposed_drafts": 285,
        "accepted_drafts": 12, "verify_steps": 19, "acceptance_rate": 12 / 285, "draft_tokens_per_step": 16,
        "measured_workload": {"requests": 2, "accepted_drafts": 6, "proposed_drafts": 120, "verify_steps": 8, "acceptance_rate": 0.05}}
    tid, job = saved["task_id"], accepted["jobs"]["confirm"]
    path = service.store.path(tid, "jobs/" + job + "/result.json")
    raw = json.loads(path.read_bytes())
    delivery_evidence(service, tid, job, raw)
    assert service.verified_acceptance(service.store.get(tid))[2]["job_id"] == job
    del raw["cases"][0]["rows"][0]["events"][-1]["meta_info"]["spec_verify_ct"]
    delivery_evidence(service, tid, job, raw)
    with pytest.raises(ValueError, match="speculative_request_unverified"):
        service.verified_acceptance(service.store.get(tid))


def test_ngram_runtime_admission_and_both_launch_paths_preserve_legacy_recipes(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from pilot_infra.contracts import ServingConfig
    from pilot_infra.engine import SGLangEngine
    from pilot_infra.fleet_worker import node_engine_command
    from pilot_infra.inference_optimization import read_runtime_settings

    placement = cuda_ngram_placement(tmp_path)
    image, plan = placement["image"], placement["template"]["plan"]
    assert "speculative_algorithm" not in ServingConfig().model_dump()
    serving = {**plan["serving"], "speculative_algorithm": "NGRAM"}
    engine = SimpleNamespace(candidate={"serving": serving}, task={"plan": plan}, model=placement["model"], image=image)
    remote = {"candidate": engine.candidate, "gpu_ids": plan["gpu_ids"], "model": engine.model, "image": image, "recipe": image["stack_recipe"]}
    expected = ["--speculative-algorithm", "NGRAM", "--speculative-num-draft-tokens", "16"]
    assert SGLangEngine.command(engine)[-4:] == node_engine_command(remote, "test", None)[-4:] == expected
    assert "--speculative-draft-model-path" not in SGLangEngine.command(engine)
    info = {"version": "0.5.17", "device": "cuda", "max_running_requests": 8, "enable_mixed_chunk": False,
            "attention_backend": serving["attention_backend"], "disable_overlap_schedule": False,
            "page_size": 1, "enable_dp_attention": False, "speculative_draft_model_path": None,
            "speculative_ngram_external_corpus_path": None, "speculative_algorithm": None}
    response = SimpleNamespace(status=200, read=lambda n: json.dumps(info).encode())
    connection = SimpleNamespace(request=lambda *a: None, getresponse=lambda: response, close=lambda: None)
    monkeypatch.setattr("pilot_infra.inference_optimization.http.client.HTTPConnection", lambda *a, **kw: connection)
    def setting():
        return read_runtime_settings("http://localhost:30000", image, serving).get("speculative_algorithm")
    assert setting() == "disabled"
    assert "speculative_algorithm" not in read_runtime_settings("http://localhost:30000", image)
    assert "speculative_algorithm" not in read_runtime_settings("http://localhost:30000", image, {"max_running_requests": 7})
    with pytest.raises(ValueError, match="explicit running request limit"):
        node_engine_command({**remote, "candidate": {"serving": {**serving, "max_running_requests": None}}}, "test", None)
    info.update(speculative_algorithm="NGRAM", speculative_num_draft_tokens=16)
    assert setting() == "NGRAM"
    for key, bad in (("speculative_num_draft_tokens", 12), ("device", "musa"), ("version", "other"),
                     ("speculative_draft_model_path", "/elsewhere"), ("speculative_ngram_external_corpus_path", "/corpus"),
                     ("enable_mixed_chunk", True), ("max_running_requests", None), ("enable_dp_attention", True), ("page_size", 16)):
        prior = info[key]
        info[key] = bad
        assert setting() is None
        info[key] = prior
    image["environment"]["cli_diagnostics"]["sglang_server_help"]["available_flags"].pop()
    assert setting() is None
    with pytest.raises(ValueError, match="probed CUDA"):
        node_engine_command(remote, "test", None)
    image["environment"]["cli_diagnostics"] = []
    assert setting() is None


def test_ngram_native_stream_binds_terminal_draft_counts_to_the_dedicated_request(monkeypatch):
    from copy import deepcopy
    from types import SimpleNamespace

    import httpx

    from pilot_infra.inference_http import RequestGuard
    from pilot_infra.speculative_decoding import measure_ngram, verified_ngram

    engine = SimpleNamespace(candidate={"digest": "a" * 64}, task={"_operation_id": "b" * 32}, endpoint=lambda: "http://ngram.invalid")
    def respond(req):
        payload = json.loads(req.content)
        rid = req.headers["x-request-id"]
        assert req.url.path == "/generate" and payload["rid"] == rid and len(payload["input_ids"]) == 32
        assert payload["stream"] is True and payload["sampling_params"]["max_new_tokens"] == 32
        first = {"text": "a", "meta_info": {"id": rid, "prompt_tokens": 32, "completion_tokens": 1}}
        last = {"text": "answer", "meta_info": {"id": rid, "prompt_tokens": 32, "completion_tokens": 32,
            "finish_reason": {"type": "length"}, "spec_num_proposed_drafts": 285, "spec_num_correct_drafts": 12,
            "spec_verify_ct": 19, "spec_accept_rate": 12 / 285}}
        return httpx.Response(200, text="data: " + json.dumps(first) + "\n\ndata: " + json.dumps(last) + "\n\ndata: [DONE]\n\n")
    client = httpx.AsyncClient
    monkeypatch.setattr("pilot_infra.inference_http.httpx.AsyncClient", lambda **kw: client(transport=httpx.MockTransport(respond), **kw))
    start = time.time()
    with RequestGuard() as guard:
        raw = measure_ngram(engine, {"container_id": "container"}, guard)
    def verify(record, used=None):
        return verified_ngram(record, "a" * 64, "b" * 32, "container", used or set(), start, time.time())
    summary = verify(raw)
    assert summary["accepted_drafts"] == 12 and summary["proposed_drafts"] == 285
    edited = deepcopy(raw)
    edited["sample"]["events"][-1]["text"] = "another answer"
    with pytest.raises(ValueError, match="speculative_request_unverified"):
        verify(edited)
    with pytest.raises(ValueError, match="speculative_request_unverified"):
        verify(raw, {summary["request_id"]})
    for field, change in (("spec_verify_ct", True), ("spec_num_proposed_drafts", 284), ("spec_num_correct_drafts", 286),
                          ("spec_accept_rate", 0.8), ("finish_reason", None), ("completion_tokens", 31), ("id", uuid.uuid4().hex)):
        edited = deepcopy(raw)
        edited["sample"]["events"][-1]["meta_info"][field] = change
        with pytest.raises(ValueError, match="speculative_request_unverified"):
            verify(edited)
    del raw["sample"]["events"][-1]["meta_info"]["spec_num_correct_drafts"]
    with pytest.raises(ValueError, match="speculative_request_unverified"):
        verify(raw)


def test_diagnosis_uses_counter_changes_and_distinguishes_capacity_from_transport():
    from pilot_infra.inference_optimization import diagnose_failure

    counters = {"pids.events.local": {"max": 3}, "memory.events.local": {"oom_kill": 2}}
    startup = {"sample_count": 2, "first": {"counters": counters}, "latest": {"counters": dict(counters)}}
    result = {"error": "collective operation timed out", "startup_cgroup_v2": startup}
    assert diagnose_failure(result, "")[0] == "communication_timeout"
    startup["latest"]["counters"]["pids.events.local"] = {"max": 8}
    assert diagnose_failure(result, "")[0] == "pid_limit"
    startup["latest"]["counters"]["memory.events.local"] = {"oom_kill": 3}
    assert diagnose_failure(result, "") == ("capacity", "review_container_memory_limit")
    assert diagnose_failure({}, "CUDA out of memory")[1] == "measure_model_and_cache_capacity"
