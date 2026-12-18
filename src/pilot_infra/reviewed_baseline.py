"""Launch the original reviewed deployment through its bound Owner session."""

import hashlib
import json
import time
import uuid

from repopilot.storage import atomic_json, now

from .deployment_comparison import read_artifact
from .service import DEFAULT_ADAPTER
from .store import digest


def available(service, db, task):
    plan, state = task["plan"], task["state"]
    if (plan["kind"] != "deploy_verify" or not plan.get("authorization_id") or plan.get("engine_source_profile")
            or plan.get("target_task_id") or state.get("service_candidate") or state.get("active_job")
            or state.get("owner_optimization_id") or state.get("authority_stop_reason") or state.get("outcome")
            or state["status"] not in {"draft", "running", "paused"}
            or state.get("execution_mode") not in {None, "agent", "owner_baseline"}
            or state["status"] != "draft" and time.time() >= (state.get("deadline_epoch") or 0)):
        return False
    jobs = db.execute("SELECT action,status,data FROM operations WHERE task_id=?", (task["id"],)).fetchall()
    candidates = state["candidates"]
    if bool(jobs) != bool(candidates) or len(candidates) > 1 or service.store.online_member(db, task["id"]):
        return False
    for job in jobs:
        data = json.loads(job["data"])
        if (job["action"] != "launch" or job["status"] != "failed" or not data.get("owner_baseline_request_id")
                or data.get("dispatch_state") != "not_started" or data.get("candidate_id") != candidates[0]["id"]):
            return False
    try:
        if candidates:
            frozen = service.store.path(task["id"], "candidates/c1/candidate.json")
            adapter = service.store.path(task["id"], "candidates/c1/adapter.py")
            if (json.loads(read_artifact(frozen, 65536)) != candidates[0]
                    or read_artifact(adapter, len(DEFAULT_ADAPTER)) != DEFAULT_ADAPTER.encode()):
                return False
        path = service.store.path(task["id"], "workspace/adapter.py")
        if path.exists():
            with path.open("rb") as stream:
                return stream.read(len(DEFAULT_ADAPTER) + 1) == DEFAULT_ADAPTER.encode()
        return True
    except (OSError, ValueError):
        return False


def launch(service, task, request):
    task_id = task["id"]
    control = {"action": "launch-reviewed-baseline", **request.model_dump()}
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT plan,state,revision FROM tasks WHERE id=?", (task_id,)).fetchone()
        state, plan = json.loads(row["state"]), json.loads(row["plan"])
        if state["session_id"] != task["state"]["session_id"]:
            raise ValueError("启动已审批基线需要该任务的根会话所有者。")
        receipt = db.execute("SELECT payload FROM controls WHERE task_id=? AND request_id=?",
                             (task_id, request.request_id)).fetchone()
        if receipt:
            original = json.loads(receipt[0])
            operation = original.pop("job_id", None)
            if not operation or original != control:
                raise ValueError("Control ID conflict")
            status = db.execute("SELECT status FROM operations WHERE task_id=? AND id=?", (task_id, operation)).fetchone()
            return {"job_id": operation, "status": status[0]}
        if row["revision"] != request.expected_revision:
            raise ValueError("Task revision conflict; reload before retrying")
        task = {**task, "state": state, "plan": plan, "revision": row["revision"]}
        if not available(service, db, task):
            raise ValueError("此操作需要未部署的已审批普通任务和默认适配器。")
        grant = service.resources.check_task(task, "start")
        service.assets.validate(plan)
        proposal = json.loads(db.execute("SELECT data FROM resource_proposals WHERE id=?", (grant["proposal_id"],)).fetchone()[0])
        assets = proposal["assets"]
        if (proposal["status"] != "activated" or proposal.get("decision") != "allowed-once" or proposal.get("grant_id") != grant["id"]
                or digest(assets) != grant["assets_digest"]):
            raise ValueError("获批基线的资产或审批记录已变化。")
        identity = service.candidate_identity(task, plan["serving"], DEFAULT_ADAPTER, assets["model"], assets["image"])
        service.resources.check_task(task, "launch", identity, consumer_plan=plan)
        candidate_digest = digest(identity)
        candidates = state["candidates"]
        retry = bool(candidates)
        if retry:
            candidate = candidates[0]
            if (candidate["digest"] != candidate_digest or candidate["id"] != "c1" or candidate.get("engine_source")
                    or any(candidate.get(key) != value for key, value in identity.items())):
                raise ValueError("获批基线的资产或审批记录已变化。")
        service.store.reserve_devices(db, task)
        if not candidates:
            candidates.append({"id": "c1", "parent_id": None, "request_id": request.request_id, "reason": "执行已审批的原始部署方案",
                               **identity, "digest": candidate_digest, "created": now()})
            db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                       (task_id, "candidate", json.dumps(service.compact_candidate(candidates[0])), now()))
        operation, submitted = uuid.uuid4().hex, time.time()
        deadline = state.get("deadline_epoch") or submitted + plan["deadline_seconds"]
        if submitted >= min(deadline, grant["expires_at"]):
            raise ValueError("任务授权已撤销或到期；仍可清理自有服务")
        data = {"consumer_task_id": task_id, "candidate_id": "c1", "submitted_epoch": submitted,
                "owner_baseline_request_id": request.request_id}
        if assets["image"].get("server_id"):
            from .asset_service import AssetService
            from .calibration_evidence import calibration_scope
            from .deployment_advice import calibration_binding
            from .fleet_transport import worker_current

            executor = AssetService(service.root).executor(plan["machine_id"])
            if not worker_current(executor):
                raise ValueError("节点执行器版本需更新；先在空闲状态重新核验并准备")
            calibration_scope(executor, executor["probe"])
            binding = calibration_binding(executor)
            if not binding or retry and binding != state.get("baseline_executor_binding"):
                raise ValueError("基线所在节点或执行器登记已变化。")
            data["baseline_executor_binding"] = state["baseline_executor_binding"] = binding
        state.update(status="running", phase="launch", execution_mode="owner_baseline", active_job=operation, error=None,
                     deadline_epoch=min(deadline, grant["expires_at"]))
        db.execute("INSERT INTO operations VALUES(?,?,?,?,?)", (operation, task_id, "launch", "submitted", json.dumps(data)))
        db.execute("INSERT INTO controls VALUES(?,?,?)", (task_id, request.request_id, json.dumps({**control, "job_id": operation})))
        db.execute("UPDATE tasks SET revision=revision+1,state=? WHERE id=?", (json.dumps(state), task_id))
        db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                   (task_id, "job_submitted", json.dumps({**data, "id": operation, "action": "launch"}), now()))
        if not retry:
            service.write_candidate(task_id, candidates[0], DEFAULT_ADAPTER)
    return service.start_worker(task, operation)


def recover(service, task, job):
    from .process_engine import engine_for

    state = task["state"]
    if state.get("active_job") != job["id"] or not job["data"].get("owner_baseline_request_id"):
        raise ValueError("此基线恢复操作必须与原启动作业一致。")
    candidate = next(c for c in state["candidates"] if c["id"] == job["data"]["candidate_id"])
    with service.store.db() as db:
        grant = json.loads(db.execute("SELECT data FROM resource_grants WHERE id=?", (task["plan"]["authorization_id"],)).fetchone()[0])
    scope = {**task, "_operation_id": job["id"], "_execution_deadline_epoch": state["deadline_epoch"], "_cleanup": True,
             "_resource_limits": grant["limits"], "_baseline_executor_binding": job["data"].get("baseline_executor_binding")}
    engine = (service.engine_factory or engine_for)(service.assets, scope, candidate)
    try:
        if hasattr(engine, "recover_reviewed_launch"):
            engine.recover_reviewed_launch()
        else:
            engine.stop()
        from .service_exit import save_service_exit

        save_service_exit(service.store, job, engine)
    finally:
        if hasattr(engine, "close"):
            engine.close()
    result = {"passed": False, "recovered": True, "cleanup_confirmed": True, "candidate_id": candidate["id"]}
    path = service.store.path(task["id"], f"jobs/{job['id']}/result.json")
    atomic_json(path, result)
    service.store.settle_operation(job["id"], task["id"], task["id"], "failed",
                                   {**result, "evidence_sha256": hashlib.sha256(path.read_bytes()).hexdigest()},
                                   "launch", candidate["id"], recovering=True)
