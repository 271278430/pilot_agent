import json
import re
import time

from .store import digest


def require(condition, message):
    if not condition:
        raise ValueError(message)


def registration_assets(db, proposal):
    if proposal["kind"] == "asset":
        return {proposal["payload"]["asset_id"]: proposal["result"]}
    rows = db.execute("""SELECT id,root_session,data FROM fleet_proposals WHERE json_extract(data,'$.kind')='asset'
        AND json_extract(data,'$.payload.stack_id')=? AND json_extract(data,'$.status') IN ('registered','retired')
        LIMIT 33""", (proposal["payload"]["recipe"]["id"],)).fetchall()
    require(len(rows) <= 32, "兼容栈关联登记超出单次审阅范围")
    images = {}
    for row in rows:
        origin = json.loads(row["data"])
        asset, payload = origin["result"], origin["payload"]
        identity = payload["asset_id"]
        require(origin["status"] == "retired" and origin.get("experiment") is True and not origin.get("shared")
                and origin["id"] == row["id"] and row["root_session"] == origin["root_session"] == proposal["root_session"]
                and payload["expected_revision"] == 0 and origin["digest"] == digest(payload) and asset["revision"] == 1
                and asset["kind"] == "image" and asset["asset_id"] == identity and asset["stack_id"] == payload["stack_id"]
                and origin["retirement"]["registration_id"] == identity and origin["retirement"]["revision"] == 1
                and identity not in images, "兼容栈存在其他来源的镜像登记")
        images[identity] = asset
    return images


def check_stack_receipt(db, receipt, state, assets):
    job = db.execute("SELECT task_id,action,status,data FROM operations WHERE id=?", (receipt["job_id"],)).fetchone()
    require(job and job["task_id"] == receipt["task_id"] and job["action"] in {"test", "rollback"}
            and job["status"] == "completed", "兼容栈运行证据与任务 Job 不一致")
    model, image = assets["model"], assets["image"]
    data = json.loads(job["data"])
    result = data["result"]
    candidate = next((c for c in state["candidates"] if c["id"] == data["candidate_id"]), {})
    require(data["consumer_task_id"] == receipt["task_id"] and result["job_id"] == receipt["job_id"]
            and result["passed"] is True and result["observed_at"] == receipt["observed_at"]
            and result["protocol"] == receipt["protocol"] and receipt["scope"] == "quality_and_identity"
            and re.fullmatch(r"[0-9a-f]{64}", receipt["evidence_sha256"])
            and result["evidence_sha256"] == receipt["evidence_sha256"]
            and result["candidate_digest"] == candidate.get("digest") and result["candidate_id"] == candidate.get("id")
            and candidate["model_asset"] == model["id"] and candidate["image_asset"] == image["id"]
            and receipt["image_digest"] == candidate["image_digest"] == image["digest"]
            and receipt["model_manifest"] == candidate["model_manifest_digest"] == model["manifest_digest"]
            and receipt["architecture"] == image["stack_recipe"]["architecture"] and receipt["platform"] == image["platform"],
            "兼容栈运行证据与冻结的部署资源不一致")


def check_build_references(db, root, tables, origins):
    directory = root / ".local"
    models = {k for k, v in origins.items() if v["kind"] == "model"}
    images = {k for k, v in origins.items() if v["kind"] == "image"}
    profiles = directory / "workbench-profiles.json"
    if models and profiles.is_file():
        stored = {r[0] for r in db.execute("SELECT id FROM software_recipes")} if "software_recipes" in tables else set()
        require(all(p.get("model_asset_id") not in models for p in json.loads(profiles.read_bytes())["profiles"]
                    if p["id"] not in stored), "资产仍被软件构建配方引用")
    if images:
        for path in (directory / "native-builds").glob("*/scope.json"):
            require(json.loads(path.read_bytes()).get("image_asset_id") not in images, "资产仍被原生构建任务引用")
    if models and "build_tasks" in tables:
        nodes = json.dumps(sorted({origins[k]["server_id"] for k in models}))
        for (task_id,) in db.execute("""SELECT id FROM build_tasks WHERE json_extract(data,'$.kind')='pd'
            AND (json_extract(data,'$.server_id') IS NULL OR json_extract(data,'$.server_id') IN (SELECT value FROM json_each(?)))""", (nodes,)):
            require(re.fullmatch(r"[a-f0-9]{32}", task_id), "无法核对构建任务身份")
            path = directory / "build-executors" / (task_id + ".json")
            require(path.is_file() and json.loads(path.read_bytes())["profile"].get("model_asset_id") not in models,
                    "构建任务材料缺失或仍在引用资产")


def task_summary(store, db, row, origins, stack, receipts, closed_task, now):
    from .calibration_evidence import verify_calibration_outcome
    from .deployment_comparison import approved_environment

    task_id = row["id"]
    plan, state = json.loads(row["plan"]), json.loads(row["state"])
    root = state.get("session_id")
    calibration = plan.get("kind") == "capacity_calibration"
    require(root and (calibration or plan.get("kind") == "deploy_verify") and closed_task(db, task_id, root),
            "仅可确认已结算且无锁、无服务的部署或容量校准任务")
    joined = db.execute("""SELECT g.data grant_data,p.id,p.root_session,p.data FROM resource_grants g
        JOIN resource_proposals p ON p.id=g.proposal_id WHERE g.task_id=? AND g.id=?""",
                        (task_id, plan["authorization_id"])).fetchone()
    require(joined and joined["root_session"] == root, "任务缺少同一根会话的一次性审批或授权")
    approved, grant = json.loads(joined["data"]), json.loads(joined["grant_data"])
    assets, _, observation = approved_environment(db, task_id, plan, approved["decided_at"])
    require(approved["id"] == joined["id"] and approved["root_session"] == root
            and row["request_id"] == "resource-" + joined["id"] and approved["decision_source"] in {"owner-web", "native-approval"}
            and observation["id"] == approved["observation_id"] and type(grant["revoked"]) is bool
            and (grant["revoked_at"] <= now if grant["revoked"] else grant["expires_at"] <= now),
            "实验的任务授权仍然有效或与审批不一致")
    matched = []
    for role in ("image", "model"):
        asset = assets[role]
        identity = plan[role + "_asset"]
        require(asset["id"] == identity, "任务资源与冻结的审批不一致")
        if identity in origins:
            origin = origins[identity]
            require(origin["kind"] == role and origin["server_id"] == asset["server_id"] == plan["machine_id"]
                    and origin["label"] == asset["label"]
                    and type(asset["fleet_asset_revision"]) is int and origin["revision"] == asset["fleet_asset_revision"]
                    and (role != "image" or origin["stack_id"] == asset["stack_recipe"]["id"]),
                    "任务使用的资产节点、身份或登记版本不一致")
            matched.append(identity)
    require(matched and (stack is None or stack == assets["image"]["stack_recipe"]), "兼容栈或资产未绑定此批准版本")
    jobs = db.execute("""SELECT id,task_id,action,status,coalesce(json_extract(data,'$.consumer_task_id'),task_id) consumer,
        json_extract(data,'$.result.evidence_sha256') evidence FROM operations WHERE
        task_id=? OR json_extract(data,'$.consumer_task_id')=? ORDER BY id LIMIT 1025""", (task_id, task_id)).fetchall()
    require(len(jobs) <= 1024 and all(j["task_id"] == task_id == j["consumer"] for j in jobs),
            "任务 Job 超出审阅范围或还关联其他任务")
    if calibration:
        if jobs:
            require(len(jobs) == 1 and jobs[0]["action"] == "calibrate", "校准任务仅允许一个原始校准 Job")
            verify_calibration_outcome(store, db, task_id, state)
        else:
            cancelled = db.execute("""SELECT 1 FROM controls c JOIN events e ON e.task_id=c.task_id AND e.kind='control'
                AND e.data=c.payload WHERE c.task_id=? AND json_extract(c.payload,'$.action')='cancel'
                AND c.request_id=json_extract(c.payload,'$.request_id')""", (task_id,)).fetchone()
            submitted = db.execute("SELECT 1 FROM events WHERE task_id=? AND kind IN ('job_submitted','job_settled','job_start_failed')",
                                   (task_id,)).fetchone()
            require(state["status"] == "cancelled" and state.get("cancel_requested") is True and not state.get("outcome")
                    and not state.get("candidates") and cancelled and not submitted, "校准任务缺少提交前取消的原始记录")
    for receipt in receipts:
        check_stack_receipt(db, receipt, state, assets)
    return {"task_id": task_id, "status": state["status"], "revision": row["revision"], "root_session": root,
            **({"kind": "capacity_calibration", "calibration_job_id": jobs[0]["id"] if jobs else None,
                "calibration_settlement": "cleanup_confirmed" if (state.get("outcome") or {}).get("cleanup_confirmed") else "not_dispatched"}
               if calibration else {}),
            "server_id": plan["machine_id"], "model_asset": plan["model_asset"], "image_asset": plan["image_asset"],
            "proposal_id": approved["id"], "grant_id": grant["id"], "lease_status": "revoked" if grant["revoked"] else "expired",
            "approval_digest": approved["digest"], "lease_digest": digest(grant), "job_count": len(jobs),
            "task_digest": digest({"state": state, "jobs": [dict(j) for j in jobs]})}


def reviewed_consumers(db, proposal, record, closed_task, store, *, explicit=True):
    origins = registration_assets(db, proposal)
    ids = json.dumps(list(origins))
    stack = record.get("recipe") if proposal["kind"] == "stack" else None
    stack_id = stack["id"] if stack else None
    tables = {r[0] for r in db.execute("SELECT name FROM main.sqlite_master WHERE type='table'")}
    check_build_references(db, store.root, tables, origins)
    if "pd_tasks" in tables:
        pending = db.execute("""SELECT 1 FROM pd_tasks,json_each(pd_tasks.data,'$.plan.nodes') node
            WHERE json_extract(node.value,'$.model_asset') IN (SELECT value FROM json_each(?1))
               OR json_extract(node.value,'$.image_asset') IN (SELECT value FROM json_each(?1)) LIMIT 1""", (ids,)).fetchone()
        require(not pending, "资产仍被分布式任务引用")
    if "software_recipes" in tables:
        recipe = db.execute("""SELECT 1 FROM software_recipes WHERE json_extract(data,'$.model_asset_id')
            IN (SELECT value FROM json_each(?)) LIMIT 1""", (ids,)).fetchone()
        require(not recipe, "资产仍被软件构建配方引用")
    rows = db.execute("""SELECT id,request_id,state,plan,revision FROM tasks WHERE
        json_extract(plan,'$.model_asset') IN (SELECT value FROM json_each(?1))
        OR json_extract(plan,'$.image_asset') IN (SELECT value FROM json_each(?1)) ORDER BY id LIMIT 33""", (ids,)).fetchall()
    require(len(rows) <= 32, "关联任务超出单次审阅范围")
    if stack:
        lost = db.execute("""SELECT 1 FROM fleet_proposals p,json_each(p.data,'$.retirement.consumer_review.task_ids') r
            LEFT JOIN tasks t ON t.id=r.value WHERE json_extract(p.data,'$.payload.stack_id')=?
            AND json_extract(t.plan,'$.image_asset') IS NOT json_extract(p.data,'$.payload.asset_id') LIMIT 1""", (stack_id,)).fetchone()
        require(not lost, "兼容栈已归档镜像的任务归属发生变化")
    receipts = {}
    for receipt in record.get("runtime_receipts", []):
        receipts.setdefault(receipt["task_id"], []).append(receipt)
    require(receipts.keys() <= {row["id"] for row in rows}, "兼容栈运行证据还有其他任务使用")
    now = time.time()
    owner = proposal["root_session"]
    if not explicit:
        require(all(closed_task(db, row["id"], owner) for row in rows), "资产仍被未结算任务引用或已由其他实验使用")
    authorized = rows if explicit else [row for row in rows if json.loads(row["plan"]).get("authorization_id")]
    require(all(json.loads(row["plan"]).get("kind") != "capacity_calibration" or json.loads(row["plan"]).get("authorization_id")
                for row in rows), "校准任务缺少原始审批")
    require(not authorized or {"resource_proposals", "resource_grants", "resource_observations"} <= tables, "任务缺少资源审批记录")
    tasks = [task_summary(store, db, row, origins, stack, receipts.get(row["id"], []), closed_task, now) for row in authorized]
    task_ids = {row["id"] for row in rows}
    checked = {(t["proposal_id"], t["root_session"], t["task_id"], t["grant_id"]) for t in tasks}
    verified_tasks = {t["task_id"] for t in tasks}
    grants = {t["grant_id"] for t in tasks}
    if "resource_proposals" in tables:
        reviews = db.execute("""SELECT id,root_session,json_extract(data,'$.status') status,
            json_extract(data,'$.task_id') task_id,json_extract(data,'$.grant_id') grant_id,
            json_extract(data,'$.review_expires_at') expires_at FROM resource_proposals WHERE
            json_extract(data,'$.plan.model_asset') IN (SELECT value FROM json_each(?1))
            OR json_extract(data,'$.plan.image_asset') IN (SELECT value FROM json_each(?1))
            OR json_extract(data,'$.assets.model.id') IN (SELECT value FROM json_each(?1))
            OR json_extract(data,'$.assets.image.id') IN (SELECT value FROM json_each(?1))
            OR json_extract(data,'$.assets.image.stack_recipe.id')=?2""", (ids, stack_id))
        for row in reviews:
            if not row["task_id"] and not row["grant_id"] and (
                row["status"] == "denied" or row["status"] in {"pending", "approved"} and type(row["expires_at"]) in (float, int)
                and 0 < row["expires_at"] < now
            ):
                require("resource_grants" not in tables or not db.execute(
                    "SELECT 1 FROM resource_grants WHERE proposal_id=?", (row["id"],)).fetchone(), "未激活的方案仍关联授权")
                continue
            require(row["status"] == "activated" and row["task_id"] in task_ids and "resource_grants" in tables,
                    "资产仍有资源审批或已由其他实验使用")
            if explicit or row["task_id"] in verified_tasks:
                require((row["id"], row["root_session"], row["task_id"], row["grant_id"]) in checked,
                        "资产还关联未结算或其他来源的资源审批")
            else:
                bound = db.execute("SELECT id,data FROM resource_grants WHERE task_id=? AND proposal_id=?",
                                   (row["task_id"], row["id"])).fetchone()
                require(row["root_session"] == owner and bound and row["grant_id"] in (None, bound["id"]),
                        "资产仍有资源审批或已由其他实验使用")
                lease = json.loads(bound["data"])
                require(lease.get("revoked") is True or lease.get("revoked") is False and lease["expires_at"] <= now,
                        "实验的任务授权仍然有效")
                grants.add(bound["id"])
    if not explicit:
        if "resource_grants" in tables:
            stored = {row[0] for row in db.execute("""SELECT id FROM resource_grants WHERE task_id IN
                (SELECT value FROM json_each(?))""", (json.dumps(sorted(task_ids)),))}
            require(stored == grants, "任务仍关联无法核验来源的授权")
        return
    identity = stack_id if stack else proposal["payload"]["asset_id"]
    review = {"proposal_id": proposal["id"], "registration_id": identity, "kind": proposal["kind"],
              "expected_revision": 1, "expected_digest": proposal["digest"], "tasks": tasks}
    checksum = digest({"review": review, "runtime_receipts": record.get("runtime_receipts", [])})
    return {**review, "consumer_review": {"task_ids": [t["task_id"] for t in tasks], "digest": checksum}}
