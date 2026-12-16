import json
import math
import os
import re

from repopilot.environment import process_running, process_start_id

from . import serving_pd, serving_ray
from .pd_site_probe import CONCURRENT_PROTOCOL, ONLINE_PROTOCOLS
from .ray_online import CHAT, TEXT
from .store import digest


def freeze(task, now):
    from .distributed_service import DistributedService

    review = task.get("review") or {}
    plan, scope = task["plan"], review.get("scope") or {}
    at = review.get("created_at")
    if (task["status"] != "draft" or task.get("run_id")
            or not scope or digest(scope) != review.get("digest") or scope.get("plan_digest") != digest(plan)
            or task["plan_digest"] != scope["plan_digest"]
            or type(at) not in (float, int) or not math.isfinite(at) or not at <= now < at + plan["duration_seconds"]):
        raise ValueError("A current two-site review of an unstarted online standby is required")
    rows, nodes = scope.get("nodes") or [], DistributedService.launch_order(task)
    if (len(rows) != 2 or {n["server_id"] for n in rows} != {n["server_id"] for n in nodes}
            or not re.fullmatch("[a-f0-9]{64}", str(rows[0].get("model_digest")))
            or rows[0]["model_digest"] != rows[1].get("model_digest")):
        raise ValueError("Both reviewed standby sites must serve matching immutable model weights")
    input_settings = {}
    if plan["mode"] == "vllm_ray":
        backend = serving_ray.BACKEND
        protocol = plan.get("ray_online_protocol", TEXT)
        if protocol == CHAT:
            input_settings["input_protocol"] = "openai_chat_messages_v1"
        if (not plan.get("ray_site") or plan.get("ray_online_serving") is not True or protocol not in (CHAT, TEXT)
                or any(len(n["gpu_ids"]) != 1 for n in nodes)
                or any(r.get("platform") != "cuda" or (r.get("ray_site_binding") or {}).get("online_protocol") != protocol for r in rows)):
            raise ValueError("Ray standby requires both reviewed CUDA ranks and an approved online protocol")
    else:
        backend = "pd_site_v1"
        if (plan["mode"] != "sglang_pd" or plan.get("pd_online_serving") is not True or plan.get("pd_online_protocol") not in ONLINE_PROTOCOLS
                or plan.get("pd_transport") != "ssh_tcp" or scope.get("auxiliary_transport") != "tcp"
                or (plan.get("pd_parallel") or {}).get("dp_size", 1) != 1 or len(nodes[0]["gpu_ids"]) != len(nodes[1]["gpu_ids"])
                or not all(n.get("pd_site_binding") and n.get("platform") == "musa" for n in rows)):
            raise ValueError("PD standby requires a reviewed online SSH/TCP topology with matching device groups")
        if plan.get("pd_online_protocol") == CONCURRENT_PROTOCOL:
            input_settings["pd_online_protocol"] = CONCURRENT_PROTOCOL
    return {"backend": backend, "task_id": task["id"], "candidate_id": task["id"], "digest": review["digest"],
            **input_settings,
            "standby_review_revision": task["review_revision"], "deadline": at + plan["duration_seconds"],
            "model": rows[0]["model_digest"], "machine_id": nodes[0]["server_id"], "gpus": sum(len(n["gpu_ids"]) for n in nodes),
            "allocated_nodes": [{k: n[k] for k in ("server_id", "role", "gpu_ids")} for n in nodes],
            "max_output_tokens": plan["max_new_tokens"], "max_concurrency": plan["max_concurrency"]}


def approval_pin(service_id, revision, frozen):
    return digest([service_id, revision, frozen])


def validate_draft(db, frozen, now):
    from .distributed_service import DistributedService

    row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (frozen["task_id"],)).fetchone()
    task = json.loads(row[0]) if row else None
    if not task or freeze(task, now) != {k: v for k, v in frozen.items() if k != "standby_pin"}:
        raise ValueError("The reviewed standby changed")
    resources = DistributedService.resources(task)
    if any(db.execute("SELECT 1 FROM locks WHERE resource=?", (key,)).fetchone() for key in resources):
        raise ValueError("The reviewed standby devices or ports are occupied")
    return task


def target(control, query, session_id):
    from .serving_replicas import input_protocol

    service = control.replicas.distributed
    with service.store.db() as db:
        db.execute("BEGIN")
        group = control.group(db, query.service_id)
        members = [m for m in control.members(db, query.service_id) if m["phase"] != "released"]
        if session_id and any(control.task_scope(t)["session_id"] != session_id for t in {query.task_id, *(m["task_id"] for m in members)}):
            raise ValueError("The standby and service must belong to the selected Session")
        row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (query.task_id,)).fetchone()
        if not row:
            raise ValueError("Unknown standby draft")
        task = json.loads(row[0])
        cold = freeze(task, service.clock())
        validate_draft(db, cold, service.clock())
        policy = json.loads(group["policy"])
        active = [json.loads(m["snapshot"]) for m in members if m["role"] != "standby" or m["phase"] != "cold"]
        baseline = [json.loads(m["snapshot"]) for m in members if m["phase"] == "ready" and m["role"] == "baseline"]
        if (group["revision"] != query.expected_revision or group["lifecycle"] != "active"
                or json.loads(group["release"]).get("state") in {"active", "retained"}
                or not any(b["model"] == cold["model"] and input_protocol(b) == input_protocol(cold)
                           and b.get("deadline", math.inf) > service.clock() for b in baseline)
                or control.infra.store.online_member(db, query.task_id) or len(active) >= policy["max_replicas"]
                or sum(s["gpus"] for s in active) + cold["gpus"] > policy["max_gpus"]):
            raise ValueError("The service revision, model or spare capacity no longer matches the standby")
    if cold["backend"] == serving_ray.BACKEND:
        adapter = (service.ray_service(task) or service).adapter
        for node in task["plan"]["nodes"]:
            row = next(r for r in task["review"]["scope"]["nodes"] if r["server_id"] == node["server_id"])
            adapter.online_authority(node, row)
            if adapter.observe_binding(task["plan"], node, row) != row["ray_site_binding"]:
                raise ValueError("The reviewed standby changed")
    else:
        serving_pd.check_node_authority(service, task)
    return {"service_id": query.service_id, "revision": query.expected_revision, "model_digest": cold["model"], "input_protocol": input_protocol(cold),
            "standby_pin": approval_pin(query.service_id, query.expected_revision, cold),
            "backend": cold["backend"], "review_digest": cold["digest"],
            **{k: cold[k] for k in ("task_id", "deadline", "allocated_nodes", "max_concurrency", "max_output_tokens")}}


def claim(db, task, service_id, now):
    row = db.execute("SELECT * FROM serving_members WHERE task_id=? AND phase!='released'", (task["id"],)).fetchone()
    if not row:
        raise ValueError("Standby enrollment was removed")
    frozen = json.loads(row["snapshot"])
    if (row["service_id"] != service_id or row["phase"] != "cold" or row["role"] != "baseline"
            or not db.execute("SELECT 1 FROM serving_services WHERE service_id=? AND lifecycle='active'", (service_id,)).fetchone()):
        raise ValueError("The approved standby is no longer selected")
    validate_draft(db, frozen, now)
    return frozen


def bind_start(db, task, service_id, cold, now):
    frozen = {**cold, "run_id": task["run_id"], "launch_id": task["run_id"], "candidate_id": task["run_id"]}
    task["serving_start_worker"] = {"pid": os.getpid(), "start": process_start_id(os.getpid())}
    db.execute("UPDATE serving_members SET phase='launching',activated=?,snapshot=? WHERE service_id=? AND task_id=?",
               (now, json.dumps(frozen), service_id, task["id"]))


def selected(db, task):
    return bool(db.execute("SELECT 1 FROM serving_members m JOIN serving_services s USING(service_id) "
                           "WHERE m.task_id=? AND m.phase='launching' AND m.role='baseline' AND s.lifecycle='active' "
                           "AND json_extract(m.snapshot,'$.run_id')=?", (task["id"], task["run_id"])).fetchone())


def step(control, member, frozen):
    service, tid = control.replicas.distributed, member["task_id"]
    role, phase = member["role"], member["phase"]
    if not frozen.get("run_id"):
        if role == "drain" or service.clock() >= frozen["deadline"]:
            expired = "ray_standby_expired" if frozen["backend"] == serving_ray.BACKEND else "pd_standby_expired"
            control.update_member(member, phase="released", reason=expired if role != "drain" else None)
        elif role == "baseline":
            try:
                service.start(tid, frozen["digest"], standby_service=member["service_id"])
            except (ValueError, OSError, RuntimeError):
                control.update_member(member, phase="released", reason="cold_start_denied")
        return
    task = service.get(tid)
    if task.get("run_id") != frozen["run_id"] or (task.get("review") or {}).get("digest") != frozen["digest"]:
        control.update_member(member, phase="uncertain", reason="original_generation_unconfirmed")
        return
    if role == "drain" or phase == "cleanup" or service.clock() >= frozen["deadline"]:
        if role != "drain" and phase != "cleanup":
            control.update_member(member, phase="cleanup", reason="ray_lease_expired" if frozen["backend"] == serving_ray.BACKEND else "pd_lease_expired")
            return
        try:
            confirmed = serving_pd.retire(service, member, frozen)
        except (ValueError, OSError, RuntimeError):
            confirmed = False
        if confirmed is not None:
            control.update_member(member, phase="released" if confirmed else "cleanup", reason=member["reason"] if confirmed else "stop_unconfirmed")
    elif task["status"] == "running":
        try:
            ready = control.replicas.freeze(tid)
            if ready["run_id"] != frozen["run_id"] or ready["digest"] != frozen["digest"] or ready["deadline"] != frozen["deadline"]:
                raise ValueError("Standby acceptance belongs to another run")
            control.update_member(member, phase="ready", snapshot=ready)
        except (ValueError, OSError, RuntimeError):
            control.update_member(member, phase="cleanup", reason="acceptance_failed")
    elif task["status"] != "starting" or not process_running((worker := task.get("serving_start_worker") or {}).get("pid", 0), worker.get("start")):
        control.update_member(member, phase="cleanup", reason="cold_start_unconfirmed")
