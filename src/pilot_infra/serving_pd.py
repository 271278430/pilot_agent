import hashlib
import json
import math
import re
import time
import uuid

from .pd_site_probe import CONCURRENT_PROTOCOL, ONLINE_PROTOCOLS
from .store import digest


def registered(db, task_id):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='pd_tasks'").fetchone():
        return False
    found = db.execute("SELECT 1 FROM pd_tasks WHERE id=?", (task_id,)).fetchone()
    if found and db.execute("SELECT 1 FROM tasks WHERE id=?", (task_id,)).fetchone():
        raise ValueError("Ambiguous deployment task identity")
    return bool(found)


def snapshot(task):
    if task.get("execution_backend") == "vllm_ray_cuda_v1":
        from .serving_ray import snapshot as ray_snapshot

        return ray_snapshot(task)
    from .distributed_service import DistributedService

    plan, evidence = task["plan"], task.get("evidence")
    if (task["status"] != "running" or task.get("execution_backend") != "pd_site_v1" or task.get("restored")
            or plan.get("pd_online_serving") is not True or plan.get("pd_online_protocol") not in ONLINE_PROTOCOLS or plan.get("mode") != "sglang_pd"
            or plan.get("pd_transport") != "ssh_tcp" or (plan.get("pd_parallel") or {}).get("dp_size", 1) != 1
            or type(task.get("deadline")) not in (int, float) or not math.isfinite(task["deadline"])
            or time.time() >= task["deadline"] or not DistributedService.verified_evidence(task, evidence)):
        raise ValueError("Online PD requires an explicitly approved, accepted and unexpired running deployment")
    rows = task["review"]["scope"]["nodes"]
    nodes = DistributedService.launch_order(task)
    if (len(rows) != 2 or any(r.get("platform") != "musa" for r in rows)
            or not re.fullmatch("[a-f0-9]{64}", str(rows[0].get("model_digest")))
            or rows[0]["model_digest"] != rows[1].get("model_digest")
            or len(nodes[0]["gpu_ids"]) != len(nodes[1]["gpu_ids"])):
        raise ValueError("Online PD requires matching MUSA groups and immutable model weights")
    ids = evidence["site_generations"]
    return {"task_id": task["id"], "backend": "pd_site_v1", "run_id": task["run_id"], "candidate_id": task["run_id"],
            "launch_id": task["run_id"], "digest": task["review"]["digest"], "test_id": task["acceptance_probe_id"],
            "model": rows[0]["model_digest"], "machine_id": nodes[0]["server_id"], "gpus": sum(len(n["gpu_ids"]) for n in nodes),
            "allocated_nodes": [{k: n[k] for k in ("server_id", "role", "gpu_ids")} for n in nodes],
            "collection_digest": evidence["site_collection_sha256"], "max_output_tokens": plan["max_new_tokens"],
            "max_concurrency": plan["max_concurrency"], "deadline": task["deadline"],
            **({"pd_online_protocol": CONCURRENT_PROTOCOL} if plan["pd_online_protocol"] == CONCURRENT_PROTOCOL else {}),
            "site_generations": {"prefill": {"engine": ids["prefill"], "router": ids["router"]}, "decode": {"engine": ids["decode"]}}}


def validate_current(db, frozen):
    from .distributed_service import DistributedService

    if not registered(db, frozen["task_id"]):
        raise ValueError("Original PD deployment is unavailable")
    row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (frozen["task_id"],)).fetchone()
    if not row:
        raise ValueError("Original PD deployment is unavailable")
    task = json.loads(row[0])
    locks = sorted(r[0] for r in db.execute("SELECT resource FROM locks WHERE task_id=?", (task["id"],)))
    if snapshot(task) != frozen or locks != DistributedService.resources(task):
        raise ValueError("PD generation, acceptance, lease or device reservations changed")
    return task


def check_node_authority(service, task):
    from .distributed_contracts import DistributedNode
    from .distributed_service import authority_for_node

    if not callable(getattr(service.adapter, "_binding", None)):
        raise ValueError("The registered PD site is unavailable")
    rows = {r["server_id"]: r for r in task["review"]["scope"]["nodes"]}
    for node in task["plan"]["nodes"]:
        row = rows[node["server_id"]]
        server, binding = service.adapter._binding(node, row)
        grant = authority_for_node(server, DistributedNode.model_validate(node))
        if (binding != row.get("pd_site_binding") or server["policy_revision"] != row["policy_revision"]
                or not grant["enabled"] or grant["mode"] != "review" or grant["missing_gpu_ids"]
                or grant["missing_operations"] or grant["missing_port_roles"] or grant["insufficient_limits"]):
            raise ValueError("Original PD site permission or resource grant changed")


class PDReplica:
    def __init__(self, distributed, task, frozen):
        self.service, self.task, self.frozen = distributed, task, frozen
        if not all(callable(getattr(distributed.adapter, method, None)) for method in ("online_identity", "online_generate", "online_attempt")):
            raise ValueError("The registered PD site does not support online inference")

    def authority(self):
        with self.service.store.db() as db:
            self.task = validate_current(db, self.frozen)
        check_node_authority(self.service, self.task)

    def identity(self):
        if self.service.adapter.online_identity(self.task) != self.frozen["site_generations"]:
            raise ValueError("The accepted PD generation changed")

    def generate(self, *args):
        return self.service.adapter.online_generate(self.task, *args)

    def collect_transfer(self, sid, rid, attempt, deadline):
        return self.service.adapter.online_transfer(self.task, sid, rid, attempt, deadline=deadline)

    def confirm_attempts(self, member):
        with self.service.store.db() as db:
            rows = db.execute("SELECT request_id,attempt_id,status,evidence FROM serving_requests WHERE service_id=? AND task_id=? "
                              "AND json_extract(evidence,'$.deployment.run_id')=? AND status IN ('unknown','failed','cancelled','expired') "
                              "AND json_extract(evidence,'$.pd_dispatch_intent')=1 "
                              "AND COALESCE(json_extract(evidence,'$.pd_attempt_settled'),0)=0 AND attempt_id IS NOT NULL",
                              (member["service_id"], member["task_id"], self.task["run_id"])).fetchall()
        for row in rows:
            result = self.service.adapter.online_attempt(self.task, member["service_id"], row["request_id"], row["attempt_id"])
            sample, prior = result.get("sample"), json.loads(row["evidence"])
            if result["status"] != "succeeded":
                return False
            before, text = prior.get("output_chars", 0), result.get("text")
            if (sample["completion_tokens"] > prior["max_tokens"] or sample["output_chars"] < before
                    or self.task["plan"].get("pd_online_protocol") in ONLINE_PROTOCOLS
                    and prior.get("pd_expected_protocol_sha256") != digest(sample.get("generation_protocol"))
                    or sample["output_chars"] == before and sample["output_sha256"] != prior.get("output_sha256")
                    or text is not None and before and hashlib.sha256(text[:before].encode()).hexdigest() != prior["output_sha256"]):
                return False
            settled = {k: sample[k] for k in ("output_sha256", "output_chars", "completion_tokens")}
            patch = {"pd_attempt_settled": True, "pd_settlement": settled}
            if "generation_protocol" in sample:
                patch["generation_protocol"] = sample["generation_protocol"]
            proof = (self.collect_transfer(member["service_id"], row["request_id"], row["attempt_id"], self.task["deadline"])
                     if "pd_transfer" in prior and callable(getattr(self.service.adapter, "online_transfer", None)) else None)
            with self.service.store.db() as db:
                if proof:
                    db.execute("BEGIN IMMEDIATE")
                    patch["pd_transfer"] = archive_online_transfer(db, self.task, member["service_id"], row["request_id"], row["attempt_id"], proof)
                db.execute("UPDATE serving_requests SET evidence=json_patch(evidence,?) "
                           "WHERE service_id=? AND request_id=? AND attempt_id=? AND status=?",
                           (json.dumps(patch), member["service_id"], row["request_id"], row["attempt_id"], row["status"]))
        return True


def _transfer_decision(value):
    if type(value) is dict:
        if value.get("status") == "verified" and type(value.get("verified_ranks")) is int and 1 <= value["verified_ranks"] <= 8:
            return {"status": "verified", "verified_ranks": value["verified_ranks"]}
        if value.get("status") == "unconfirmed" and type(value.get("reason")) is str and re.fullmatch("[a-z_]{1,54}", value["reason"]):
            return {"status": "unconfirmed", "reason": value["reason"]}
    return {"status": "unconfirmed", "reason": "observation_missing"}


def archive_online_transfer(db, task, service_id, request_id, attempt, proof):
    from .pd_site_collection import transfer_verification

    collection = proof["collection"]
    if ((collection["service_id"], collection["serving_request_id"], collection["request_id"]) != (service_id, request_id, attempt)
            or collection["run_id"] != task["run_id"] or collection["review_digest"] != task["review"]["digest"]
            or proof["collection_sha256"] != digest(collection)):
        raise ValueError("Online transfer archive differs from the original request")
    key = (service_id, request_id, attempt)
    earlier = db.execute("SELECT summary,collection FROM serving_pd_transfers WHERE service_id=? AND request_id=? AND attempt_id=?", key).fetchone()
    if earlier:
        old_index, old = json.loads(earlier[0]), json.loads(earlier[1])
        old_roles = {role for role in ("prefill", "decode") if old[role]["status"] == "collected"}
        new_roles = {role for role in ("prefill", "decode") if collection[role]["status"] == "collected"}
        if (digest(old) != old_index["collection_sha256"]
                or any(old[k] != collection[k] for k in ("service_id", "serving_request_id", "request_id", "run_id", "review_digest"))):
            raise ValueError("Stored online transfer binding or digest changed")
        if not new_roles - old_roles or any(old[role] != collection[role] for role in old_roles & new_roles):
            return old_index
        collection = {**collection, **{role: old[role] for role in old_roles}}
    index = {"attempt_id": attempt, "run_id": collection["run_id"], "collection_sha256": digest(collection),
             "decision": _transfer_decision(transfer_verification(task, collection, online_attempt=attempt))}
    if earlier:
        db.execute("UPDATE serving_pd_transfers SET summary=?,collection=? WHERE service_id=? AND request_id=? AND attempt_id=?",
                   (json.dumps(index), json.dumps(collection), *key))
        return index
    db.execute("INSERT INTO serving_pd_transfers VALUES(?,?,?,?,?)",
               (service_id, request_id, attempt, json.dumps(index), json.dumps(collection)))
    return index


def online_transfer_receipt(db, row, evidence, cache, details):
    from .pd_site_collection import transfer_verification

    missing = {"decision": {"status": "unconfirmed", "reason": "observation_missing"}}
    index = evidence.get("pd_transfer")
    dep = evidence.get("deployment") or {}
    if (type(index) is not dict or set(index) != {"decision", "attempt_id", "run_id", "collection_sha256"}
            or dep.get("backend") != "pd_site_v1" or index["attempt_id"] != row["attempt_id"] or index["run_id"] != dep.get("run_id")
            or type(index["collection_sha256"]) is not str or not re.fullmatch("[0-9a-f]{64}", index["collection_sha256"])):
        return missing
    if db is None:
        return {**index, "decision": _transfer_decision(index["decision"])}
    raw = db.execute("SELECT collection FROM serving_pd_transfers WHERE service_id=? AND request_id=? AND attempt_id=?",
                     (row["service_id"], row["request_id"], row["attempt_id"])).fetchone()
    try:
        collection = json.loads(raw[0]) if raw else None
        if (type(collection) is not dict or digest(collection) != index["collection_sha256"] or collection["run_id"] != dep["run_id"]
                or collection["review_digest"] != dep["digest"] or collection["service_id"] != row["service_id"]
                or collection["serving_request_id"] != row["request_id"] or collection["request_id"] != row["attempt_id"]):
            return missing
        key = ("online_pd_task", row["task_id"])
        if key not in cache:
            task = db.execute("SELECT data FROM pd_tasks WHERE id=?", (row["task_id"],)).fetchone()
            cache[key] = json.loads(task[0]) if task else None
        if not cache[key]:
            return missing
        decision = transfer_verification(cache[key], collection, online_attempt=row["attempt_id"])
        return {**index, "decision": decision if details else _transfer_decision(decision), **({"collection": collection} if details else {})}
    except (KeyError, TypeError, ValueError):
        return missing


def restored(task, frozen):
    from .distributed_recovery import node_restoration

    if (task.get("run_id") != frozen["run_id"] or (task.get("review") or {}).get("digest") != frozen["digest"]
            or task["status"] not in {"stopped", "failed"} or task.get("restored") is not True):
        return False
    receipts = task.get("cleanup_receipts") or {}
    if not isinstance(receipts, dict) or set(receipts) != {n["server_id"] for n in frozen["allocated_nodes"]}:
        return False
    for key, receipt in receipts.items():
        if (not isinstance(receipt, dict) or receipt.get("run_id") != frozen["run_id"] or receipt.get("task_id") != task["id"]
                or receipt.get("server_id") != key or receipt.get("review_digest") != frozen["digest"]
                or receipt.get("fenced") is not True or receipt.get("restored") is not True):
            return False
        node_restoration(task, key, receipt, required=frozen["backend"] == "pd_site_v1")
    return True


def retire(service, member, frozen):
    task = service.get(member["task_id"])
    if frozen["backend"] == "vllm_ray_cuda_v1":
        service = service.ray_service(task) or service
    if task.get("run_id") != frozen["run_id"] or (task.get("review") or {}).get("digest") != frozen["digest"]:
        raise ValueError("Cannot retire a different PD generation")
    if task["status"] not in {"stopped", "failed"}:
        ticket = uuid.uuid4().hex
        try:
            task = service._stop(task, failed=bool(task.get("error") or task.get("stop_failed")),
                                 recovering=task["status"] in {"starting", "stopping", "unknown"}, serving_member=(member["service_id"], ticket))
        finally:
            with service.store.db() as db:
                db.execute("UPDATE pd_tasks SET data=json_remove(data,'$.serving_stop_worker') WHERE id=? "
                           "AND json_extract(data,'$.serving_stop_worker.ticket')=?", (task["id"], ticket))
        if task["status"] in {"running", "stopping"}:
            return None
    if not restored(task, frozen):
        return False
    with service.store.db() as db:
        return db.execute("SELECT 1 FROM locks WHERE task_id=?", (task["id"],)).fetchone() is None
