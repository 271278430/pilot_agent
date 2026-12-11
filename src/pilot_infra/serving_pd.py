import hashlib
import json
import math
import re
import time
import uuid

from .pd_site_probe import ONLINE_PROTOCOL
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
            or plan.get("pd_online_serving") is not True or plan.get("pd_online_protocol") != ONLINE_PROTOCOL or plan.get("mode") != "sglang_pd"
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
                    or self.task["plan"].get("pd_online_protocol") == ONLINE_PROTOCOL
                    and prior.get("pd_expected_protocol_sha256") != digest(sample.get("generation_protocol"))
                    or sample["output_chars"] == before and sample["output_sha256"] != prior.get("output_sha256")
                    or text is not None and before and hashlib.sha256(text[:before].encode()).hexdigest() != prior["output_sha256"]):
                return False
            settled = {k: sample[k] for k in ("output_sha256", "output_chars", "completion_tokens")}
            patch = {"pd_attempt_settled": True, "pd_settlement": settled}
            if "generation_protocol" in sample:
                patch["generation_protocol"] = sample["generation_protocol"]
            with self.service.store.db() as db:
                db.execute("UPDATE serving_requests SET evidence=json_patch(evidence,?) "
                           "WHERE service_id=? AND request_id=? AND attempt_id=? AND status=?",
                           (json.dumps(patch), member["service_id"], row["request_id"], row["attempt_id"], row["status"]))
        return True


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
