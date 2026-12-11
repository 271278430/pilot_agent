import json
import math
import re
import time

from .inference_stream import matches_protocol, valid_serving_sample
from .ray_online import (
    CHAT,
    TERMINAL_STATUS,
    TEXT,
    engine_request_id,
    generation_protocol,
    request_body,
)
from .store import digest

BACKEND = "vllm_ray_cuda_v1"


def chat_request_proof(model, attempt, prompt, limit):
    return generation_protocol(request_body(model, attempt, prompt, limit, CHAT))


def snapshot(task):
    from .distributed_service import DistributedService, current_review_material

    plan, review, evidence = task["plan"], task.get("review") or {}, task.get("evidence")
    if (task.get("execution_backend") != BACKEND or plan.get("ray_online_serving") is not True or not plan.get("ray_site")
            or plan["mode"] != "vllm_ray" or task["status"] != "running" or task.get("restored")
            or type(task.get("deadline")) not in (int, float) or not math.isfinite(task["deadline"]) or time.time() >= task["deadline"]
            or not DistributedService.verified_evidence(task, evidence)
            or review["scope"]["commands_digest"] != digest(current_review_material(plan))):
        raise ValueError("Online Ray requires the accepted and unexpired reviewed two-node CUDA deployment")
    protocol = plan.get("ray_online_protocol", TEXT)
    rows = review["scope"]["nodes"]
    nodes = sorted(plan["nodes"], key=lambda n: n["role"] != "head")
    if (len(rows) != 2 or {r["role"] for r in rows} != {"head", "worker"} or len({r["model_digest"] for r in rows}) != 1
            or any(r.get("platform") != "cuda" or (r.get("ray_site_binding") or {}).get("online_protocol") != protocol for r in rows)
            or any(len(n["gpu_ids"]) != 1 for n in nodes)):
        raise ValueError("Online Ray requires matching immutable weights and both reviewed rank identities")
    return {"task_id": task["id"], "backend": BACKEND, "run_id": task["run_id"], "candidate_id": task["run_id"],
            "launch_id": task["run_id"], "digest": review["digest"], "test_id": task["acceptance_probe_id"],
            "model": rows[0]["model_digest"], "machine_id": nodes[0]["server_id"], "gpus": 2, "deadline": task["deadline"],
            **({"input_protocol": "openai_chat_messages_v1"} if protocol == CHAT else {}),
            "allocated_nodes": [{k: n[k] for k in ("server_id", "role", "gpu_ids")} for n in nodes],
            "max_output_tokens": plan["max_new_tokens"], "max_concurrency": plan["max_concurrency"], "acceptance_sha256": digest(evidence)}


class RayReplica:
    def __init__(self, service, frozen):
        self.service, self.frozen = service, frozen
        self.call_deadline = None

    def authority(self):
        from .serving_pd import validate_current

        with self.service.store.db() as db:
            self.task = validate_current(db, self.frozen)
        self.adapter = (self.service.ray_service(self.task) or self.service).adapter
        if not callable(getattr(self.adapter, "call", None)):
            raise ValueError("Original Ray site is unavailable")
        self.nodes = self.task["plan"]["nodes"]
        self.head = next(n for n in self.nodes if n["role"] == "head")
        for node in self.nodes:
            row = next(r for r in self.task["review"]["scope"]["nodes"] if r["server_id"] == node["server_id"])
            self.adapter._binding(self.task, node)
            self.adapter.online_authority(node, row)

    def identity(self):
        for node in self.nodes:
            expected = self.worker(node)
            if self.adapter.call(self.task, node, "collect", call_deadline=self.call_deadline) != [expected]:
                raise ValueError("Original Ray worker, CUDA device or container generation changed")

    def worker(self, node):
        return next(row for row in self.task["evidence"]["ray"]["workers"] if row["server_id"] == node["server_id"])

    def call(self, node, action, key):
        deadline = time.time() + (3 if action in {"cancel", "disarm"} else 8)
        if action not in {"cancel", "disarm"}:
            deadline = min(deadline, self.call_deadline or self.task["deadline"])
        return self.adapter.call(self.task, node, "online_" + action, expected_container=self.task["ray_containers"][node["server_id"]],
                                 request=key, call_deadline=deadline)

    def ranks(self, key, *, finished_for=None):
        receipts = []
        for node in self.nodes:
            row = self.call(node, "finished" if finished_for else "forward", key)
            original = self.worker(node)
            stable = original.keys() - {"event", "request_id", "engine_request_id", "scheduled_tokens", "completed_at_ns"}
            detail = "wire_sha256" if finished_for else "scheduled_tokens"
            if (type(row) is not dict or row.keys() != stable | {"event", "request_id", "engine_request_id", "completed_at_ns", detail}
                    or any(type(row[k]) is not type(original[k]) or row[k] != original[k] for k in stable)
                    or row.get("request_id") != key["attempt"] or row.get("engine_request_id") != engine_request_id(self.task["plan"].get("ray_online_protocol", TEXT), key["attempt"])
                    or type(row.get("completed_at_ns")) is not int or row["completed_at_ns"] <= 0
                    or row["event"] != ("request_finished" if finished_for else "model_forward")
                    or finished_for and row[detail] != finished_for
                    or not finished_for and (type(row[detail]) is not int or row[detail] <= 0)):
                raise ValueError("Ray attempt lacks matching evidence from both original workers")
            receipts.append({**{k: row[k] for k in ("server_id", "rank", "gpu_id", "bundle_index", detail,
                                                   "engine_request_id", "completed_at_ns")}, "sha256": digest(row)})
        return receipts

    def release(self, key):
        for node in self.nodes:
            if self.call(node, "release", key) != {"released": True}:
                raise ValueError("Ray site did not settle the original request")

    def generate(self, request, attempt, deadline, cancelled, progress, received):
        deadline = min(deadline, self.task["deadline"])
        self.call_deadline = deadline
        if (not re.fullmatch("[a-f0-9]{32}", attempt) or not 0 < deadline - time.time() <= 300
                or not 0 < len(request.prompt.encode()) <= 65536 or not 1 <= request.max_tokens <= self.frozen["max_output_tokens"]):
            raise ValueError("Ray request exceeds its reviewed budget")
        self.identity()
        key = {"service_id": request.service_id, "request_id": request.request_id, "attempt": attempt}
        plan = self.task["plan"]
        proof = generation_protocol(request_body(plan["served_model_name"], attempt, request.prompt, request.max_tokens, plan.get("ray_online_protocol", TEXT)))
        arm = {**key, "max_tokens": request.max_tokens, "deadline": deadline, "wire_sha256": proof["wire_sha256"]}
        armed = []
        try:
            for node in self.nodes:
                if cancelled() or time.time() >= deadline:
                    raise InterruptedError("Ray request cancelled before registration")
                armed.append(node)
                if self.call(node, "arm", arm) != {"armed": True}:
                    raise ValueError("Both original Ray ranks must accept the request")
            self.authority()
            if cancelled() or time.time() >= deadline:
                raise InterruptedError("Ray request cancelled before dispatch")
            progress({"identity_before_send": True, "ray_dispatch_intent": True, "ray_expected_protocol_sha256": digest(proof)})
        except Exception:
            for node in armed:
                try:
                    self.call(node, "disarm", key)
                except (ValueError, OSError, RuntimeError):
                    pass
            raise
        previous, first, success = "", None, False
        refresh = time.monotonic() + 3
        try:
            try:
                self.call(self.head, "generate", {**key, "prompt": request.prompt})
            except (ValueError, OSError, RuntimeError):
                pass
            while time.time() < deadline and not cancelled():
                if time.monotonic() >= refresh:
                    self.identity()
                    refresh = time.monotonic() + 3
                receipt = self.call(self.head, "poll", key)
                if type(receipt) is not dict or receipt.get("status") not in {"running", "succeeded"}:
                    raise ValueError("Original Ray stream did not complete")
                if "sample" in receipt:
                    sample, text = receipt["sample"], receipt.get("text")
                    if (type(text) is not str or not text.startswith(previous) or not valid_serving_sample(sample, text, request.max_tokens)
                            or not matches_protocol(sample.get("generation_protocol"), proof)):
                        raise ValueError("Ray stream or protocol differs from the approved request")
                    previous = text
                    if text and first is None:
                        first = time.perf_counter()
                    sample = {**sample, "router_ttft_ms": (first - received) * 1000 if first is not None else None}
                    progress(sample)
                if receipt["status"] == "succeeded":
                    if not valid_serving_sample(receipt.get("sample"), previous, request.max_tokens, complete=True):
                        raise ValueError("Missing Ray completion accounting")
                    ranks = self.ranks(key)
                    self.identity()
                    if cancelled() or time.time() >= deadline:
                        raise InterruptedError("Original Ray authorization expired")
                    self.release(key)
                    success = True
                    return previous, {**sample, "ray_workers": ranks}
                time.sleep(min(.15, max(0, deadline - time.time())))
            raise InterruptedError("Original Ray request cancelled or expired")
        finally:
            if not success:
                try:
                    self.call(self.head, "cancel", key)
                except (ValueError, OSError, RuntimeError):
                    pass

    def confirm_attempts(self, member):
        with self.service.store.db() as db:
            rows = db.execute("SELECT request_id,attempt_id,status,cancel,evidence FROM serving_requests WHERE service_id=? AND task_id=? "
                              "AND json_extract(evidence,'$.deployment.run_id')=? AND status IN ('unknown','failed','expired','cancelled') "
                              "AND json_extract(evidence,'$.ray_dispatch_intent')=1 AND COALESCE(json_extract(evidence,'$.ray_attempt_settled'),0)=0",
                              (member["service_id"], member["task_id"], self.task["run_id"])).fetchall()
        confirmed = True
        for row in rows:
            key = {"request_id": row["request_id"], "service_id": member["service_id"], "attempt": row["attempt_id"]}
            try:
                patch, status = self.confirm_one(key, row)
            except (ValueError, OSError, RuntimeError, LookupError, TypeError):
                confirmed = False
                continue
            with self.service.store.db() as db:
                db.execute("UPDATE serving_requests SET evidence=json_patch(evidence,?),status=? WHERE service_id=? AND request_id=? AND attempt_id=? AND status=?",
                           (json.dumps(patch), status, member["service_id"], row["request_id"], row["attempt_id"], row["status"]))
        return confirmed

    def confirm_one(self, key, row):
        prior, status = json.loads(row["evidence"]), row["status"]
        count = prior.get("output_chars", 0)
        challenge = {"prefix_chars": count, "prefix_sha256": prior["output_sha256"]} if count else {}
        receipt = self.call(self.head, "read", {**key, **challenge})
        if type(receipt) is not dict:
            raise ValueError("Original Ray receipt is unavailable")
        sample, event = receipt.get("sample"), receipt.get("terminal_event")
        success = receipt.get("status") == "succeeded"
        if (success and event is not None
                or not success and (event not in TERMINAL_STATUS or receipt["status"] != TERMINAL_STATUS[event] or event == "client_cancelled" and not row["cancel"])
                or not valid_serving_sample(sample, None, prior["max_tokens"], complete=success)
                or digest(sample.get("generation_protocol")) != prior.get("ray_expected_protocol_sha256")
                or sample["output_chars"] < count or count and receipt.get("prefix_verified") is not True
                or sample["output_chars"] == prior.get("output_chars") and sample["output_sha256"] != prior.get("output_sha256")):
            raise ValueError("Original Ray receipt cannot settle this request")
        proof = sample["generation_protocol"]
        patch = {"ray_attempt_settled": True, "generation_protocol": proof}
        if success:
            patch.update(ray_workers=self.ranks(key), ray_settlement={k: sample[k] for k in ("output_chars", "output_sha256", "completion_tokens")})
            self.release(key)
        else:
            ranks = self.ranks(key, finished_for=proof["wire_sha256"])
            for node, rank in zip(self.nodes, ranks, strict=True):
                release = {**key, "terminal_event": event, "wire_sha256": proof["wire_sha256"], "finished_at_ns": rank["completed_at_ns"]}
                if self.call(node, "release_terminal", release) != {"released": True}:
                    raise ValueError("Ray worker did not confirm settlement")
            patch.update(ray_finished_workers=ranks, ray_settlement={"status": receipt["status"], "terminal_event": event})
            if status == "unknown":
                status = receipt["status"]
        return patch, status
