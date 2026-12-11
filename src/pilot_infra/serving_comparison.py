import hashlib
import json
import math
import os
import re
import time
from typing import Annotated

from pydantic import Field, model_validator

from repopilot.environment import process_running, process_start_id

from . import pd_site_probe, serving_transport
from .inference_http import chat_payload
from .inference_stream import matches_protocol
from .remote_engine import timing_origin
from .serving_control import Contract, Generate, ServiceID, View
from .serving_replicas import acceptance_bytes, input_protocol
from .store import digest

SIDES = ("single", "pd")
BACKENDS = {"single": None, "pd": "pd_site_v1", "ray": "vllm_ray_cuda_v1"}
FIRST_CONTENT_SCOPE = "host_first_nonempty_progress"
SAMPLE_FIELDS = {"status": str, "attempt_id": str, "prompt_tokens": int, "completion_tokens": int,
                 "finish_reason": str, "quality_passed": bool}
WORKLOAD_FIELDS = ("prompt_sha256", "expected_sha256", "max_tokens", "timeout_seconds")
RANK_FIELDS = ("server_id", "rank", "gpu_id", "bundle_index")


class Selection(Contract):
    comparison_id: Annotated[str, Field(pattern=r"^[a-f0-9]{32}$")]


class Prepare(Selection):
    single_service_id: ServiceID
    single_revision: int = Field(ge=1)
    pd_service_id: ServiceID
    pd_revision: int = Field(ge=1)
    ray_service_id: ServiceID | None = None
    ray_revision: int | None = Field(default=None, ge=1)
    prompt: str = Field(min_length=1, max_length=2048)
    expected_output: str = Field(min_length=1, max_length=2048)
    max_tokens: int = Field(ge=1, le=128)
    timeout_seconds: int = Field(default=10, ge=1, le=20)
    first_content_slo_ms: int | None = Field(default=None, ge=1, le=20000)

    @model_validator(mode="after")
    def selected_services(self):
        if (self.ray_service_id is None) != (self.ray_revision is None):
            raise ValueError("Select both the Ray service and its revision")
        services = self.services()
        if len(set(services.values())) != len(services):
            raise ValueError("Select distinct services for each topology")
        if self.first_content_slo_ms is not None and self.first_content_slo_ms > self.timeout_seconds * 1000:
            raise ValueError("The first-content target exceeds the request timeout")
        return self

    def services(self):
        return {side: sid for side in BACKENDS if (sid := getattr(self, side + "_service_id")) is not None}


class Step(Selection):
    step: int = Field(ge=0, lt=3 * len(BACKENDS))


def sha(text):
    return hashlib.sha256(text.encode()).hexdigest()


def stored_json(value, kind):
    try:
        parsed = json.loads(value)
        return parsed if type(parsed) is kind else None
    except (TypeError, ValueError):
        return None


def finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def step_order(pins):
    sides = (*SIDES, "ray") if "ray" in pins else SIDES
    return sides + sides + sides[::-1]


def definition_sha(key, fingerprint, pins, workload):
    fields = {k: workload[k] for k in (*WORKLOAD_FIELDS, "client_sha256")}
    fields.update({k: workload[k] for k in ("first_content_scope", "first_content_slo_ms") if k in workload})
    return digest([key, fingerprint, pins, fields, step_order(pins)])


def read_definition(saved):
    try:
        pins, workload = json.loads(saved["pins"]), json.loads(saved["workload"])
        if (type(pins) is dict and set(pins) in (set(SIDES), set(BACKENDS)) and type(workload) is dict
                and workload.get("first_content_scope", FIRST_CONTENT_SCOPE) == FIRST_CONTENT_SCOPE
                and ("ray" not in pins or "first_content_scope" in workload)
                and ("first_content_slo_ms" not in workload or "first_content_scope" in workload
                     and type(workload.get("timeout_seconds")) is int and 1 <= workload["timeout_seconds"] <= 20
                     and type(workload["first_content_slo_ms"]) is int
                     and 1 <= workload["first_content_slo_ms"] <= workload["timeout_seconds"] * 1000)
                and workload.get("definition_sha256") == definition_sha(saved["id"], saved["fingerprint"], pins, workload)):
            return pins, workload
    except (KeyError, TypeError, ValueError):
        pass


def inputs_match(saved, pins, workload):
    try:
        if saved["inputs"] is None:
            return True
        values = json.loads(saved["inputs"])
        if type(values) is not list or len(values) != 2 or any(type(v) is not str for v in values):
            return False
        prompt, expected = values
        selection = {s + "_" + k: p[k] for s, p in pins.items() for k in ("service_id", "revision")}
        spec = Prepare(comparison_id=saved["id"], **selection, prompt=prompt, expected_output=expected,
                       max_tokens=workload["max_tokens"], timeout_seconds=workload["timeout_seconds"],
                       first_content_slo_ms=workload.get("first_content_slo_ms"))
        return (digest(spec.model_dump(exclude_none=True)) == saved["fingerprint"] and sha(prompt) == workload["prompt_sha256"]
                and sha(expected) == workload["expected_sha256"])
    except (KeyError, TypeError, ValueError):
        return False


def damaged_report(key):
    return {"comparison_id": key, "status": "incomplete", "reason": "receipt_changed", "next_step": None, "rows": [],
            "services": {s: {"service_id": None} for s in SIDES}, "other_requests": dict.fromkeys(SIDES),
            "summary": {s: dict.fromkeys(("attempted", "successful", "elapsed_ms_mean")) for s in SIDES}}


def ready_baseline(control, db, group):
    ready = [m for m in control.members(db, group["service_id"]) if m["role"] == "baseline" and m["phase"] == "ready"]
    if len(ready) == 1 and group["lifecycle"] == "active" and json.loads(group["release"]).get("state") not in {"active", "retained"}:
        return json.loads(ready[0]["snapshot"])


def matches_route(control, db, group, pin):
    frozen = ready_baseline(control, db, group)
    if not frozen or group["revision"] != pin["revision"] or frozen.get("task_id") != pin["task_id"]:
        return False
    if pin.get("chat_generation") and "chat_generation" not in frozen:
        frozen["chat_generation"] = pin["chat_generation"]
    return digest(frozen) == pin["snapshot_sha256"]


def request_proof(side, pin, request, attempt):
    if side == "ray":
        from .serving_ray import chat_request_proof

        return chat_request_proof(pin["alias"], attempt, request.prompt, request.max_tokens)
    if side == "pd":
        body = pd_site_probe.generation_body(pin["alias"], attempt, request.prompt, request.max_tokens, stream=True)
        return pd_site_probe.generation_protocol(body, pd_site_probe.encode_generation(body))
    chat = pin["chat_generation"]
    body = chat_payload(pin["alias"], pin["serving"], chat["adapter_options"], request.prompt, limit=request.max_tokens)
    body.update(stream=True, user=attempt)
    encoded = json.dumps(body, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
    return serving_transport.generation_protocol(body, encoded, request.max_tokens, chat["adapter_sha256"])


def ray_rank_bindings(rows):
    return sorted(({k: row[k] for k in RANK_FIELDS} for row in rows), key=lambda row: row["rank"])


def matching_ray_ranks(rows, pin, attempt):
    try:
        return (type(rows) is list and len(rows) == 2 and digest(ray_rank_bindings(rows)) == digest(pin["ray_ranks"])
                and all(type(r["scheduled_tokens"]) is int and r["scheduled_tokens"] > 0
                        and type(r["completed_at_ns"]) is int and r["completed_at_ns"] > 0
                        and r["engine_request_id"] == "chatcmpl-" + attempt
                        and re.fullmatch("[0-9a-f]{64}", r["sha256"]) for r in rows))
    except (KeyError, TypeError, ValueError):
        return False


class ServingComparison:
    def __init__(self, control):
        self.control, self.store = control, control.infra.store
        with self.store.db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS serving_comparisons(id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL,
                    pins TEXT NOT NULL, workload TEXT NOT NULL, inputs TEXT, outcome TEXT);
                CREATE TABLE IF NOT EXISTS serving_comparison_steps(comparison_id TEXT NOT NULL, step INTEGER NOT NULL,
                    request_id TEXT NOT NULL UNIQUE, started REAL NOT NULL, pid INTEGER NOT NULL, process_start TEXT,
                    ended REAL, elapsed_ms REAL, receipt_sha256 TEXT, reason TEXT, sample TEXT, timing TEXT, PRIMARY KEY(comparison_id,step));
            """)

    @staticmethod
    def find(db, key):
        saved = db.execute("SELECT * FROM serving_comparisons WHERE id=?", (key,)).fetchone()
        if not saved:
            raise ValueError("Unknown online comparison")
        return saved

    def task_ids(self, db, ids, pins=()):
        return sorted({p["task_id"] for p in pins} | set().union(*(self.control.targets(db, View(service_id=s)) for s in ids)))

    def scope(self, action, args):
        if action == "compare-list" and args == {}:
            return []
        with self.store.db() as db:
            if action == "compare":
                spec = Prepare.model_validate(args)
                return self.task_ids(db, spec.services().values())
            spec = (Step if action == "compare-step" else Selection).model_validate(args)
            definition = read_definition(self.find(db, spec.comparison_id))
            if not definition:
                return []
            pins = definition[0].values()
            return self.task_ids(db, [p["service_id"] for p in pins], pins)

    def authorize(self, db, pins, allowed):
        if allowed is not None and not set(self.task_ids(db, [p["service_id"] for p in pins.values()], pins.values())) <= set(allowed):
            raise ValueError("Online comparison task scope changed")

    def original_acceptances(self, db, pins, checked):
        from .distributed_service import DistributedService

        single = pins["single"]
        try:
            job = db.execute("SELECT data,status FROM operations WHERE id=?", (single["test_id"],)).fetchone()
            if not job or job["status"] != "completed":
                return False
            result = json.loads(job["data"])
            if (result["consumer_task_id"] != single["test_task_id"]
                    or result["result"]["evidence_sha256"] != single["acceptance_sha256"]):
                return False
            source = (single["test_task_id"], single["test_id"], single["acceptance_sha256"])
            if source not in checked:
                checked[source] = False
                acceptance_bytes(self.store, *source, 2 << 20)
                checked[source] = True
            if not checked[source]:
                return False
            for side in pins.keys() - {"single"}:
                pin = pins[side]
                source = (side, pin["task_id"], pin["candidate_digest"], pin["launch_id"], pin["test_id"], pin["acceptance_sha256"])
                if source not in checked:
                    checked[source] = False
                    row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (pin["task_id"],)).fetchone()
                    task = stored_json(row[0], dict) if row else None
                    if (task and task.get("id") == pin["task_id"] and task.get("execution_backend") == BACKENDS[side]
                            and task.get("run_id") == pin["launch_id"] and task.get("acceptance_probe_id") == pin["test_id"]
                            and (task.get("review") or {}).get("digest") == pin["candidate_digest"]
                            and digest(task.get("evidence")) == pin["acceptance_sha256"]):
                        checked[source] = DistributedService.verified_evidence(task, task["evidence"])
                if not checked[source]:
                    return False
            return True
        except (ValueError, OSError, TypeError, KeyError, AttributeError, IndexError, RecursionError, OverflowError):
            return False

    def prepare(self, spec, allowed):
        key, fingerprint = spec.comparison_id, digest(spec.model_dump(exclude_none=True))
        services = spec.services()
        with self.store.db() as db:
            old = db.execute("SELECT * FROM serving_comparisons WHERE id=?", (key,)).fetchone()
            if old:
                if old["fingerprint"] != fingerprint:
                    raise ValueError("Comparison ID already used for different inputs")
                definition = read_definition(old)
                if not definition:
                    return damaged_report(key)
                self.authorize(db, definition[0], allowed)
                return self.report(db, old)
            if allowed is not None and not set(self.task_ids(db, services.values())) <= set(allowed):
                raise ValueError("Online comparison task scope changed")
            sources = {}
            for side, sid in services.items():
                group = self.control.group(db, sid)
                raw = ready_baseline(self.control, db, group)
                policy = json.loads(group["policy"])
                if (not raw or group["revision"] != getattr(spec, side + "_revision") or raw.get("backend") != BACKENDS[side]
                        or input_protocol(raw) != "openai_chat_messages_v1"
                        or spec.max_tokens > min(raw["max_output_tokens"], policy["max_output_tokens"])
                        or len(spec.prompt.encode()) > policy["max_input_bytes"]):
                    raise ValueError("Select current ready chat baselines of the requested topologies within their limits")
                sources[side] = raw["task_id"]
        pins = {}
        for side, tid in sources.items():
            frozen = self.control.replicas.freeze(tid)
            verified = self.control.replicas.authority(frozen)
            pin = {"service_id": services[side], "revision": getattr(spec, side + "_revision"), "task_id": tid, "snapshot_sha256": digest(frozen),
                   "model": frozen["model"], "candidate_digest": frozen["digest"], "launch_id": frozen["launch_id"], "test_id": frozen["test_id"]}
            if side == "single":
                _, candidate, _ = verified
                profile = frozen["chat_generation"]
                serving = {k: candidate["serving"][k] for k in ("max_new_tokens", "stop")}
                body = chat_payload(profile["model"], serving, profile["adapter_options"], spec.prompt, limit=spec.max_tokens)
                if body["stop"] or body["max_tokens"] != spec.max_tokens:
                    raise ValueError("The accepted chat generation settings differ")
                job = self.store.operation(frozen["test_id"])["data"]
                pin.update(alias=profile["model"], chat_generation=profile, serving=serving,
                           test_task_id=job["consumer_task_id"], acceptance_sha256=job["result"]["evidence_sha256"])
            else:
                pin.update(alias=verified.task["plan"]["served_model_name"], acceptance_sha256=digest(verified.task["evidence"]))
                if side == "ray":
                    pin["ray_ranks"] = ray_rank_bindings(verified.task["evidence"]["ray"]["workers"])
            pins[side] = pin
        if len({p["model"] for p in pins.values()}) != 1:
            raise ValueError("The accepted model manifests differ")
        workload = {"prompt_sha256": sha(spec.prompt), "expected_sha256": sha(spec.expected_output),
                    "max_tokens": spec.max_tokens, "timeout_seconds": spec.timeout_seconds, "first_content_scope": FIRST_CONTENT_SCOPE}
        if spec.first_content_slo_ms is not None:
            workload["first_content_slo_ms"] = spec.first_content_slo_ms
        origin = timing_origin(self.store.root, "local")
        if not origin:
            raise ValueError("The comparison timing host could not be verified")
        workload["client_sha256"] = origin["client_sha256"]
        workload["definition_sha256"] = definition_sha(key, fingerprint, pins, workload)
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            self.authorize(db, pins, allowed)
            if any(not matches_route(self.control, db, self.control.group(db, p["service_id"]), p) for p in pins.values()):
                raise ValueError("The selected online service changed")
            db.execute("INSERT OR IGNORE INTO serving_comparisons(id,fingerprint,pins,workload,inputs) VALUES(?,?,?,?,?)", (key, fingerprint, json.dumps(pins),
                       json.dumps(workload), json.dumps([spec.prompt, spec.expected_output], ensure_ascii=False)))
            saved = self.find(db, key)
            if saved["fingerprint"] != fingerprint:
                raise ValueError("Comparison ID already used for different inputs")
            return self.report(db, saved)

    def advance(self, spec, allowed):
        key, number = spec.comparison_id, spec.step
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            saved = self.find(db, key)
            definition = read_definition(saved)
            if not definition:
                return damaged_report(key)
            pins, workload = definition
            self.authorize(db, pins, allowed)
            report = self.report(db, saved)
            if report["next_step"] != number:
                if report["next_step"] is not None and number > report["next_step"]:
                    raise ValueError("Advance the next online comparison step")
                return report
            side = step_order(pins)[number]
            pin, row = pins[side], report["rows"][number]
            prompt, expected = json.loads(saved["inputs"])
            request = Generate(service_id=pin["service_id"], request_id=row["request_id"], prompt=prompt, expected_output=expected,
                               max_tokens=report["workload"]["max_tokens"], timeout_seconds=report["workload"]["timeout_seconds"])
            reason = None
            if (timing_origin(self.store.root, "local") or {}).get("client_sha256") != workload["client_sha256"]:
                reason = "timing_unavailable"
            elif any(not matches_route(self.control, db, self.control.group(db, p["service_id"]), p) for p in pins.values()):
                reason = "service_changed"
            elif self.control.requests.lookup(db, pin["service_id"], request.request_id):
                reason = "receipt_changed"
            db.execute("INSERT INTO serving_comparison_steps(comparison_id,step,request_id,started,pid,process_start,reason) VALUES(?,?,?,?,?,?,?)",
                       (key, number, request.request_id, time.time(), os.getpid(), process_start_id(os.getpid()), reason))
            if reason:
                db.execute("UPDATE serving_comparisons SET inputs=NULL WHERE id=?", (key,))
                return self.report(db, saved)
        wall_start = time.time()
        started = time.perf_counter_ns()
        try:
            reply = self.control.requests.generate(request, allowed, route={**pin, "comparison_id": key, "step": number})
        except Exception:
            reply = {}
        stopped = time.perf_counter_ns()
        elapsed = (stopped - started) / 1e6
        ended = time.time()
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            original = self.control.requests.lookup(db, pin["service_id"], request.request_id)
            receipt = self.control.requests.receipt(original) if original else {}
            reason = self.receipt_reason(side, number, pin, request, original, receipt, reply, key)
            first = receipt.get("host_first_content_ns")
            if not reason and "first_content_scope" in workload and (type(first) is not int or not started <= first <= stopped):
                reason = "timing_unavailable"
            if not reason and any(not matches_route(self.control, db, self.control.group(db, p["service_id"]), p) for p in pins.values()):
                reason = "service_changed"
            sample = {k: receipt[k] for k in SAMPLE_FIELDS if k in receipt}
            receipt_sha = digest(receipt) if receipt else None
            seal = workload["definition_sha256"]
            current = self.find(db, key)
            latest = read_definition(current)
            if not latest or latest[1]["definition_sha256"] != seal or current["inputs"] is None or not inputs_match(current, *latest):
                reason = "receipt_changed"
            timing = [started, stopped, digest([seal, number, request.request_id, original["fingerprint"] if original else None,
                                               wall_start, ended, started, stopped, receipt_sha, sample, reason])]
            db.execute("UPDATE serving_comparison_steps SET started=?,ended=?,elapsed_ms=?,receipt_sha256=?,reason=?,sample=?,timing=? WHERE comparison_id=? AND step=?",
                       (wall_start, ended, elapsed, receipt_sha, reason, json.dumps(sample), json.dumps(timing), key, number))
            report = self.report(db, current)
            if report["status"] in {"measured", "incomplete"}:
                outcome = {"reason": report["reason"], "other_requests": report["other_requests"]}
                db.execute("UPDATE serving_comparisons SET inputs=NULL,outcome=? WHERE id=?", (json.dumps(outcome), key))
            return report

    @staticmethod
    def receipt_reason(side, number, pin, request, original, receipt, reply, key):
        if not original or not reply:
            return "dispatch_unknown"
        if original["fingerprint"] != digest(request.model_dump()) or {k: v for k, v in reply.items() if k != "text"} != receipt:
            return "receipt_changed"
        if receipt["status"] != "succeeded":
            return "service_changed" if receipt.get("reason") == "service_changed" else (
                "dispatch_unknown" if receipt["status"] in {"running", "queued", "unknown"} else "request_incomplete")
        deployment = receipt.get("deployment") or {}
        if (receipt.get("comparison_id") != key or receipt.get("comparison_step") != number or receipt["lane"] != "baseline"
                or receipt["revision"] != pin["revision"] or receipt["task_id"] != pin["task_id"]
                or deployment.get("digest") != pin["candidate_digest"] or deployment.get("launch_id") != pin["launch_id"]
                or deployment.get("test_id") != pin["test_id"] or not receipt.get("identity_before_send") or not receipt.get("identity_after_stream")
                or side != "single" and (deployment.get("backend") != BACKENDS[side] or receipt.get(side + "_attempt_settled") is not True)):
            return "service_changed"
        proof = request_proof(side, pin, request, receipt["attempt_id"])
        if (proof.get("path") != "/v1/chat/completions" or proof.get("method") != "POST" or proof.get("stream") is not True
                or proof.get("enable_thinking") is not False or proof.get("temperature") != 0 or proof.get("max_tokens") != request.max_tokens
                or not matches_protocol(receipt.get("generation_protocol"), proof)
                or side != "single" and receipt.get(side + "_expected_protocol_sha256") != digest(proof)):
            return "protocol_mismatch"
        if side == "ray" and not matching_ray_ranks(receipt.get("ray_workers"), pin, receipt["attempt_id"]):
            return "service_changed"
        if receipt.get("quality_passed") is not True or receipt.get("output_sha256") != sha(request.expected_output):
            return "quality_mismatch"
        if receipt.get("finish_reason") not in {"stop", "length"}:
            return "finish_mismatch"
        if any(type(receipt.get(k)) is not int or receipt[k] <= 0 for k in ("prompt_tokens", "completion_tokens")):
            return "token_mismatch"

    def report(self, db, saved, checked=None):
        key = saved["id"]
        definition = read_definition(saved)
        if not definition:
            return damaged_report(key)
        pins, workload = definition
        order = step_order(pins)
        has_first = "first_content_scope" in workload
        steps = {r["step"]: r for r in db.execute("SELECT * FROM serving_comparison_steps WHERE comparison_id=?", (key,))}
        intact = inputs_match(saved, pins, workload)
        rows, reason = [], None if intact and self.original_acceptances(db, pins, {} if checked is None else checked) else "receipt_changed"
        for n, side in enumerate(order):
            sid, rid = pins[side]["service_id"], "cmp-" + key + "-" + str(n)
            row = {"step": n, "phase": "warmup" if n < len(pins) else "measured", "side": side, "service_id": sid, "request_id": rid,
                   "status": "pending", "elapsed_ms": None, "prompt_tokens": None, "completion_tokens": None, "quality_passed": None,
                   "finish_reason": None, "reason": None}
            if has_first:
                row["first_content_ms"] = None
            if step := steps.get(n):
                original = self.control.requests.lookup(db, sid, rid)
                fault = step["reason"]
                try:
                    receipt = self.control.requests.receipt(original) if original and not (fault and step["ended"] is None) else {}
                except (TypeError, ValueError):
                    receipt, fault = {}, "receipt_changed"
                elapsed = step["elapsed_ms"]
                if step["receipt_sha256"] and digest(receipt) != step["receipt_sha256"]:
                    fault = "receipt_changed"
                elif not finite(step["started"]) or step["ended"] is not None and not finite(step["ended"]):
                    fault = "timing_unavailable"
                elif step["ended"] is None and not fault:
                    if not process_running(step["pid"], step["process_start"]) or time.time() > step["started"] + workload["timeout_seconds"] + 30:
                        fault = "dispatch_unknown"
                elif step["ended"] is not None and (step["ended"] < step["started"] or not finite(elapsed) or elapsed <= 0):
                    fault = "timing_unavailable"
                sample = stored_json(step["sample"], dict) if step["sample"] is not None else receipt
                if (sample is None or "status" in sample and type(sample["status"]) is not str
                        or any(sample.get(k) is not None and type(sample[k]) is not kind for k, kind in SAMPLE_FIELDS.items())):
                    sample, fault = {}, "receipt_changed"
                if step["ended"] is not None:
                    clock = stored_json(step["timing"], list)
                    if (not isinstance(clock, list) or len(clock) != 3 or any(type(t) is not int for t in clock[:2])
                            or clock[1] <= clock[0] or (clock[1] - clock[0]) / 1e6 != step["elapsed_ms"]
                            or step["request_id"] != rid
                            or clock[2] != digest([workload.get("definition_sha256"), n, rid, original["fingerprint"] if original else None,
                                                  step["started"], step["ended"], *clock[:2], step["receipt_sha256"], sample, step["reason"]])):
                        fault = fault or "timing_unavailable"
                    elif has_first and not fault:
                        first = receipt.get("host_first_content_ns")
                        if type(first) is int and clock[0] <= first <= clock[1]:
                            row["first_content_ms"] = (first - clock[0]) / 1e6
                        else:
                            fault = "timing_unavailable"
                state = "not_dispatched" if step["reason"] and step["ended"] is None else "unknown" if fault else "running"
                row.update({k: sample[k] for k in SAMPLE_FIELDS if k in sample})
                row.update(status=sample.get("status", state), reason=fault, elapsed_ms=elapsed if finite(elapsed) and elapsed >= 0 else None)
                reason = reason or fault
            rows.append(row)
        settled = [r for r in rows if r["status"] == "succeeded" and r["elapsed_ms"] is not None]
        if len({(r["prompt_tokens"], r["completion_tokens"]) for r in settled}) > 1:
            reason = reason or "token_mismatch"
        if len({r["finish_reason"] for r in settled}) > 1:
            reason = reason or "finish_mismatch"
        others = {side: db.execute("""
            SELECT count(*) FROM serving_requests r WHERE r.service_id=? AND NOT EXISTS (
                SELECT 1 FROM serving_comparison_steps own WHERE own.comparison_id=? AND own.request_id=r.request_id
                    AND own.step IN (SELECT value FROM json_each(?)))
                AND EXISTS(SELECT 1 FROM serving_comparison_steps s WHERE s.comparison_id=? AND s.ended IS NOT NULL
                    AND r.created<=s.ended AND (r.ended IS NULL OR r.ended>=s.started))
            """, (pins[side]["service_id"], key, json.dumps([i for i, assigned in enumerate(order) if assigned == side]), key)).fetchone()[0] for side in pins}
        if saved["outcome"]:
            archived = stored_json(saved["outcome"], dict)
            if not archived or "reason" not in archived or type(archived.get("other_requests")) is not dict or any(
                    type(archived["other_requests"].get(s)) is not int or archived["other_requests"][s] < 0 for s in pins):
                reason = reason or "receipt_changed"
            else:
                reason = reason or archived["reason"]
                others = {s: max(others[s], archived["other_requests"][s]) for s in pins}
        if any(others.values()):
            reason = reason or "concurrent_traffic"
        if sorted(steps) != list(range(len(steps))) or len(steps) > len(order) or saved["inputs"] is None and len(settled) < len(order) and not reason:
            reason = "receipt_changed"
        running = any(s["ended"] is None for s in steps.values())
        status = "incomplete" if reason else "running" if running else "measured" if len(steps) == len(order) else "ready"
        summary = {}
        for side in pins:
            timed = [r for r in rows if r["side"] == side and r["phase"] == "measured" and r["status"] not in {"pending", "not_dispatched"}]
            successful = [r for r in timed if r["status"] == "succeeded" and r["quality_passed"] is True and not r["reason"]]
            summary[side] = {"attempted": len(timed), "successful": len(successful),
                             "elapsed_ms_mean": sum(r["elapsed_ms"] for r in successful) / len(successful) if status == "measured" else None}
            if has_first:
                summary[side]["first_content_ms_mean"] = sum(r["first_content_ms"] for r in successful) / len(successful) if status == "measured" else None
            if "first_content_slo_ms" in workload:
                summary[side]["first_content_goodput"] = None
                if status == "measured":
                    target = workload["first_content_slo_ms"]
                    met = sum(r["first_content_ms"] <= target for r in timed)
                    seconds = sum(r["elapsed_ms"] for r in timed) / 1000
                    summary[side]["first_content_goodput"] = {
                        "target_ms": target, "met": met, "measured": len(timed), "active_seconds": seconds,
                        "requests_per_second": met / seconds,
                    }
        return {"comparison_id": key, "status": status, "reason": reason, "next_step": len(steps) if status == "ready" else None,
                "timing_scope": "host_serving_call_e2e", "traffic_scope": "pilot_managed_services_during_calls",
                **({"first_content_scope": FIRST_CONTENT_SCOPE} if has_first else {}),
                "model_manifest_sha256": pins["pd"]["model"], "services": {s: {k: pins[s][k] for k in (
                    "service_id", "revision", "task_id", "launch_id", "test_id", "acceptance_sha256")} for s in pins},
                "workload": {k: workload[k] for k in (*WORKLOAD_FIELDS, "first_content_slo_ms") if k in workload},
                "rows": rows, "summary": summary, "other_requests": others}

    def call(self, action, args, allowed_tasks=None):
        if action == "compare":
            return self.prepare(Prepare.model_validate(args), allowed_tasks)
        if action == "compare-step":
            return self.advance(Step.model_validate(args), allowed_tasks)
        with self.store.db() as db:
            db.execute("BEGIN")
            if action == "compare-get":
                saved = self.find(db, Selection.model_validate(args).comparison_id)
                definition = read_definition(saved)
                if not definition:
                    return damaged_report(saved["id"])
                self.authorize(db, definition[0], allowed_tasks)
                return self.report(db, saved)
            if action != "compare-list" or args != {} or allowed_tasks is not None:
                raise ValueError("Unknown online comparison operation")
            comparisons = []
            checked = {}
            for saved in db.execute("SELECT * FROM serving_comparisons ORDER BY rowid DESC LIMIT 20"):
                report = self.report(db, saved, checked)
                comparisons.append({"comparison_id": saved["id"], "status": report["status"],
                                    **{s + "_service_id": p["service_id"] for s, p in report["services"].items()}})
            return {"comparisons": comparisons}
