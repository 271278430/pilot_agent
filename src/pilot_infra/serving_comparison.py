import hashlib
import json
import math
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Annotated

from pydantic import Field, model_validator

from repopilot.environment import process_running, process_start_id

from . import pd_site_probe, serving_transport
from .benchmark import peak_concurrency
from .inference_http import chat_payload
from .inference_stream import matches_protocol
from .remote_engine import timing_origin
from .serving_control import Contract, Generate, ServiceID, View
from .serving_replicas import acceptance_bytes, input_protocol
from .store import digest

SIDES = ("single", "pd")
BACKENDS = {"single": None, "pd": "pd_site_v1", "ray": "vllm_ray_cuda_v1"}
FIRST_CONTENT_SCOPE = "host_first_nonempty_progress"
MAX_TIMED_CALLS = 20
SAMPLE_FIELDS = {"status": str, "attempt_id": str, "prompt_tokens": int, "completion_tokens": int,
                 "finish_reason": str, "quality_passed": bool}
WORKLOAD_FIELDS = ("prompt_sha256", "expected_sha256", "max_tokens", "timeout_seconds")
COMPARISON_OPTIONS = ("first_content_slo_ms", "timed_calls_per_service", "concurrency", "lifecycle_skew_seconds", "min_sustained_dispatch_ms", "gpu_pricing")
FORECAST_SOURCE = "Select a completed comparison with the same services, workload and first-content target"
RANK_FIELDS = ("server_id", "rank", "gpu_id", "bundle_index")
COMPARISON_REASONS = {"batch_stopped", "concurrent_traffic", "dispatch_unknown", "finish_mismatch", "protocol_mismatch",
                      "quality_mismatch", "receipt_changed", "request_incomplete", "service_changed", "timing_unavailable", "token_mismatch"}


class Selection(Contract):
    comparison_id: Annotated[str, Field(pattern=r"^[a-f0-9]{32}$")]


class GpuPricing(Contract):
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    hourly_by_node: dict[ServiceID, Annotated[float, Field(ge=0, le=1e6)]] = Field(min_length=1)


class Prepare(Selection):
    single_service_id: ServiceID | None = None
    single_revision: int | None = Field(default=None, ge=1)
    pd_service_id: ServiceID | None = None
    pd_revision: int | None = Field(default=None, ge=1)
    ray_service_id: ServiceID | None = None
    ray_revision: int | None = Field(default=None, ge=1)
    prompt: str = Field(min_length=1, max_length=2048)
    expected_output: str = Field(min_length=1, max_length=2048)
    max_tokens: int = Field(ge=1, le=128)
    timeout_seconds: int = Field(default=10, ge=1, le=20)
    timed_calls_per_service: int | None = Field(default=None, ge=2, le=MAX_TIMED_CALLS)
    concurrency: int | None = Field(default=None, ge=1, le=4)
    first_content_slo_ms: int | None = Field(default=None, ge=1, le=20000)
    lifecycle_skew_seconds: int | None = Field(default=None, ge=0, le=14400)
    gpu_pricing: GpuPricing | None = None
    min_sustained_dispatch_ms: int | None = Field(default=None, ge=1, le=200000)
    forecast_from: Annotated[str, Field(pattern=r"^[a-f0-9]{32}$")] | None = None

    @model_validator(mode="after")
    def selected_services(self):
        services = self.services()
        if any((side in services) != (getattr(self, side + "_revision") is not None) for side in BACKENDS):
            raise ValueError("Select the service and its revision for each topology")
        if len(services) < 2:
            raise ValueError("Select at least two chat service topologies")
        if len(set(services.values())) != len(services):
            raise ValueError("Select distinct services for each topology")
        if self.gpu_pricing is not None and self.lifecycle_skew_seconds is None:
            raise ValueError("GPU pricing requires a lifecycle exposure window")
        if self.first_content_slo_ms is not None and self.first_content_slo_ms > self.timeout_seconds * 1000:
            raise ValueError("The first-content target exceeds the request timeout")
        if self.forecast_from is not None and (self.forecast_from == self.comparison_id or self.first_content_slo_ms is None):
            raise ValueError(FORECAST_SOURCE)
        if (self.concurrency or 1) > (self.timed_calls_per_service or 2):
            raise ValueError("Comparison concurrency exceeds the number of timed calls per service")
        if self.min_sustained_dispatch_ms is not None and ((self.concurrency or 1) < 2 or
                self.min_sustained_dispatch_ms * self.concurrency > (self.timed_calls_per_service or 2) * self.timeout_seconds * 1000):
            raise ValueError("The sustained dispatch target exceeds the concurrent request budget")
        return self

    def services(self):
        return {side: sid for side in BACKENDS if (sid := getattr(self, side + "_service_id")) is not None}


class Step(Selection):
    step: int = Field(ge=0, lt=(1 + MAX_TIMED_CALLS) * len(BACKENDS))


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


def valid_reason(value):
    return value is None or isinstance(value, str) and value in COMPARISON_REASONS


def forward_interval(receipt, start, end):
    sent, finished = receipt.get("host_forward_started_ns"), receipt.get("host_forward_finished_ns")
    if receipt.get("comparison_batch") is True and type(sent) is type(finished) is int and start <= sent < finished <= end:
        return [start, end, sent, finished]


def target_overlap(spans, requested):
    events = sorted((t, change) for start, end in spans for t, change in ((start, 1), (end, -1)))
    active = previous = at_target = streak = longest = 0
    for stamp, change in events:
        if active == requested:
            at_target += stamp - previous
            streak += stamp - previous
            longest = max(longest, streak)
        elif stamp > previous:
            streak = 0
        previous, active = stamp, active + change
    return at_target, longest


def batch_metrics(rows, requested, limit, *, sustained=False):
    host, forward = [], []
    for row in rows:
        start, end, sent, finished = row["batch_interval_ns"]
        host.append((start, end))
        forward.append((sent, finished))
    duration = max(end for _, end in host)
    seconds = duration / 1e9
    client_peak, dispatch_peak = peak_concurrency(host), peak_concurrency(forward)
    client_time, _ = target_overlap(host, requested)
    dispatch_time, longest = target_overlap(forward, requested)
    delivery = ("host_below_target" if client_peak < requested else "dispatch_overlap" if dispatch_peak == requested else
                "router_serialized" if limit == 1 and dispatch_peak == 1 else "dispatch_below_target")
    return {"requested": requested, "routing_limit": limit, "window_seconds": seconds, "client_peak": client_peak,
            "dispatch_peak": dispatch_peak, "client_target_fraction": client_time / duration,
            "dispatch_target_fraction": dispatch_time / duration, "delivery": delivery,
            **({"longest_dispatch_overlap_ns": longest} if sustained else {}),
            "requests_per_second": len(rows) / seconds, "completion_tokens_per_second": sum(r["completion_tokens"] for r in rows) / seconds}


def measured_gpu_allocation(rows, steps, batch, gpu_count, reservations):
    if not rows or not reservations or not gpu_count:
        return None
    windows = [(steps[r["step"]]["started"], steps[r["step"]]["ended"]) for r in rows]
    if batch:
        windows = [(min(start for start, _ in windows), max(end for _, end in windows))]
    if not all(any(acquired <= start <= end <= released for acquired, released in reservations) for start, end in windows):
        return None
    seconds = batch["window_seconds"] if batch else sum(r["elapsed_ms"] for r in rows) / 1000
    gpu_seconds = gpu_count * seconds
    return {"scope": "host_timed_batch" if batch else "host_timed_calls", "gpus": gpu_count, "window_seconds": seconds,
            "successful": len(rows), "gpu_seconds": gpu_seconds, "gpu_seconds_per_success": gpu_seconds / len(rows)}


def lifecycle_allocation(db, pins, steps, rows, summary, reservations, status, load_comparable, skew, pricing=None, priced_resources=None):
    def result(reason, sides=None):
        return {"scope": "dedicated_pilot_task_reservations", "reason": reason, "sides": sides or {}}

    if status != "measured" or load_comparable is False:
        return result("fixed_load_unverified")
    costs = {}
    earliest, latest = [], []
    for side, pin in pins.items():
        tid, sid = pin["task_id"], pin["service_id"]
        members = db.execute("SELECT task_id,service_id,phase FROM serving_members WHERE task_id=? OR service_id=? LIMIT 2",
                             (tid, sid)).fetchall()
        if len(members) != 1 or (members[0]["task_id"], members[0]["service_id"]) != (tid, sid):
            return result("shared_deployment")
        group = db.execute("SELECT origin,lifecycle FROM serving_services WHERE service_id=?", (sid,)).fetchone()
        retired = db.execute("SELECT detail FROM serving_changes WHERE service_id=? AND action='retired'", (sid,)).fetchone()
        if (not group or group["origin"] != tid or group["lifecycle"] != "retired" or members[0]["phase"] != "released"
                or not retired or stored_json(retired["detail"], dict) != {"cleanup_confirmed": True}):
            return result("retirement_unconfirmed")
        if not reservations.get(side):
            return result("reservation_unverified")
        ledger, gpus, windows = reservations[side]
        if (ledger["status"] != "settled" or len(windows) != 1 or ledger["intervals"] != gpus
                or not finite(ledger["gpu_seconds"]) or ledger["gpu_seconds"] <= 0):
            return result("reservation_unverified")
        if db.execute("""SELECT 1 FROM gpu_reservations own JOIN gpu_reservations other ON other.resource=own.resource
                      WHERE own.task_id=? AND other.task_id<>own.task_id AND other.acquired<own.released
                      AND (other.released IS NULL OR other.released>own.acquired) LIMIT 1""", (tid,)).fetchone():
            return result("shared_deployment")
        devices = db.execute("SELECT resource,acquired,released FROM gpu_reservations WHERE task_id=? ORDER BY resource", (tid,)).fetchall()
        device_windows = [[r["acquired"], r["released"]] for r in devices]
        starts, ends = zip(*device_windows, strict=True)
        last_start, first_end = windows[0]
        if (min(s["started"] for s in steps.values()) < last_start or max(s["ended"] for s in steps.values()) > first_end):
            return result("exposure_mismatch")
        expected = {r["request_id"] for r in rows if r["side"] == side}
        traffic = db.execute("""SELECT service_id,request_id,task_id FROM serving_requests
                    WHERE task_id=? OR (service_id=? AND created<=? AND coalesce(ended,?)>=?) LIMIT ?""",
                             (tid, sid, max(ends), max(ends), min(starts), len(expected) + 1)).fetchall()
        online = ledger["online_requests"]
        if ({tuple(r) for r in traffic} != {(sid, rid, tid) for rid in expected}
                or any(online[k] != len(expected) for k in ("assigned", "succeeded", "quality_checked", "quality_passed"))):
            return result("other_lifetime_work")
        if side == "single":
            ops = db.execute("""SELECT id,action,status FROM operations WHERE task_id=?
                                OR CASE WHEN json_valid(data) THEN json_extract(data,'$.consumer_task_id') END=? LIMIT 4""", (tid, tid)).fetchall()
            if (len(ops) != 3 or any(o["status"] != "completed" for o in ops)
                    or {o["id"] for o in ops if o["action"] == "launch"} != {pin["launch_id"]}
                    or {o["id"] for o in ops if o["action"] == "test"} != {pin["test_id"]} or not any(o["action"] == "stop" for o in ops)):
                return result("other_lifetime_work")
        earliest.extend(starts)
        latest.extend(ends)
        correct = summary[side]["successful"]
        costs[side] = {"reservation_windows": device_windows, "gpus": gpus, "gpu_seconds": ledger["gpu_seconds"],
                       "correct_timed_replies": correct, "gpu_seconds_per_correct_reply": ledger["gpu_seconds"] / correct}
        if pricing:
            resources = [r["resource"] for r in devices]
            if resources != (priced_resources or {}).get(side):
                return result("reservation_unverified")
            nodes = [resource.rsplit(":gpu:", 1)[0] for resource in resources]
            rates = pricing["hourly_by_node"]
            if any(node not in rates for node in nodes):
                return result("reservation_unverified")
            amount = math.fsum((end - start) * rates[node] / 3600 for node, (start, end) in zip(nodes, device_windows, strict=True))
            costs[side]["estimated_charge"] = {"resources_in_window_order": resources, "currency": pricing["currency"],
                                               "total": amount, "per_correct_reply": amount / correct}
    if max(earliest) - min(earliest) > skew or max(latest) - min(latest) > skew:
        return result("exposure_mismatch")
    return result(None, costs)


def step_order(pins, workload):
    sides = tuple(side for side in BACKENDS if side in pins)
    if workload.get("concurrency", 1) > 1:
        return sides + tuple(side for side in sides for _ in range(workload.get("timed_calls_per_service", 2)))
    return sides + tuple(side for n in range(workload.get("timed_calls_per_service", 2)) for side in (sides[::-1] if n % 2 else sides))


def definition_sha(key, fingerprint, pins, workload):
    fields = {k: workload[k] for k in (*WORKLOAD_FIELDS, "client_sha256")}
    fields.update({k: workload[k] for k in ("first_content_scope", *COMPARISON_OPTIONS) if k in workload})
    fields.update({k: workload[k] for k in ("forecast_from", "forecast_evidence_sha256", "gpu_resources_by_side") if k in workload})
    return digest([key, fingerprint, pins, fields, step_order(pins, workload)])


def read_definition(saved):
    try:
        pins, workload = json.loads(saved["pins"]), json.loads(saved["workload"])
        if type(workload) is dict and "gpu_pricing" in workload:
            GpuPricing.model_validate(workload["gpu_pricing"])
            if "lifecycle_skew_seconds" not in workload:
                return None
        if type(workload) is dict and "gpu_resources_by_side" in workload:
            resources = workload["gpu_resources_by_side"]
            if (not isinstance(resources, dict) or not isinstance(pins, dict) or resources.keys() != pins.keys() or "gpu_pricing" not in workload
                    or any(not isinstance(cards, list) or not cards or any(not isinstance(v, str) or not
                           re.fullmatch(r"[A-Za-z0-9_-]{1,64}:gpu:(0|[1-9][0-9]*)", v) for v in cards)
                           or cards != sorted(set(cards)) for cards in resources.values())
                    or {v.rsplit(":gpu:", 1)[0] for cards in resources.values() for v in cards} != workload["gpu_pricing"]["hourly_by_node"].keys()):
                return None
        if (type(pins) is dict and len(pins) >= 2 and pins.keys() <= BACKENDS.keys() and type(workload) is dict
                and workload.get("first_content_scope", FIRST_CONTENT_SCOPE) == FIRST_CONTENT_SCOPE
                and ("ray" not in pins or "first_content_scope" in workload)
                and (("forecast_from" not in workload and "forecast_evidence_sha256" not in workload)
                     or re.fullmatch("[a-f0-9]{32}", str(workload.get("forecast_from"))) and workload["forecast_from"] != saved["id"]
                     and "first_content_slo_ms" in workload and re.fullmatch("[a-f0-9]{64}", str(workload.get("forecast_evidence_sha256"))))
                and type(workload.get("timed_calls_per_service", 2)) is int and 2 <= workload.get("timed_calls_per_service", 2) <= MAX_TIMED_CALLS
                and type(workload.get("concurrency", 1)) is int and 1 <= workload.get("concurrency", 1) <= min(4, workload.get("timed_calls_per_service", 2))
                and ("min_sustained_dispatch_ms" not in workload or type(workload["min_sustained_dispatch_ms"]) is int
                     and workload.get("concurrency", 1) >= 2 and type(workload.get("timeout_seconds")) is int
                     and 1 <= workload["min_sustained_dispatch_ms"] <= min(200000, workload.get("timed_calls_per_service", 2) * workload["timeout_seconds"] * 1000 // workload["concurrency"]))
                and ("lifecycle_skew_seconds" not in workload or type(workload["lifecycle_skew_seconds"]) is int
                     and 0 <= workload["lifecycle_skew_seconds"] <= 14400)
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
                       **{k: workload[k] for k in (*COMPARISON_OPTIONS, "forecast_from") if k in workload})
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
    if "routing_limit" in pin:
        policy = json.loads(group["policy"])
        if pin["routing_limit"] != min(policy["max_concurrency"], policy["per_replica"], frozen.get("max_concurrency", policy["per_replica"])):
            return False
    return digest(frozen) == pin["snapshot_sha256"]


def request_proof(side, pin, request, attempt):
    if side == "ray":
        from .serving_ray import chat_request_proof

        return chat_request_proof(pin["alias"], attempt, request.prompt, request.max_tokens)
    if side == "pd":
        body = pd_site_probe.generation_body(pin["alias"], attempt, request.prompt, request.max_tokens, stream=True)
        return pd_site_probe.generation_protocol(body, pd_site_probe.encode_generation(body),
                                                 version=pin.get("pd_online_protocol", pd_site_probe.ONLINE_PROTOCOL))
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

    def single_acceptance(self, db, single, checked):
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
        return checked[source]

    def original_acceptances(self, db, pins, checked):
        from .distributed_service import DistributedService

        try:
            if "single" in pins and not self.single_acceptance(db, pins["single"], checked):
                return False
            for side in pins.keys() - {"single"}:
                pin = pins[side]
                source = (side, pin["task_id"], pin["candidate_digest"], pin["launch_id"], pin["test_id"], pin["acceptance_sha256"],
                          pin.get("pd_online_protocol"))
                if source not in checked:
                    checked[source] = False
                    row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (pin["task_id"],)).fetchone()
                    task = stored_json(row[0], dict) if row else None
                    if side == "pd":
                        checked[("online_pd_task", pin["task_id"])] = task
                    if (task and task.get("id") == pin["task_id"] and task.get("execution_backend") == BACKENDS[side]
                            and task.get("run_id") == pin["launch_id"] and task.get("acceptance_probe_id") == pin["test_id"]
                            and (task.get("review") or {}).get("digest") == pin["candidate_digest"]
                            and digest(task.get("evidence")) == pin["acceptance_sha256"]
                            and (side != "pd" or task["plan"].get("pd_online_protocol") == pin.get("pd_online_protocol", pd_site_probe.ONLINE_PROTOCOL))):
                        checked[source] = DistributedService.verified_evidence(task, task["evidence"])
                if not checked[source]:
                    return False
            return True
        except (ValueError, OSError, TypeError, KeyError, AttributeError, IndexError, RecursionError, OverflowError):
            return False

    def forecast_source(self, db, pins, workload, checked):
        source = db.execute("SELECT * FROM serving_comparisons WHERE id=?", (workload["forecast_from"],)).fetchone()
        if not source or source["outcome"] is None:
            return None
        definition = read_definition(source)
        if not definition or definition[0] != pins:
            return None
        previous = definition[1]
        if (any(previous.get(k) != workload.get(k) for k in (*WORKLOAD_FIELDS, "client_sha256", "first_content_scope", "first_content_slo_ms", "min_sustained_dispatch_ms"))
                or any(previous.get(k, default) != workload.get(k, default) for k, default in (("timed_calls_per_service", 2), ("concurrency", 1)))):
            return None
        report = self.report(db, source, checked, include_allocation=False, include_forecast=False)
        if report["status"] != "measured" or report.get("load_comparable") is False:
            return None
        rates = {side: item["first_content_goodput"]["requests_per_second"] for side, item in report["summary"].items()}
        evidence = digest([previous["definition_sha256"], report["rows"], rates])
        return evidence, rates, self.output_shape(report["rows"])

    @staticmethod
    def output_shape(rows):
        return {(r["prompt_tokens"], r["completion_tokens"], r["finish_reason"]) for r in rows if r["phase"] == "measured"}

    def validate_forecast(self, db, pins, workload, checked, rows, status, load_comparable, summary):
        original = self.forecast_source(db, pins, workload, checked)
        if not original or original[0] != workload["forecast_evidence_sha256"]:
            return {"state": "source_changed", "sides": {}}
        _, predicted, tokens = original
        state = "awaiting_holdout"
        if status == "incomplete" or load_comparable is False or status == "measured" and self.output_shape(rows) != tokens:
            state = "holdout_incomparable"
        elif status == "measured":
            state = "measured"
        sides = {side: {"predicted_rps": rate} for side, rate in predicted.items()}
        if state == "measured":
            for side, rate in predicted.items():
                actual = summary[side]["first_content_goodput"]["requests_per_second"]
                delta = actual - rate
                sides[side].update(actual_rps=actual, actual_minus_predicted_rps=delta, change_from_prediction_pct=100 * delta / rate if rate else None)
        return {"state": state, "sides": sides}

    def prepare(self, spec, allowed):
        from .inference_optimization import serving_gpu_resources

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
                sources[side] = (raw["task_id"], min(policy["max_concurrency"], policy["per_replica"], raw.get("max_concurrency", policy["per_replica"])))
        pins, priced_resources = {}, {}
        for side, (tid, cap) in sources.items():
            frozen = self.control.replicas.freeze(tid)
            verified = self.control.replicas.authority(frozen)
            if spec.gpu_pricing:
                priced_resources[side] = serving_gpu_resources(frozen)
                if not priced_resources[side]:
                    raise ValueError("Each priced service requires its original GPU allocation")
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
                if side == "pd" and verified.task["plan"].get("pd_online_protocol") == pd_site_probe.CONCURRENT_PROTOCOL:
                    pin["pd_online_protocol"] = pd_site_probe.CONCURRENT_PROTOCOL
                if side == "ray":
                    pin["ray_ranks"] = ray_rank_bindings(verified.task["evidence"]["ray"]["workers"])
            pins[side] = pin
            if (spec.concurrency or 1) > 1:
                pin["routing_limit"] = cap
        priced_nodes = {resource.rsplit(":gpu:", 1)[0] for resources in priced_resources.values() for resource in resources}
        if spec.gpu_pricing and priced_nodes != spec.gpu_pricing.hourly_by_node.keys():
            raise ValueError("Enter one GPU hourly rate for each allocated node")
        if len({p["model"] for p in pins.values()}) != 1:
            raise ValueError("The accepted model manifests differ")
        workload = {"prompt_sha256": sha(spec.prompt), "expected_sha256": sha(spec.expected_output),
                    "max_tokens": spec.max_tokens, "timeout_seconds": spec.timeout_seconds, "first_content_scope": FIRST_CONTENT_SCOPE}
        workload.update(spec.model_dump(include=set(COMPARISON_OPTIONS), exclude_none=True))
        if priced_resources:
            workload["gpu_resources_by_side"] = priced_resources
        origin = timing_origin(self.store.root, "local")
        if not origin:
            raise ValueError("The comparison timing host could not be verified")
        workload["client_sha256"] = origin["client_sha256"]
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            self.authorize(db, pins, allowed)
            if any(not matches_route(self.control, db, self.control.group(db, p["service_id"]), p) for p in pins.values()):
                raise ValueError("The selected online service changed")
            if spec.forecast_from:
                workload["forecast_from"] = spec.forecast_from
                original = self.forecast_source(db, pins, workload, {})
                if not original:
                    raise ValueError(FORECAST_SOURCE)
                workload["forecast_evidence_sha256"] = original[0]
            workload["definition_sha256"] = definition_sha(key, fingerprint, pins, workload)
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
            if number >= len(report["rows"]):
                raise ValueError("Advance the next online comparison step")
            if report["next_step"] != number:
                if report["next_step"] is not None and number > report["next_step"]:
                    raise ValueError("Advance the next online comparison step")
                if report["reason"] == "dispatch_unknown" and workload.get("concurrency", 1) > 1 and saved["inputs"] is not None:
                    pending = db.execute("SELECT pid,process_start FROM serving_comparison_steps WHERE comparison_id=? AND ended IS NULL AND reason IS NULL", (key,)).fetchall()
                    if pending and not any(process_running(r["pid"], r["process_start"]) for r in pending):
                        self.archive(db, key, report)
                return report
            row = report["rows"][number]
            side = row["side"]
            pin = pins[side]
            prompt, expected = json.loads(saved["inputs"])
            batch = workload.get("concurrency", 1) > 1 and row["phase"] == "measured"
            group = report["rows"][number:number + (workload.get("timed_calls_per_service", 2) if batch else 1)]
            reason = None
            if (report.get("goodput_validation") or {}).get("state") == "source_changed":
                reason = "receipt_changed"
            elif (timing_origin(self.store.root, "local") or {}).get("client_sha256") != workload["client_sha256"]:
                reason = "timing_unavailable"
            elif any(not matches_route(self.control, db, self.control.group(db, p["service_id"]), p) for p in pins.values()):
                reason = "service_changed"
            elif any(self.control.requests.lookup(db, pin["service_id"], item["request_id"]) for item in group):
                reason = "receipt_changed"
            pid, identity = os.getpid(), process_start_id(os.getpid())
            if batch and not identity:
                reason = reason or "timing_unavailable"
            db.executemany("INSERT INTO serving_comparison_steps(comparison_id,step,request_id,started,pid,process_start,reason,sample) VALUES(?,?,?,?,?,?,?,?)",
                           [(key, item["step"], item["request_id"], time.time(), pid, identity, reason, '{"status":"reserved"}' if batch and not reason else None)
                            for item in group])
            if reason:
                db.execute("UPDATE serving_comparisons SET inputs=NULL WHERE id=?", (key,))
                return self.report(db, saved)
        stop = threading.Event()
        def run(item):
            if batch:
                with self.store.db() as db:
                    db.execute("BEGIN IMMEDIATE")
                    current = self.find(db, key)
                    latest = read_definition(current)
                    fault = None
                    if not latest or latest[1]["definition_sha256"] != workload["definition_sha256"] or not inputs_match(current, *latest):
                        fault = "receipt_changed"
                    elif stop.is_set():
                        fault = "batch_stopped"
                    elif not matches_route(self.control, db, self.control.group(db, pin["service_id"]), pin):
                        fault = "service_changed"
                    db.execute("UPDATE serving_comparison_steps SET started=?,sample=NULL,reason=? WHERE comparison_id=? AND step=?",
                               (time.time(), fault, key, item["step"]))
                    if fault:
                        stop.set()
                        return
            request = Generate(service_id=pin["service_id"], request_id=item["request_id"], prompt=prompt, expected_output=expected,
                               max_tokens=workload["max_tokens"], timeout_seconds=workload["timeout_seconds"])
            if self.execute_step(key, item["step"], side, pins, workload, request, allowed, batch):
                stop.set()
        if batch:
            with ThreadPoolExecutor(max_workers=workload["concurrency"]) as pool:
                list(pool.map(run, group))
        else:
            run(row)
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            report = self.report(db, self.find(db, key))
            if report["status"] in {"measured", "incomplete"}:
                self.archive(db, key, report)
            return report

    @staticmethod
    def archive(db, key, report):
        outcome = {"reason": report["reason"], "other_requests": report["other_requests"]}
        db.execute("UPDATE serving_comparisons SET inputs=NULL,outcome=? WHERE id=?", (json.dumps(outcome), key))

    def execute_step(self, key, number, side, pins, workload, request, allowed, batch):
        pin = pins[side]
        wall_start = time.time()
        started = time.perf_counter_ns()
        try:
            reply = self.control.requests.generate(request, allowed, route={**pin, "comparison_id": key, "step": number, "batch": batch})
        except Exception:
            reply = {}
        stopped = time.perf_counter_ns()
        elapsed = (stopped - started) / 1e6
        ended = time.time()
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            original = self.control.requests.lookup(db, pin["service_id"], request.request_id)
            receipt = self.control.requests.receipt(original, db=db) if original else {}
            reason = self.receipt_reason(side, number, pin, request, original, receipt, reply, key)
            first = receipt.get("host_first_content_ns")
            if not reason and "first_content_scope" in workload and (type(first) is not int or not started <= first <= stopped):
                reason = "timing_unavailable"
            if batch and not reason and not forward_interval(receipt, started, stopped):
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
                                               wall_start, ended, started, stopped, receipt_sha, sample, reason,
                                               *([os.getpid(), process_start_id(os.getpid())] if batch else [])])]
            db.execute("UPDATE serving_comparison_steps SET started=?,ended=?,elapsed_ms=?,receipt_sha256=?,reason=?,sample=?,timing=? WHERE comparison_id=? AND step=?",
                       (wall_start, ended, elapsed, receipt_sha, reason, json.dumps(sample), json.dumps(timing), key, number))
            return reason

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

    def report(self, db, saved, checked=None, *, include_allocation=True, include_forecast=True):
        key = saved["id"]
        definition = read_definition(saved)
        if not definition:
            return damaged_report(key)
        pins, workload = definition
        order = step_order(pins, workload)
        baseline_side = order[0]
        has_first = "first_content_scope" in workload
        concurrency = workload.get("concurrency", 1)
        steps = {r["step"]: r for r in db.execute("SELECT * FROM serving_comparison_steps WHERE comparison_id=?", (key,))}
        intact = inputs_match(saved, pins, workload)
        checked = {} if checked is None else checked
        verified = intact and self.original_acceptances(db, pins, checked)
        rows, reason = [], None if verified else "receipt_changed"
        for n, side in enumerate(order):
            sid, rid = pins[side]["service_id"], "cmp-" + key + "-" + str(n)
            row = {"step": n, "phase": "warmup" if n < len(pins) else "measured", "side": side, "service_id": sid, "request_id": rid,
                   "status": "pending", "elapsed_ms": None, "prompt_tokens": None, "completion_tokens": None, "quality_passed": None,
                   "finish_reason": None, "reason": None}
            if has_first:
                row["first_content_ms"] = None
            batch = concurrency > 1 and n >= len(pins)
            if batch:
                row["batch_interval_ns"] = None
            if step := steps.get(n):
                original = self.control.requests.lookup(db, sid, rid)
                fault = step["reason"] if valid_reason(step["reason"]) else "receipt_changed"
                try:
                    receipt = self.control.requests.receipt(original, db=db, transfer_cache=checked) if original and not (fault and step["ended"] is None) else {}
                except (TypeError, ValueError):
                    receipt, fault = {}, "receipt_changed"
                elapsed = step["elapsed_ms"]
                if step["receipt_sha256"] and digest(receipt) != step["receipt_sha256"]:
                    fault = "receipt_changed"
                elif not finite(step["started"]) or step["ended"] is not None and not finite(step["ended"]):
                    fault = "timing_unavailable"
                elif step["ended"] is None and not fault:
                    seconds = workload["timeout_seconds"] * (workload.get("timed_calls_per_service", 2) if batch and step["sample"] else 1)
                    if not process_running(step["pid"], step["process_start"]) or time.time() > step["started"] + seconds + 30:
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
                                                  step["started"], step["ended"], *clock[:2], step["receipt_sha256"], sample, step["reason"],
                                                  *([step["pid"], step["process_start"]] if batch else [])])):
                        fault = "receipt_changed" if fault else "timing_unavailable"
                    elif has_first and not fault:
                        first = receipt.get("host_first_content_ns")
                        if type(first) is int and clock[0] <= first <= clock[1]:
                            row["first_content_ms"] = (first - clock[0]) / 1e6
                        else:
                            fault = "timing_unavailable"
                        if batch and not fault:
                            row["batch_interval_ns"] = forward_interval(receipt, *clock[:2])
                            if not row["batch_interval_ns"]:
                                fault = "timing_unavailable"
                state = "not_dispatched" if step["reason"] and step["ended"] is None else "unknown" if fault else "running"
                row.update({k: sample[k] for k in SAMPLE_FIELDS if k in sample})
                row.update(status=sample.get("status", state), reason=fault, elapsed_ms=elapsed if finite(elapsed) and elapsed >= 0 else None)
                if batch and step["receipt_sha256"] and fault != "receipt_changed" and receipt.get("reason"):
                    row["request_reason"] = receipt["reason"]
                if row["status"] == "reserved" and fault:
                    row["status"] = "not_dispatched"
                if not reason or reason == "batch_stopped" or fault == "receipt_changed":
                    reason = fault or reason
            rows.append(row)
        if concurrency > 1:
            for side in pins:
                intervals = [r["batch_interval_ns"] for r in rows if r["side"] == side and r.get("batch_interval_ns") is not None]
                if intervals:
                    origin = min(span[0] for span in intervals)
                    for span in intervals:
                        span[:] = [t - origin for t in span]
                    if (peak_concurrency(span[:2] for span in intervals) > concurrency
                            or peak_concurrency(span[2:] for span in intervals) > pins[side]["routing_limit"]):
                        reason = reason or "timing_unavailable"
        settled = [r for r in rows if r["status"] == "succeeded" and r["elapsed_ms"] is not None]
        if len({(r["prompt_tokens"], r["completion_tokens"]) for r in settled}) > 1:
            reason = reason or "token_mismatch"
        if len({r["finish_reason"] for r in settled}) > 1:
            reason = reason or "finish_mismatch"
        others = {side: db.execute("""
            SELECT count(*) FROM serving_requests r WHERE r.service_id=? AND NOT EXISTS (
                SELECT 1 FROM serving_comparison_steps own WHERE own.comparison_id=? AND own.request_id=r.request_id
                    AND own.step IN (SELECT value FROM json_each(?)))
                AND (EXISTS(SELECT 1 FROM serving_comparison_steps s WHERE s.comparison_id=? AND s.ended IS NOT NULL
                    AND r.created<=s.ended AND (r.ended IS NULL OR r.ended>=s.started))
                    OR (? AND EXISTS(SELECT 1 FROM serving_comparison_steps s WHERE s.comparison_id=? AND s.ended IS NOT NULL
                        AND s.step IN (SELECT value FROM json_each(?)) GROUP BY s.comparison_id
                        HAVING r.created<=max(s.ended) AND (r.ended IS NULL OR r.ended>=min(s.started)))))
            """, (pins[side]["service_id"], key, json.dumps([i for i, assigned in enumerate(order) if assigned == side]), key,
                  concurrency > 1, key, json.dumps([i for i, assigned in enumerate(order) if i >= len(pins) and assigned == side]))).fetchone()[0] for side in pins}
        if saved["outcome"] is not None:
            archived = stored_json(saved["outcome"], dict)
            if (not archived or set(archived) != {"reason", "other_requests"} or not valid_reason(archived["reason"])
                    or type(archived["other_requests"]) is not dict or archived["other_requests"].keys() != pins.keys()
                    or any(type(n) is not int or n < 0 for n in archived["other_requests"].values())):
                reason = "receipt_changed"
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
        allocations = {}
        for side in pins:
            timed = [r for r in rows if r["side"] == side and r["phase"] == "measured" and r["status"] not in {"pending", "reserved", "not_dispatched"}]
            successful = [r for r in timed if r["status"] == "succeeded" and r["quality_passed"] is True and not r["reason"]]
            summary[side] = {"attempted": len(timed), "successful": len(successful),
                             "elapsed_ms_mean": sum(r["elapsed_ms"] for r in successful) / len(successful) if status == "measured" else None}
            quality = [r for r in timed if r["status"] == "succeeded" and r["reason"] in (None, "quality_mismatch", "finish_mismatch", "token_mismatch")
                       and type(r["quality_passed"]) is bool]
            elapsed = sorted(r["elapsed_ms"] for r in successful if finite(r["elapsed_ms"]) and r["elapsed_ms"] > 0)
            summary[side]["timed_evidence"] = {
                "planned": workload.get("timed_calls_per_service", 2), "quality_checked": len(quality),
                "quality_matched": sum(r["quality_passed"] and r["reason"] != "quality_mismatch" for r in quality),
                "latency_samples": len(elapsed), "host_e2e_p95_ms": elapsed[math.ceil(.95 * len(elapsed)) - 1] if status == "measured" else None,
                "delta_vs_single_ms": None, **({"delta_vs_pd_ms": None} if baseline_side == "pd" else {}),
            } if verified and reason != "receipt_changed" else None
            if has_first:
                summary[side]["first_content_ms_mean"] = sum(r["first_content_ms"] for r in successful) / len(successful) if status == "measured" else None
            if concurrency > 1:
                summary[side]["batch"] = batch_metrics(timed, concurrency, pins[side]["routing_limit"],
                                                        sustained="min_sustained_dispatch_ms" in workload) if status == "measured" else None
            if include_allocation:
                reservations = self.task_reservations(db, pins[side]) if verified and reason != "receipt_changed" else None
                allocations[side] = reservations
                summary[side]["task_allocation"] = reservations[0] if reservations else None
                summary[side]["timed_allocation"] = (measured_gpu_allocation(timed, steps, summary[side].get("batch"), *reservations[1:])
                                                     if reservations and status == "measured" else None)
            if "first_content_slo_ms" in workload:
                summary[side]["first_content_goodput"] = None
                if status == "measured":
                    target = workload["first_content_slo_ms"]
                    met = sum(r["first_content_ms"] <= target for r in timed)
                    seconds = summary[side]["batch"]["window_seconds"] if concurrency > 1 else sum(r["elapsed_ms"] for r in timed) / 1000
                    summary[side]["first_content_goodput"] = {
                        "target_ms": target, "met": met, "measured": len(timed), "active_seconds": seconds,
                        "requests_per_second": met / seconds,
                    }
        load_comparable = None
        if concurrency > 1 and status == "measured":
            load_comparable = all(s["batch"]["client_peak"] == concurrency for s in summary.values())
            if "min_sustained_dispatch_ms" in workload:
                load_comparable = load_comparable and all(s["batch"]["longest_dispatch_overlap_ns"] >= workload["min_sustained_dispatch_ms"] * 1000000
                                                          for s in summary.values())
        if status == "measured" and load_comparable is not False:
            baseline = summary[baseline_side]["timed_evidence"]["host_e2e_p95_ms"]
            for side in pins:
                evidence = summary[side]["timed_evidence"]
                evidence[f"delta_vs_{baseline_side}_ms"] = evidence["host_e2e_p95_ms"] - baseline
        return {"comparison_id": key, "status": status, "reason": reason, "next_step": len(steps) if status == "ready" else None,
                **({"goodput_validation": self.validate_forecast(db, pins, workload, checked, rows, status, load_comparable, summary)}
                   if include_forecast and "forecast_from" in workload else {}),
                **({"lifecycle_allocation": lifecycle_allocation(db, pins, steps, rows, summary, allocations, status, load_comparable,
                                                                workload["lifecycle_skew_seconds"], workload.get("gpu_pricing"), workload.get("gpu_resources_by_side"))}
                   if include_allocation and "lifecycle_skew_seconds" in workload else {}),
                "timing_scope": "host_serving_call_e2e", "traffic_scope": "pilot_managed_services_during_calls",
                **({"load_comparable": load_comparable} if concurrency > 1 else {}),
                **({"first_content_scope": FIRST_CONTENT_SCOPE} if has_first else {}),
                "model_manifest_sha256": pins[baseline_side]["model"], "services": {s: {k: pins[s][k] for k in (
                    "service_id", "revision", "task_id", "launch_id", "test_id", "acceptance_sha256", "routing_limit") if k in pins[s]} for s in pins},
                "workload": {k: workload[k] for k in (*WORKLOAD_FIELDS, *COMPARISON_OPTIONS, "forecast_from", "gpu_resources_by_side") if k in workload},
                "rows": rows, "summary": summary, "other_requests": others}

    def task_reservations(self, db, pin):
        from .inference_optimization import serving_reservations

        row = db.execute("SELECT snapshot FROM serving_members WHERE service_id=? AND task_id=?", (pin["service_id"], pin["task_id"])).fetchone()
        frozen = stored_json(row[0], dict) if row else None
        if frozen and frozen.get("task_id") == pin["task_id"]:
            if "chat_generation" in pin:
                frozen.setdefault("chat_generation", pin["chat_generation"])
            if digest(frozen) == pin["snapshot_sha256"]:
                return serving_reservations(db, frozen)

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
                report = self.report(db, saved, checked, include_allocation=False, include_forecast=False)
                entry = {"comparison_id": saved["id"], "status": report["status"],
                         **{s + "_service_id": p["service_id"] for s, p in report["services"].items()}}
                if resources := report.get("workload", {}).get("gpu_resources_by_side"):
                    entry["gpu_resources_by_side"] = resources
                if report["status"] == "measured" and report.get("load_comparable") is not False and "first_content_slo_ms" in report["workload"]:
                    entry["forecast_protocol"] = {**report["workload"], **{s + "_revision": p["revision"] for s, p in report["services"].items()}}
                comparisons.append(entry)
            return {"comparisons": comparisons}
